#!/usr/bin/env python3
"""Read and atomically replace the workflow label."""

import argparse
from dataclasses import dataclass
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys


MARK = "<!-- aichan-agent -->"
LABELS = {
    "proposal": "agent-proposal",
    "queued": "agent-approved",
    "running": "agent-running",
    "waiting": "agent-waiting",
    "hold": "on-hold",
}
DONE_LABEL = "agent-done"  # waiting/done and waiting/review: this round's work is finished
DONE_REASONS = {"done", "review"}
RETIRED_LABELS = {"needs-review", "agent-feedback", "dispatch-now"}
STATUS_LABELS = set(LABELS.values()) | {DONE_LABEL} | RETIRED_LABELS
REASONS = {
    "queued": {"feedback"},
    "running": {"feedback"},
    "waiting": {"done", "review", "owner", "proposal", "not-before", "qr-login"},
    "hold": {"done", "review", "owner", "proposal"},
    "closed": {"proposal"},
}
REASON_MARKER = re.compile(r"<!-- aichan-status: ([a-z-]+)(?:/([a-z-]+))? -->")
REASON_TEXT = {
    "feedback": "提案意見跟進，原工作尚待批准。",
    "done": "執行完成，等專案審視。",
    "review": "成果已交付，等主人驗收。",
    "owner": "執行已暫停，等主人回覆。",
    "proposal": "提案尚待主人決定。",
    "not-before": "已批准，等約定時間再執行。",
    "qr-login": "已批准，等登入完成後接續。",
}
FIELDS = "number,state,closedAt,labels,body,comments"
DEFAULT_REPO = os.environ.get("AICHAN_ISSUE_REPO", "")
DEFAULT_STATE = Path(os.environ.get("AICHAN_STATE", Path(os.environ.get(
    "XDG_STATE_HOME", Path.home() / ".local" / "state")) / "aichan-groupchat"))


@dataclass(frozen=True)
class Status:
    state: str
    reason: str = ""


def label(phase):
    """Return the single workflow label for a status, or None for closed Issues."""
    if phase.state == "waiting" and phase.reason in DONE_REASONS:
        return DONE_LABEL
    return LABELS.get(phase.state)


def names(issue):
    return {label if isinstance(label, str) else label["name"] for label in issue.get("labels") or []}


def last_marker(issue):
    for comment in reversed(issue.get("comments") or []):
        text = comment.get("body") or ""
        if text.startswith(MARK) and (match := REASON_MARKER.search(text)):
            return Status(match[1], match[2] or "")
    return None


def status(issue):
    """Interpret canonical labels and unresolved legacy Issues during rollout."""
    labels = names(issue)
    marker = last_marker(issue)
    if issue.get("state") == "CLOSED":
        previous = (labels & {"agent-proposal", "agent-feedback"}
                    or marker and marker.reason in {"proposal", "feedback"}
                    or marker and marker.state == "proposal")
        return Status("closed", "proposal" if previous else "")
    if labels & {"on-hold", "focus-tracker"}:
        if "needs-review" in labels:
            return Status("hold", "review")
        if "agent-done" in labels:
            return Status("hold", "done")
        if marker and marker.state in {"hold", "waiting"} and marker.reason in REASONS["hold"]:
            return Status("hold", marker.reason)
        return Status("hold")
    if "agent-done" in labels or "needs-review" in labels:
        if "needs-review" in labels:
            return Status("waiting", "review")
        if marker and marker.state in {"waiting", "hold"} and marker.reason in DONE_REASONS:
            return Status("waiting", marker.reason)
        return Status("waiting", "done")
    if "agent-running" in labels:
        feedback = "agent-feedback" in labels or marker == Status("running", "feedback")
        return Status("running", "feedback" if feedback else "")
    if "agent-waiting" in labels:
        if marker and marker.state == "waiting" and marker.reason in REASONS["waiting"]:
            return marker
        if "agent-proposal" in labels or "agent-feedback" in labels:
            return Status("waiting", "proposal")
        if "agent-approved" in labels:
            text = latest_agent_comment(issue)
            for token, reason in (("aichan-not-before:", "not-before"), ("aichan-qr-login:", "qr-login")):
                if token in text:
                    return Status("waiting", reason)
        return Status("waiting", "owner")
    if "agent-feedback" in labels or ("agent-approved" in labels and marker == Status("queued", "feedback")):
        return Status("queued", "feedback")
    if {"agent-proposal", "agent-approved"} <= labels:
        return Status("hold", "proposal")
    if "agent-proposal" in labels:
        return Status("proposal")
    if "agent-approved" in labels:
        return Status("queued")
    if marker and marker.state == "hold" and marker.reason in {"done", "review", "owner"}:
        return Status("waiting", marker.reason)
    if MARK in (issue.get("body") or ""):
        return Status("proposal")
    return Status("queued")


def latest_agent_comment(issue):
    """Return the newest Agent comment that says more than a status marker."""
    for comment in reversed(issue.get("comments") or []):
        text = comment.get("body") or ""
        if text.startswith(MARK) and REASON_MARKER.sub("", text).replace(MARK, "").strip():
            return text
    return ""


COMMENT_ID = re.compile(r"#issuecomment-(\d+)$")


def marker_host(issue):
    """Return (REST id, body) of the latest Agent comment that can carry a status marker."""
    for comment in reversed(issue.get("comments") or []):
        text = comment.get("body") or ""
        if text.startswith(MARK):
            match = COMMENT_ID.search(comment.get("url") or "")
            return (match[1], text) if match else None
    return None


def owner_reply(issue):
    """Return a reply after the last Agent comment, if any."""
    comments = issue.get("comments") or []
    if comments:
        last = comments[-1]
        text = last.get("body") or ""
        if issue.get("state") == "CLOSED" and (last.get("createdAt") or "") <= (issue.get("closedAt") or ""):
            return None
        if text and MARK not in text and not text.startswith("（來自 Telegram 按鈕）"):
            return last
    return None


def run_gh(*args, input_text=None):
    return subprocess.run(
        ["gh", *args], input=input_text, capture_output=True, text=True, timeout=30, check=True,
    ).stdout


def transition(repo, number, target, *, state_dir=DEFAULT_STATE, run=run_gh,
               expected=None, body=None, close_reason=None, require_reply=False, reconcile=False,
               add=(), remove=()):
    """Serialize writers, recheck the live state, and replace all status labels in one write.

    A reason belongs to the matching state and is recorded in an Agent comment.
    Return False if a newer state superseded the caller's intent.
    """
    if target is not None and (target.state not in (*LABELS, "closed") or (
        target.reason and target.reason not in REASONS.get(target.state, ())
    )):
        raise ValueError(f"Invalid Issue status: {target}")
    lock_dir = Path(state_dir) / "status-locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    with (lock_dir / str(int(number))).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        number = str(number)
        issue = json.loads(run("issue", "view", number, "-R", repo, "--json", FIELDS))
        current = status(issue)
        if expected is not None and current != expected:
            return False
        if require_reply and not owner_reply(issue):
            return False
        if reconcile:
            target = continuation(current) if owner_reply(issue) and current.state == "waiting" else current
        if current.state in {"closed", "hold"} and current.state != target.state and expected is None:
            return False
        if target.state == "hold" and not target.reason and current.reason in REASONS["hold"]:
            target = Status("hold", current.reason)
        if target.state == "closed" and not target.reason:
            if current.state == "proposal" or current.reason in {"proposal", "feedback"}:
                target = Status("closed", "proposal")
        if target.state == "closed" and issue.get("state") != "CLOSED" and not close_reason:
            raise ValueError("Closing an open Issue requires a reason")
        marker = last_marker(issue)
        if marker != target and (target.reason or marker and marker.reason):
            suffix = f"/{target.reason}" if target.reason else ""
            tag = f"<!-- aichan-status: {target.state}{suffix} -->"
            host = None if body else marker_host(issue)
            if host:
                # A bare status change adds no information: record it on the latest Agent
                # comment (edits do not notify) instead of posting a separate comment.
                text = REASON_MARKER.sub("", host[1]).rstrip()
                run("api", "--method", "PATCH", f"repos/{repo}/issues/comments/{host[0]}", "--input", "-",
                    input_text=json.dumps({"body": f"{text}\n{tag}"}))
            else:
                body = f"{body or REASON_TEXT.get(target.reason, '狀態已更新。')}\n{tag}"
        if body:
            text = body if body.startswith(MARK) else f"{MARK}\n{body}"
            run("issue", "comment", number, "-R", repo, "--body", text)
        if target.state == "closed" and issue.get("state") != "CLOSED":
            run("issue", "close", number, "-R", repo, "--reason", close_reason)
        existing = names(issue)
        result = ((existing - set(remove)) | set(add)) - STATUS_LABELS
        if label(target):
            result.add(label(target))
        if existing != result:
            run("api", "--method", "PUT", f"repos/{repo}/issues/{number}/labels", "--input", "-",
                input_text=json.dumps({"labels": sorted(result)}))
        if current.state == "closed" and target.state != "closed":
            run("issue", "reopen", number, "-R", repo)
        return True


def continuation(current):
    feedback = current.state == "proposal" or current.reason in {"proposal", "feedback"}
    return Status("queued", "feedback" if feedback else "")


def annotate(issue):
    phase = status(issue)
    expected_labels = {label(phase)} if label(phase) else set()
    marker = last_marker(issue)
    acceptance = phase.reason == "review" or "needs-review" in names(issue) or (
        phase.state == "closed" and marker is not None and marker.reason == "review")
    return {**issue, "workflow": {"state": phase.state, "reason": phase.reason},
            "workflow_acceptance": acceptance,
            "workflow_needs_reconcile": names(issue) & STATUS_LABELS != expected_labels}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", default=DEFAULT_REPO)
    parser.add_argument("--state-dir", type=Path, default=DEFAULT_STATE)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("annotate")
    edit = commands.add_parser("set")
    edit.add_argument("issue", type=int)
    edit.add_argument("state", choices=(*LABELS, "closed"))
    edit.add_argument("reason", nargs="?", default="")
    edit.add_argument("--expected")
    edit.add_argument("--comment")
    edit.add_argument("--close-reason", choices=("completed", "not planned"))
    edit.add_argument("--require-reply", action="store_true")
    commands.add_parser("reconcile").add_argument("issue", type=int)
    args = parser.parse_args()
    if args.command == "annotate":
        snapshot = json.load(sys.stdin)
        result = [annotate(issue) for issue in snapshot] if isinstance(snapshot, list) else annotate(snapshot)
        json.dump(result, sys.stdout, ensure_ascii=False)
        return
    try:
        if args.command == "reconcile":
            ok = transition(args.repo, args.issue, None, state_dir=args.state_dir, reconcile=True)
        else:
            expected = Status(*args.expected.split("/", 1)) if args.expected else None
            ok = transition(args.repo, args.issue, Status(args.state, args.reason), state_dir=args.state_dir,
                            expected=expected, body=args.comment, close_reason=args.close_reason,
                            require_reply=args.require_reply)
        if not ok:
            sys.exit(3)
    except subprocess.CalledProcessError as error:
        print(error.stderr or str(error), file=sys.stderr)
        sys.exit(1)
    except (OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(str(error), file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
