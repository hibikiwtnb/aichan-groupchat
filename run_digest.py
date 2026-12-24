"""Summarize the last readable state of a model run log.

A timed-out worker used to leave only one failure line, hiding how far it got
and what it had spent. This helper reads a run log from agy, claude or opencode
and prints at most three progress lines plus the token totals and log path, so
the next holder can see the last stage without opening the raw JSON. Unreadable
logs print nothing and exit non-zero, letting the caller keep its own message.
"""

import argparse
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import review_cost

MAX_LINES = 3
LINE_LIMIT = 100
TOTAL_LIMIT = 400
ELLIPSIS = "…"


def _load_events(path):
    events = []
    for line in Path(path).read_text(errors="replace").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except (ValueError, TypeError):
            continue
        if isinstance(event, dict):
            events.append(event)
    return events


def _text_lines(text):
    lines = []
    for raw in (text or "").splitlines():
        line = " ".join(raw.split())
        line = re.sub(r"[\s]*\[\][\s]*$", "", line)
        if line and line.strip("[](){}<>.,;:!?-…") != "":
            lines.append(line)
    return lines


def _agy_text(events):
    for event in reversed(events):
        inner = event.get("result") if event.get("event") == "result" else None
        if isinstance(inner, dict) and "conversation_id" in inner:
            response = inner.get("response")
            if isinstance(response, str) and response.strip():
                return response
    return None


def _claude_text(events):
    for event in reversed(events):
        if event.get("type") != "assistant":
            continue
        content = (event.get("message") or {}).get("content") or []
        texts = [part.get("text", "").strip() for part in content
                 if isinstance(part, dict) and part.get("type") == "text"]
        texts = [text for text in texts if text]
        if texts:
            return texts[-1]
    for event in reversed(events):
        if event.get("type") == "result" and "sessionID" not in event and "thread_id" not in event:
            result = event.get("result")
            if isinstance(result, str) and result.strip():
                return result
    return None


def _opencode_text(events):
    for event in reversed(events):
        part = event.get("part") or {}
        if event.get("type") == "text" and isinstance(part.get("text"), str) and part["text"].strip():
            return part["text"]
    # Issue runs keep only step_finish events; the last step still shows whether
    # the worker was calling tools when the timeout hit.
    steps = [event for event in events if event.get("type") == "step_finish"]
    if steps:
        reason = (steps[-1].get("part") or {}).get("reason")
        if reason == "tool-calls":
            return f"正在執行工具呼叫（已記錄 {len(steps)} 步）"
        if reason == "stop":
            return f"已完成最後回覆（已記錄 {len(steps)} 步）"
    return None


def _pi_text(events):
    for event in reversed(events):
        if event.get("type") != "message_end":
            continue
        msg = event.get("message") or {}
        if msg.get("role") != "assistant":
            continue
        texts = [part.get("text", "").strip() for part in (msg.get("content") or [])
                 if isinstance(part, dict) and part.get("type") == "text"]
        texts = [text for text in texts if text]
        if texts:
            return texts[-1]
    return None


def _exit_diagnostic(events):
    for event in reversed(events):
        if event.get("type") != "home_ops.exit_diagnostic":
            continue
        reason = str(event.get("reason") or "").strip()
        cli = str(event.get("cli") or "").strip()
        version = str(event.get("cli_version") or "").strip()
        meta = " ".join(part for part in (cli, version) if part)
        if reason and meta:
            return f"異常退出：{reason}（{meta}）"
        if reason:
            return f"異常退出：{reason}"
    return None


def status_text(events):
    """Return the newest readable agent text, or None for an unknown log."""
    text = None
    if any(isinstance(event.get("event"), str) for event in events):
        text = _agy_text(events)
    elif any(event.get("type") == "assistant" for event in events):
        text = _claude_text(events)
    elif any(event.get("type") == "message_end" for event in events):
        text = _pi_text(events)
    else:
        text = _opencode_text(events)
    return text or _exit_diagnostic(events)


def usage_totals(path):
    """Return (total_tokens, cache_read_tokens) from the log, or None."""
    try:
        parsed = review_cost.parse_run(Path(path))
    except OSError:
        return None
    if not parsed or not parsed.get("has_usage") or parsed.get("cli") == "unknown":
        return None
    keys = ("input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens", "thinking_tokens")
    total = sum(int(parsed.get(key, 0) or 0) for key in keys)
    if total <= 0:
        return None
    return total, int(parsed.get("cache_read_tokens", 0) or 0)


def _clip(line, limit):
    return line if len(line) <= limit else line[:limit - 1] + ELLIPSIS


def _tail(usage, path):
    parts = []
    if usage:
        total, cache = usage
        text = f"用量：{total // 1000:,}K" if total >= 1000 else f"用量：{total} Token"
        if cache >= 1000:
            text += f"（快取讀取 {cache // 1000:,}K）"
        parts.append(text)
    parts.append(f"日誌：{path}")
    return "；".join(parts)


def compose(lines, usage, path):
    """Build the plain-text digest, dropping the oldest lines to stay in budget."""
    tail = _tail(usage, path)
    picked = [_clip(line, LINE_LIMIT) for line in lines[-MAX_LINES:]]
    while picked:
        message = f"最後狀態：{' / '.join(picked)}；{tail}"
        if len(message) <= TOTAL_LIMIT:
            return message
        picked.pop(0)
    if usage and len(tail) <= TOTAL_LIMIT:
        return tail
    return None


def digest(path):
    """Return the digest for one run log, or None when nothing is readable."""
    events = _load_events(path)
    if not events:
        return None
    lines = _text_lines(status_text(events))
    usage = usage_totals(path)
    if not lines and usage is None:
        return None
    return compose(lines, usage, path)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("log", type=Path, help="run log written by heartbeat.sh")
    args = parser.parse_args()
    message = digest(args.log)
    if not message:
        return 1
    print(message)
    return 0


if __name__ == "__main__":
    sys.exit(main())
