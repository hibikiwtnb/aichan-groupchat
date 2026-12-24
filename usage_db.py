#!/usr/bin/env python3
"""SQLite ledger for model executions and native subscription quota observations."""
import argparse
from datetime import datetime
import json
from pathlib import Path
import re
import sqlite3
import time
import uuid
from zoneinfo import ZoneInfo

from agent_routes import ROUTE_ALIASES, canonical_route

DEFAULT_STATE = Path.home() / ".local/state/aichan-groupchat"
SCHEMA = """
CREATE TABLE IF NOT EXISTS executions (
 id INTEGER PRIMARY KEY, log_path TEXT NOT NULL UNIQUE,
 issue_number INTEGER, issue_numbers TEXT NOT NULL DEFAULT '[]',
 agent TEXT, cli TEXT, model TEXT, requested_model TEXT, kind TEXT, project TEXT,
 started_at REAL NOT NULL, ended_at REAL, exit_code INTEGER,
 result TEXT NOT NULL, result_source TEXT NOT NULL,
 input_tokens INTEGER, output_tokens INTEGER, cache_read_tokens INTEGER,
 cache_write_tokens INTEGER, thinking_tokens INTEGER,
 reported_cost_usd REAL, converted_cost_usd REAL, cost_basis TEXT,
 before_at REAL, after_at REAL, log_mtime_ns INTEGER, estimated_input_tokens INTEGER, budget_json TEXT
);
CREATE INDEX IF NOT EXISTS executions_period ON executions(started_at);
CREATE INDEX IF NOT EXISTS executions_issue ON executions(issue_number);
CREATE TABLE IF NOT EXISTS quota_observations (
 id INTEGER PRIMARY KEY, agent TEXT NOT NULL, model TEXT, observed_at REAL NOT NULL,
 window_name TEXT NOT NULL, window_kind TEXT NOT NULL,
 remaining_percent REAL NOT NULL, resets_at REAL,
 UNIQUE(agent, observed_at, window_name)
);
CREATE TABLE IF NOT EXISTS quota_cache (
 agent TEXT PRIMARY KEY, entry TEXT NOT NULL, checked_at REAL, updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS issue_attempts (
 issue_number INTEGER PRIMARY KEY, count INTEGER NOT NULL DEFAULT 0,
 failed_at INTEGER NOT NULL DEFAULT 0, gap INTEGER, updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS issue_progress (
 issue_number INTEGER PRIMARY KEY, rounds INTEGER NOT NULL DEFAULT 0,
 no_progress INTEGER NOT NULL DEFAULT 0, baseline TEXT NOT NULL DEFAULT '{}',
 used_commits TEXT NOT NULL DEFAULT '[]', files TEXT NOT NULL DEFAULT '{}',
 updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS issue_selections (
 issue_number INTEGER PRIMARY KEY, agent TEXT NOT NULL DEFAULT '',
 reason TEXT NOT NULL DEFAULT '', selected_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS issue_owners (
 issue_number INTEGER PRIMARY KEY, agent TEXT NOT NULL DEFAULT '',
 cli TEXT NOT NULL DEFAULT '', model TEXT NOT NULL DEFAULT '',
 updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS issue_projects (
 issue_number INTEGER PRIMARY KEY, project TEXT NOT NULL DEFAULT '',
 updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS quota_period ON quota_observations(agent, observed_at);
CREATE VIEW IF NOT EXISTS execution_quota AS
 SELECT e.id AS execution_id, e.issue_number, e.model, b.window_name, b.window_kind,
        b.remaining_percent AS before_percent, a.remaining_percent AS after_percent,
        b.resets_at AS before_reset, a.resets_at AS after_reset,
        CASE WHEN a.model = b.model AND a.observed_at >= b.observed_at
             AND abs(a.resets_at-b.resets_at) < 60
             AND a.remaining_percent <= b.remaining_percent
             THEN b.remaining_percent-a.remaining_percent END AS consumed_pp,
        CASE WHEN a.id IS NULL THEN 'missing_after'
             WHEN a.model != b.model THEN 'model_changed'
             WHEN a.resets_at IS NULL OR b.resets_at IS NULL THEN 'unknown_cycle'
             WHEN abs(a.resets_at-b.resets_at) >= 60 THEN 'cycle_changed'
             WHEN a.remaining_percent > b.remaining_percent THEN 'replenished'
             ELSE 'account_delta' END AS measurement
 FROM executions e JOIN quota_observations b ON b.agent=e.agent AND b.observed_at=e.before_at
 LEFT JOIN quota_observations a ON a.agent=e.agent AND a.observed_at=e.after_at
                                  AND a.window_name=b.window_name;
"""


def connect(state):
    state.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(state / "usage.sqlite3", timeout=15)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript(SCHEMA)
    columns = {r[1] for r in db.execute("PRAGMA table_info(executions)")}
    for name, kind in (("estimated_input_tokens", "INTEGER"), ("budget_json", "TEXT")):
        if name not in columns:
            db.execute(f"ALTER TABLE executions ADD COLUMN {name} {kind}")
    if db.execute("PRAGMA user_version").fetchone()[0] < 1:
        with db:
            db.execute("BEGIN IMMEDIATE")
            for old, new in ROUTE_ALIASES.items():
                db.execute("UPDATE executions SET agent = ? WHERE agent = ?", (new, old))
                db.execute("UPDATE OR IGNORE quota_observations SET agent = ? WHERE agent = ?", (new, old))
            db.execute("PRAGMA user_version = 1")
    return db


def stamp(value):
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except (ValueError, AttributeError):
        return None


def window_kind(agent, name):
    if "weekly" in name or name.startswith("seven_day") or (agent == "codex" and name == "secondary"):
        return "weekly"
    if name in ("five_hour", "primary", "rolling") or "5h" in name:
        return "five_hour"
    return "monthly" if "monthly" in name else "other"


def record_quota(state, agent, entry):
    agent = canonical_route(agent)
    if entry.get("status") not in ("ready", "exhausted") or agent in ("qwen", "local") or entry.get("local"):
        return
    with connect(state) as db:
        db.executemany("""INSERT OR IGNORE INTO quota_observations
            (agent,model,observed_at,window_name,window_kind,remaining_percent,resets_at)
            VALUES (?,?,?,?,?,?,?)""", [(agent, entry.get("model"), entry["checked_at"], w["name"],
                window_kind(agent, w["name"]), w["remaining_percent"], stamp(w.get("resets_at")))
                for w in entry.get("windows", [])])




def quota_cache(state):
    with connect(state) as db:
        rows = db.execute("SELECT agent, entry FROM quota_cache").fetchall()
    result = {}
    for row in rows:
        try:
            result[row["agent"]] = json.loads(row["entry"])
        except ValueError:
            continue
    return result


def save_quota_cache(state, cache):
    now = time.time()
    rows = []
    for agent, entry in cache.items():
        checked_at = entry.get("checked_at") if isinstance(entry, dict) else None
        rows.append((agent, json.dumps(entry), checked_at, now))
    with connect(state) as db:
        db.execute("DELETE FROM quota_cache")
        db.executemany("INSERT INTO quota_cache (agent, entry, checked_at, updated_at) VALUES (?,?,?,?)", rows)


def get_attempt(state, number):
    with connect(state) as db:
        row = db.execute("SELECT count, failed_at, gap FROM issue_attempts WHERE issue_number=?",
                         (int(number),)).fetchone()
    return (row["count"], row["failed_at"], row["gap"]) if row else (0, 0, None)


def save_attempt(state, number, count, failed_at, gap=None):
    with connect(state) as db:
        db.execute("""INSERT INTO issue_attempts (issue_number, count, failed_at, gap, updated_at)
            VALUES (?,?,?,?,?) ON CONFLICT(issue_number) DO UPDATE SET
            count=excluded.count, failed_at=excluded.failed_at, gap=excluded.gap, updated_at=excluded.updated_at""",
                   (int(number), int(count), int(failed_at), None if gap is None else int(gap), time.time()))


def clear_attempt(state, number):
    with connect(state) as db:
        db.execute("DELETE FROM issue_attempts WHERE issue_number=?", (int(number),))


def load_progress(state, number):
    with connect(state) as db:
        row = db.execute("""SELECT rounds, no_progress, baseline, used_commits, files
            FROM issue_progress WHERE issue_number=?""", (int(number),)).fetchone()
    if not row:
        return {}
    try:
        return {"rounds": row["rounds"], "no_progress": row["no_progress"],
                "baseline": json.loads(row["baseline"]), "used_commits": json.loads(row["used_commits"]),
                "files": json.loads(row["files"])}
    except ValueError:
        return {}


def save_progress(state, number, data):
    with connect(state) as db:
        db.execute("""INSERT INTO issue_progress
            (issue_number, rounds, no_progress, baseline, used_commits, files, updated_at)
            VALUES (?,?,?,?,?,?,?) ON CONFLICT(issue_number) DO UPDATE SET
            rounds=excluded.rounds, no_progress=excluded.no_progress, baseline=excluded.baseline,
            used_commits=excluded.used_commits, files=excluded.files, updated_at=excluded.updated_at""",
                   (int(number), int(data.get("rounds", 0)), int(data.get("no_progress", 0)),
                    json.dumps(data.get("baseline", {})), json.dumps(data.get("used_commits", [])),
                    json.dumps(data.get("files", {})), time.time()))


def clear_progress(state, number):
    with connect(state) as db:
        db.execute("DELETE FROM issue_progress WHERE issue_number=?", (int(number),))


def get_selection(state, number):
    with connect(state) as db:
        row = db.execute("SELECT agent, reason, selected_at FROM issue_selections WHERE issue_number=?",
                         (int(number),)).fetchone()
    return dict(row) if row else {}


def save_selection(state, number, agent, reason, selected_at=None):
    with connect(state) as db:
        db.execute("""INSERT INTO issue_selections (issue_number, agent, reason, selected_at)
            VALUES (?,?,?,?) ON CONFLICT(issue_number) DO UPDATE SET
            agent=excluded.agent, reason=excluded.reason, selected_at=excluded.selected_at""",
                   (int(number), agent or "", reason or "", time.time() if selected_at is None else selected_at))


def get_owner(state, number):
    with connect(state) as db:
        row = db.execute("SELECT agent, cli, model FROM issue_owners WHERE issue_number=?",
                         (int(number),)).fetchone()
    return dict(row) if row else {}


def get_owner_updated(state, number):
    with connect(state) as db:
        row = db.execute("SELECT updated_at FROM issue_owners WHERE issue_number=?",
                         (int(number),)).fetchone()
    return row["updated_at"] if row else 0


def save_owner(state, number, data):
    data = data if isinstance(data, dict) else {}
    with connect(state) as db:
        db.execute("""INSERT INTO issue_owners (issue_number, agent, cli, model, updated_at)
            VALUES (?,?,?,?,?) ON CONFLICT(issue_number) DO UPDATE SET
            agent=excluded.agent, cli=excluded.cli, model=excluded.model, updated_at=excluded.updated_at""",
                   (int(number), data.get("agent") or "", data.get("cli") or "",
                    data.get("model") or "", time.time()))


def latest_owner_model(state, agent):
    with connect(state) as db:
        row = db.execute("""SELECT model FROM issue_owners WHERE agent=? AND model NOT IN ('', 'CLI default')
            ORDER BY updated_at DESC LIMIT 1""", (agent,)).fetchone()
    return row["model"] if row else None


def get_issue_project(state, number):
    with connect(state) as db:
        row = db.execute("SELECT project FROM issue_projects WHERE issue_number=?",
                         (int(number),)).fetchone()
    return row["project"] if row else ""


def save_issue_project(state, number, project):
    with connect(state) as db:
        db.execute("""INSERT INTO issue_projects (issue_number, project, updated_at)
            VALUES (?,?,?) ON CONFLICT(issue_number) DO UPDATE SET
            project=excluded.project, updated_at=excluded.updated_at""",
                   (int(number), project or "", time.time()))


def import_state_files(state):
    """Move legacy per-issue scheduler JSON/text files into usage.sqlite3."""
    state = Path(state)
    moved = 0
    with connect(state) as db:
        attempts = state / "attempts"
        for path in sorted(attempts.iterdir()) if attempts.is_dir() else []:
            if not path.name.isdigit():
                continue
            parts = path.read_text().split()
            if not parts:
                continue
            try:
                count, failed_at = int(parts[0]), int(parts[1])
                gap = int(parts[2]) if len(parts) > 2 else None
            except ValueError:
                continue
            db.execute("""INSERT INTO issue_attempts (issue_number, count, failed_at, gap, updated_at)
                VALUES (?,?,?,?,?) ON CONFLICT(issue_number) DO NOTHING""",
                       (int(path.name), count, failed_at, gap, path.stat().st_mtime))
            path.unlink()
            moved += 1
        progress = state / "progress"
        for path in sorted(progress.glob("*.json")) if progress.is_dir() else []:
            if not path.stem.isdigit():
                continue
            try:
                data = json.loads(path.read_text())
            except (OSError, ValueError):
                continue
            db.execute("""INSERT INTO issue_progress
                (issue_number, rounds, no_progress, baseline, used_commits, files, updated_at)
                VALUES (?,?,?,?,?,?,?) ON CONFLICT(issue_number) DO NOTHING""",
                       (int(path.stem), int(data.get("rounds", 0)), int(data.get("no_progress", 0)),
                        json.dumps(data.get("baseline", {})), json.dumps(data.get("used_commits", [])),
                        json.dumps(data.get("files", {})), path.stat().st_mtime))
            path.unlink()
            moved += 1
        cache_path = state / "quota.json"
        if cache_path.exists():
            db_max = db.execute("SELECT MAX(updated_at) FROM quota_cache").fetchone()[0]
            if db_max is None or cache_path.stat().st_mtime > db_max:
                try:
                    cache = json.loads(cache_path.read_text())
                except (OSError, ValueError):
                    cache = None
                if isinstance(cache, dict):
                    db.execute("DELETE FROM quota_cache")
                    db.executemany("INSERT INTO quota_cache (agent, entry, checked_at, updated_at) VALUES (?,?,?,?)",
                                   [(agent, json.dumps(entry), entry.get("checked_at") if isinstance(entry, dict) else None,
                                     cache_path.stat().st_mtime) for agent, entry in cache.items()])
            cache_path.unlink()
            moved += 1
        for path in sorted(state.glob("selection-*.json")):
            number = path.stem.split("-", 1)[1]
            if not number.isdigit():
                continue
            try:
                data = json.loads(path.read_text())
            except (OSError, ValueError):
                continue
            agent = data.get("agent") or data.get("selected") or ""
            reason = data.get("reason") or ""
            db.execute("""INSERT INTO issue_selections (issue_number, agent, reason, selected_at)
                VALUES (?,?,?,?) ON CONFLICT(issue_number) DO UPDATE SET
                agent=excluded.agent, reason=excluded.reason, selected_at=excluded.selected_at
                WHERE excluded.selected_at > issue_selections.selected_at""",
                       (int(number), agent, reason, path.stat().st_mtime))
            path.unlink()
            moved += 1
        owners = state / "owners"
        for path in sorted(owners.glob("*.json")) if owners.is_dir() else []:
            if not path.stem.isdigit():
                continue
            try:
                data = json.loads(path.read_text())
            except (OSError, ValueError):
                continue
            db.execute("""INSERT INTO issue_owners (issue_number, agent, cli, model, updated_at)
                VALUES (?,?,?,?,?) ON CONFLICT(issue_number) DO UPDATE SET
                agent=excluded.agent, cli=excluded.cli, model=excluded.model, updated_at=excluded.updated_at
                WHERE excluded.updated_at > issue_owners.updated_at""",
                       (int(path.stem), data.get("agent") or "", data.get("cli") or "",
                        data.get("model") or "", path.stat().st_mtime))
            path.unlink()
            moved += 1
        projects = state / "issue-project"
        for path in sorted(projects.iterdir()) if projects.is_dir() else []:
            if not path.name.isdigit():
                continue
            db.execute("""INSERT INTO issue_projects (issue_number, project, updated_at)
                VALUES (?,?,?) ON CONFLICT(issue_number) DO UPDATE SET
                project=excluded.project, updated_at=excluded.updated_at
                WHERE excluded.updated_at > issue_projects.updated_at""",
                       (int(path.name), path.read_text().strip(), path.stat().st_mtime))
            path.unlink()
            moved += 1
    return moved


OUTPUT_PERCENTAGES = {
    "deepseek-v4.1-flash": 43,
    "claude-opus-5-5": 36,
    "claude-sonnet-5-5": 22,
    "gemini-4-hydrogen": 21,
    "gpt-6.1-sol": 15,
    "gemini-4-argon": 11,
}
DEFAULT_OUTPUT_PERCENTAGE = 35


def input_estimate(text):
    """Approximate only the supplied prompt using its UTF-8 byte length."""
    return max(1, (len(text.encode("utf-8")) + 2) // 3)


def budget(entry, inputs=None, model=None):
    """Keep the starting prompt estimate independent of provider quota eligibility."""
    status = entry.get("status", "unknown")
    windows = [
        {"name": window["name"], "remaining_percent": window["remaining_percent"],
         "resets_at": stamp(window.get("resets_at")), "fits": window["remaining_percent"] > 0}
        for window in entry.get("windows", [])
    ]
    allowed = (status == "ready" and entry.get("remaining_percent", 0) > 0
               and bool(windows) and all(window["fits"] for window in windows))
    resolved = model if model and model != "CLI default" else entry.get("model", "CLI default")
    decision = {
        "allowed": allowed, "model": resolved, "quota_status": status, "windows": windows,
        "reason": ("provider quota available" if allowed else
                   "provider quota exhausted or restricted" if status in ("ready", "exhausted")
                   else "qwen provider unreachable" if entry.get("unreachable")
                   else "provider quota unavailable"),
    }
    if not allowed and entry.get("reason"):
        decision["provider_reason"] = entry["reason"]
    if inputs is not None:
        name = resolved.lower().rsplit("/", 1)[-1]
        name = re.sub(r"^(gemini-4-(?:hydrogen|neon|carbon|argon))-(?:low|medium|high)$", r"\1", name)
        percentage = OUTPUT_PERCENTAGES.get(name, DEFAULT_OUTPUT_PERCENTAGE)
        output = (inputs * percentage + 99) // 100
        decision.update(estimate_scope="initial_input_only", input_k=inputs / 1000,
                        output_ratio=percentage / 100, output_k=output / 1000)
    return decision


def start(state, log, agent, model, issues=(), project=None, inputs=None):
    agent = canonical_route(agent)
    import quota
    current = quota.get(agent, state)
    decision = budget(current, inputs, model)
    if not decision["allowed"]:
        return decision
    issues = sorted(set(int(n) for n in issues))
    kind = ("review" if log.name.startswith("proposal-review-") else "approval" if log.name.startswith("approval-")
            else "feedback" if log.name.startswith("feedback-") else "execution")
    with connect(state) as db:
        db.execute("""INSERT INTO executions (log_path,issue_number,issue_numbers,agent,cli,model,
            requested_model,kind,project,started_at,result,result_source,before_at,estimated_input_tokens,budget_json)
            VALUES (?,?,?,?,?,?,?,?,?,?,'running','controller',?,?,?)
            ON CONFLICT(log_path) DO NOTHING""", (str(log.resolve()), issues[0] if len(issues)==1 else None,
                json.dumps(issues), agent, quota.cli_for(agent), model, model, kind, project, time.time(), current["checked_at"],
                inputs, json.dumps(decision)))
    return decision


def money(state, model, usage):
    """Keep native cost reports separate from optional API-price equivalents."""
    pricing = state / "usage-prices.json"
    rates = json.loads(pricing.read_text()).get(model) if pricing.exists() else None
    if rates:
        fields = {"input_tokens":"input", "output_tokens":"output", "cache_read_tokens":"cache_read",
                  "cache_write_tokens":"cache_write"}
        if all(not usage[k] or rates.get(rate) is not None for k, rate in fields.items()):
            cost = sum(usage[k] * float(rates.get(rate, 0)) for k, rate in fields.items()) / 1_000_000
            return cost, "configured_api_rates:" + rates.get("source", "unspecified")
    if usage.get("cost_usd") is not None:
        return usage["cost_usd"], "cli_reported_estimate"
    return None, "unavailable"


def ingest(state, log, rc=None, after=None, interrupted=False):
    import review_cost
    match = review_cost.RUN_NAME_RE.match(log.name) or review_cost.TASK_NAME_RE.match(log.name)
    if not match:
        return False
    parsed = review_cost.parse_run(log)
    if parsed is None:
        return False
    events = review_cost._load_events(log)
    identity = next((e for e in reversed(events) if e.get("type") == "home_ops.identity"), {})
    # Native init events retain the actual model even before the controller's identity line.
    native_model = next((e.get("model") for e in reversed(events) if e.get("type") in ("system", "turn.completed") and e.get("model")), None)
    path = str(log.resolve())
    with connect(state) as db:
        old = db.execute("SELECT * FROM executions WHERE log_path=?", (path,)).fetchone()
        route = re.search(r"^(?:issue|feedback)-\d+-([^-]+)-|^approval-([^-]+)-", log.name)
        agent = identity.get("agent") or (old["agent"] if old else None) or (next((x for x in route.groups() if x), None) if route else None)
        agent = canonical_route(agent or ("gemini" if parsed["cli"] == "agy" else parsed["cli"]))
        fallback = old["requested_model"] if old else None
        model = identity.get("model") or native_model or parsed["model"]
        if model in ("claude", "codex", "opencode", "agy", "pi", "unknown"):
            model = fallback or model
        numbers = json.loads(old["issue_numbers"]) if old else []
        issue = re.match(r"^(?:issue|feedback)-(\d+)-", log.name)
        if issue and not numbers:
            numbers = [int(issue[1])]
        kind = ("review" if log.name.startswith("proposal-review-") else "approval" if log.name.startswith("approval-")
                else "feedback" if log.name.startswith("feedback-") else "execution")
        if kind == "approval" and not numbers:
            numbers = sorted({d["number"] for e in events for d in (e.get("structured_output") or {}).get("decisions", [])
                              if isinstance(d.get("number"), int)})
        start_at = (old["started_at"] if old else datetime.strptime(match['date']+match['time'], "%Y%m%d%H%M%S")
                    .replace(tzinfo=ZoneInfo("Asia/Tokyo")).timestamp())
        result = ("interrupted" if interrupted else "timed_out" if rc == 124 else "failed" if rc not in (None, 0)
                  else "ok" if parsed["success"] else "failed" if parsed["has_usage"] else "unknown")
        if old and rc is None:
            result = old["result"]
        if parsed["cli"] == "opencode":
            parsed["output_tokens"] += parsed["thinking_tokens"]
        converted, basis = money(state, model, parsed)
        values = {"log_path":path, "issue_number":numbers[0] if len(numbers)==1 else None, "issue_numbers":json.dumps(numbers),
                  "agent":agent, "cli":identity.get("cli") or parsed["cli"], "model":model,
                  "requested_model":fallback, "kind":kind, "project":old["project"] if old else parsed["project"],
                  "started_at":start_at, "ended_at":time.time() if rc is not None else (old["ended_at"] if old else log.stat().st_mtime),
                  "exit_code":rc if rc is not None else (old["exit_code"] if old else None), "result":result,
                  "result_source":"cli_exit" if rc is not None else (old["result_source"] if old else "legacy_log"),
                  "reported_cost_usd":parsed["cost_usd"], "converted_cost_usd":converted, "cost_basis":basis,
                  "before_at":old["before_at"] if old else None,
                  "after_at":after["checked_at"] if after else (old["after_at"] if old else None),
                  "log_mtime_ns":log.stat().st_mtime_ns}
        values.update({k:parsed[k] if parsed["has_usage"] else None for k in
                       ("input_tokens","output_tokens","cache_read_tokens","cache_write_tokens","thinking_tokens")})
        columns = list(values)
        db.execute(f"INSERT INTO executions ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)}) "
                   "ON CONFLICT(log_path) DO UPDATE SET " + ','.join(f'{c}=excluded.{c}' for c in columns if c!='log_path'),
                   tuple(values.values()))
    return True


def finish(state, log, agent, rc, interrupted=False):
    import quota
    after = quota.get(agent, state)
    return ingest(state, log, rc, after, interrupted)


def set_result(state, log, result, rc):
    with connect(state) as db:
        db.execute("UPDATE executions SET result=?,exit_code=?,result_source='dispatch' WHERE log_path=?",
                   (result, rc, str(log.resolve())))


def abandon(state, log, rc):
    """Settle a ledger row the exited shell never finished; idempotent on terminal rows."""
    result = "timed_out" if rc == 124 else "failed"
    with connect(state) as db:
        return db.execute("UPDATE executions SET result=?,result_source='controller-exit',ended_at=COALESCE(ended_at,?) "
                          "WHERE log_path=? AND result='running'",
                          (result, time.time(), str(log.resolve()))).rowcount


def update_identity(state, log, source):
    with connect(state) as db:
        old = db.execute("SELECT * FROM executions WHERE log_path=?", (str(log.resolve()),)).fetchone()
        if not old:
            # A worker launched before the SQLite upgrade has no start row.
            # Import its finished log, leaving unknown historical quota pairs empty.
            if ingest(state, log):
                return update_identity(state, log, source)
            return
        usage = dict(old)
        usage["cost_usd"] = old["reported_cost_usd"]
        cost, basis = money(state, source["model"], usage) if old["input_tokens"] is not None else (None, "unavailable")
        db.execute("UPDATE executions SET model=?,cli=?,converted_cost_usd=?,cost_basis=? WHERE id=?",
                   (source["model"],source["cli"],cost,basis,old["id"]))


def quota_history(state):
    with connect(state) as db:
        rows = db.execute("SELECT * FROM quota_observations ORDER BY observed_at,id").fetchall()
    snapshots = {}
    for row in rows:
        key = (row["agent"],row["observed_at"])
        snap = snapshots.setdefault(key, {"agent":row["agent"], "model":row["model"], "at":row["observed_at"], "windows":[]})
        snap["windows"].append({"name":row["window_name"], "used_percent":100-row["remaining_percent"], "resets_at":row["resets_at"]})
    return list(snapshots.values())


def import_legacy(state):
    path = state / "quota-history.jsonl"
    if path.exists():
        for line in path.read_text().splitlines():
            try:
                snap = json.loads(line)
                record_quota(state, snap["agent"], {"status":"ready", "model":snap.get("model"), "checked_at":snap["at"],
                    "windows":[{"name":w["name"], "remaining_percent":100-w["used_percent"], "resets_at":w.get("resets_at")} for w in snap["windows"]]})
            except (ValueError, KeyError):
                continue
    for agent, entry in quota_cache(state).items():
        if not agent.startswith("_") and isinstance(entry, dict) and entry.get("checked_at"):
            record_quota(state, agent, entry)
    count = 0
    with connect(state) as db:
        imported = {r["log_path"]:r["log_mtime_ns"] for r in db.execute("SELECT log_path,log_mtime_ns FROM executions")}
        # Rows imported before a parser fix keep NULL tokens; re-read those logs
        # so the backfill repairs them instead of trusting the old mtime.
        stale = {r["log_path"] for r in db.execute("SELECT log_path FROM executions WHERE input_tokens IS NULL")}
    for log in sorted((state/"runs").glob("*.json")):
        path = str(log.resolve())
        if imported.get(path) == log.stat().st_mtime_ns and path not in stale:
            continue
        # The controller appends identity after a run exits. Recent logs without
        # that final marker may still be streaming; leave them to the live hook.
        if time.time()-log.stat().st_mtime < 3600:
            with log.open("rb") as f:
                f.seek(max(0, log.stat().st_size-8192))
                if b'"home_ops.identity"' not in f.read():
                    continue
        count += bool(ingest(state, log))
    return count


TOKEN_FIELDS = ("input_tokens", "cache_read_tokens", "cache_write_tokens", "output_tokens")


def chat_usage_since(state, agent, since):
    """Return recent measured chat usage, excluding other activity on the same route."""
    agent = canonical_route(agent)
    with connect(state) as db:
        row = db.execute("""
            SELECT sum(input_tokens), sum(cache_read_tokens), sum(cache_write_tokens), sum(output_tokens)
            FROM executions WHERE started_at >= ? AND agent = ? AND result_source = 'chatroom'
            """, (since, agent)).fetchone()
    return dict(zip(TOKEN_FIELDS, (value or 0 for value in row)))


def record_chat_round(state, agent, cli, kind, started, result, attempts, before_at=None, after_at=None):
    """Record one chat round (reply or patrol), including retries, without chat content."""
    agent = canonical_route(agent)
    model = next((attempt["model"] for attempt in reversed(attempts) if attempt["model"]), None)
    counts = [
        sum(attempt[key] for attempt in attempts)
        if attempts and all(attempt.get(key) is not None for attempt in attempts) else None
        for key in TOKEN_FIELDS
    ]
    with connect(state) as db:
        db.execute("""INSERT INTO executions (log_path,agent,cli,model,kind,started_at,ended_at,
                   result,result_source,input_tokens,cache_read_tokens,cache_write_tokens,output_tokens,
                   before_at,after_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                   (f"chat-{kind}:{uuid.uuid4()}", agent, cli, model, kind, started, time.time(),
                    "ok" if result in ("skip", "send") else result, "chatroom", *counts,
                    before_at, after_at))


def print_rounds(state, agent, period_start, period_end):
    from review_cost import JST, weekly_pace

    agent = canonical_route(agent)

    labels = {"patrol": "巡群", "dm_patrol": "私聊巡查", "reply": "群聊／私聊回覆",
              "rule": "訊息回覆", "speak": "主動發話", "web": "網頁",
              "deferred_retry": "延後重試", "memory": "記憶整理", "compact": "會話壓縮",
              "execution": "工單", "feedback": "工單跟進"}
    print(f"{agent} | {period_start.isoformat()} 至 {period_end.isoformat()} | K＝1,000 tokens")
    print("開始時間（JST） | 類型 | 工單 | 模型 | 輸入 | 快取讀取 | 快取寫入 | 輸出 | 結果")
    found = False
    for row in records(state, period_start.timestamp(), period_end.timestamp(), agent=agent):
        found = True
        counts = ["未記錄" if row[key] is None else f"{row[key] / 1000:.3f}" for key in TOKEN_FIELDS]
        issues = ", ".join(f"#{n}" for n in json.loads(row["issue_numbers"])) or "—"
        started = datetime.fromtimestamp(row["started_at"], JST).isoformat(timespec="seconds")
        print(" | ".join([started, labels.get(row["kind"], row["kind"]), issues, row["model"] or "未記錄",
                          *counts, row["result"]]))
    if not found:
        print("此時段沒有巡查或工單紀錄。")
    weekly = [row for row in weekly_pace(state, period_start, period_end) if row["agent"] == agent]
    if not weekly:
        print("週額度未記錄。")
    for row in weekly:
        observed = datetime.fromtimestamp(row["observed_until"], JST).isoformat(timespec="minutes")
        print(f"{row['model']} / {row['window']} | 已用 {row['used_percent']:.2f}%"
              f" | 剩餘 {row['remaining_percent']:.2f}% | 觀測 {observed}")


def records(state, start, end, issue=None, *, agent=None):
    with connect(state) as db:
        query = "SELECT * FROM executions WHERE started_at>=? AND started_at<=?"
        args = [start, end]
        if agent is not None:
            query += " AND agent=?"
            args.append(canonical_route(agent))
        if issue is not None:
            query += " AND EXISTS(SELECT 1 FROM json_each(issue_numbers) WHERE value=?)"
            args.append(issue)
        return [dict(r) for r in db.execute(query+" ORDER BY started_at,id",args)]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=("import","start","finish","abandon","list","budget","rounds"))
    p.add_argument("--state",type=Path,default=DEFAULT_STATE)
    p.add_argument("--log",type=Path)
    p.add_argument("--agent")
    p.add_argument("--model",default="CLI default")
    p.add_argument("--issues",default="")
    p.add_argument("--project")
    p.add_argument("--rc",type=int,default=0)
    p.add_argument("--interrupted",action="store_true")
    p.add_argument("--issue",type=int)
    p.add_argument("--input",type=Path)
    p.add_argument("--from", dest="period_start", metavar="ISO_DATETIME")
    p.add_argument("--to", dest="period_end", metavar="ISO_DATETIME")
    args=p.parse_args()
    if args.action == "rounds":
        from review_cost import JST
        if not (args.agent and args.period_start and args.period_end):
            p.error("rounds requires --agent, --from and --to")
        try:
            period_start, period_end = [datetime.fromisoformat(value) for value in (args.period_start, args.period_end)]
            period_start, period_end = [value.astimezone(JST) if value.tzinfo else value.replace(tzinfo=JST)
                                        for value in (period_start, period_end)]
            if period_start > period_end:
                raise ValueError("--to precedes --from")
        except ValueError as error:
            p.error(str(error))
        print_rounds(args.state, args.agent, period_start, period_end)
        return
    if args.action=="import":
        print(json.dumps({"imported":import_legacy(args.state)}))
    elif args.action=="start":
        decision = start(args.state,args.log,args.agent,args.model,[int(n) for n in args.issues.split(',') if n],args.project,
                         input_estimate(args.input.read_text()) if args.input else None)
        if decision:
            print(json.dumps(decision,ensure_ascii=False))
            if not decision['allowed']:
                raise SystemExit(75)
    elif args.action=="budget":
        import quota
        print(json.dumps(budget(quota.get(args.agent,args.state),
                                input_estimate(args.input.read_text()),args.model),ensure_ascii=False))
    elif args.action=="finish":
        finish(args.state,args.log,args.agent,args.rc,args.interrupted)
    elif args.action=="abandon":
        print(json.dumps({"settled":abandon(args.state,args.log,args.rc)}))
    else:
        for row in records(args.state,0,time.time(),args.issue):
            for k in ("input_tokens","output_tokens","cache_read_tokens","cache_write_tokens","thinking_tokens"):
                value = row.pop(k)
                row[k.removesuffix('_tokens')+"_k"] = value/1000 if value is not None else None
            with connect(args.state) as db:
                row["quota"] = [dict(x) for x in db.execute("SELECT * FROM execution_quota WHERE execution_id=?",(row["id"],))]
            print(json.dumps(row,ensure_ascii=False))


if __name__=="__main__":
    main()
