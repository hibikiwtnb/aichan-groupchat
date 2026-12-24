#!/usr/bin/env python3
"""Report token usage in K and observed weekly quota consumption."""
import argparse
from collections import defaultdict
from datetime import datetime, timedelta
import json
from pathlib import Path
import re
import sys
import time
from zoneinfo import ZoneInfo

RUN_NAME_RE = re.compile(
    r"^proposal-review-(?:(?P<project>.+)-)?(?P<date>\d{8})-(?P<time>\d{6})\.json$"
)
DEFAULT_RUNS_DIR = Path.home() / ".local" / "state" / "aichan-groupchat" / "runs"
IN_PROGRESS_MAX_AGE_SECONDS = 15 * 60
JST = ZoneInfo("Asia/Tokyo")
TASK_NAME_RE = re.compile(
    r"^(?P<project>(?:issue|feedback)-\d+-[^-]+|approval-[^-]+)-"
    r"(?P<date>\d{8})-(?P<time>\d{6})\.json$")


def _load_events(path):
    return decode_events(path.read_text(errors="replace"))


def decode_events(output):
    events = []
    for line in output.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except (ValueError, TypeError):
            continue
        if isinstance(obj, dict):
            events.append(obj)
    return events


def _claude_model(event):
    model_usage = event.get("modelUsage") or {}
    if isinstance(model_usage, dict) and model_usage:
        return max(
            model_usage,
            key=lambda name: (
                (model_usage[name] or {}).get("inputTokens", 0)
                + (model_usage[name] or {}).get("outputTokens", 0)
            ),
        )
    return event.get("model") or "claude"


def _agy_result(event):
    """Return the usage-bearing agy payload, plain or wrapped in stream-json."""
    inner = event.get("result") if event.get("event") == "result" else None
    if isinstance(inner, dict) and "conversation_id" in inner and "usage" in inner:
        return inner
    if "conversation_id" in event and "usage" in event:
        return event
    return None


def parse_run(path):
    """Parse one proposal-review-*.json file into a normalized usage record."""
    match = RUN_NAME_RE.match(path.name) or TASK_NAME_RE.match(path.name)
    if not match:
        return None
    report_exists = (not path.name.startswith("proposal-review-")
                     or path.with_name(path.name + ".report.md").is_file())
    return {
        **parse_usage_events(_load_events(path), report_exists),
        "project": match.group("project") or "(single)",
        "date": match.group("date"),
        "time": match.group("time"),
    }


def parse_usage_events(events, report_exists=True):
    """Normalize native CLI events for workers and chat patrols."""
    # steer_run.py wraps opencode (sessionID) and codex (thread_id) outcomes as
    # ``{"type": "result"}``; those carry no Claude usage and must not shadow
    # the native step_finish / turn.completed events.
    result_event = next((e for e in reversed(events) if e.get("type") == "result"
                         and "sessionID" not in e and "thread_id" not in e), None)
    if result_event is not None:
        usage = result_event.get("usage") or {}
        details = usage.get("output_tokens_details") or {}
        denials = result_event.get("permission_denials") or []
        is_error = bool(result_event.get("is_error"))
        cost = result_event.get("total_cost_usd")
        return {
            "cli": "claude",
            "model": _claude_model(result_event),
            "has_usage": bool(usage),
            "success": report_exists and not is_error and not denials,
            "input_tokens": int(usage.get("input_tokens", 0) or 0),
            "cache_write_tokens": int(usage.get("cache_creation_input_tokens", 0) or 0),
            "cache_read_tokens": int(usage.get("cache_read_input_tokens", 0) or 0),
            "output_tokens": int(usage.get("output_tokens", 0) or 0),
            "thinking_tokens": int(details.get("thinking_tokens", 0) or 0),
            "cost_usd": float(cost) if cost is not None else None,
        }

    turn_event = next((e for e in reversed(events) if e.get("type") == "turn.completed"), None)
    if turn_event is not None:
        usage = turn_event.get("usage") or {}
        total_in = int(usage.get("input_tokens", 0) or 0)
        cached_in = int(usage.get("cached_input_tokens", 0) or 0)
        failed = any(e.get("type") in ("error", "turn.failed") for e in events)
        return {
            "cli": "codex",
            "model": turn_event.get("model") or "codex",
            "has_usage": bool(usage),
            "success": report_exists and not failed,
            "total_input_tokens": total_in,
            "input_tokens": max(0, total_in - cached_in),
            "cache_write_tokens": int(usage.get("cache_write_input_tokens", 0) or 0),
            "cache_read_tokens": cached_in,
            "output_tokens": int(usage.get("output_tokens", 0) or 0),
            "thinking_tokens": int(usage.get("reasoning_output_tokens", 0) or 0),
            "cost_usd": None,
        }

    # Issue workers run ``codex app-server`` and its JSON-RPC events use
    # ``method`` instead of ``type``: thread/tokenUsage/updated carries the
    # running total and turn/completed carries the final status.
    token_event = next((e for e in reversed(events)
                        if e.get("method") == "thread/tokenUsage/updated"), None)
    rpc_turn = next((e for e in reversed(events)
                     if e.get("method") == "turn/completed"), None)
    if token_event is not None or rpc_turn is not None:
        token_usage = ((token_event or {}).get("params") or {}).get("tokenUsage") or {}
        total = token_usage.get("total") or {}
        total_in = int(total.get("inputTokens", 0) or 0)
        cached_in = int(total.get("cachedInputTokens", 0) or 0)
        status = (((rpc_turn or {}).get("params") or {}).get("turn") or {}).get("status")
        thread = next((((e.get("params") or {}).get("thread") or {}) for e in events
                       if e.get("method") == "thread/started"), {})
        identity = next((e for e in reversed(events)
                         if e.get("type") == "home_ops.identity"), {})
        return {
            "cli": "codex",
            "model": identity.get("model") or thread.get("model") or "codex",
            "has_usage": bool(total),
            "success": report_exists and status in (None, "completed"),
            "total_input_tokens": total_in,
            "input_tokens": max(0, total_in - cached_in),
            "cache_write_tokens": int(total.get("cacheWriteInputTokens", 0) or 0),
            "cache_read_tokens": cached_in,
            "output_tokens": int(total.get("outputTokens", 0) or 0),
            "thinking_tokens": int(total.get("reasoningOutputTokens", 0) or 0),
            "cost_usd": None,
        }

    agy_event = next((e for e in reversed(events) if _agy_result(e) is not None), None)
    if agy_event is not None:
        agy_event = _agy_result(agy_event)
        usage = agy_event.get("usage") or {}
        ok = agy_event.get("status") == "SUCCESS" and not agy_event.get("denied_actions")
        return {
            "cli": "agy",
            "model": agy_event.get("model") or "agy",
            "has_usage": bool(usage),
            "success": report_exists and ok,
            "input_tokens": int(usage.get("input_tokens", 0) or 0),
            "cache_write_tokens": 0,
            "cache_read_tokens": int(usage.get("cache_read_tokens", 0) or 0),
            "output_tokens": int(usage.get("output_tokens", 0) or 0),
            "thinking_tokens": int(usage.get("thinking_tokens", 0) or 0),
            "cost_usd": None,
        }

    opencode_finishes = [e for e in events if e.get("type") == "step_finish"]
    if opencode_finishes:
        in_tok = cache_w = cache_r = out_tok = reason_tok = 0
        cost_sum = 0.0
        has_cost = False
        for ev in opencode_finishes:
            part = ev.get("part") or {}
            tokens = part.get("tokens") or {}
            cache = tokens.get("cache") or {}
            in_tok += int(tokens.get("input", 0) or 0)
            cache_w += int(cache.get("write", 0) or 0)
            cache_r += int(cache.get("read", 0) or 0)
            out_tok += int(tokens.get("output", 0) or 0)
            reason_tok += int(tokens.get("reasoning", 0) or 0)
            if part.get("cost") is not None:
                cost_sum += float(part["cost"])
                has_cost = True
        failed = any(e.get("is_error") or e.get("type") == "error" for e in events)
        return {
            "cli": "opencode",
            "model": "opencode",
            "has_usage": True,
            "success": report_exists and not failed,
            "input_tokens": in_tok,
            "cache_write_tokens": cache_w,
            "cache_read_tokens": cache_r,
            "output_tokens": out_tok,
            "thinking_tokens": reason_tok,
            "cost_usd": cost_sum if has_cost else None,
        }

    pi_messages = [
        e.get("message") or {}
        for e in events
        if e.get("type") == "message_end" and (e.get("message") or {}).get("role") == "assistant"
    ]
    if pi_messages or any(e.get("type") == "session" and "version" in e for e in events):
        in_tok = cache_w = cache_r = out_tok = 0
        cost_sum = 0.0
        has_usage = has_cost = False
        model = "pi"
        for msg in pi_messages:
            if msg.get("model"):
                model = msg["model"]
            usage = msg.get("usage")
            if isinstance(usage, dict) and usage:
                has_usage = True
                in_tok += int(usage.get("input", 0) or 0)
                out_tok += int(usage.get("output", 0) or 0)
                cache_r += int(usage.get("cacheRead", 0) or 0)
                cache_w += int(usage.get("cacheWrite", 0) or 0)
                total_cost = (usage.get("cost") or {}).get("total")
                if total_cost is not None:
                    cost_sum += float(total_cost)
                    has_cost = True
        stop_reason = None
        for event in reversed(events):
            if event.get("type") == "message_end":
                msg = event.get("message") or {}
                if msg.get("role") == "assistant":
                    stop_reason = msg.get("stopReason")
                    break
            if event.get("type") == "auto_retry_end" and event.get("success") is False:
                stop_reason = "error"
                break
        return {
            "cli": "pi",
            "model": model,
            "has_usage": has_usage,
            "success": report_exists and bool(pi_messages) and stop_reason not in ("error", "aborted"),
            "input_tokens": in_tok,
            "cache_write_tokens": cache_w,
            "cache_read_tokens": cache_r,
            "output_tokens": out_tok,
            "thinking_tokens": 0,
            "cost_usd": cost_sum if has_cost else None,
        }

    return {
        "cli": "unknown",
        "model": "unknown",
        "has_usage": False,
        "success": False,
        "input_tokens": 0,
        "cache_write_tokens": 0,
        "cache_read_tokens": 0,
        "output_tokens": 0,
        "thinking_tokens": 0,
        "cost_usd": None,
    }


def _is_in_progress(path, now_ts):
    """A 0-byte run file without a report, recently modified, is still running."""
    try:
        stat = path.stat()
    except OSError:
        return False
    if stat.st_size != 0:
        return False
    if path.with_name(path.name + ".report.md").is_file():
        return False
    return now_ts - stat.st_mtime <= IN_PROGRESS_MAX_AGE_SECONDS


def collect_runs(runs_dir, target_date, before_time=None, now_ts=None):
    """Collect parsed review runs in runs_dir for target_date (YYYYMMDD)."""
    if not runs_dir.is_dir():
        return []
    if now_ts is None:
        now_ts = time.time()
    records = []
    for path in sorted(runs_dir.glob(f"proposal-review-*{target_date}-*.json")):
        if _is_in_progress(path, now_ts):
            continue
        rec = parse_run(path)
        if rec is None or rec["date"] != target_date:
            continue
        if before_time and rec["time"] > before_time:
            continue
        records.append(rec)
    return records


def _aggregate(records):
    count = len(records)
    with_usage = sum(1 for r in records if r["has_usage"])
    success_count = sum(1 for r in records if r["success"])
    denom = with_usage or 1
    sums = {
        "input_tokens": sum(r["input_tokens"] for r in records if r["has_usage"]),
        "cache_write_tokens": sum(r["cache_write_tokens"] for r in records if r["has_usage"]),
        "cache_read_tokens": sum(r["cache_read_tokens"] for r in records if r["has_usage"]),
        "output_tokens": sum(r["output_tokens"] for r in records if r["has_usage"]),
        "thinking_tokens": sum(r["thinking_tokens"] for r in records if r["has_usage"]),
    }
    costs = [r["cost_usd"] for r in records if r["has_usage"] and r["cost_usd"] is not None]
    total_cost = sum(costs) if costs else None
    avg_cost = (total_cost / len(costs)) if costs else None
    out = {
        "runs": count,
        "with_usage": with_usage,
        "success": success_count,
        "totals": sums,
        "averages": {k: v / denom for k, v in sums.items()},
        "total_cost_usd": total_cost,
        "avg_cost_usd": avg_cost,
    }
    if any("total_input_tokens" in r for r in records):
        total_raw = sum(r.get("total_input_tokens", 0) for r in records if r["has_usage"])
        out["totals"]["total_input_tokens"] = total_raw
        out["averages"]["total_input_tokens"] = total_raw / denom
    return out


def summarize(records):
    """Group records by CLI, then (project, model), plus per-CLI totals."""
    by_cli = defaultdict(list)
    for rec in records:
        by_cli[rec["cli"]].append(rec)
    summary = {}
    for cli, cli_records in sorted(by_cli.items()):
        groups = defaultdict(list)
        for rec in cli_records:
            groups[(rec["project"], rec["model"])].append(rec)
        rows = []
        for (project, model), grp in sorted(groups.items()):
            agg = _aggregate(grp)
            agg["project"] = project
            agg["model"] = model
            rows.append(agg)
        summary[cli] = {
            "rows": rows,
            "total": _aggregate(cli_records),
        }
    return summary


def _fmt_num(val, decimals=1):
    if 0 < abs(val) < 100:
        decimals = 3
    return f"{val / 1000:,.{decimals}f}K"


def _fmt_cost(val):
    if val is None:
        return "-"
    return f"${val:.4f}"


def format_report(summary, target_date, total_runs):
    lines = [f"Proposal Review Usage ({target_date}, runs={total_runs})"]
    if not summary:
        lines.append("No proposal-review runs found.")
        return "\n".join(lines)

    for cli, data in summary.items():
        lines.append("")
        if cli == "claude":
            lines.append("[claude] (input_tokens = non-cached input; output_tokens includes thinking)")
        elif cli == "codex":
            lines.append("[codex] (non_cached = input_tokens - cached_input_tokens; output_tokens includes reasoning)")
        else:
            lines.append(f"[{cli}]")

        header = (
            f"{'Project':<20} {'Model':<18} {'Runs(ok)':<10} "
            f"{'In(avg)':>10} {'CacheW(avg)':>12} {'CacheR(avg)':>13} "
            f"{'Out(avg)':>10} {'Think(avg)':>10} {'CostTot':>9} {'CostAvg':>9}"
        )
        lines.append(header)
        lines.append("-" * len(header))

        for row in data["rows"]:
            avg = row["averages"]
            runs_col = f"{row['runs']}({row['success']})"
            lines.append(
                f"{row['project']:<20} {row['model']:<18} {runs_col:<10} "
                f"{_fmt_num(avg['input_tokens']):>10} "
                f"{_fmt_num(avg['cache_write_tokens']):>12} "
                f"{_fmt_num(avg['cache_read_tokens']):>13} "
                f"{_fmt_num(avg['output_tokens']):>10} "
                f"{_fmt_num(avg['thinking_tokens']):>10} "
                f"{_fmt_cost(row['total_cost_usd']):>9} "
                f"{_fmt_cost(row['avg_cost_usd']):>9}"
            )

        tot = data["total"]
        tavg = tot["averages"]
        runs_col = f"{tot['runs']}({tot['success']})"
        lines.append("-" * len(header))
        lines.append(
            f"{'TOTAL':<20} {'-':<18} {runs_col:<10} "
            f"{_fmt_num(tavg['input_tokens']):>10} "
            f"{_fmt_num(tavg['cache_write_tokens']):>12} "
            f"{_fmt_num(tavg['cache_read_tokens']):>13} "
            f"{_fmt_num(tavg['output_tokens']):>10} "
            f"{_fmt_num(tavg['thinking_tokens']):>10} "
            f"{_fmt_cost(tot['total_cost_usd']):>9} "
            f"{_fmt_cost(tot['avg_cost_usd']):>9}"
        )
    return "\n".join(lines)


def collect_usage(runs_dir, start, end):
    """Read all known run types once, using their start time for period selection."""
    records = []
    for path in sorted(runs_dir.glob("*.json")):
        match = RUN_NAME_RE.match(path.name) or TASK_NAME_RE.match(path.name)
        if not match:
            continue
        stamp = datetime.strptime(match["date"] + match["time"], "%Y%m%d%H%M%S").replace(tzinfo=JST)
        if not start <= stamp <= end:
            continue
        rec = parse_run(path)
        if rec is None:
            continue
        events = _load_events(path)
        identity = next((e for e in reversed(events) if e.get("type") == "home_ops.identity"), {})
        rec["model"] = identity.get("model") or rec["model"]
        if rec["model"] == "agy":
            route = re.search(r"-(gemini|hydrogen|neon|carbon|argon)-\d{8}-", path.name)
            rec["model"] = route[1] if route else "Google (model unreported)"
        if rec["cli"] == "opencode":
            # OpenCode reports reasoning separately; Claude/Codex include it in output.
            rec["output_tokens"] += rec["thinking_tokens"]
        rec["kind"] = ("review" if path.name.startswith("proposal-review-") else
                       "approval" if path.name.startswith("approval-") else
                       "feedback" if path.name.startswith("feedback-") else "execution")
        rec["file"] = path.name
        records.append(rec)
    return records


def usage_totals(records):
    keys = ("input_tokens", "cache_write_tokens", "cache_read_tokens", "output_tokens")
    result = {k: sum(r[k] for r in records if r["has_usage"]) for k in keys}
    result["runs"] = len(records)
    result["with_usage"] = sum(bool(r["has_usage"]) for r in records)
    result["total_tokens"] = sum(result[k] for k in keys)
    return result


def reset_timestamp(value):
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        except ValueError:
            pass
    return None


def weekly_pace(state, start, end):
    """Use observed quota percentages, never infer subscription cost from token counts."""
    import quota
    active_agents = {x["id"] for x in json.loads(Path(__file__).with_name("agents.json").read_text())}
    groups = defaultdict(list)
    history = state / "quota-history.jsonl"
    from usage_db import quota_history
    snapshots = (quota_history(state) if (state / "usage.sqlite3").exists() else
                 _load_events(history) if history.exists() else [])
    for snap in snapshots:
        if snap.get("agent") not in active_agents:
            continue
        if snap.get("at", end.timestamp() + 1) > end.timestamp():
            continue
        for window in quota.weekly_windows(snap["agent"], snap):
            groups[(snap["agent"], window["name"])].append({**window, "at": snap["at"],
                                                           "model": snap["model"]})
    # Cache can supply current usage before history has two observations.
    if (state / "usage.sqlite3").exists():
        from usage_db import quota_cache
        for agent, entry in quota_cache(state).items():
            if agent not in active_agents:
                continue
            if entry.get("checked_at", end.timestamp() + 1) > end.timestamp():
                continue
            for window in quota.weekly_windows(agent, entry):
                groups[(agent, window["name"])].append({"name": window["name"],
                    "used_percent": 100 - window["remaining_percent"],
                    "resets_at": window.get("resets_at"), "at": entry["checked_at"],
                    "model": entry.get("model", agent)})
    rows = []
    for (agent, window), observations in sorted(groups.items()):
        observations = sorted({x["at"]: x for x in observations}.values(), key=lambda x: x["at"])
        latest = observations[-1]
        reset = reset_timestamp(latest.get("resets_at"))
        same_cycle = [x for x in observations if x["model"] == latest["model"]
                      and reset_timestamp(x.get("resets_at")) == reset]
        before = [x for x in same_cycle if x["at"] <= start.timestamp()]
        after = [x for x in same_cycle if x["at"] >= start.timestamp()]
        baseline = before[-1] if before else after[0] if after else latest
        elapsed = (latest["at"] - baseline["at"]) / 3600
        delta = latest["used_percent"] - baseline["used_percent"]
        remaining = 100 - latest["used_percent"]
        row = {"agent": agent, "window": window, "model": latest["model"],
               "used_percent": latest["used_percent"], "remaining_percent": remaining,
               "observed_from": baseline["at"], "observed_until": latest["at"],
               "resets_at": reset, "period_used_pp": None, "pp_per_hour": None,
               "sustainable_pp_per_hour": None, "exhausts_at": None, "outlook": "insufficient_history"}
        if reset is not None and reset > latest["at"]:
            row["sustainable_pp_per_hour"] = remaining / ((reset - latest["at"]) / 3600)
        if reset is not None and reset <= end.timestamp():
            row["outlook"] = "stale_cycle"
        elif remaining <= 0:
            row["outlook"] = "exhausted"
        elif elapsed >= quota.CACHE_SECONDS / 3600 and delta >= 0:
            row["period_used_pp"] = delta
            row["pp_per_hour"] = delta / elapsed
            if delta == 0:
                row["outlook"] = "no_observed_increase"
            elif reset is not None:
                row["exhausts_at"] = latest["at"] + remaining / row["pp_per_hour"] * 3600
                row["outlook"] = "runs_out_before_reset" if row["exhausts_at"] < reset else "lasts_until_reset"
        rows.append(row)
    return rows


def usage_summary(state, start, end, reviews_only=False, runs_dir=None):
    if (state / "usage.sqlite3").exists():
        from usage_db import records as db_records
        records = [{**r, "has_usage":r["input_tokens"] is not None, "success":r["result"] == "ok"}
                   for r in db_records(state, start.timestamp(), end.timestamp())]
    else:
        records = collect_usage(runs_dir or state / "runs", start, end)
    if reviews_only:
        records = [r for r in records if r["kind"] == "review"]
    by_model = defaultdict(list)
    by_kind = defaultdict(list)
    for rec in records:
        by_model[rec["model"] or "未記錄"].append(rec)
        by_kind[rec["kind"]].append(rec)
    return {"start": start.isoformat(), "end": end.isoformat(),
            "total": usage_totals(records),
            "models": {k: usage_totals(v) for k, v in sorted(by_model.items())},
            "kinds": {k: usage_totals(v) for k, v in sorted(by_kind.items())},
            "weekly": weekly_pace(state, start, end),
            "cost_usd":sum(r.get("converted_cost_usd", r.get("cost_usd")) or 0 for r in records),
            "cost_known_runs":sum(r.get("converted_cost_usd", r.get("cost_usd")) is not None for r in records)}


def format_usage(summary):
    lines = [f"用量 {summary['start']} 至 {summary['end']}",
             "單位 K＝1,000 Token；輸入另列快取，輸出包含思考。",
             "模型 | 輪次 | 輸入 | 快取寫入 | 快取讀取 | 輸出 | 合計"]
    for name, row in [*summary["models"].items(), ("合計", summary["total"])]:
        values = " | ".join(_fmt_num(row[k]) for k in
                            ("input_tokens", "cache_write_tokens", "cache_read_tokens", "output_tokens", "total_tokens"))
        lines.append(f"{name} | {row['runs']} | {values}")
    if summary["cost_known_runs"]:
        lines.append(f"金額參考（USD，非訂閱實際扣款）：${summary['cost_usd']:.4f}；有金額資料 {summary['cost_known_runs']}/{summary['total']['runs']} 輪。")
    else:
        lines.append("金額參考（USD）：尚無 CLI 金額或可換算單價。")
    total = summary["total"]
    if total["with_usage"] != total["runs"]:
        lines.append(f"已取得用量：{total['with_usage']}/{total['runs']} 輪。")
    kinds = {"execution": "任務執行", "review": "提案審視", "approval": "審批", "feedback": "意見跟進",
             "patrol": "巡群", "dm_patrol": "私聊巡查", "reply": "群聊／私聊回覆", "rule": "訊息回覆",
             "speak": "主動發話", "web": "網頁", "deferred_retry": "延後重試"}
    lines.append("用途：" + "、".join(f"{kinds.get(k, k)} {_fmt_num(v['total_tokens'])}" for k, v in summary["kinds"].items()))
    lines.append("週額度：帳戶累計已用／剩餘；時段增量以百分點計。")
    outlooks = {"insufficient_history": "等待相隔至少10分鐘的觀測",
                "no_observed_increase": "觀察期間未增加",
                "stale_cycle": "額度週期已過，待刷新", "exhausted": "已耗盡",
                "runs_out_before_reset": "照此速度會在重置前耗盡",
                "lasts_until_reset": "照此速度可撐到重置"}
    for row in summary["weekly"]:
        observed = " to ".join(datetime.fromtimestamp(row[k], JST).strftime("%m/%d %H:%M")
                               for k in ("observed_from", "observed_until"))
        pace = ""
        if row["pp_per_hour"] is not None:
            pace = f"；觀察消耗 {row['period_used_pp']:.2f}百分點，每小時 {row['pp_per_hour']:.3f}百分點"
        if row["sustainable_pp_per_hour"] is not None:
            pace += f"；撐到重置可用速度 {row['sustainable_pp_per_hour']:.3f}百分點/小時"
        reset = datetime.fromtimestamp(row["resets_at"], JST).strftime("%m/%d %H:%M") if row["resets_at"] else "unknown"
        lines.append(f"{row['agent']} / {row['window']}：已用 {row['used_percent']:.2f}%，"
                     f"剩餘 {row['remaining_percent']:.2f}%；重置 {reset}；觀察 {observed}"
                     f"{pace}; {outlooks[row['outlook']]}")
    if not summary["weekly"]:
        lines.append("週額度：尚無觀測紀錄。")
    lines.append("來源：aichan-groupchat 消耗紀錄，按啟動時間歸入時段，統計已回傳用量。")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--date",
        default=datetime.now(JST).strftime("%Y%m%d"),
        help="Target date in YYYYMMDD or YYYY-MM-DD (default: today)",
    )
    parser.add_argument(
        "--before-time",
        default=None,
        help="Optional HHMMSS upper bound for cross-checking historical snapshots",
    )
    parser.add_argument(
        "--runs-dir",
        type=Path,
        default=DEFAULT_RUNS_DIR,
        help=f"Runs directory (default: {DEFAULT_RUNS_DIR})",
    )
    parser.add_argument("--json", action="store_true", help="Output JSON instead of table")
    parser.add_argument("--from-time", default="000000", help="Period start in HHMMSS or HH:MM (JST)")
    parser.add_argument("--reviews-only", action="store_true", help="Limit token counts to proposal reviews")
    args = parser.parse_args()

    target_date = args.date.replace("-", "")
    if not re.fullmatch(r"\d{8}", target_date):
        print(f"Invalid date: {args.date} (expected YYYYMMDD or YYYY-MM-DD)", file=sys.stderr)
        return 2

    def clock(value):
        value = value.replace(":", "")
        return value + "00" if len(value) == 4 else value
    try:
        start = datetime.strptime(target_date + clock(args.from_time), "%Y%m%d%H%M%S").replace(tzinfo=JST)
        end = (datetime.strptime(target_date + clock(args.before_time), "%Y%m%d%H%M%S").replace(tzinfo=JST)
               if args.before_time else min(datetime.now(JST), start.replace(hour=0, minute=0, second=0) + timedelta(days=1)))
        if end < start:
            raise ValueError("End precedes start")
    except ValueError as error:
        parser.error(str(error))
    summary = usage_summary(args.runs_dir.parent, start, end, args.reviews_only, args.runs_dir)
    if args.json:
        print(json.dumps(summary, indent=2))
    else:
        print(format_usage(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
