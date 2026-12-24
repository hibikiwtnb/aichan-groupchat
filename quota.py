#!/usr/bin/env python3
"""Read subscription quota without model calls; credentials never leave native stores."""
from datetime import datetime
import email.utils
import json
import fcntl
import os
from pathlib import Path
import re
import selectors
import subprocess
import time
import tomllib
import urllib.error
import urllib.request

from clock import JST
from usage_db import stamp, quota_cache, save_quota_cache

CLAUDE_URL = "https://api.anthropic.com/api/oauth/usage"
from agent_routes import canonical_route, canonical_route_keys

GO_URL = "https://opencode.ai/zen/go/v1/usage"
QUOTA_AGENTS = ("claude", "codex", "gemini", "hydrogen", "neon", "carbon", "deepseek")
CACHE_SECONDS = 600
# A failed read (HTTP 429 included) pauses that route's queries: Retry-After when the provider
# sends one, otherwise 300 s doubling per consecutive failure up to one hour.
ERROR_CACHE_SECONDS = 300
BACKOFF_MAX_SECONDS = 3600
# A local OpenAI-compatible PI provider has no subscription quota; /models is a
# reachability probe. A cold network path may stall after idle, so one short
# timeout is not proof the provider is down.
LOCAL_PROBE_ATTEMPTS = 2
LOCAL_PROBE_TIMEOUT = 3
LOCAL_PROBE_RETRY_TIMEOUT = 8


def claude_limit_notice(events):
    """Format a Claude CLI quota rejection using only known structured fields."""
    rejected = {}
    assistant_limited = False
    final = {}
    for event in events:
        kind = event.get("type")
        if kind == "rate_limit_event":
            info = event.get("rate_limit_info")
            if isinstance(info, dict) and info.get("status") == "rejected":
                rejected = info
        elif kind == "assistant" and event.get("error") == "rate_limit":
            assistant_limited = True
        elif kind == "result":
            final = event
    if final.get("is_error") is False or not (rejected or assistant_limited):
        return ""
    text = final.get("result")
    limit = re.fullmatch(
        r"You've hit your (5-hour|weekly) limit(?: · resets ((?:0?[1-9]|1[0-2]):[0-5]\d[ap]m) \(Asia/Tokyo\))?",
        text if isinstance(text, str) and final.get("is_error") is True else "",
    )
    window = rejected.get("rateLimitType")
    if window == "five_hour" or (limit and limit[1] == "5-hour"):
        notice = "Claude 五小時額度已用完"
    elif window == "seven_day" or (limit and limit[1] == "weekly"):
        notice = "Claude 每週額度已用完"
    else:
        notice = "Claude 額度暫時無法使用"
    reset = stamp(rejected.get("resetsAt"))
    if reset and 0 < reset < 253402214400:
        when = datetime.fromtimestamp(reset, JST).strftime("%m/%d %H:%M JST")
    elif limit and limit[2]:
        when = datetime.strptime(limit[2], "%I:%M%p").strftime("%H:%M JST")
    else:
        return notice
    return f"{notice}（{when} 重置）"


class LocalHealthProbeError(TimeoutError):
    """The local provider never answered /models: reachability failed, not subscription quota."""


def weekly_windows(agent, entry):
    """Keep weekly pools separate from the dispatcher's tightest allowance."""
    return [w for w in entry.get("windows", [])
            if "weekly" in w["name"] or w["name"].startswith("seven_day")
            or (agent == "codex" and w["name"] == "secondary")]


def record_history(state, agent, entry):
    from usage_db import record_quota
    record_quota(state, agent, entry)


def agy_command(command):
    proc = subprocess.run(["agy", "-p", "/" + command, "--output-format", "json"],
                          capture_output=True, text=True, timeout=15, check=True,
                          cwd=Path(__file__).resolve().parent)
    data = json.loads(proc.stdout)
    if (data.get("status") != "SUCCESS" or data.get("num_turns") != 0
            or data.get("usage", {}).get("total_tokens") != 0):
        raise ValueError("Expected a native zero-token agy command")
    return data


def agent_config(agent):
    agent = canonical_route(agent)
    return next((x for x in json.loads(Path(__file__).with_name("agents.json").read_text()) if x["id"] == agent), {"id": agent})


def cli_for(agent):
    config = agent_config(agent)
    return config.get("cli", agent)


AUTO_FAMILY_TIERS = {
    "simple": ("hydrogen", "neon", "carbon"),
    "medium": ("neon", "hydrogen", "carbon"),
    "complex": ("carbon", "neon", "hydrogen"),
}


def issue_complexity(issue):
    """A small, explainable complexity hint for the general Gemini route.

    Flagship work and very long Issue contexts get the high tier; focus work and
    medium contexts get Neon; everything else stays on Hydrogen.
    """
    if not issue:
        return "simple"
    labels = {x.get("name") for x in issue.get("labels", []) if isinstance(x, dict)}
    if labels & {"flagship", "legal"}:
        return "complex"
    text = "\n".join([issue.get("title") or "", issue.get("body") or "",
                      *(c.get("body") or "" for c in issue.get("comments") or [])])
    size = len(text.encode("utf-8"))
    if size >= 60000:
        return "complex"
    if size >= 18000 or "focus" in labels:
        return "medium"
    return "simple"


def auto_families(config, issue):
    table = config.get("auto_families") or {}
    families = table.get(issue_complexity(issue)) or table.get("medium")
    return list(families or config.get("model_families") or ())


def latest_agy_model(catalog, families):
    candidates = []
    for model in catalog:
        match = re.fullmatch(r"gemini-(\d+)(?:\.(\d+))?-(\w+)-(low|medium|high|xhigh)", model)
        if not match or match[3] not in families:
            continue
        # Follow the newest available family/generation; use medium when available.
        generation = (int(match[1]), int(match[2] or 0))
        family_rank = len(families) - families.index(match[3])
        effort_rank = {"medium": 4, "high": 3, "low": 2, "xhigh": 1}[match[4]]
        candidates.append((generation, family_rank, effort_rank, model))
    if not candidates:
        raise ValueError("No available model in the requested Gemini family")
    return max(candidates)[-1]


def agy_catalog_usage(cache, now):
    saved = cache.get("_agy", {})
    if saved and 0 <= now - saved["checked_at"] < CACHE_SECONDS:
        return saved
    proc = subprocess.run(["agy", "models"], capture_output=True, text=True, timeout=15, check=True,
                          cwd=Path(__file__).resolve().parent)
    models = [line.split("\t")[0] for line in proc.stdout.splitlines() if line.startswith("gemini-")]
    usage = agy_command("usage")
    saved = {"checked_at": now, "models": models, "groups": usage["command"]["data"]["groups"]}
    cache["_agy"] = saved
    return saved


def _pi_endpoint():
    """Return (base_url, model_id, api_key) for the configured Pi local provider."""
    root = Path(os.environ.get("PI_CODING_AGENT_DIR", str(Path.home() / ".pi/agent")))
    settings_path = root / "settings.json"
    models_path = root / "models.json"
    if not models_path.exists():
        return None, "CLI default", ""
    settings = json.loads(settings_path.read_text()) if settings_path.exists() else {}
    providers = json.loads(models_path.read_text()).get("providers") or {}
    provider_name = settings.get("defaultProvider")
    provider = providers.get(provider_name) if provider_name else None
    if not isinstance(provider, dict):
        provider_name, provider = next(iter(providers.items()), (None, None))
    if not isinstance(provider, dict):
        return None, "CLI default", ""
    models = provider.get("models") or []
    model_id = settings.get("defaultModel") or (models[0].get("id") if models and isinstance(models[0], dict) else None) or "CLI default"
    api_key = provider.get("apiKey", "")
    if isinstance(api_key, str) and api_key.startswith("!"):
        api_key = ""
    return provider.get("baseUrl"), model_id, api_key


def local_health(base_url, api_key, attempts=LOCAL_PROBE_ATTEMPTS,
                 first_timeout=LOCAL_PROBE_TIMEOUT, retry_timeout=LOCAL_PROBE_RETRY_TIMEOUT):
    """Probe the local provider, retrying one timed-out attempt with a longer budget.

    The retry only covers a transport stall: a reply with a bad shape or an HTTP error is final,
    and persistent unreachability still raises, so dispatch keeps deferring the work."""
    headers = {"Accept": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    last = None
    for attempt in range(1, max(1, attempts) + 1):
        started = time.monotonic()
        try:
            request = urllib.request.Request(f"{base_url.rstrip('/')}/models", headers=headers)
            with urllib.request.urlopen(request, timeout=first_timeout if attempt == 1 else retry_timeout) as response:
                data = json.load(response)
            if not isinstance(data, dict) or not isinstance(data.get("data"), list):
                raise ValueError("Invalid local /v1/models response")
            return {"attempts": attempt, "seconds": round(time.monotonic() - started, 2)}
        except (ValueError, urllib.error.HTTPError):
            raise                     # the provider is answering; a second attempt would not help
        except OSError as exc:        # socket.timeout, connection refused/reset and DNS failures
            last = exc
    raise LocalHealthProbeError(f"local /models health probe failed after {max(1, attempts)} attempts") from last


def configured_model(agent):
    if agent == "opencode":
        proc = subprocess.run(["opencode", "debug", "config"], capture_output=True, text=True, timeout=10)
        match = re.search(r'^  "model":\s*("[^"\n]+")', proc.stdout, re.M)
        if proc.returncode == 0 and match:
            return json.loads(match[1])
    elif agent == "codex":
        path = Path(os.environ.get("CODEX_HOME", str(Path.home() / ".codex"))) / "config.toml"
        if path.exists():
            return tomllib.loads(path.read_text()).get("model", "CLI default")
    elif agent == "claude":
        path = Path(os.environ.get("CLAUDE_CONFIG_DIR", str(Path.home() / ".claude"))) / "settings.json"
        if path.exists():
            return json.loads(path.read_text()).get("model", "CLI default")
    elif agent == "pi":
        _, model_id, _ = _pi_endpoint()
        return model_id
    return "CLI default"


def http_json(url, token, headers=None):
    request = urllib.request.Request(url, headers={
        "Authorization": "Bearer " + token, "Accept": "application/json",
        "User-Agent": "aichan-groupchat-quota", **(headers or {}),
    })
    # Only native usage endpoints receive the credential; do not follow redirects.
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, response_headers, newurl):
            return None
    with urllib.request.build_opener(NoRedirect).open(request, timeout=10) as response:
        return json.load(response)


def codex_usage():
    proc = subprocess.Popen(["codex", "app-server", "--stdio"], stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    selector = selectors.DefaultSelector()
    selector.register(proc.stdout, selectors.EVENT_READ)
    buffer = b""
    deadline = time.monotonic() + 15

    def send(message):
        proc.stdin.write(json.dumps(message).encode() + b"\n")
        proc.stdin.flush()

    def request(number, method, params):
        nonlocal buffer
        send({"id": number, "method": method, "params": params})
        while time.monotonic() < deadline:
            while b"\n" in buffer:
                line, buffer = buffer.split(b"\n", 1)
                event = json.loads(line)
                if event.get("id") == number:
                    if "error" in event:
                        raise ValueError("Codex quota RPC error")
                    return event["result"]
            if not selector.select(max(0, deadline - time.monotonic())):
                break
            chunk = os.read(proc.stdout.fileno(), 65536)
            if not chunk:
                break
            buffer += chunk
        raise TimeoutError("Codex quota RPC timeout")

    try:
        request(1, "initialize", {"clientInfo": {"name": "home_ops_quota", "version": "0.1"}})
        send({"method": "initialized"})
        return request(2, "account/rateLimits/read", {})
    finally:
        selector.close()
        proc.terminate()
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        proc.stdin.close()
        proc.stdout.close()


def window(name, used, reset):
    value = float(used)
    if not 0 <= value <= 100:
        raise ValueError("Invalid quota percentage")
    return {"name": name, "remaining_percent": 100 - value, "resets_at": reset}


def normalize(agent, data, model="CLI default"):
    windows = []
    blocked = False
    if agent == "codex":
        limits = data["rateLimits"]
        for item in data.get("rateLimitsByLimitId", {}).values():
            if item.get("normalModelSlug") == model:
                limits = item
                break
        for name in ("primary", "secondary"):
            item = limits.get(name)
            if item:
                windows.append(window(name, item["usedPercent"], item.get("resetsAt")))
        if limits.get("individualLimit"):
            item = limits["individualLimit"]
            windows.append(window("individual", 100 - item["remainingPercent"], item.get("resetsAt")))
        blocked = data.get("ordinaryUsageAllowed") is False or limits.get("spendControlReached", False)
    elif agent == "claude":
        names = ["five_hour", "seven_day"]
        for kind in ("sonnet", "opus"):
            if kind in model.lower():
                names.append("seven_day_" + kind)
        for name in names:
            item = data.get(name)
            if item:
                windows.append(window(name, item["utilization"], item.get("resets_at")))
                blocked |= bool(item.get("locked_reason"))
    elif agent == "agy":
        groups = data["command"]["data"]["groups"]
        model_lower = model.lower()
        if "carbon" in model_lower:
            selected = [g for g in groups if "carbon" in g["name"].lower()]
            if not selected:
                selected = [g for g in groups if "carbon" in g.get("description", "").lower()]
        elif model_lower.startswith("gemini"):
            selected = [g for g in groups if g["name"] == "Gemini Models"]
        elif model_lower.startswith(("claude", "gpt")):
            selected = [g for g in groups if g["name"] == "Claude and GPT models"]
        else:
            selected = []
        for group in selected:
            for item in group["buckets"]:
                windows.append(window(item["id"], 100 * (1 - item["remaining_fraction"]), item.get("reset_time")))
    else:
        # The native Go API has shipped both response envelopes.
        usage = data.get("usage", data)
        for name, legacy in (("rolling", "rollingUsage"), ("weekly", "weeklyUsage"), ("monthly", "monthlyUsage")):
            item = usage.get(name, usage.get(legacy))
            if item:
                windows.append(window(name, item["percent"], item.get("resetsAt")))
                blocked |= item.get("status") not in (None, "ok")
    if not windows:
        raise ValueError("No subscription quota windows returned")
    remaining = 0 if blocked else min(x["remaining_percent"] for x in windows)
    return {"status": "ready" if remaining > 0 else "exhausted", "model": model,
            "remaining_percent": remaining, "windows": windows}


def fetch(agent, cache=None, now=None, issue=None):
    config = agent_config(agent)
    cli = config.get("cli", agent)
    if cli == "agy":
        auto = bool(config.get("auto_families"))
        families = auto_families(config, issue) if auto else config.get("model_families")
        if not families:
            raise ValueError("An agy route must specify its model family")
        native = agy_catalog_usage(cache if cache is not None else {}, time.time() if now is None else now)
        data = {"command": {"data": {"groups": native["groups"]}}}
        candidates = []
        for family in families:
            try:
                model = latest_agy_model(native["models"], [family])
                entry = normalize("agy", data, model)
            except ValueError:
                if auto:
                    continue
                raise
            if not auto or (entry["status"] == "ready" and entry["remaining_percent"] > 0):
                return entry
            candidates.append(entry)
        if candidates:
            return candidates[0]
        raise ValueError("No available model in the requested Gemini family")
    if cli == "pi":
        base_url, model_id, api_key = _pi_endpoint()
        if not base_url:
            raise ValueError("Pi local provider is not configured")
        probe = local_health(base_url, api_key)
        return {
            "status": "ready",
            "model": model_id,
            "remaining_percent": 100,
            "windows": [{"name": "local", "remaining_percent": 100, "resets_at": None}],
            "local": True,
            "health": probe,
        }
    model = configured_model(cli)
    agent = cli
    if agent == "codex":
        data = codex_usage()
    elif agent == "claude":
        root = Path(os.environ.get("CLAUDE_CONFIG_DIR", str(Path.home() / ".claude")))
        credentials = json.loads((root / ".credentials.json").read_text())
        data = http_json(CLAUDE_URL, credentials["claudeAiOauth"]["accessToken"],
                         {"anthropic-beta": "oauth-2025-04-20"})
    else:
        if not model.startswith("opencode-go/"):
            raise ValueError("Configured OpenCode provider is not Go")
        root = Path(os.environ.get("XDG_DATA_HOME", str(Path.home() / ".local/share")))
        credentials = json.loads((root / "opencode/auth.json").read_text())
        data = http_json(GO_URL, credentials["opencode-go"]["key"])
    return normalize(agent, data, model)


def _retry_after(headers, now):
    """Seconds from a Retry-After header (delta or HTTP date); None when absent or unreadable."""
    value = (headers or {}).get("Retry-After")
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        return max(0.0, email.utils.parsedate_to_datetime(value).timestamp() - now)
    except (TypeError, ValueError):
        return None


def get(agent, state, now=None, refresh=False, issue=None):
    import fcntl
    state.mkdir(parents=True, exist_ok=True)
    with (state / "quota.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return _get(canonical_route(agent), state, now, refresh, issue)


def _get(agent, state, now=None, refresh=False, issue=None):
    # `local-paused` is the pre-rename marker name; honour it so an existing pause keeps holding.
    if agent == "qwen" and ((state / "qwen-paused").exists() or (state / "local-paused").exists()):
        return {"status": "unavailable", "reason": "qwen dispatch paused for local provider maintenance"}
    now = time.time() if now is None else now
    cache = canonical_route_keys(quota_cache(state))
    if refresh:
        cache.pop("_agy", None)
    previous = cache.get(agent, {})
    config = agent_config(agent)
    if config.get("auto_families") and issue is not None:
        # The general Gemini route can change model per Task complexity. Do not reuse a
        # cached entry from another tier; the native catalog itself stays cached.
        desired = auto_families(config, issue)
        cached_family = next((f for f in desired if f in (previous.get("model") or "").lower()), "")
        if not cached_family or cached_family != desired[:1][0]:
            previous = {}
    # A backoff pause holds even against refresh=True; it is the point of the pause.
    if previous and now < previous.get("retry_at", 0):
        return previous
    age = now - previous.get("checked_at", 0)
    ttl = CACHE_SECONDS if previous.get("status") in ("ready", "exhausted") else ERROR_CACHE_SECONDS
    if not refresh and previous and "retry_at" not in previous and 0 <= age < ttl:
        return previous
    retry_after = None
    try:
        entry = fetch(agent, cache, now, issue=issue)
    except urllib.error.HTTPError as exc:
        retry_after = _retry_after(exc.headers, now)
        # Never log server response bodies, tokens or credentials.
        code = ""
        try:
            error = json.load(exc).get("error", {})
            code = error.get("code", "") if isinstance(error, dict) else ""
        except (ValueError, TypeError):
            pass
        entry = {"status": "unavailable" if exc.code in (401, 403) else "unknown",
                 "reason": f"HTTP {exc.code}" + (" api_key_expired" if code == "api_key_expired" else "")}
    except (OSError, ValueError, KeyError, TypeError, TimeoutError, subprocess.SubprocessError) as exc:
        # `LocalHealthProbeError` here means the local route could not be reached; every other name is
        # a provider read failure. Keep them apart so a report never calls it "quota unavailable".
        entry = {"status": "unknown", "reason": type(exc).__name__}
        if isinstance(exc, LocalHealthProbeError):
            entry["unreachable"] = True
    if "windows" in entry:
        entry["checked_at"] = now
    else:
        failures = previous.get("failures", 0) + 1
        delay = retry_after if retry_after is not None else min(
            ERROR_CACHE_SECONDS * 2 ** (failures - 1), BACKOFF_MAX_SECONDS)
        error = {"error": entry["reason"], "error_at": now, "failures": failures, "retry_at": now + delay}
        if entry["status"] == "unknown" and previous.get("status") in ("ready", "exhausted") \
                and not previous.get("local"):
            # Keep the last real numbers and their observation time; only mark the failed read.
            entry = {**previous, **error}
        else:
            entry.update(error, checked_at=now)
    cache.pop("argon", None)  # Drop the retired route's live cache, keeping historical observations.
    cache[agent] = entry
    save_quota_cache(state, cache)
    record_history(state, agent, entry)
    return entry


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--refresh", action="store_true")
    args = parser.parse_args()
    state = Path(os.environ.get("AICHAN_STATE", Path(os.environ.get(
        "XDG_STATE_HOME", str(Path.home() / ".local/state"))) / "aichan-groupchat"))
    print(json.dumps({agent: get(agent, state, refresh=args.refresh)
                      for agent in (x["id"] for x in json.loads(Path(__file__).with_name("agents.json").read_text()))}, indent=2))
