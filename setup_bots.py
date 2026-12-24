#!/usr/bin/env python3
"""Create the member bots through @BotFather and write them to config.json.

Usage:
  python3 setup_bots.py --api-id 12345 --api-hash abcdef

The first run signs in to Telegram with the user's phone number (one code and,
if enabled, the two-step password). The authorized session is stored under the
state directory, so later runs reuse it. Existing bot tokens in config.json are
kept, missing bots are created, and group privacy mode plus avatars from
avatars/<route>.<ext> are applied automatically.
"""
import argparse
import getpass
import json
import os
from pathlib import Path
import re
import shutil
import sys
import time

REPO_DIR = Path(__file__).resolve().parent
AVATARS_DIR = REPO_DIR / "avatars"
IMAGE_EXTS = (".jpg", ".jpeg", ".png", ".webp")

# Routes, their CLI command, and the short names shown in Telegram/BotFather.
AGENT_SPECS = (
    {"route": "claude", "cli": "claude", "display": "Claude"},
    {"route": "codex", "cli": "codex", "display": "Codex"},
    {"route": "deepseek", "cli": "opencode", "display": "DeepSeek"},
    {"route": "gemini", "cli": "agy", "display": "Gemini"},
    {"route": "qwen", "cli": "pi", "display": "Qwen"},
)
SPEC_BY_ROUTE = {spec["route"]: spec for spec in AGENT_SPECS}
TOKEN_RE = re.compile(r"\b(\d{6,}:[A-Za-z0-9_-]{30,})\b")
USERNAME_RE = re.compile(r"t\.me/([A-Za-z0-9_]{4,32}bot)\b", re.I)
BOT_USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{4,32}bot$", re.I)
RATE_LIMIT_RE = re.compile(r"try again in (\d+) seconds", re.I)


class SetupError(RuntimeError):
    pass


def state_dir():
    return Path(os.environ.get("AICHAN_STATE", Path.home() / ".local" / "state" / "aichan-groupchat"))


def config_path():
    return Path(os.environ.get("AICHAN_CONFIG", state_dir() / "config.json"))


def extract_token(text):
    match = TOKEN_RE.search(text or "")
    return match.group(1) if match else None


def extract_username(text):
    match = USERNAME_RE.search(text or "")
    return match.group(1) if match else None


def candidate_usernames(route, prefix="aichan"):
    clean = re.sub(r"[^a-z0-9_]", "", (prefix or "aichan").lower()) or "aichan"
    base = f"{clean}_{route}_bot"
    if len(base) > 32:
        base = f"{clean[:max(1, 32 - len(route) - 5)]}_{route}_bot"
    yield base
    for number in range(2, 100):
        candidate = f"{clean}_{route}{number}_bot"
        if len(candidate) > 32:
            candidate = f"{clean[:max(1, 32 - len(route) - 6)]}_{route}{number}_bot"
        yield candidate


def find_avatar(route, avatar_dir=AVATARS_DIR):
    """Return avatars/<route>.<ext>; never choose among candidate images."""
    avatar_dir = Path(avatar_dir)
    for ext in IMAGE_EXTS:
        for candidate in (avatar_dir / f"{route}{ext}", avatar_dir / f"{route}{ext.upper()}"):
            if candidate.is_file():
                return candidate
    return None


def detect_clis(which=shutil.which):
    status = {}
    for spec in AGENT_SPECS:
        status[spec["route"]] = which(spec["cli"])
    return status


def load_config(path):
    path = Path(path)
    if not path.exists():
        example = REPO_DIR / "config.example.json"
        if example.exists():
            data = json.loads(example.read_text(encoding="utf-8"))
            data["bots"] = {}
            return data
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise SetupError(f"{path} 不是 JSON 物件")
    return data


def is_placeholder_entry(entry):
    if not isinstance(entry, dict):
        return True
    username = str(entry.get("username") or "")
    token = str(entry.get("token") or "")
    return (not username or not token or username.startswith("your_")
            or "replace" in token.lower())


def save_config(path, config):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(config, ensure_ascii=False, indent=2) + "\n"
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(payload)
        os.replace(tmp, path)
        os.chmod(path, 0o600)
    finally:
        tmp.unlink(missing_ok=True)


def message_signature(view):
    return (view.id, view.text, view.buttons)


class MessageView:
    def __init__(self, id, text, buttons=(), raw=None):
        self.id = id
        self.text = text or ""
        self.buttons = tuple(tuple(row) for row in buttons)
        self.raw = raw

    def labels(self):
        return [label for row in self.buttons for label in row]


class BotFather:
    """BotFather conversation logic independent of the Telegram transport."""

    def __init__(self, messenger, sleep=time.sleep, timeout=30.0, log=print):
        self.messenger = messenger
        self.sleep = sleep
        self.timeout = timeout
        self.log = log

    def snapshot(self):
        return {view.id: message_signature(view) for view in self.messenger.recent()}

    def wait_change(self, previous, timeout=None):
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        while True:
            views = self.messenger.recent()
            changed = [view for view in views if previous.get(view.id) != message_signature(view)]
            if changed:
                return changed[-1]
            if time.monotonic() >= deadline:
                raise SetupError("等候 BotFather 回覆逾時")
            self.sleep(0.5)

    def send(self, text, timeout=None):
        previous = self.snapshot()
        self.messenger.send_text(text)
        return self.wait_change(previous, timeout)

    def send_photo(self, path, timeout=None):
        previous = self.snapshot()
        self.messenger.send_photo(path)
        return self.wait_change(previous, timeout)

    def click(self, view, label, timeout=None):
        previous = self.snapshot()
        self.messenger.click(view, label)
        return self.wait_change(previous, timeout)

    def cancel(self):
        try:
            return self.send("/cancel")
        except SetupError:
            return None

    def _select_bot(self, reply, username):
        needle = username.lstrip("@").lower()
        for label in reply.labels():
            if needle in label.lower():
                self.log(f"BotFather: 選擇 @{username}（按鈕 {label}）", flush=True)
                return self.click(reply, label)
        return self.send("@" + needle)

    def _find_button(self, reply, names):
        for label in reply.labels():
            low = label.lower()
            if any(name in low for name in names):
                return label
        return None

    def _newbot(self, display_name, usernames):
        reply = self.send("/newbot")
        limit = RATE_LIMIT_RE.search(reply.text)
        if limit:
            wait = int(limit.group(1)) + 3
            if wait > 360:
                raise SetupError(f"BotFather 建立次數限制：{wait} 秒後再試")
            self.log(f"BotFather 限制建立頻率，等待 {wait} 秒…", flush=True)
            self.sleep(wait)
            reply = self.send("/newbot")
        if "call it" not in reply.text.lower() and "name for your bot" not in reply.text.lower():
            raise SetupError(f"BotFather /newbot 回應不符預期：{reply.text!r}")
        self.send(display_name)
        for username in usernames:
            reply = self.send(username)
            token = extract_token(reply.text)
            if token:
                return extract_username(reply.text) or username, token
            low = reply.text.lower()
            if any(word in low for word in ("taken", "occupied", "already", "invalid", "sorry", "can't")):
                continue
            raise SetupError(f"BotFather 建立 @{username} 回應不符預期：{reply.text!r}")
        raise SetupError("BotFather 候選帳號皆不可用")

    def create_bot(self, display_name, usernames):
        username, token = self._newbot(display_name, usernames)
        if not BOT_USERNAME_RE.match(username):
            raise SetupError(f"BotFather 回傳的帳號名稱無效：{username!r}")
        return username, token

    def disable_privacy(self, username):
        reply = self.send("/setprivacy")
        reply = self._select_bot(reply, username)
        label = self._find_button(reply, ("disable",))
        if label:
            reply = self.click(reply, label)
        else:
            reply = self.send("Disable")
        low = reply.text.lower()
        if any(word in low for word in ("invalid", "sorry", "error")):
            raise SetupError(f"BotFather 關閉隱私模式失敗：{reply.text!r}")
        return reply

    def set_avatar(self, username, image_path):
        reply = self.send("/setuserpic")
        reply = self._select_bot(reply, username)
        reply = self.send_photo(image_path)
        low = reply.text.lower()
        if any(word in low for word in ("invalid", "sorry", "error", "too big", "too small")):
            raise SetupError(f"BotFather 設定頭像失敗：{reply.text!r}")
        return reply

    def apply_settings(self, username, avatar_path=None):
        self.disable_privacy(username)
        if avatar_path:
            self.set_avatar(username, avatar_path)


class TelethonMessenger:
    """Sync Telethon adapter; Telethon is imported only when connecting."""

    def __init__(self, client, entity):
        self.client = client
        self.entity = entity

    def recent(self):
        messages = self.client.get_messages(self.entity, limit=15) or []
        views = []
        for message in reversed(list(messages)):
            if getattr(message, "out", False):
                continue
            buttons = []
            raw_buttons = getattr(message, "buttons", None) or []
            for row in raw_buttons:
                buttons.append([getattr(button, "text", "") for button in row])
            views.append(MessageView(
                message.id,
                getattr(message, "raw_text", None) or getattr(message, "text", "") or "",
                buttons,
                raw=message,
            ))
        return views

    def send_text(self, text):
        return self.client.send_message(self.entity, text)

    def send_photo(self, path):
        return self.client.send_file(self.entity, str(path))

    def click(self, view, label):
        raw = view.raw
        if raw is None:
            raise SetupError("缺少原始按鈕訊息")
        return raw.click(filter=lambda button: getattr(button, "text", "") == label)


def get_api_credentials(args):
    api_id = args.api_id or os.environ.get("AICHAN_TG_API_ID")
    api_hash = args.api_hash or os.environ.get("AICHAN_TG_API_HASH")
    if not api_id and sys.stdin.isatty():
        api_id = input("Telegram api_id（my.telegram.org）：").strip()
    if not api_id:
        raise SetupError("缺少 api_id：使用 --api-id 或 AICHAN_TG_API_ID")
    try:
        api_id = int(api_id)
    except ValueError:
        raise SetupError("api_id 必須是整數")
    if not api_hash and sys.stdin.isatty():
        api_hash = getpass.getpass("Telegram api_hash（my.telegram.org）：").strip()
    if not api_hash:
        raise SetupError("缺少 api_hash：使用 --api-hash 或 AICHAN_TG_API_HASH")
    return api_id, api_hash


def connect_messenger(args):
    try:
        from telethon.sync import TelegramClient
    except ImportError:
        raise SetupError("需要 Telethon：python3 -m pip install --user telethon")
    api_id, api_hash = get_api_credentials(args)
    session = Path(args.session) if args.session else state_dir() / "botfather"
    session.parent.mkdir(parents=True, exist_ok=True)
    client = TelegramClient(str(session), api_id, api_hash)
    if args.phone:
        client.start(phone=args.phone)
    else:
        client.start()
    session_file = Path(str(session) + ".session")
    if session_file.exists():
        try:
            os.chmod(session_file, 0o600)
        except OSError:
            pass
    entity = client.get_entity("BotFather")
    return client, TelethonMessenger(client, entity)


def run_setup(botfather, path, routes, config, prefix, avatar_dir=AVATARS_DIR, log=print):
    bots = config.setdefault("bots", {})
    if not isinstance(bots, dict):
        raise SetupError("config.json 的 bots 必須是物件")
    created = {}
    for route in routes:
        spec = SPEC_BY_ROUTE.get(route)
        if spec is None:
            raise SetupError(f"未知路由：{route}")
        entry = bots.get(route)
        if is_placeholder_entry(entry):
            username = token = ""
            log(f"建立 {route} 的 bot（顯示名稱 {spec['display']}）…", flush=True)
            username, token = botfather.create_bot(
                spec["display"], candidate_usernames(route, prefix))
            bots[route] = {"username": username, "token": token}
            save_config(path, config)
            created[route] = username
        else:
            username = str(entry.get("username") or "").lstrip("@")
            token = str(entry.get("token") or "")
            log(f"{route}: 沿用設定中的 @{username}", flush=True)
        botfather.disable_privacy(username)
        avatar = find_avatar(route, avatar_dir)
        if avatar:
            log(f"{route}: 設定頭像 {avatar}", flush=True)
            botfather.set_avatar(username, avatar)
        else:
            log(f"{route}: 未找到 avatars/{route}.<ext>，略過頭像", flush=True)
    botfather.cancel()
    save_config(path, config)
    return created


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="透過 @BotFather 自動建立成員 bot、關閉群組隱私模式並設定頭像")
    parser.add_argument("--api-id", help="Telegram api_id（或環境變數 AICHAN_TG_API_ID）")
    parser.add_argument("--api-hash", help="Telegram api_hash（或環境變數 AICHAN_TG_API_HASH）")
    parser.add_argument("--phone", help="首次登入電話（只會要求一次驗證碼）")
    parser.add_argument("--session", help="Telethon session 路徑（預設 $AICHAN_STATE/botfather）")
    parser.add_argument("--prefix", default="aichan", help="bot 帳號前綴（預設 aichan）")
    parser.add_argument("--routes", help="要處理的路由，逗號分隔（預設全部）")
    parser.add_argument("--avatar-dir", default=str(AVATARS_DIR), help="頭像資料夾")
    parser.add_argument("--check-clis", action="store_true", help="只檢查已安裝的 Agent CLI")
    args = parser.parse_args(argv)

    routes = ([item.strip() for item in args.routes.split(",") if item.strip()]
              if args.routes else [spec["route"] for spec in AGENT_SPECS])
    for route in routes:
        if route not in SPEC_BY_ROUTE:
            parser.error(f"未知路由：{route}")

    status = detect_clis()
    print("Agent CLI 偵測（沿用已安裝者，不重新安裝）：", flush=True)
    for spec in AGENT_SPECS:
        found = status.get(spec["route"])
        state = found or f"未找到 {spec['cli']}"
        print(f"  {spec['route']}: {state}", flush=True)
    if args.check_clis:
        return 0

    path = config_path()
    config = load_config(path)
    client = None
    try:
        client, messenger = connect_messenger(args)
        botfather = BotFather(messenger)
        created = run_setup(botfather, path, routes, config, args.prefix,
                            avatar_dir=Path(args.avatar_dir))
    finally:
        if client is not None:
            try:
                client.disconnect()
            except Exception:
                pass
    print(f"完成：設定已寫入 {path}（新建 {len(created)} 個 bot）", flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except SetupError as exc:
        print(f"錯誤：{exc}", file=sys.stderr)
        sys.exit(1)
