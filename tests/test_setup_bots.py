import json
import os
import stat
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import setup_bots  # noqa: E402

TOKEN = "123456:" + "A" * 35


class FakeBotFather:
    """Emulates the BotFather Bot API flow used by setup_bots.BotFather."""

    def __init__(self, taken=()):
        self.messages = []
        self.next_id = 1
        self.taken = set(taken)
        self.bots = {}
        self.created = []
        self.privacy = {}
        self.avatars = {}
        self.state = None
        self.pending_username = None
        self.selected = None

    def push(self, text, buttons=()):
        view = setup_bots.MessageView(self.next_id, text, buttons)
        self.next_id += 1
        self.messages.append(view)
        return view

    def recent(self):
        return list(self.messages)

    def _bot_buttons(self):
        return [[f"@{name}" for name in sorted(self.bots)] or ["@none"]]

    def send_text(self, text):
        if text == "/cancel":
            self.state = None
            self.push("OK. Operation cancelled.")
        elif text == "/newbot":
            self.state = "awaiting_name"
            self.push("Alright, a new bot. How are we going to call it? Please choose a name for your bot.")
        elif self.state == "awaiting_name":
            self.pending_username = text
            self.state = "awaiting_username"
            self.push("Good. Now let's choose a username for your bot. It must end in `bot`.")
        elif self.state == "awaiting_username":
            if text in self.taken or text in self.bots:
                self.push("Sorry, this username is already taken. Please try something different.")
            else:
                self.bots[text] = TOKEN
                self.created.append((self.pending_username, text))
                self.state = None
                self.push(f"Done! Congratulations on your new bot. You will find it at t.me/{text}. "
                          f"Use this token to access the HTTP API: {TOKEN}")
        elif text == "/setprivacy":
            self.state = "privacy_bot"
            self.push("Choose a bot to change group messages settings.", self._bot_buttons())
        elif text.startswith("@") and self.state in ("privacy_bot", "pic_bot"):
            self._select(text)
        elif text == "Disable" and self.state == "privacy_action":
            self.privacy[self.selected] = "disabled"
            self.state = None
            self.push(f"Success! The privacy mode is disabled for @{self.selected}.")
        elif text == "/setuserpic":
            self.state = "pic_bot"
            self.push("Choose a bot to change its profile photo.", self._bot_buttons())
        else:
            raise AssertionError(f"unexpected send: {text!r}")

    def _select(self, label, view=None):
        username = label.lstrip("@")
        self.selected = username
        if self.state == "privacy_bot":
            self.state = "privacy_action"
            self.push(f"Choose what to do with @{username}", [["Enable", "Disable"]])
        elif self.state == "pic_bot":
            self.state = "awaiting_photo"
            self.push("OK, send me the photo of your bot.")
        else:
            raise AssertionError(f"unexpected select in state {self.state}")

    def click(self, view, label):
        if self.state in ("privacy_bot", "pic_bot"):
            self._select(label, view)
        elif self.state == "privacy_action" and label == "Disable":
            self.privacy[self.selected] = "disabled"
            self.state = None
            self.push(f"Success! The privacy mode is disabled for @{self.selected}.")
        else:
            raise AssertionError(f"unexpected click {label!r} in {self.state}")

    def send_photo(self, path):
        if self.state != "awaiting_photo":
            raise AssertionError(f"unexpected photo in {self.state}")
        self.avatars[self.selected] = str(path)
        self.state = None
        self.push("Success! Profile photo updated.")


class SetupBotTests(unittest.TestCase):
    def test_extract_token_and_username(self):
        text = f"Done! t.me/aichan_claude_bot\nUse this token: {TOKEN}"
        self.assertEqual(setup_bots.extract_token(text), TOKEN)
        self.assertEqual(setup_bots.extract_username(text), "aichan_claude_bot")

    def test_avatar_uses_exact_route_file_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            (folder / "claude-a.jpg").write_bytes(b"candidate")
            self.assertIsNone(setup_bots.find_avatar("claude", folder))
            target = folder / "codex.png"
            target.write_bytes(b"final")
            self.assertEqual(setup_bots.find_avatar("codex", folder), target)

    def test_detect_clis_reuses_existing_paths(self):
        paths = {"claude": "/bin/claude", "opencode": "/bin/opencode"}
        status = setup_bots.detect_clis(which=lambda name: paths.get(name))
        self.assertEqual(status["claude"], "/bin/claude")
        self.assertEqual(status["deepseek"], "/bin/opencode")
        self.assertIsNone(status["codex"])

    def test_creates_bot_sets_privacy_and_avatar_and_writes_config(self):
        fake = FakeBotFather(taken={"aichan_codex_bot"})
        botfather = setup_bots.BotFather(fake, sleep=lambda _: None, timeout=1)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.json"
            avatar_dir = root / "avatars"
            avatar_dir.mkdir()
            (avatar_dir / "codex.jpg").write_bytes(b"jpg")
            config = {"owner_id": 42, "bots": {}}
            created = setup_bots.run_setup(
                botfather, config_path, ["codex"], config, "aichan",
                avatar_dir=avatar_dir, log=lambda *a, **k: None)
            self.assertEqual(created, {"codex": "aichan_codex2_bot"})
            saved = json.loads(config_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["owner_id"], 42)
            self.assertEqual(saved["bots"]["codex"]["username"], "aichan_codex2_bot")
            self.assertEqual(saved["bots"]["codex"]["token"], TOKEN)
            self.assertEqual(fake.privacy["aichan_codex2_bot"], "disabled")
            self.assertEqual(fake.avatars["aichan_codex2_bot"], str(avatar_dir / "codex.jpg"))
            self.assertEqual(stat.S_IMODE(config_path.stat().st_mode), 0o600)
            self.assertEqual(fake.created[0][0], "Codex")

    def test_existing_bot_is_reused_and_placeholders_are_created(self):
        fake = FakeBotFather()
        botfather = setup_bots.BotFather(fake, sleep=lambda _: None, timeout=1)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config_path = root / "config.json"
            config = {"bots": {
                "claude": {"username": "my_claude_bot", "token": "999999:" + "B" * 35},
                "codex": {"username": "your_codex_bot", "token": "123456:replace"},
            }}
            created = setup_bots.run_setup(
                botfather, config_path, ["claude", "codex"], config, "aichan",
                avatar_dir=root / "missing-avatars", log=lambda *a, **k: None)
            self.assertEqual(list(created), ["codex"])
            self.assertEqual(config["bots"]["claude"]["username"], "my_claude_bot")
            self.assertNotIn("my_claude_bot", [name for _, name in fake.created])
            self.assertIn("aichan_codex_bot", fake.bots)
            self.assertEqual(fake.privacy["my_claude_bot"], "disabled")
            self.assertEqual(fake.privacy["aichan_codex_bot"], "disabled")

    def test_load_config_without_file_uses_example_with_empty_bots(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = setup_bots.load_config(Path(tmp) / "config.json")
            self.assertEqual(config["bots"], {})
            self.assertIn("owner_id", config)


if __name__ == "__main__":
    unittest.main()
