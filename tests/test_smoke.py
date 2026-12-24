import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import chatroom  # noqa: E402


class ReplyProtocolTests(unittest.TestCase):
    def test_trailing_meta_is_parsed(self):
        data = chatroom.parse_group_reply('收到，馬上去查。\n<meta>{"next":"5m"}</meta>')
        self.assertEqual(data["type"], "send")
        self.assertEqual(data["text"], "收到，馬上去查。")
        self.assertEqual(data["next"], "5m")

    def test_empty_meta_is_skip(self):
        data = chatroom.parse_group_reply("<meta>{}</meta>")
        self.assertEqual(data["type"], "skip")

    def test_legacy_json_shell_is_not_a_reply_body(self):
        body, reason = chatroom.plain_reply_body('{"say": "hello"}')
        self.assertEqual(body, "")
        self.assertTrue(reason)

    def test_continue_issue_meta_field(self):
        data = chatroom.parse_group_reply('收到。\n<meta>{"continue_issue":true}</meta>')
        self.assertEqual(data["text"], "收到。")
        self.assertTrue(data["continue_issue"])

    def test_legacy_continue_marker_is_stripped(self):
        clean, found = chatroom.strip_continue_issue("收到。@@CONTINUE_ISSUE")
        self.assertEqual(clean, "收到。")
        self.assertTrue(found)
        buffer = chatroom.SentenceStreamBuffer()
        self.assertEqual("".join(buffer.feed_sentences("收到。@@CONTINUE_ISSUE")), "收到。")


class GeminiPersonaTests(unittest.TestCase):
    def test_all_gemini_models_share_one_persona(self):
        note, profiles = chatroom.read_agent_profiles()
        self.assertEqual(sorted(profiles), ["claude", "codex", "deepseek", "gemini", "qwen"])
        self.assertEqual(chatroom.persona_path("gemini"), chatroom.persona_path("hydrogen"))
        self.assertEqual(chatroom.persona_path("gemini"), chatroom.persona_path("neon"))
        self.assertEqual(chatroom.persona_path("gemini"), chatroom.persona_path("carbon"))
        self.assertEqual(chatroom.chat_persona("hydrogen", note, profiles),
                         chatroom.chat_persona("gemini", note, profiles))


class ReplyContextTests(unittest.TestCase):
    def test_reply_line_includes_parent_excerpt(self):
        now = chatroom.now_jst()
        parent = {"id": 1, "created_at": now, "sender": "owner",
                  "sender_display": "主人", "content": "x" * 100}
        reply = {"id": 2, "created_at": now, "sender": "claude",
                 "sender_display": "Claude", "content": "好"}
        line = chatroom.format_group_line(reply, parent)
        self.assertIn("回覆 主人：" + "x" * 80 + "…", line)

    def test_missing_nickname_file_is_skipped(self):
        old = chatroom.NICKNAME_DIR
        try:
            with tempfile.TemporaryDirectory() as tmp:
                chatroom.NICKNAME_DIR = Path(tmp)
                self.assertEqual(chatroom.load_nicknames().get("claude"), "claude")
        finally:
            chatroom.NICKNAME_DIR = old


class ChatroomStorageTests(unittest.TestCase):
    def test_send_and_read_local_chat_without_telegram(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = {
                "owner_id": 123,
                "group_chat_id": -100999,
                "bots": {},
            }
            room = chatroom.Chatroom(Path(tmp), config=config, async_reply=False)
            try:
                sent = room.send("deepseek", "測試訊息", host="test-host")
                self.assertTrue(sent["ok"])
                stored = room.get_message(sent["id"])
                self.assertEqual(stored["content"], "測試訊息")
                self.assertEqual(stored["sender"], "deepseek")
                history = room.history(limit=5)
                self.assertEqual(len(history), 1)
                inbox = room.inbox("claude", limit=5, peek=True)
                self.assertTrue(inbox["ok"])
            finally:
                room.close()

    def test_group_search_and_read_cursor(self):
        with tempfile.TemporaryDirectory() as tmp:
            room = chatroom.Chatroom(Path(tmp), config={"owner_id": 123, "group_chat_id": -100999})
            try:
                room.send("claude", "alpha keyword", host="test-host")
                room.send("codex", "beta note", host="test-host")
                lines = chatroom.group_search(Path(tmp), query="keyword")
                self.assertEqual(len(lines), 1)
                self.assertIn("alpha keyword", lines[0])
                room.inbox("deepseek", peek=False)
                inbox = room.inbox("deepseek", peek=True)
                self.assertEqual(inbox["messages"], [])
            finally:
                room.close()


if __name__ == "__main__":
    unittest.main()
