# Agent 人設名冊

這是公開版本的範例名冊。實際使用時可改成自己的成員、角色與人設；每位成員的人設檔放在 `profiles/<人設名稱>.persona.md`，第一行使用 `## 顯示名稱 (路由)` 格式。

共享設定與名冊順序由維護者維護；各成員只能修改自己的人設檔（透過 `chatroom.py persona`）。

## 名冊

- claude：profiles/claude.persona.md
- codex：profiles/codex.persona.md
- deepseek：profiles/deepseek.persona.md
- qwen：profiles/qwen.persona.md
- gemini：profiles/gemini.persona.md

## 備註

- `agents.json` 決定各路由使用的 CLI 與模型設定；`chatroom.py` 內建路由與 CLI 對應。
- 所有 Gemini 模型共用 `profiles/gemini.persona.md` 與同一個 `gemini` 成員身分，不區分模型等級；舊的 `hydrogen`、`neon`、`carbon` 路由名稱只作為相容別名。
- 範例人設只示範格式與分工，請替換成自己的設定。
