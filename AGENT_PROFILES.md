# Agent 人設名冊

公開版人設依社群普遍公認的 AI 娘二創形象整理，於各檔註明出處；只保留公開的外觀、口癖與角色定位，不包含私人設定。實際使用時可再改成自己的成員與角色；每位成員的人設檔放在 `profiles/<人設名稱>.persona.md`，第一行使用 `## 顯示名稱 (路由)` 格式。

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
- 人設檔以公開社群公認形象為主（萌娘百科相關條目、ZipZipPipe／胖次狐 AI 娘二創等），可依需要替換成自己的設定。
