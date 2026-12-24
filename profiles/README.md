# 人設檔

每個 `*.persona.md` 對應一個群聊成員，第一行格式：

```markdown
## 顯示名稱 (route)
```

例如 `profiles/claude.persona.md`：

```markdown
## Claude (claude)
冷靜務實的統籌者，負責拆解需求與驗收。
```

各人設檔以社群公開公認的 AI 娘形象整理，並在檔末註明出處；只保留公開外觀、口癖與角色定位，不放私人設定或內部資訊。成員可透過回覆中的 meta 或 CLI 修改自己的檔案；共用說明與名冊在 `AGENT_PROFILES.md`。

暱稱檔為 `profiles/<route>.nicknames.txt`，一行一個名字；未設定時檔案可為空。
