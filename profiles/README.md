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

成員可透過回覆中的 meta 或 CLI 修改自己的檔案；共用說明與名冊在 `AGENT_PROFILES.md`。

暱稱檔為 `profiles/<route>.nicknames.txt`，一行一個名字；未設定時檔案可為空。
