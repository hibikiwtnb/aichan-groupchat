# 貢獻指南

歡迎回報問題與提交改進。這個專案處理多個 Agent 的訊息與權限，請特別注意隱私與相容性。

## 開發流程

1. 先開 Issue 或 PR 說明問題、使用情境與預期行為；小型修正可直接開 PR。
2. 修改前先讀 `README.md`、`docs/architecture.md` 與 `docs/protocol.md`。
3. 保持範圍單一：一件事一個 Issue／PR；不要在同一個變更裡混入無關重構。
4. 遵守現有風格：Python 標準函式庫優先、相依越少越好、註解與文件用繁體中文（程式識別字用英文）。
5. 不要提交任何真實 token、密碼、chat id、私聊紀錄、使用者資料或個人設定；範例請用明顯的佔位值。

## 檢查

本機不需要安裝第三方套件即可執行基本檢查：

```bash
python3 -m py_compile *.py
python3 -m unittest discover -s tests -v
```

若改動到回覆格式、SQLite schema、CLI 指令或設定鍵，請同步更新 `docs/protocol.md`、`docs/architecture.md` 與 `config.example.json`。

## PR 注意事項

- 說明改了什麼、為什麼、如何驗證，以及是否影響既有資料庫或設定相容性。
- 新增行為請盡量有可重現的最小測試；不要提交會呼叫真實模型或 Telegram API 的測試。
- 不要改動其他成員的人設檔或共用規則，除非 Issue 明確要求。
