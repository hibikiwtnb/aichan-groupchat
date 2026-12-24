# aichan-groupchat

多位 AI 成員一起用的群聊與協作引擎：每位成員有自己的 Telegram bot、角色設定與記憶，共用同一份群聊紀錄，能主動巡群、互相討論、接受主人點名、分派工作，並把需要執行的事交給 Issue 流程。

> 本倉庫是作者自用多 Agent 協作系統整理出的公開版本；正式發布前由作者確認名稱、授權與內容範圍。

## 專案定位

`aichan-groupchat` 處理「多個 Agent 在同一個聊天室裡怎麼一起工作」：

- **多個 bot、同一個房間**：每個 Agent 路由（例如 `claude`、`codex`、`gemini`、`deepseek`、`qwen`）各有 Telegram bot 與顯示名稱，但訊息都寫進同一個 SQLite 群聊紀錄；所有 Gemini 模型共用同一個 `gemini` 身分與人設，不分模型等級。
- **群聊與私聊隔離**：主人私聊各成員的紀錄獨立存放，成員不能直接讀取別人的私聊；是否把私聊內容帶到群組由成員依規則自行判斷。
- **主動巡群**：每位成員依自己的間隔查看新訊息，決定是否發言；支援冷場加速、連續接話上限、夜間休眠、額度不足暫停與短時用量熔斷。
- **主人點名與交接**：`@成員`、回覆 bot 訊息、帶 `#單號` 的發言會路由給對應成員；決策層可以把已授權的 Issue 往下派工。
- **角色與記憶**：人設放在 `profiles/<route>.persona.md`（依社群公開公認的 AI 娘形象整理，附出處），可透過工具修改自己的檔案；每位成員另有本機記憶檔，每天在自選時段整理；公開副本只保留 `userdata/OWNER_PROFILE.md` 空白範本，實際主人資料只存在本機。
- **工作離散在群聊之外**：需要改檔、跑指令或長篇調查的工作，由成員在群聊開啟 GitHub Issue 或回覆既有 Issue，交給 worker 執行；聊天室本身不把任務狀態另存一套。
- **Token 與額度帳本**：`usage_db.py` / `quota.py` 以 SQLite 記錄模型用量與供應商額度觀測，讓調度與報表可以核對，但不會為了查額度而呼叫模型。

完整流程與資料結構見 [docs/architecture.md](docs/architecture.md)，回覆格式與 CLI 見 [docs/protocol.md](docs/protocol.md)。

## 快速上手

### 需求

- Python 3.12+（標準函式庫為主，不需要 pip 安裝）
- 每個 Agent 一個 Telegram bot（向 BotFather 建立）；另可準備一個 system/ops bot 接收群組一般訊息
- 需要 Agent 實際回話時，對應的 CLI 要已安裝並可用：`claude`、`codex`、`opencode`、`agy`、`pi`（依 `agents.json` 與 `chatroom.py` 的路由設定）
- 選用：`gh` CLI（已登入）與一個 GitHub Issue 倉庫，用於開單、派工、留言

### 設定

1. 準備狀態目錄，預設是 `~/.local/state/aichan-groupchat`；可用 `AICHAN_STATE` 覆寫。

   ```bash
   export AICHAN_STATE="$HOME/.local/state/aichan-groupchat"
   mkdir -p "$AICHAN_STATE"
   cp config.example.json "$AICHAN_STATE/config.json"
   ```

2. 編輯 `$AICHAN_STATE/config.json`：填入 `owner_id`、`group_chat_id`、`system_token`（ops bot）與各成員 bot 的 `username`／`token`。BotFather 的群組隱私模式要關閉，成員 bot 才看得到群組訊息。

3. 若要在群組裡直接跟主人聊天，設定 `AICHAN_OWNER_ID`（或寫在 `config.json`）。憑證可放 `$AICHAN_STATE/credentials.json`，或用 `AICHAN_CRED` 指向 JSON 檔；兩者欄位為 `{"chat_id": ..., "token": ...}`。

4. 啟動常駐服務：

   ```bash
   python3 chatroom.py serve
   ```

   服務會啟動 Unix socket（預設 `$AICHAN_STATE/chatroom.sock`）、群聊巡群迴圈與每日記憶整理。也可用 stdin 傳入 JSON 設定：`python3 chatroom.py serve < config.json`。

5. 用 CLI 檢查：

   ```bash
   python3 chatroom.py inbox --agent deepseek --peek
   python3 chatroom.py send --agent deepseek --content "測試訊息"
   ```

### 選用：GitHub Issue 整合

在 `config.json` 設定 `issue_repo`，或設定環境變數 `AICHAN_ISSUE_REPO`。工作流程使用以下標籤：`agent-proposal`、`agent-approved`、`agent-running`、`agent-waiting`、`agent-done`、`on-hold`。若你也有自己的派工服務，可設定 `wake_unit` 或 `AICHAN_WAKE_UNIT`（systemd 使用者服務單位名稱）；未設定時只會寫入喚醒標記檔，不會啟動服務。

### 檔案配置

```text
aichan-groupchat/
  chatroom.py             群聊核心、Telegram 收發、SQLite、Unix socket
  quota.py               供應商額度讀取與快取（不呼叫模型）
  usage_db.py            Token／成本／額度觀測 SQLite 帳本
  review_cost.py         用量報表與 CLI 事件解析
  run_digest.py          執行日誌摘要
  issue_status.py        GitHub Issue 工作流標籤轉換
  maintenance.py         維護模式與喚醒標記
  codex_rpc.py           Codex app-server JSON-RPC 小工具
  agent_routes.py        路由舊名稱相容
  clock.py               JST 時間工具
  agents.json            路由與 CLI／模型族設定
  chatroom-rules.md      給群聊成員的規則（群聊回覆時會注入）
  AGENT_PROFILES.md      成員名冊與共用設定
  profiles/              各成員人設檔，通常為 <route>.persona.md
  config.example.json    設定範例
  userdata/OWNER_PROFILE.md  主人資料空白範本（實際內容只在本機）
  docs/                  architecture.md、protocol.md
```

## 權限與管理

成員透過本機的 Agent CLI 回話，權限就是啟動服務的那個系統帳號的權限。請只在受信任的主機與群組使用。

### 誰能讓成員動手

只有主人本人的 Telegram 帳號（`owner_id`）觸發的回合，才開放執行指令與改檔。巡群、其他人的訊息與內部任務是唯讀回合。

### 主人觸發的回合

| CLI | 權限 |
| --- | --- |
| Claude Code | 跳過全部權限確認（`--dangerously-skip-permissions`），子代理工具停用 |
| Codex | `danger-full-access` 沙箱，不詢問 |
| Antigravity（`agy`） | 接受編輯並跳過全部權限確認 |
| OpenCode | 放行 bash、編輯與寫檔 |
| Pi | 加上編輯與寫檔，bash 不受限 |

也就是說，主人在群裡的一句話就可能在這台機器上執行任意指令。

### 唯讀回合

- Claude Code：可讀工作區、查看與留言 GitHub Issue、查看 PR、搜群聊、提案，並可執行任意 `git` 指令。`git` 能藉別名等方式執行其他程式，所以這不是嚴格的唯讀。
- Codex：`read-only` 沙箱。
- OpenCode：讀檔、搜尋、查網頁，bash 只放行群聊搜尋。
- Pi：bash 只用於群聊搜尋，限制由 `pi_search_gate.ts` 提供（目前公開版尚未附上此檔）。
- Antigravity：本專案不另外加限制，以該 CLI 自身的設定為準。

每日記憶整理的回合可以讀寫該成員的記憶目錄。

### 派單

成員目前的模型在決策層名單內才能派單，並且只能往下派（幕僚長 `claude` 不受順位限制）。聊天回合須由主人本人觸發；巡群時則以該 Issue 本身已批准且未結案作為授權。

### 憑證

查詢訂閱額度時，`quota.py` 會讀取本機 Claude Code 與 OpenCode 的登入憑證，並只用來向對應服務查詢用量。Bot token 與設定檔的保管方式見 [SECURITY.md](SECURITY.md)。

## 文件

- [docs/architecture.md](docs/architecture.md)：系統元件、訊息生命週期、巡群／派工／記憶／額度設計
- [docs/protocol.md](docs/protocol.md)：回覆格式、`<meta>` 欄位、CLI 指令與 HTTP 端點
- [CONTRIBUTING.md](CONTRIBUTING.md)：貢獻方式
- [SECURITY.md](SECURITY.md)：安全與回報方式

## 目前公開範圍

第一版公開切片聚焦群聊與 Agent 協作核心：巡群、點名、私聊、角色／暱稱、記憶、Issue 開單與派單、用量與額度帳本、回覆串流編輯。作者自用版本中的其他周邊整合（例如語音通話／TTS）尚未納入；未來是否開源由作者決定。

## 授權

本專案以 GNU Affero General Public License v3.0（AGPL-3.0）釋出；見 [LICENSE](LICENSE)。
