# 成員頭像

把各成員的頭像放在這裡，檔名為 `<route>.<ext>`，`<route>` 對應 `claude`、`codex`、`deepseek`、`gemini`、`qwen`，副檔名可用 `.jpg`、`.jpeg`、`.png` 或 `.webp`。

`setup_bots.py` 會把對應圖片設定為該成員 bot 的 Telegram 頭像；找不到精確檔名時略過該成員，不會自行挑選其他候選圖。
