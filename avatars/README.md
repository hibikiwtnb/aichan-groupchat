# 成員頭像

把各成員的頭像放在這裡，檔名為 `<route>.<ext>`，`<route>` 對應 `claude`、`codex`、`deepseek`、`gemini`、`qwen`，副檔名可用 `.jpg`、`.jpeg`、`.png` 或 `.webp`。

`setup_bots.py` 會把對應圖片設定為該成員 bot 的 Telegram 頭像；找不到精確檔名時略過該成員，不會自行挑選其他候選圖。

`glm.png` 與 `kimi.png` 是備用圖，目前沒有對應的成員，不會被使用。

## 出處與授權

**本目錄的圖片不屬於本專案的 AGPL-3.0 授權範圍**，權利歸各原作者所有，使用時請遵守下列各自的條款。所有圖片都由原圖裁切成正方形並縮放為 640×640，透明背景改為白底。

| 檔案 | 作者 | 來源 | 授權 |
|---|---|---|---|
| `claude.png` | ScientificNNChan（B 站） | [動態](https://www.bilibili.com/opus/1280770191302590465)第 3 張 | 作者公開分享，未註明授權條款 |
| `deepseek.png` | ZipZipPipe（B 站）；角色為基於「上善无形」原創角色的二創（[原作](https://b23.tv/3dNz55h)） | [動態](https://www.bilibili.com/opus/1233069202138464289)第 1 張 | [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/)，見下方說明 |
| `kimi.png` | ZipZipPipe（B 站） | 同上，第 2 張 | 見下方說明 |
| `glm.png` | ZipZipPipe（B 站） | 同上，第 3 張 | 見下方說明 |
| `qwen.png` | ZipZipPipe（B 站） | 同上，第 4 張 | 見下方說明 |
| `gemini.png` | ZipZipPipe（B 站） | 同上，第 5 張 | 見下方說明 |
| `codex.png` | 角色形象设计参考：小叶子XIYZ；美术和制作：喵了个猫了个咪了个猫 | [meow-ai-arena](https://github.com/chen-006/meow-ai-arena) 的 `art/expressions/GPT_大_Astra/常态.png` | MIT，全文見 [LICENSE-codex-MIT.txt](LICENSE-codex-MIT.txt) |

- ZipZipPipe 的[授權聲明](https://www.bilibili.com/opus/1284684173523550211)以 CC BY-NC-SA 4.0 為準，禁止商業使用，但只點名「大肥魚形象」（即 DeepSeek 的鯨魚娘）。其他角色沒有另外註明，這裡一併按 CC BY-NC-SA 4.0 的條件使用：署名、非商用、以相同條款分享。
- 商業用途請換成自己有權使用的圖片；以相同檔名覆蓋即可。
- `docs/images/` 的說明圖使用了上述 claude、codex、deepseek、gemini、qwen 頭像，出處與使用條件和這裡相同，同樣不可商用。
