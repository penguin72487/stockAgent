# 面板服務的空間與延遲：2026-11-16 現況及實作計畫

## 邊界

「現有配置量」不是「服務最低需求」，也不是可刪空間。C 的 WSL ext4、Windows
C 實體 backing、E 工作卷及 D 冷庫分開計算。`artifacts/live`、`artifacts/cache`、
`artifacts/operations` 和 `/srv/stockagent-live` 是 `service_data` 的相同 inode
或已登錄相容別名，不能重複相加。跨根 hardlink 亦可能共用位元組；以下每根的
`du -x -B1` 是非原子區間觀測，未證明唯一可回收量。

在 01:06～01:18 CST，C 的 WSL guest 可用約 1.02 TB，Windows C 實體可用
約 156 GB（正式 storage monitor 的 01:09 觀測）；D 約 491 GB、E guest 約
315 GB。guest 刪檔不保證 Windows VHDX 立刻縮小，容量 admission 應看實體
backing。正式 C 全域 census 仍在掃描，當時 `roots_completed=1/14`，不能用其
暫定分類當完成清冊。本輪自行啟動的重複全量 `du` 在發現正式 owner 後終止，
改用它的收據和下列小範圍掃描。

| C 路徑（正規 inode） | 當前配置量 | 分類與證據邊界 |
| --- | ---: | --- |
| `service_data/cache` | 247.24 GB | 衍生熱快取；分鐘實體 186.17 GB、Factorized cash 25.00 GB、completed forward 13.56 GB、另有 v8／Factorized／來源快取 |
| `service_data/live` | 220.80 GB | 含正式帳本、資料監測及大量舊模擬／修復候選；不可全算現行服務需求 |
| `service_data/stockagent-live` | 147.77 GB | 相容別名 `/srv/stockagent-live`；包含其他當前／歷史服務資料，尚未逐讀者歸屬 |
| `service_data/operations` | 132.07 GB | 操作收據／候選；相容 `artifacts/operations`，並非靜態網站資產 |
| `artifacts/live_signals` | 48.51 GB | 其中七個啟用當沖模式輸出約 44.65 GB；完整歷史／逐版輸出不等於七個最新指標 |
| `artifacts/benchmarks` | 0.37 GB | 工程證據，非面板執行熱路徑 |
| `services` | 0.003 GB | 網頁／服務原始資產，不含 Python runtime、模型、帳本 |

上述 GB 為十進位。凌晨以多根目錄一起掃得的「當沖目錄 10.61 GB」與
後來的單根量測不一致；跨根硬連結去重會受掃描順序影響，而該舊數字
**不可當作完整當沖配置量**，不以未證實的單一原因解釋差額。
11:39 對當沖目錄單獨做 `du -sx -B1` 為 **159.28 GB**；其中
`signals.jsonl` 一檔的邏輯大小 138.90 GB，實際已配置區塊約 138.90 GB、
`nlink=2`，最後修改為 11/13 13:18；`opening_source_repair_latency.jsonl`
約 8.74 GB、`nlink=2`，今天仍在增長。這些檔案的第二名稱是
`artifacts/live/tw_day_trade_simulation/` 的同一 inode，不能重複相加，
也不能把移除一個名稱視作回收。期貨模擬目錄約 9.53 GB、資料監測約 4.49 GB，
但「服務必需」仍需由現行 model/config、source、FD/mmap、pin 和獨立恢復收據
逐項核對。僅憑目錄名稱或 HTTP 200 不能推導最低空間。

正式 storage monitor 在 01:45 CST 的**未完成全域掃描**中，已掃完的
`service_data` 分支按硬連結 inode 一次計量為約 708.73 GB；其中 cache
247.24 GB、live 189.15 GB、stockagent-live 147.77 GB、operations
123.31 GB。這比逐根 `du` 加總可靠，但仍包含歷史候選／操作收據，
不含 `artifacts/live_signals` 等旁支，也尚未通過所有來源與讀者 gate；
不能把 708.73 GB 說成面板的最低需求或可回收量。

七個已啟用當沖模式的實際 live-output 目錄合計約 44.65 GB，七個選定的
`checkpoint_best.pt` 本體合計僅 39.32 MB；體積主要是逐版輸出，不是模型權重。
上述 44.65 GB 是完整目錄配置量，不等於今日訊號所需，也不表示可刪歷史。
`service_data/stockagent-live/data_tw_public` 約 89.57 GB，其餘舊 gap-repair
來源根仍需獨立來源及讀者稽核，不以名稱認定退役。
11:39 新量測：整個 `artifacts/live_signals` 48.96 GB、
`service_data/cache/live_signal_panels` 2.96 GB；這些是配置量，
不是附加於當沖目錄的獨立必要容量，仍需逐 inode 與正式讀者歸屬。
單取 `signals.jsonl` 最後 1,000 行做無落地診斷，原文 3,979,132 bytes、
`gzip -1` 串流後 173,021 bytes；這只說明尾段有高度重複，
**不能**將 95.7% 比例套用到全 138.90 GB，也不能直接壓縮熱帳本。
要同時加快讀取與節省實體空間，須先讓所有讀者使用有 generation／
完整雜湊的逐日不可變分片與 bounded 最新日索引，再驗證重播、
損益與故障恢復，最後由正式 owner 對舊 inode 做受控退休。

## 第一性原理與執行順序

空間成本＝活躍的唯一來源／模型／帳本＋服務讀模型＋保留的恢復版本＋
可重建的暫存／快取；網站等待＝來源或磁碟讀取＋解析／計算＋序列化／傳輸＋
瀏覽器呈現。要同時改善兩者，應先消除**重複物理工作**，不減少觀測資料、
跳過校驗、改價格／成交語義或把慢讀移到下一個頁面。

1. 固定面板工作量：列出七模式及 TAIFEX、資料監測、公網 gateway 的載入版本、
   服務讀者、最新／歷史端點和來源。以 `st_blocks`、`dev:inode`、硬連結、
   FD/mmap、產生者與正式 publication/retirement 生命週期區分現用與歷史。
   測冷／暖 API、首屏、明細、每分鐘更新與冷重啟；不把共用 cache 命中當冷讀。
2. 先試既有的分鐘 session、completed-forward 內容共用 owner：新的完整 SHA
   dry-run → 精確候選 → process／writer 鎖和 source／manifest 驗證 →
   原 ABI 讀回與 A/B latency → 必要時 apply。候選為零時不執行 apply。
3. 對大型監測／訊號歷史，先找每次真正新增的日期、模式、版本與列。
   提供完整資料的逐日不可變分片和 bounded latest-session read model；
   原始歷史、缺口、時鐘、帳本及 source receipts 不丟。讀者先部署、固定
   generation/ABI 驗收，寫者再切換。新 schema 要保留對舊檔的讀取／恢復。
4. 實際回收必須由既有 owner 對**精確檔名**完成 fixed D／NAS 或其他適用的
   原值恢復、當前 source/consumer/pin/lease、FD/mmap、同步與 quarantine
   gate；回報最終 link 釋放的 allocated bytes。不能把 E 搬移、壓縮率、
   metadata 盤點或 `du` 差異當回收證據。
5. 逐項驗收：完整 JSON／Parquet 欄位及數值、訊號／帳本 SHA、最新與歷史頁面
   完整性、跨 390／768／1366／2560 px、0～100% 開盤完成度及網站呈現；
   用同一工作量與原生版本比較 cold/warm p50/p95、寫入 bytes、實體配置量
   和冷啟動。性能變慢、資料缺證或 scope 不完整就不提升。

本輪第一個原生 dry-run 已證實：分鐘快取 22 個已提交 generation 與 completed
forward 1,418 個已提交 key 的**新可共享群組均為 0**。五個未完成分鐘
generation、九個缺收據 forward 檔保留，不執行無效的去重 apply。這只排除
該兩種 byte-identical 重複候選；其他保留成本和寫者增量仍待查。

## 已實作的增量寫入優化（尚未受控提升）

`opening_source_repair_latency.jsonl` 在真實尾端 100 筆紀錄中，官方交易清冊
的完整 JSON 每筆重複；它本身約 34.22 KB，100 筆便重複約 3.42 MB。
新 `stockagent/live/opening_repair_journal.py` 對**具正式官方清冊契約**的
重複欄位使用獨立、耐久、SHA-256 內容定址的物件，紀錄只存引用；
`expand_attempt` 先核對長度和雜湊才還原原 JSON 值。清冊版本改變會產生
新物件；舊 inline 行照常可讀；物件儲存出錯則退回完整 inline 行並記錯誤類型。
當執行環境缺少已驗證較快的 `msgspec`，保留原完整行路徑，不啟用較慢的優化。
最新完整 `opening_source_repair.json`、原有日誌、帳本和來源一律不修改。

`scripts/benchmark_opening_repair_journal.py` 以真實日誌尾端 100 筆、ABBA
順序、每路 8 次、每筆仍 fsync 的隔離暫存測試：原寫入 6,610,944 bytes
配置／104.421 ms 中位數；引用寫入 3,239,936 bytes／77.024 ms，
配置量減少 51.0%、該步驟約快 26.2%。這是**新增日誌的預估方向**，
不是舊檔立即縮小，也不是開盤訊號或公網端到端速度承諾。正式
`stockagent-data gc --dry-run` 為 0 個可回收候選；另外試過的熱路徑壓縮
寫入約慢十倍，故未採用。要回收既有 8.37 GB，需原帳本／硬連結、
獨立恢復與受控 reader cutover 的另一輪驗證。
11:36 對今天更新的尾端 100 筆重測，同工作量原格式配置
7,294,976 bytes／中位 133.829 ms；引用格式 3,923,968 bytes／
105.672 ms，少 46.2% 配置、少 21.0% 寫入耗時。兩次測試方向一致，
但只代表這一個新日誌的逐筆寫入，不會令 138.90 GB 的既有訊號帳本縮小。

新增格式與 Discord 開盤來源寫入相關的 283 個測試在最終候選上通過。
先前一次較廣重跑遇到另一個相依程式在收集期間改動，依
`LoadedImplementationChanged` 正常拒絕；來源靜止後同組已重跑通過。
11:09 已受控部署一個**只修 Discord 啟動順序**的獨立固定 release，
並未包含本節來源修復日誌格式候選；工作樹仍有其他未隔離變更。
因此本候選**尚未部署**，不能聲稱現行磁碟或開盤端到端延遲已下降。
11/16 真開盤已失敗，見同日開盤延遲與復原報告。

## 當前尚未完成

未建立涵蓋所有實際面板 source、模型、歷史及回復依賴的完整唯一 inode 清冊，
所以目前沒有可證實的「面板最低 GB 數」或全域可回收量。11/16 真開盤已發生，
但七模式 09:00 全鏈驗收未通過；不得用盤中晚到訊號、靜態 UI 或盤前預熱
替代開盤取價至畫面的端到端驗收。

### 原生證據

- `artifacts/live/data_monitor/storage_status.json`：當前 C／D／E 容量、
  非原子 census 進度。
- `artifacts/operations/panel-service-storage-20261116/physical-minute/
  tw_minute_paper_parity_09bedd96a2f68c39/latest.json`：分鐘完整候選 dry-run。
- `artifacts/operations/panel-service-storage-20261116/completed-forward/
  completed_live_inference/latest.json`：forward 候選及保留原因。
