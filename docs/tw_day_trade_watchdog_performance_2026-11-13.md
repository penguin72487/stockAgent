# 日內模擬 watchdog 與重啟重做成本（2026-11-12～13）

## 結論與邊界

已完成可驗證的效能修正候選，**尚未部署，不能宣稱 watchdog 根因已完全排除**。
初始效能驗證階段沒有重啟正式服務或改寫正式帳本；其後 11/13 已依新增明確授權，
完成 880 筆官方收盤模擬沖銷、無損備份與原服務 pin 恢復，詳見文末實際收據。
全程沒有券商訂單、取消 watchdog 或增加其期限。空間門檻已由 169.29 GiB
降為 35.72 GiB；112 筆委託的結清證明與 200 萬模式契約仍阻擋全面驗收。

盤後取樣看到執行主執行緒停在收盤委託的 `fsync`；另一方面，儀表板暖機正在
驗證巨量訊號日誌的舊前綴。這些是已確認的成本與放大因素，不是單憑一份堆疊
就能證明某一次 `fsync` 本身耗盡 90 秒。完整狀態發布的隔離 profile 約
424～612 ms，也不足以單獨解釋 90 秒失聯。

watchdog 仍由執行迴圈提供心跳；沒有新增背景「假保活」執行緒。

## 現場證據

- 11/12 23:39 實讀重啟計數 289，23:56 為 297；跨午夜後停在 299。
- 正式引擎與內部儀表板仍由同一個 systemd unit 啟動，watchdog 會一起結束兩者。
- `signals.jsonl` 約 134.30 GB。本輪未複製、刪除或完整雜湊這份正式大檔。
- 同一個午夜後 invocation，儀表板暖機耗時 **558,413.578 ms**；該程序
  `/proc/PID/io` 的 `rchar` 約 **271.05 GB**、`read_bytes` 約 **181.38 GB**。
  前者是程序讀取位元組（包括頁面快取），**不是全部都從實體磁碟讀取**，也不能
  將其中每一個位元組都歸因於訊號檔。其規模與索引後再次計數的重讀相符。
- 既有持久索引停在約 116.32 GB；來源增長後，舊版需先重新驗證舊前綴，
  再處理新增段。暖機接著又為 `_line_count` 讀取同一個來源。
- 此 invocation 的 `memory.events`：`oom=0`、`oom_kill=0`。
  取樣退出日誌是 watchdog／SIGABRT；這不是歷史上所有記憶體事件的完整證明。
- 這個舊版服務跨午夜後自行恢復心跳，當時新候選還沒部署，**不可算成修復成果**。
  `/healthz` 仍為 HTTP 503、`health=critical`；索引暖機為 `ready`、版本同步，
  不代表持倉、資料或交易狀態已正常。

原生快照：
`artifacts/operations/opening-latency-recent-20261112/watchdog/native-after-midnight.json`、
`native-final.json`。實際資料與時鐘保留在快照中。

## 第一性原理與實作

耐久寫入成本可拆為「編碼／計算＋同步次數 × 每次同步延遲＋必要讀取」。
改善同步次數與重讀，不刪除耐久屏障、不改價格、股數或成交語意。

### 1. 同批委託只同步一次

`TwDayTradeSimulationEngine._batched_order_intents` 重用原本的延後追加 owner，
用於 13:20 被動出場委託與 13:25 收盤撮合委託。完整批次先編碼，再由 canonical
journal writer 追加與 `fsync`；之後才能發布完成事件與狀態。

- 沿用 `_order`／`_append_ledger`，保留子類別來源標記及既有回放外層批次。
- 不把成交／費用／現金更新隨意納入新的延後交易，既有成交恢復邊界不變。
- 編碼或寫入失敗仍拋錯，不發布成功事件、狀態或 ACK。
- 保留原有委託順序、ID、價格、股數、有效時間與 pending 風險欄位。

### 2. 日期索引與筆數共用同一次驗證掃描

`_LedgerSessionIndex.line_count` 保存同一次 byte-span 掃描得到的完整換行數。
`_line_count` 只有在 device／inode／size／mtime／ctime 完全相同、完整來源已掃完時
才採用；部分尾行、來源改寫、舊版索引或不相容 head 都保留原有驗證／重算路徑。

舊索引沒有筆數時，可在原本就必須讀取的舊前綴驗證過程同時計數；沒有冒充新來源
快取命中。持久索引可跨程序重用。暖機先完成較小來源的索引，避免巨量訊號檔
擋住所有其他可持久保存的進度。不同日誌的索引／計數使用各自的 query lock，
跨掛載 device 變動仍須完整前綴或不可變 ancestry 證明。

### 3. 保留真正失聯時的堆疊

引擎入口啟用標準庫 `faulthandler`，讓 systemd 發送 SIGABRT 時輸出 Python
執行緒堆疊。沒有每圈額外落盤或保活執行緒；尚須部署後才會在正式 owner 生效。
測試在隔離子程序驗證啟用與 traceback，沒有對正式程序發送致命訊號。

## 測速範圍與結果

新增 `scripts/benchmark_day_trade_persistence.py --closing-intents`。
固定同一份約 8 MB 模擬狀態、七模式與全部 **880 筆**剩餘委託，在相同檔案系統
的新隔離目錄量測。不是刪減標的或分鐘，也不是熱快取命中。
兩側都保留檔案與目錄 `fsync`、完整狀態／projection／commit／ACK；完整比較
新寫的 orders／events 位元組、金融狀態及實際 generation／ACK 綁定。

| 同一輪比較 | 逐筆同步 | 按模式同批同步 |
| --- | ---: | ---: |
| 初次隔離：委託＋狀態 commit／ACK | 6,496.39 ms | 335.39 ms |
| 凍結候選三輪中位數：同一邊界 | 11,161.24 ms | 408.25 ms |
| 最終候選三輪中位數：寫入到 ACK | 11,998.47 ms | 406.85 ms |
| 最終候選：包含完整獨立讀回驗證 | 12,490.90 ms | 869.47 ms |
| 同一 workload 的 `fsync` 次數 | 895 | 22 |
| 每次測試完整委託數 | 880 | 880 |

第二輪約 **27.34 倍**改善；不同輪的儲存負載不同，不能跨輪挑選最快結果相除。
前面各筆「寫入到 ACK」時間不含其後的獨立讀回驗證。最終測速另外保留
`verified_workflow_ms`／`verification_ms`，將完整讀回與相等性驗證也算入，
其完整階段約改善 **14.37 倍**。見 `complete-workflow-closing-intents.json`，
不能混成同一種時間，也不能把各階段的中位數直接加總為總中位數。

引擎建構、固定來源讀取與 state deepcopy 在這段計時之前；量測邊界是固定狀態下
生成全部收盤委託、落盤、commit／ACK 到獨立讀回驗證，不是完整程序冷啟動。

這不是 09:00 到成交／網頁 paint 的 SLO，不含模型運算、券商或 provider 延遲，
也不是 134 GB 舊帳本完整還原成本。正式來源沒有被回放或更改。

重測：

```bash
source scripts/runtime_env.sh
run_fintech_python -B scripts/benchmark_day_trade_persistence.py \
  --state artifacts/live/tw_day_trade_simulation/state.json \
  --closing-intents --repeats 3 \
  --output artifacts/operations/day-trade-closing-intents-new-run.json
```

## 驗證、來源身分與部署阻塞

工作樹範圍測試 **355 passed**；凍結候選的委託、耐久性、恢復、被動出場、強制
出場、收盤撮合、索引計數與 HTTP 整合範圍 **76 passed**。
個別測試覆蓋不等同整個 repository／正式交易日通過。

較廣的同一份 616-case 測試：原生基底 **548 passed／68 failed**，v2 候選
**557 passed／59 failed**。必須保留失敗，不能說全通過。其餘失敗包括舊版缺少
較新讀取／JSON 快取 API、200 萬模式設定／研究契約問題與前端資產版本期待差異。
另外四個舊回放 fixture 缺少 `historical_open_price_fallback`，也在原生基底重現。
新版完整 journal 測試的 import 與舊版服務 ABI 不相容，另保留收集失敗收據；
工作樹 journal 回歸與凍結候選的已 enrolled prefix 測試有執行，沒有偷改正式 API
只為讓測試可收集。

最終版的三個 runtime 檔案與 v2 完全相同；benchmark 額外補上完整讀回計時，
並再次驗證 76 項範圍測試。較廣測試的候選失敗 ID 全部也出現在基底失敗清單，
未觀察到這次變更新增的失敗；這不等於既有的 59 個失敗已修好。

候選從原生 `20261111T170654Z-f9d2a7b81047` 衍生，僅明確選取三個 runtime
檔案中的已審查成員與隔離 benchmark。其他 runtime AST 成員維持基底；沒有
整份提升仍在變動的工作樹。最終來源收據：
`artifacts/operations/service_code_releases/20261112T162807Z-299f089b584d/release.json`。

執行既有 engine-only reload **plan**，結果：
`engine is nonflat or has pending orders: 880/112`。
112 是尚未通過結清證明的委託項目，不可只看字面取消狀態便刪掉或視為已處理。
`restart_requested=false`、`operator_ledger_writes=0`、`broker_orders=0`。

當時仍需先獲得帳本對帳的明確授權，保留原始帳本，用可追溯資料建立獨立候選並通過
成交／費率／平倉驗收。其後仍須通過 mode/source／exact ACK／六份 journal 前綴
與正式載入版本等部署門檻，再觀察至少三個 watchdog 窗口、實際 commit 及網站讀回。
不能以「反正本來就在重啟」跳過這些界線。

本候選沒有整份提升前一輪 MIS 分支；其尚未部署的來源傳輸修正仍應依
[MIS 報告](tw_mis_transport_500_504_2026-11-12.md) 另行核對合併與驗收。

剩餘限制：可變舊日誌沒有不可變 lineage 時，完整前綴驗證仍有必要成本；
底層儲存可能阻塞單次 `fsync`。本輪沒有把它們歸零，也沒有承諾不會再失聯。

## 2026-11-13：收盤沖銷與修復工作空間續修

使用者其後明確要求「全部用收盤價沖銷」，再要求降低原本約 169 GiB 的實體
可用空間門檻。這是一次性的官方收盤、全剩餘數量**反事實模擬調整**，不是
原引擎成功成交、券商訂單、歷史訊號重算或策略 promotion。

### 空間成本與保留範圍

初次完整盤點：51,438 個檔案、153,397,701,948 bytes。其中三份不會被本次
會計修復改寫的舊觀測佔 142,900,724,018 bytes；其餘候選複製量約
10,496,977,930 bytes，減少 **93.157%** 的複製量。這不是刪除 93% 帳本。
原始分鐘、完整訊號、委託、成交與失敗證據全部保留。

沿既有 `settle_tw_day_trade_official_close.py --compact-recovery` 延伸，不另建
帳本服務、資料集發布器或週期全量備份服務：

1. C 先按實際候選寫入集合保留容量，仍保留既有服務實體磁碟底線。
2. 原生已登錄 E ext4 工作卷，按「全原始大小＋最壞 ZIP 開銷」取得容量租約；
   不拿抽樣壓縮率當容量保證，也不讓 E 缺掛載時寫回 C。
3. 重用 canonical ZIP64 pack writer，保留每檔原 bytes、大小、模式、mtime、空目錄
   與來源 generation。完整解壓讀回核對所有檔案 SHA／CRC／精確名稱集合後，
   才發布成功 manifest；中斷或來源改動都保留失敗 pack，不冒充備份完成。
4. 同檔案系統 sibling 候選只複製可變會計檔案／head／projection。三份未 enrolled
   觀測可保留原 inode；真正唯讀、檔名等於全檔 SHA 的 journal／mode CAS 物件也可
   共享。可變 orders／fills／marks raw 或 enrolled signals 絕不以 hardlink 代替副本。
5. 複製的 enrolled journals 須先由 `rebind_cloned_journals` 核對全部 immutable chunks
   與 raw，再綁定候選的新 inode。共享的原始觀測須在會計操作後保持精確 generation。
6. 所有新增／複製檔案及**全部目錄**仍 fsync。已證明原 inode 的耐久來源不用再做
   數萬次重複檔案 fsync；不省略新寫入的耐久性、完整讀回或原生讀取器驗收。
7. 只有獨立驗證通過才原子交換。交換後舊目錄含共享的可追加觀測，因此明確記為
   `rollback_directory_is_independent=false`；真正固定 before-image 是 E 的完整 pack，
   不能把 hardlink 目錄假裝成永遠不變的備份。

`paper_recovery.restore_archive` 只能還原到新的私有目錄，輸出
`source_bytes_restored_runtime_rebind_required`。全 bytes 恢復不是服務可啟動證明；
回復後的 journal／projection generation 與正式啟用仍須走 canonical 驗收。
這也不是 D／NAS 封存或異機備份完成證明。root lock、暫時 state、quote IPC 沿
原 clone 的 volatile 排除規則，不把這些獨立寫入器的工作搬進正式候選。

### 同時移除的浪費與正確性修正

- 原流程只改既有 13:30 marks，卻重寫整份約 458 MB 的分鐘帳本；沒有既有端點
  時還不會補成功。現在保留所有舊行，追加明確標示的會計端點修訂，並於追加後
  才發布金融 commit／ACK。缺少的盤中分鐘仍保留缺口，不補成平坦或零成交。
- 離線、尚未選取的候選沿既有歷史 session batch 寫入，兩份完整 order／fill
  batch 都 fsync 後才記完成事件及 ACK；沒有改變正式服務的逐筆成交恢復邊界。
- 跨午夜的明確手動沖銷，可更新原來凍結的持倉生命週期檔；普通 carry archive
  仍保持凍結。只接受同一 session、實際 recorded_at、全平與非券商的明確收據。
- 原生路徑 alias resolve 不一致曾使 physical backing 檢查被略過；現已比對同一
  resolved service root，測試證明它不能繞過實體容量 gate。
- 研究模式不能因手動沖銷而免除既有成本。8 筆原來源再次驗證本次成本均為 0；
  包含 6425：13:30 來源 19,000 股，原 50%／整張規則可用 9,000 股，涵蓋剩餘
  2,000 股。沒有把缺少成交量視為 0，也沒有免除 7% 規則。此普通手動 ABI 拒絕
  未確認／非零的研究費用，後者仍須用原研究會計 ABI。

### 驗證與實際操作分層

工程範圍 **497 passed**，run：
`compact-recovery-final-regressio-20261112T181257-9b90da41`。
涵蓋備份毀損／來源改動拒絕、獨立還原、managed clone、跨午夜 archive、端點
追加／ACK 與拒絕 promotion 時正式帳本不變，另包含既有費率、carry、journal、
分鐘曲線及新增帳戶回歸。不是整庫全測試、原生部署或開盤 SLO 驗收。

實際受控操作 run：`compact-close-official-apply-20261112T181524-0696029f`；進度與
結果保存在 `artifacts/operations/opening-latency-recent-20261112/watchdog/compact-close-operation.json`。
先取得原維護 lease，確認兩個其他 ledger maintenance writer inactive，再正常停止
原服務並讀回 MainPID=0。原生 watchdog／重新啟動歷史不清除。E 備份完成、候選
以及原生／效能 pin 冷重啟讀回、正式套用、原 pin 恢復須逐層讀取最新收據；
`queued`、pack 檔正在長大或 service 再次 active 都不代表全部通過。

### 正式套用結果（02:53 公網讀回）

受控操作 **succeeded / exit 0**，不是 queued：

| 實際驗收項目 | 結果 |
| --- | --- |
| 本次固定原帳本範圍 | 51,424 檔、153,381,597,647 bytes，排除上述 volatile 項目 |
| E 完整無損 before-image | 8,488,235,440 bytes，所有原始 bytes 解壓／SHA／CRC／名稱集合通過 |
| 候選真正複製量 | 10,422,127,249 bytes；45,588 個已驗證檔案保留原 inode，複製量少 93.205% |
| C 所需實體可用量，含同一 25 GiB 底線 | 181,773,277,404 → 38,355,650,046 bytes，即 169.29 → 35.72 GiB |
| 11/12 剩餘部位 | 880 筆完成明確標記的官方收盤模擬調整；七模式剩餘全為 0 |
| 金融驗算 | 原訊號／checkpoint／config／初始資金不變；880 筆費用與淨損益獨立重算吻合 |
| 候選冷重啟讀取 | 原生 f9d2a7b81047 與效能候選 299f089b584d 均 accepted，庫存精確恢復 |
| 實際恢復的服務來源 | 仍是原 pin f9d2a7b81047；三個 runtime 檔案由原生 `/proc/PID/root` 實讀吻合 |
| 後續服務觀察 | 同一新 invocation 穩定超過三個 90 秒 watchdog 窗口，無自動重啟 |

`NRestarts=0` 是正常明確 stop/start 後的新 invocation 計數；前 invocation 的 299 次
歷史保存在操作收據，**不能拿計數歸零當效能修復或交易日驗收**。

首次完整封裝與獨立解壓讀回約 23 分鐘，整個受控操作約 27 分鐘。這是建立完整
恢復點及候選的成本；93.205% 是候選複製量減少，不是整段延遲加速比例，更不是
一秒開盤驗收。本輪沒有刪除任何歷史，也沒有讓原始 JSONL 自此停止增長。

主要收據均在同一 `watchdog/` 操作目錄：

- `compact-close-operation.json`：完整操作、真實記錄時鐘、備份與容量租約。
- `compact-close-native-candidate-restart.json`、`compact-close-performance-candidate-restart.json`：
  兩個固定來源的冷重啟讀取。
- `compact-close-independent-readback.json`、`compact-close-final-assessment.json`：
  正式金融狀態、exact ACK、全七模式零庫存、費用與淨損益及原 pin 讀回。
- `compact-close-public-https-readback.json`：02:53 實際 HTTPS HTTP 200，公網七模式
  `open_position_count=0`、明確非券商的 880 筆模擬結算標記；不是僅 localhost 成功。
  早先 urllib 403 與其後 curl 成功都保留，不把不同客戶端／時間的差異抹掉。
  沒有因這次測試更改 Cloudflare 防護。CDP 未接通，故未宣稱這次有 browser paint 驗收。

後續再補強同一股票多個研究 cohort 不能重複使用同一來源容量，預先驗算使用私有
shadow account，不動正式狀態；原 8 筆來源也再次核對，費用仍全為 0。
最新同一範圍 **498 passed**：
`compact-close-final-guard-regres-20261112T184605-0c92d687`。實際操作使用當次收據
記錄的原版本，最新防護另留回歸；沒有重新套用或重算正式成交。

### 未解除的 gate

- 正式效能版的唯讀 reload plan 目前是 `0/112`：**不是尚有 112 筆未平部位**，
  而是 112 個既有保留委託還沒有完整 terminal 證明。原始收盤失敗沒有改寫成成功，
  reload `restart_requested=false`，效能來源仍未採用。
- 200 萬模式保留 `ValueError: research model checkpoint, fold or cost contract differs`；
  手動沖銷沒有替它放寬 checkpoint／fold／研究成本契約，尚不能保證開盤啟用。
- 每模式端點修訂後有 265 個唯一分鐘，13:25～13:29 五個原缺口仍在；新加的
  13:30 是來源可追溯的明確會計端點，不是虛構了中間五分鐘行情。
- 本機公開 status 與 positions 路由成功，公網 status 已驗收，但服務 health 仍如實
  為 degraded；早期內部 8766 status 曾逾時，巨量舊索引暖機與其他網站功能不能
  從本次帳本修復推定已經全面解決。watchdog 在下一個真實重負載時段仍需驗收。
