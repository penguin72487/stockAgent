# 來源工作檔增量儲存與早期 TXO 日期修復

本輪修正早期月選擇權最後交易日／到期日，並把登錄的 33 個資料根納入同一份可執行來源清冊。新的可變工作表使用共享分片 writer；既有不可變請求、逐日／逐月原件保持原有粒度。**舊工作表的實體轉換仍在原 owner 下進行，不能把 writer 已修改說成所有歷史檔案已轉換完成。**

## 日期從哪裡來

到期月份、最後交易日、契約到期日是三個欄位。早期規章的第三個星期三是最後交易日；遇假日順延到次一營業日，契約到期日再取最後交易日的下一營業日。2008 年 12 月及以後月契約才適用到期日等於最後交易日的新規則。

來源是 [2003-12-10 版本第九條](https://www.selaw.com.tw/Chinese/RegulatoryInformationResult/Article?sysNumber=LW10825679&releaseDate=2003-12-10)及 [2008-11-07 修訂版本](https://www.selaw.com.tw/Chinese/RegulatoryInformationResult/Article?sysNumber=LW10825679&releaseDate=2008-11-07)，搭配保留來源與授權說明的 2000–2004 交易日曆、之後的 FinMind 交易日資料，以及[期交所最後結算歷史](https://www.taifex.com.tw/cht/5/optIndxFSP)。

例如 200401 契約：原名目日期 1/21，最後交易日為 **1/27**，到期日為 **1/28**；200702 則為 2/26 最後交易、2/27 到期。這是有規章與日曆依據的重建，不是當年資訊發布時間的觀測證據。

實作集中在 `stockagent/data/taifex_option_calendar.py`。922 個官方結算日期逐筆比對為零差異。投影使用最後交易日判斷可交易，保留到期日與重建依據。原 model action axis 保持原 ABI；超出舊軸的真實來源列保留，`option_slot` 為 null，嚴格模型讀取時明確拒絕，不能偷偷改動已部署 checkpoint。

2026-11-16 08:56 台北的獨立回讀驗證所有分片 SHA、列數與外層 manifest SHA：月全鏈 2,418,052 列、週全鏈 571,882 列。舊軸不能表示的列分別為 324、288；沒有刪除或捏造成可執行價格。來源證據與回讀位於 `artifacts/data_quality/option_expiry_incremental_2026-11-16/option-readback.json`。

盤後 auxiliary runner 現在明確傳入當天的 `--end-date`，避免沿用 CLI「昨天」預設而永久晚一日。白天重驗使用 `TAIFEX_AUXILIARY_TARGET_SESSION=2026-11-13`；期貨原 runner 的對應變數為 `TAIFEX_FUTURES_TARGET_SESSION`。這兩個 override 選擇已完成的來源範圍，不發布今天未完成的整日行情。

## 增量的定義與檔案布局

先分辨來源原件、可變 current view、版本清冊、執行佇列。不可變來源不因本機輪詢重新保存；current view 的新版本只引用未變分片及新增／修訂分片。SQLite 工作佇列與小型 JSON head 仍可更新，它們不是原始歷史的全量複本。

一般工作表的布局如下；`.parquet` 舊原件會保留，新資料不會把 JSON 偽裝成 Parquet：

```text
2330_features.parquet                         # 保留的舊原件，若原本存在
2330_features.parquet.source.json             # 現行 sealed generation 的參照
_working_incremental_v1/<schema identity>/
  2330_features.parquet.manifest.json
  2330_features.parquet.manifest.json.parts/
    generation_<identity>.json                # 不可變邏輯版本
    p_<values identity>_<unique id>.parquet    # 共用未變資料
```

FinLab 沿用 `working_incremental_v1` 與既有 receipt ABI；FinMind 沿用其 current receipt 與工作佇列。不要另開平行版本管線。分片邊界、原始值、來源列序、重複列、null、schema、來源時鐘均保留。schema 或需要更大粒度時建立明確 typed lineage，不能讓超過 4,096 個成員的 manifest 假裝成功。

分鐘 `_hot_tail` 另外採用有明確 `layout_tag` 的 **8,192 列**粒度；原本的粗粒度 generation 仍可讀。這避免每補一根分鐘棒就重寫最多 65,536 列的邊界塊。相同 10 萬列、9 欄合成資料的暖機後 ABCCBA 測試，包含每次發布與完整獨立回讀：65,536 列粒度的中位時間 0.1346 秒、寫入 2,685,383.5 bytes；8,192 列粒度為 0.0853 秒、128,100.5 bytes，寫入量降低約 95.2%。4,096 列粒度同樣省寫入，但這次測得 0.1400 秒，因此採用 8,192。這是暫存檔案系統上的儲存測試，不是實際 provider 吞吐量或硬體理論極限；完整 seed、更新與回讀時間均保留於 `hot-tail-grain-warm-qualification.json`。

一般 native reader 使用 `stockagent.data.parquet_io`、`stockagent.data.polars_io` 或 `ParquetSource`；FinLab／FinMind 等來源先選 current receipt。不能用 `Path.exists()` 推定新邏輯表不存在，也不能直接用實體 Parquet glob 把 retained baseline、current、歷史 parts 全加總。新表可以只有參照與分片。

實際檔案的 SHA 仍代表該檔案的位元組；分片資料另外攜帶完整 byte lineage，不能用 manifest 的 SHA 冒充原 Parquet SHA。讀者驗證所有成員，時間或欄位過濾不會豁免歷史成員。原子提交最後才移動 current 參照；輸入、原件或 head 在建置期間改變就拒絕候選。

## 全來源分工

完整機器清冊由 `stockagent/data/source_working_inventory.py` 維護，與 `configs/columnar_storage.json` 的 33 根核對。`scripts/audit_source_working_storage.py` 只盤點，不呼叫 provider、不刪資料。

|來源／資料根|新寫入方式|舊工作表轉換位置|
|---|---|---|
|FinLab|一般表與大型 Arrow 串流直接寫 ordered row parts；分鐘／tick 保留 symbol/day 分段|原 `.sync.lock`，每批之後本機續轉，不改觀測時間|
|FinMind|長歷史 row parts、小型不可變日請求、PDF／Word 內容 SHA|原 Complement `worker.lock` 在自然等待時處理 `id_history`；索引游標及失敗重試保留|
|TEJ|API 頁面、Smart Wizard 任務匯出均保留不可變原件與任務身分|原 API／桌面 owner；不為格式轉換重送已接受查詢|
|Binance／OKX／Bybit|既有歷史 base 加小型 `_hot_tail`；tail、特徵與需要更新的 base 改由共享 COW writer|原各來源 `.download.lock`；盤點同時列出 hot tail，不能只看舊 base|
|Binance 公開月封包|symbol/month 不可變來源|不為增量格式另下載一次|
|CoinMetrics、免費公開觀測|current table COW，原始回應保留|原 collector lock；有界游標接續|
|Crypto ETF、歷史公開資料|SEC accession／原件不變；正規化 current COW|原 collector lock；資料摘要完成後本機續轉|
|Dune、加密貨幣 reference|查詢 hash／execution window 或觀測 capture|維持原請求身分與 source receipt|
|FRED、早期 CFTC|FRED vintage 原件、CFTC 年報不變；需要改的 current COW|原 FRED collector owner；靜態年封包不重抓|
|Frankfurter|現行匯率 COW、覆蓋 head v3 綁定完整 lineage|原 `.download.lock`，保留原 head 後才換 storage binding|
|OpenBB／EIA|不可變任務結果與追加 L1 分段|原 Manifest owner；沿用修復後 EIA 端點與追新游標|
|公開經濟|原始 JSON／ZIP CAS、穩定 normalized current、歷史 receipts|Census／BEA／MOI 各自的原 provider lock；摘要鎖不具資料轉換權限|
|Yahoo、data_parquet、Pepperstone|各 symbol current COW|原 asset／workspace owner；已知剩餘舊表仍列入待轉換|
|永豐分鐘、microstructure、查詢歷史|既有 symbol/day/query chunk；inventory current COW|原 Shioaji owner，不登入或重新查詢來換本機格式|
|台灣公開資料|raw/XBRL 版本保留；current、partial、補充資料、特徵輸出 COW|各資料集原鎖；特徵仍受完整輸入與實作身分守門|
|TAIFEX 公開資料／規則|raw request／parser hash 不變；normalized current COW|原 TAIFEX workspace／collector owner|
|期貨、選擇權、近期衍生品 tick|期貨新 v5、選擇權 calendar projection、逐日 tick 原粒度|原 futures／auxiliary owner；v4、原模型軸與舊來源均保留|
|新聞與全文|既有 dataset COW、文章版本／body hash|原新聞 owner；本輪沒有另開新聞抓取管線|

公開經濟資料從舊時間戳目錄選出的是**目前收據引用的檔案**，不是所有歷史快照。轉換保留舊收據的原始 bytes，原本的 `observed_at_utc`、retry／next-check clocks 不前移。中途中斷不把 raw-only 或部分取得改成完成。

## 排程、配額與進度

### 同日後續：全部舊工作檔的固定清冊續跑

原先有限維護跑完 60 輪就結束，這只能證明該次命令結束。本次改以
`cohort-all-sources.json` 固定剩餘工作表清冊，游標、完成數及失敗重試持久保存；
新增資料仍由原下載器追新，不加入這個分母。清冊另補入台灣公開資料的
`state/partials` 與期交所 `rules/normalized`，保留不可變 raw／解析版本。

本機 `stockagent-source-working-migration.timer` 已接上同一個維護程式，
開機後與原 owner／容量等待後接續。每次最多五分鐘，不因回傳 75 丟失工作；
單一原子工作表可能超過軟預算。它沒有 API client，不刪來源，不接管原下載帳號。
各來源按獨立 future 輪替，快來源不再等待最慢來源完成一整輪。每張表後釋放原鎖；
Yahoo／舊 Parquet／Pepperstone、永豐歷史清冊、TW 公開及期貨均使用其已存在的
寫入協調。期交所規則與一般歷史分別取得自己的 native collector 鎖，共用根鎖採 shared，
讓不相交的資料並行；原寫入者忙碌時讓路。

本機轉換加入既有 E 交易容量租約，避免多來源同時花用同一份剩餘空間。
硬體容量探測依同一已驗證 volume 共用；每次仍重新驗證來源掛載及 guest free，
把本次成長與其他租約加回門檻。實體量測最長 30 秒、原保留線及未知／過期時拒絕寫入的
規則不變；不再針對每個根與成長估計另啟 Windows 探測。舊型探測未提供實體 byte
證據時，仍走原成長量合格檢查。

FinMind 由原 Complement 帳號工作者在背景歷史批次之間補做小表整理，逐表重新檢查
開盤保護、到期追新、插隊查詢及有限來源校驗。每次以五秒為軟預算；超過 1 MiB 或
8,192 列的表留給較長的原 idle turn，這種等待不列為來源錯誤。原件、原收據及來源時間
保留；沒有新增供應商呼叫。此變更必須由安全 idle/preparation 接手及新收據確認採用，
不能以檔案已修改就宣稱原程序已載入。

即時本機明細位於
[`live-progress.md`](../artifacts/data_quality/source_working_followup_2026-11-16/live-progress.md)，
機器表格為同目錄 `live-progress.csv`，完整續跑狀態為 `live-progress.json`。
它們每五秒投影一次執行中進度；每根都有原清點時間、已增量數、剩餘工作表、剩餘原檔 bytes、
阻塞與快／中／慢預估。FinMind 依原精確收據鍵核對，不用新增歷史查詢增加的 native 數
冒充舊檔完成；完成 bitmap 也不會讓第一筆待處理收據遮住後面已轉換項目。

ETA 同時估計逐檔固定開銷及 bytes 成本，至少八個實測樣本才填數字；日期另使用
觀測到的排隊／讓鎖間隔。容量、原 owner 或較長空檔不可確定時保留條件等待。
效能實作換版只重取時間樣本，不重置已完成工作。這些是有限舊工作表的轉換預估，
不是全歷史下載、未來來源發布或 NAS 驗收的日期。

查詢與人工接續：

```bash
systemctl status stockagent-source-working-migration.timer
source scripts/runtime_env.sh
STOCKAGENT_SOURCE_WORKING_COHORT=artifacts/data_quality/source_working_followup_2026-11-16/cohort-all-sources.json \
STOCKAGENT_SOURCE_WORKING_PROGRESS=artifacts/data_quality/source_working_followup_2026-11-16/live-progress.json \
bash scripts/run_source_working_migration.sh
```

正在執行的正式 service 與手動命令共用 progress lock，不能同時啟動第二個維護者。
換清冊需新 progress 路徑；原清冊、失敗與驗收證據保留。本輪沒有清理來源 baseline 或 NAS。

### 續跑阻塞的實際修復與驗收

舊 `data_parquet/2384_features.parquet` 的完整 Parquet footer 後多了一個 byte，
因此原 reader 拒讀。另發現 6286 在完整 footer 後多出兩個 bytes；現在只對
「完整 footer 後恰好一至兩個 bytes」提供有界前綴視圖，
原檔不截斷、不覆寫；完整解碼、原檔 generation fence 與 SHA 通過後，才發布增量參照。
其他破損不套用這項修復。此檔的 1,873 列、11 欄獨立原值比對通過，
原來 68,571 bytes 與 SHA 保留；修復證據為同目錄
`repaired-2384-independent-readback.json`。單檔失敗保留自己的重試，其他檔案繼續。

FinMind 的準備週期為 9,600 requests，實際下載批次上限為 1,200；只在外層週期
結束整理仍可能長時間餓住舊表。整理點因此移到原 pipeline 排空、寫入完成且原 connection
commit 之後；沿用同一份已準備佇列，不重做 seeding／correction scans，也不縮小原 API
工作週期。一般序列 handler 每 256 次來源工作提供同一個有界時段，derived 工作不
重複觸發。有限查詢與指定 dataset 執行不插入這種背景工作。整理的可恢復錯誤留下類型，
不讓附帶的儲存整理終止原下載器。

批次內整理直接重用已 commit 的原 queue connection，保留原 `StatusConnection`
的增量統計追蹤；不再次呼叫整套 `_db` 初始化、retry 遷移或 planner 維護。
外層 idle turn 只以 `mode=rw` 開啟已存在的同一資料庫，不會在掛載缺失時建立
替代佇列。傳入別的資料庫或未排空的 transaction 會拒絕整理。
FinMind 的來源舊檔也已獨立驗收一筆：TAIEX 總報酬指數 5,842 列、12 個成員，
原收據與 2026-09-25 的 `fetched_at_utc` 保留，沒有把 11/16 的格式轉換時間冒充
資料發布時間；見 `finmind-legacy-independent-readback.json`。

FinMind 的本機整理事件現在附帶精確 receipt path。進度觀測器優先核對這些鍵，
不用等數萬份舊收據再掃一輪；事件本身不增加完成數，仍須核對完整分片與當前收據
SHA／列數。已觀測且新鮮的原 owner 整理樣本可估計條件式 ETA；有優先查詢、
等待較長空檔、轉換錯誤或過期樣本時仍保留等待狀態。

16:44 台北已完成 Pepperstone、台灣公開資料與 TAIFEX 本批新轉換的所有舊 head，
另加受損 2384 的固定 generation 獨立回讀：**196／196**，共 **40,097,928 列**、
**768 個成員**；重做完整成員 SHA、原件 SHA、schema／metadata、列序與原值比對。
回讀使用最多 65,536 列的固定區塊及兩個 worker，161.49 秒完成，沒有 provider call
或來源寫入；證據為 `completed-roots-independent-readback.json`。這項驗收不包含
其他來源尚未轉換的舊 head，也不是 NAS 驗收。

進度估算另外修正獨立模型外推時的交叉：包含等待的完成時間不可比對應的純處理時間
更短；新的語義測試覆蓋這種資料量分布。容量不足或持鎖仍不填確定日期。已知 E 的
其他正式工作會持有成長租約，不能把其已保留的空間再次分配，也不透過刪鎖或降低
64 GiB 保留線來製造進度；原工作釋放後，本維護服務自然續跑。

18:03 台北，`data_parquet` 的 747 個 current heads 已全部採增量格式；其中本批
744 個舊 head 完成獨立原值、schema／metadata、列序與全成員 SHA 回讀，合計
2,610,619 列。原件保留，2384／6286 的完整前綴另外由獨立 BufferReader 解碼比對。
見 `data-parquet-completed-readback.json`。原帳號／控制器共享回歸為 478 passed；
之後擴充兩 byte 結尾修復的影響範圍另有 55 passed，未重啟 FinMind 來載入無關的修復。

有限清冊的其他可讀舊檔仍由原 timer 續轉。另對所有通用舊 head 做了 31.89 秒的
結尾 framing 掃描；這只能確認檔案結構候選，不能冒充全值驗收。
查出 17 個 Yahoo crypto 舊檔有歸零／截斷情況；它們不是可用的零成交觀測，
不能用填零或推測行情來修復。已保留原件及 `remaining-footer-framing-audit.json`。
本機 retained pre-E 目錄沒有這 17 份候選。固定 Yahoo 冷庫版本
`yahoo-market-20261115T194018419324983Z-l0-penguin-c768d46af9ce4f4c`
的驗證清冊對這 17 路徑記載相同 SHA，尚未找到較早的有效原件；這不是已查遍 NAS
歷史的結論。索引比對避免為相同 SHA 的檔案再次讀取約 22.17 GB 封包，見
`yahoo-fixed-cold-metadata-comparison.json`。精確路徑、SHA 與後續查找狀態另列於
`yahoo-unusable-originals.csv`。這些項目保留待恢復，不算資料完整或已修復。

`live-progress` 的分母為固定 current-head 清冊，不是全 provider catalog／歷史下載。
`failed_items` 只計算已遇到的轉換重試；上述前置 framing 品質問題另有自己的清冊。
持鎖、容量驗證、大表 idle window 及原件恢復的等待未知，因此無法保證全域完成日。
執行中的預估持續更新；新的來源觀測仍由原下載器增量追新。

FinLab、FinMind、TEJ 各自保留原有持續追新與共用帳號 limiter。到期且推測已發布的追新先行；有限優先查詢、必要歷史回補、低優先 tick／跨源校驗沿原優先規則安排。尚未發布不重抓；配額等待、可恢復錯誤與來源沒有資料分開處理。

FinMind 當前帳號樣本為 SponsorPro、20,000 次／小時；FinLab 使用帳號流量樣本，不能把資料集完成個數當 bytes 進度；TEJ trial API 與桌面限額分開。原限制、冷卻、無法確認是否送出的查詢與容量守門不因「跑滿」而取消。有用工作不足時不重抓已接受資料來耗光配額。

FinMind 原 Complement owner 經零 in-flight／claims 的安全邊界接手最終版本，原交易服務身分保持不變。最後接手收據為 `finmind-accepted-owner-reload.json`，InvocationID 為 `766c12a452204a22994415924aeeb824`。接手核對來源檔案樣本、新執行身分與原 queue 索引；這不是全歷史完成或完整一小時吞吐量證明。

FinMind 的本機轉換現在填補原有等待時間，以五秒為每批預算，在完整工作檔原子提交後重新檢查追新優先權；單一大表可能超過預算。轉換中撤銷 idle lease，避免被誤判為可重載的空閒。新增局部索引只涵蓋已取得 `id_history`，不反覆掃描數百萬個不可變日任務。開盤資源保護期間不進行這些轉換。

三家交易所也在建立 client／查詢商品之前核對來源工作卷容量，拒絕時留下 `acquisition_capacity.json` 與零 provider call 的證據。容量不足在本機轉換中會保留游標、結束該卷的本次掃描，與資料損壞分開；不再對相同失敗容量重複讀幾千份原件。

本機維護程式 `scripts/migrate_source_working_storage.py` 只取得已登錄的原來源鎖，無 API 呼叫。可獨立來源平行、有共同鎖者串行；每個有界 turn 後釋放鎖讓下載器接手，游標避免一直重掃已完成前綴。忙碌、未掛載、未知鎖或容量不足都保留待處理。FinLab／FinMind 的 receipt-aware 轉換仍在原 account worker，這個有限維護命令不接管它們。

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/audit_source_working_storage.py \
  --output artifacts/data_quality/source-working-census.json

# 可選的本機有界接續；不啟動第二個 API 下載器。
run_fintech_python scripts/migrate_source_working_storage.py --apply \
  --roots data_coinmetrics_community data_forex_frankfurter data_public_economic \
  --seconds 15 --rounds 60 --workers 3 \
  --output artifacts/data_quality/source-working-local-maintenance.json
```

需要等待原 owner 或容量恢復時，可加 `--capacity-wait-seconds 60 --max-wait-seconds 21600`。等待會釋放來源鎖、不消耗有效轉換 turn，每次續跑重新檢查開盤保護；超過等待預算回傳 75，保留進度。本輪已在原 agent task 下啟動有限接續，run 為 `source-working-capacity-resume-20261116T032049-ba96d40a`，沒有新開 API 下載 owner。

09:36 的非原子清冊仍有舊 working heads；那次清冊尚未包含後來補入的 CEX `_hot_tail` 路徑。後續新清冊與逐根工作表見 `artifacts/data_quality/option_expiry_incremental_2026-11-16/`，不要把較早 snapshot 說成目前進度。舊交易所 base 約 187 GiB，盲目另存整份歷史會超過可用空間；它們的 hot tail 已採增量，不需要先複製全歷史才能追新。

## 驗收與保留界線

共享來源／Panel／選擇權／特徵／配額與恢復回歸 55 個檔案、**1,672 passed**，見 `accepted-release.xml`。另外 111 項交易所分片與容量前置檢查、8 項維護續跑檢查通過；集合有重疊，不相加。補齊的 Panel 快取資格檢查會辨識 sealed generation 並驗證所有成員；研究結算讀者也會選 current 參照，不再直接讀保留舊檔。

效能來自未變分片零寫入、有界串流、已封閉未發布分片的驗證重用、程序內唯讀成員 SHA／footer proof 快取。快取每次仍檢查完整檔案世代；獨立 readback 用 `verify_cache=False` 重做全 SHA。這些量測不能宣稱已達所有硬體的理論極限。

11:37 台北的最後快照：FinLab 已取得的 **1,708／1,708** 個 current heads 已採分片；這不表示其全部 catalog／所有歷史日期都已下載完成。其餘來源仍有舊 working heads，詳細數量見 `source-working-migration-worklist.csv` 與各自觀測時間。FinMind 較早一次性清點有 37,200 個舊 `id_history` head；新寫入與本機續轉換均由原 account owner 處理。

本輪 E 工作卷曾降至 63.7 GiB，低於 64 GiB 保留線；11:37 guest 可用量回升至約 67.1 GiB，部分原下載與有界接續已恢復。每次仍需通過新鮮的實體容量檢查，不能只看 guest free。既有安全清理 dry run 找到零個可退役的 E 空 metadata index，沒有據此刪來源。容量及原 owner 等待時間未知，不能宣稱可靠的全局完成 ETA。

仍須完成剩餘舊 working heads 的 owner 轉換與讀者驗收；未完成工作保持原 task active。沒有刪來源原件、舊 baseline、失敗證據或 NAS 歷史；本輪沒有新的 NAS 全歷史 ACK，沒有變更交易策略或把無法表示的選擇權列塞進舊 checkpoint。最後整合狀態見 `artifacts/data_quality/option_expiry_incremental_2026-11-16/final-progress.json`。

## 11/25 下載批次與日更封存

| 位置 | 長期責任 |
| --- | --- |
| C 槽 WSL | 服務程式、現行服務工作集、控制與小型收據。日常資料下載和冷庫還原的工作空間在 E。 |
| E 槽 SSD | 本批增量、資料集級封裝、可重建的來源索引，以及從 D 按需解出的研究或服務工作集。 |
| D 槽 HDD | 正式冷庫。相同位元組共用封包或分塊，固定研究清冊繼續指到原版本需要的成員。 |

日常合併窗口為台北時間 03:00–07:00。遷移期間沿用既有全天派工。先依來源與資料集整理，再循序寫入新封包。既有已壓縮 Parquet 用原位元組裝包。大型 SQLite 原版本以現有固定分塊與直封兩種成本做選擇，實際可重用的分塊足夠時才採用分塊格式。需要資料時，用固定清冊在 E 準備工作集。

共用的 Arrow／Parquet 寫入器先保存固定分片清冊和 SHA-256，再提交本批新成員的唯讀檔案世代索引。索引是 E 槽的小型 SQLite 控制資料，沒有複製 Parquet。D 已有相同 SHA、長度和路徑，且 E 還是同一主機開機期間的同一唯讀 inode 世代時，日更直接沿用該 SHA。新增與更正的成員仍經由原發布器封裝、雜湊及讀回。重啟、容量不足、未提交或世代改變時回到完整雜湊路徑。正本及研究版本的身分沿用既有獨立還原證據。

FinMind 的新美股分鐘工作區沿用既有兩種讀取界線。原子更新的現行收據以穩定開檔觀察，內容定址後才成立的 Parquet 保留完整檔案核對。精確排除未提交的 `latest.parquet` 暫存名稱。清冊也會以有界批次送進原 SQLite 索引，普通檔名以短路判定跳過暫存名稱解析。兩個固定版本的完整讀回、同長度內容變更、故障續跑及舊版清冊留存已在隔離資料上驗收。原收據公開進度加列沿用的 SHA 成員與原始位元組數。

實際 FinMind C 唯讀樣本共 12 個子樹、每輪 2,372 個檔案。八輪交錯比較的檔案清冊、位元組和兩種指紋一致。只量檔名短路的暖快取清點，中位數從 0.570 秒降到 0.520 秒。正式批次包含大量不同的目錄與裝置讀取，以它自己的工作進度估算。

現有 FinMind 正本固定版本已有 11,851,944 個檔案。這一輪整根來源仍混有 C 的三個唯讀歷史子樹、E 的產出、多個寫入者及 SQLite 狀態。完整基底及讀取交接通過前，仍須做來源成員清點。要讓日更的清點也只處理增量，需要先由各寫入者提供完整變更清冊，並以 D 的固定版本取代仍供本機讀取的歷史副本。原排程接續進行中的清點、D 提交及讀回，新版於既有工作交班時載入。

## 11/25 FinMind 寫入清冊與美股分鐘讀取交接

Free、Complement 及 Sponsor 的正式收據在成功提交後，將收據本身、已宣告的成員和收據歷史記入同一個 E 槽版本清冊。Complement 的本機分片移轉及 Free 的本機更正也走相同入口。正式封存可沿用同世代的唯讀 Arrow 分片 SHA。FinMind 收據清冊提供逐批核對證據。SQLite 原生快照、狀態控制檔，以及尚未比對成功的來源仍沿原完整核對。全樹改用只讀增量之前，還要驗證所有變更都有相應的清冊紀錄，並處理寫入中斷或清冊缺漏。

台北時間 01:39，Free 和 Sponsor 已在原排程的自然空檔換版，原程序均回報此次寫入清冊的程式指紋。Complement 仍在處理美股分鐘工作。原生命週期 worker 仍在掃描本次全量來源，換版已排入同一工作交班。固定回執會接續觸發歷史核對，使用同一個 E 讀取索引 owner。

台北時間 02:18，第 559 次 FinMind 嘗試封閉全量清冊，記錄 18,591,480 個檔案與 581,717,152,459 bytes。07:35 嘗試遇到 Windows 原生 I/O 橋接啟動錯誤。原生命週期 worker 於 07:36 讀回載入指紋，第 560 次嘗試開始新清點。08:17，Complement 在零請求和零領取的準備階段換版，07:36 的 worker 與 08:17 的寫入者各有獨立接手收據。

中斷續跑按來源世代、排除規則、凍結狀態以及 SQLite 清冊 SHA 核對先前的封閉清冊。舊清冊缺少現行分片的封閉世代時，原排程會重新清點。Windows 原生橋接在讀取前不可用時，封包讀回會確認本機掛載仍是正式 D 槽，然後完成同一個物件的全 SHA-256。封包內的讀回和逐檔核對共用同一階段進度，每分鐘更新網頁計數和預估。

SQLite 和控制檔在正式封存準備中新增固定批次差異。SQLite 沿用原生備份的完整內容證據。備份、收據和備份意圖均與 D 固定版本一致時，沿用既有版本。狀態檔按 SHA-256 和長度比對，差異綁定上一個已驗收的冷庫版本。中斷後復用原始準備，缺少上輪證據則重新建立基準。全樹切換到純增量仍須驗證已登錄寫入者對所有新增、更正及中斷的覆蓋。

08:20 前後，舊版 D 固定封包完成 15,654,490 項清冊讀取與成員核對，開始逐封包核對封裝及其原始內容。E 端三個固定按需讀取樣本通過，其中收據歷史四個原檔已有完整獨立讀回。Parquet、現行收據與三個來源子樹的整體逐檔核對仍是正式讀取交接及 C 回收的前置。桌面與手機實際瀏覽驗證收到新階段計數，相鄰兩次前端取樣約隔 61 秒。

| 美股分鐘子樹 | 舊 D 固定清冊 | 實際讀回 |
| --- | ---: | --- |
| `parquet` | 2,948,464 檔 | 已從 D 解到 E 並核對一個 C 樣本 |
| `receipts` | 6,237,628 檔 | 已核對一個 C 樣本。以固定 C 名稱全集對帳，唯一缺少的名稱是 0 bytes 的原寫入暫存檔。 |
| `receipt_history` | 4 檔 | 四檔及所有目錄的名稱、型別、權限和檔案 SHA 已核對。讀回 8,131 bytes，E 的暫時工作集已釋出。 |

第一次建立固定 D 清冊的 E 索引處理 15,654,490 列，耗時約 15 分半，使用約 6.2 GiB。此成本只在固定版本需要新索引時發生。三個樣本的固定版本按需讀取與 C 原件比對共 5.93 秒。剩餘兩棵的完整讀回、現行讀取入口驗收及 C 槽回收仍待完成。請用 [全資料監控](https://penguin72487.ddnsgeek.com/data-monitor/#storage-operations) 查看各階段的觀測時鐘與前置原因。開始取得固定總量及實測速度後，面板才會產生該階段的完成時間。

## 單份冷庫的日更與研究工作集

正式發布器把同一資料集的新增或修訂成員按來源路徑集中寫進 D。已經存在的封包可繼續供多個固定版本引用。來源完全相同時不發布布局轉換版本。明訂的目錄分組及大小策略繼續生效。Parquet 保存原編碼，SQLite 快照沿用既有逐庫量測及固定區塊選擇。

研究端可傳入當時保存的固定清冊。以下指令會在 E 解出指定目錄、逐檔核對 SHA，讓前景程式在該目錄工作。程式結束時會回收臨時目錄，持久化的研究產物應寫到專用輸出路徑。重複使用整份資料集的服務可用既有 `stockagent-data use` 租約。

```bash
source scripts/runtime_env.sh
run_fintech_python -m scripts.packed_snapshot fetch-subtree "$dataset" "$subtree" \
  --sync-root "$cold_root" --from-pin "$research_pin" --run ls
```

子目錄讀取會以串流核對完整的固定清冊，只替選中的成員建有界索引。跨出工作集的符號連結會要求改取能包含目標的上層目錄。冷庫鎖在 D 讀取結束後就交回。2026-11-25 在 Dune 固定歷史版實取 2018 年度子目錄，四個成員共 19,758 bytes，雜湊全部吻合，前景程式退出後 E 臨時目錄已消失。

永續保存的 FinMind 美國分鐘歷史由原保留登錄中的一份固定清冊保護，清冊包含三個歷史子樹。11 月 25 日 10:38 台北時間，原版的 371 個封包已完成獨立讀回，解出 11,851,944 個檔案，共 130,609,915,426 bytes。C 端逐檔比對按代號目錄分工，從 E 索引一次讀入該批名稱，持續核對內容 SHA、型別、權限及世代。重跑會重新列舉目錄與檔案，只有整批世代和固定版本收據都吻合才沿用已核對的內容。D 放鎖後仍由保留登錄維護該版本，C 比對結束再核對同一 D 版本與物件世代。讀者能接手、來源獨有資料已處理、程序引用已交接後，才能計入 C 實際回收。

同機以原始檔案交叉測試正向與反向順序。快取已暖時，舊程式核對 10,640 個 Parquet 花 3.30 秒，新四程序花 1.32–1.55 秒。15,829 份收據由 3.09 秒降到 1.41–1.54 秒。完整階段還包含數百萬個檔案的首次實體讀取，面板用該階段自身的最近速率推估。E 索引遺失或磁碟重新掛載時，原排程可從已固定的 D 清冊重建索引。檔案身分、權限或內容出現無法解釋的差異會保留現場供追查。
