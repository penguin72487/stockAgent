# D 封存遷移：2026-11-14 第二輪實作與驗證

沿原 `storage-single-authority-20261025` 繼續，先記錄
[執行計畫](storage_migration_execution_plan_2026-11-14_round2.md)，再修改原回收、
盤點與正式 reader 驗收入口。以下時間均為台北時間；這是本機工程與遷移
證據，不是全資料還原或 NAS 驗收。

## 最新清冊與剩餘範圍

原 observer 在 **03:28:43** 產出的 1,303 個封存資料集主版本分類如下。
此索引包括已登錄放在 E 的物件；主版本換新後仍可能有需獨立回收的舊歷史。

| 狀態 | 資料集數 |
| --- | ---: |
| 新封裝 | 1,291 |
| 舊封裝 | 7 |
| 混合／無 head | 各 1 |
| 格式待確認 | 1 |
| 尚未觀測 | 2 |

舊七項是原期貨控制狀態一項、E 上的兩份研究來源、已授權測試處置兩項，
以及原歷史缺件兩項。最後兩個未觀測項目是 `crypto-reference` 與
`tej-research`；後續 metadata 診斷中前者的兩份 manifest 均通過結構驗證，
後者仍遇到其原 dataset publication owner。這些沒有被算成成功或資料遺失。
`training-dataset-recipes` 的格式待確認已另用標準 32 層來源證明通過；
原觀測器下一次執行會沿用這個共用檢查，沒有為此另複製 raw 或重封裝。

原完整清冊曾停在 00:09 的 1,266 新／35 舊；本輪修正後已能產出上述新結果。
其中兩項仍未觀測，`incomplete_datasets=2` 保留，原 timer 會重試。
完整逐項分類、原時鐘及 D／E 引用量在 `latest_verified_dataset_inventory.csv`，
未完成項目及各自 owner 在 `remaining_owner_plan.csv`；引用量不當作可刪除量。

## 已完成的固定來源

01:58 逐份以原 resolver、現行 head、source-layout 證明及配對原發布收據
核對：上輪新增的 **12／12** 份固定封存都已發布新封裝；12 份原收據的
`old_release_removed` 均為 true。合計原邏輯資料 8,691,654,124 bytes。
該旗標不等於整個原邏輯大小都轉為新增可用空間；仍被其他版本引用的
共用物件照原 owner 保留。

來源是四份固定 WSL 舊封存，以及八份已封閉的訓練回傳；完整 dataset、
原／新 manifest SHA、snapshot、配對收據 SHA 與各自觀測時間保留於
`artifacts/data_quality/storage_migration_20261114_round2/cohort_publications.json`。
這不是由「候選佇列為空」推測完成，未修改 producer 或當沖輸入。

先前曾以 00:09 清冊加這十二份後續證明核對到 1,278 個新封裝；這個中間
證據另存 `pre_census_latest_verified_layout_union.json`。現在以較新的原
observer 觀測為基底，不重複加計這十二項，也不覆寫任何原始發布收據。

## 瓶頸與修正

1. 真實持有全域 publication 排他鎖的原退休程序，stack 位於
   `fresh_manifest_references` 的 `_read_manifest`，原八個 metadata worker
   在等待。原因是舊備份 catalog 之外的新 manifest，每次退休都在主執行緒
   重新讀取、解析與驗證。現在完整引用結果以精確檔案身分和 loaded validator
   綁定，放在 E 的有界 SQLite 控制快取；每次仍完整列舉及 fresh stat，
   沒有快取「沒有引用」，也沒有跳過 pin／head／FD／替代版本與 unlink journal。
2. cache miss 沿原八個 worker 處理，16 個待讀工作及 64 MiB 來源 bytes 的
   有界批次；超大檔案單獨完整讀取。快取 checksum、schema、authority、
   inode／ctime 或程式版本不符，回原來源 validator。可選快取無法開啟或
   缺保留空間時也沿原完整掃描，不拿快取錯誤當作空引用圖。
3. 正式回收 journal 與 CLI 回報 `manifest_reference_scan`，保存實際
   manifests checked、source reads、cache hits 及 elapsed，而非以程序活動
   宣稱提升。02:05 的正式 E cache 已有 1,246 筆綁定，約 1.64 MiB。
4. 完整盤點曾完成 1,186／1,303 項後遇到 publisher 而取消；現在原 observer
   起跑前與資料集之間可短暫等原 owner 最多 60 秒，不持有部分鎖、不做全庫
   長讀鎖，期間繼續重查交易優先 guard。一般 collector 預設仍零等待；
   dataset owner 忙碌仍保留原 partial 行為，到期仍保留舊完整快照及原時間。
5. 後續正式 stack 顯示主執行緒在序列讀 dataset 目錄，八個 worker 閒置。
   目錄列舉與 no-follow stat 已一起移至原 worker pool；每個活躍 iterator
   一次最多 512 筆，大目錄續批，退出時取消未開始工作、等候原 I/O 並關閉
   iterator。完整引用集合不依賴批次到達順序。正式 journal 的兩個相近掃描
   由 1,308 份／34.791 秒變成 1,304 份／12.183 秒；來源重讀分別 0 與 1。
   這是實際不同退休交易的現場觀測，未當作固定來源的嚴格 A/B 倍速。
6. 又找到真正導致整輪丟棄的來源之一：observer 把公平退休 turn 檢查放在
   每個內部步驟及 progress 回報。現在退休 admission 在取得讀 owner 前
   執行，已進入的有限資料集讀取完成後釋放；交易／容量 guard 仍在內部
   執行。遇到全域 owner 或 admission busy 時，只在同次 census 延後該項
   最多兩輪，保存其他成功觀測；不重試來源錯誤或 dataset owner partial。
   等待時不持有部分 owner，耗盡仍保留舊完整快照。獨立測試確認退休
   reservation 仍阻擋新 admission、內部交易 guard 未取消，以及 progress
   不會因後來的 retirement reservation 把已核對工作全部丟棄。
7. 現行 head 沿用 `source_layout_confirmed` 的共用追溯上界，修正原八層
   限制對較長增量鏈的誤判；真實十二代 manifest fixture 證明沿用來源仍
   可確認，而歷史列和遠端非 inherited 模式沒有放寬。Observer 另外把
   classifier 身分固定在工作起點，避免執行途中改版讓舊觀測取得新版快取資格。

## 固定 metadata 實測

使用 E 的一次性、最多 128 MiB 控制 metadata 工作區，固定 volume 身分與
原保留門檻；64 份 manifest、每份 2,048 個合成 object descriptor，無正式
raw payload 複製或解壓。它不是金融資料集，也未當作跨機還原證明。

| 掃描 | 耗時 | CPU 時間 | 來源 manifest 重讀 | 快取命中 |
| --- | ---: | ---: | ---: | ---: |
| 無快取、同樣有界平行 | 4.128 秒 | 3.131 秒 | 64 | 0 |
| 首次填入快取 | 5.598 秒 | 3.502 秒 | 64 | 0 |
| 暖快取 | 1.940 秒 | 1.557 秒 | 0 | 64 |

三次完整引用圖 SHA 相同，三次仍 fresh stat 全部 64 份 manifest。這個工作負載
暖掃描約 2.13 倍、wall 約少 53.0%，不外推為全機遷移倍速或硬體上限。
這是最後平行目錄版本；前一階段固定量測另存 `manifest_benchmark.json`，
最後結果在 `manifest_benchmark_parallel.json`，沒有覆寫舊證據。
可重跑入口是 `scripts/benchmark_manifest_references.py`。

最初量測啟動保留於原 run：一次使用了不存在的 `check(required_bytes=...)`
參數，已修正；一次原 Windows 空握手無法取得可用 endpoint，未發出資料 I/O。
最後量測依一次性控制 metadata 的固定 E 身分及有界空間 admission 執行，
沒有放寬正式來源下載、遷移或 Windows 實體容量 gate。

## 驗收、採用與仍未完成

引用／回收的最新固定測試 94 項通過，包含暖快取後新增共享 owner、pin、
程序引用、來源競態、快取損壞／schema／路徑、ctime、inode 與 validator
變動、大目錄續批、平行列舉及失敗時關閉。其他原排程／回收／串流回歸
438 項、原控制角色 143 項、盤點／遠端格式 62 項與共用 caller 39 項亦通過。
以 XML case key 聯集計算為 855 個不重複案例，零失敗、錯誤、略過。
新增 classifier 測試插入位置曾使原 fixture 的斷言跑到另一項測試；已將
原測試的全部斷言放回正確位置，保留失敗 run 並重新通過完整相關集合。
正式 reader 採用擴充至包含快取與歷史回收案例，最後 290 項通過；原 code-only
交接重疊曾令一份 post-test worker 身分檢查正確失敗，保留原失敗，不以該份
失敗收據宣稱採用。02:39 的原自動 handoff 曾核對 worker／reader／來源都為
`3ec9dc8814a12bfdc5ab1172c7e49672ac765eb1c1a77e9ffe541f3911e8658b`，
24 份既有 migration release、原三條 workflow chain 及私有設定保留；
原 SQL 凍結狀態升級持有 activity lease 時本輪沒有將其強停。其後該原工作
曾記錄 KeyboardInterrupt，本輪保留原日誌，沒有當成升級完成。另有儲存
程式持續改版，較早 accepted 不能代表最新整機 readiness；已提出協調問題，
保留重疊工作，最新版本仍由原自動 handoff 接續核對。歷史接受證據在
`historical_accepted_native_rollout.json`；當前狀態以
`final_runtime_adoption.json` 及 `acceptance.json` 的實際時間／等待原因為準。

最後桌面／手機 Chromium 驗收有 109 筆通過紀錄，零 provider API 呼叫；狀態、
預排、完成時間與等待資訊沿原全資料監控頁投影，不新增搬移／刪除 owner。
容量及運行狀態每分鐘更新；完整資料集盤點保留自身的完成時間，不把較早
數字改標為現在，也不由局部證明假稱全部歷史或 NAS 驗收已完成。

仍保留原 parent 引用、來源／一致性狀態、已知歷史缺件、測試 disposition、
mixed／無 head 的各自 owner。這些條件與可自動回收的舊編碼分開，不為了
清空佇列而移除 pin。C 留服務／控制、E 留工作與登錄溢出、D 留資料集封存；
原來源備份暫停政策不變，lab203 舊包仍等其完整遷移與配對 NAS 驗收；
Vast 驗證未恢復，訓練保留。

本輪證據在 `artifacts/data_quality/storage_migration_20261114_round2/`。
完整清冊、容量、原 queue、最後正式採用、測試聯集與未解範圍會固定在
`acceptance.json`；原工作目標維持未完成，不宣稱所有歷史、缺件或 NAS 均已處理。
