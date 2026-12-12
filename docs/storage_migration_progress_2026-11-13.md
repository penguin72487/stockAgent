# D／E 封裝遷移：2026-11-13

以下時間均為台北時間。本機遷移尚未全部完成；原排程與每分鐘監控持續運作。

## 目前新舊清冊

06:31:39 的最近完整格式盤點涵蓋 **1,303 個資料集**，沒有因工作中而漏盤的資料集。
這是逐資料集的非原子 metadata 觀測，包含研究產物，並非 1,303 個供應商。

| 現行主版本 | 資料集數 |
| --- | ---: |
| 新封裝 | 1,198 |
| 舊封裝 | 103 |
| 混合主版本 | 1 |
| 無主版本，仍有保留版本 | 1 |

已確認新主版本的來源包括 FinLab `finlab-research`、FinMind `finmind-free`、
台股公開 `local-tw-public`／`tw-public`、新聞全文 `news-fulltext-local`、
期貨 `local-tw-index-futures` 與 Binance。新聞、期貨、台股公開仍各有舊版本引用；
「主版本已新」不等於所有舊物件可刪除或 NAS 已驗收。

| 物件分類 | D 名稱數 | D 參照長度 GiB | E 名稱數 | E 參照長度 GiB |
| --- | ---: | ---: | ---: | ---: |
| 新封裝 | 2,325 | 2,039.58 | 571 | 439.04 |
| 舊封裝 | 21,191 | 233.26 | 4,307 | 180.37 |
| 增量／混合待確認 | 618 | 26.20 | 0 | 0 |

上表為已登錄名稱及參照長度，不是磁碟已用空間，也不能逐資料集相加當作可回收容量。
同一物件可被多份版本引用。103 個缺少的舊物件名稱亦不是 103 筆金融觀測；
其中 `tw-public` 的 16 個缺件只出現在歷史版本，現行主版本缺件為零。

- [全 1,303 項逐資料集 CSV](../artifacts/data_quality/storage_migration_20261113/dataset_archive_inventory.csv)
- [103 項舊版及 2 項其他狀態 CSV](../artifacts/data_quality/storage_migration_20261113/remaining_dataset_archive_inventory.csv)
- 固定原始盤點：`artifacts/data_quality/storage_migration_20261113/initial_layout.json`。

08:33:51 的獨立容量快照：D 可用 **523.88 GiB**；E 原生工作卷可用
**447.16 GiB**、Windows E 後端 **879.30 GiB**；C 實體可用 **136.89 GiB**，
WSL guest 可用 **676.70 GiB**。guest 可用量與 Windows 實體後端分開計算。
目前原排程停止新開大量搬移的直接原因是交易保護，並非 D 已滿。

## 剩餘項目與處理責任

另以最多四個 metadata 讀取工作，核對全部 105 個非新主版本；沒有讀取 payload、
解出歷史或授權刪除。固定結果在
`artifacts/data_quality/storage_migration_20261113/old_head_diagnostics.json`。

- 13 項舊狀態快照有當前 parent 的精確引用，包括新聞、TEJ、FinMind 與期貨。
  這些由原依賴／交接 owner 保留，不能刪 pin 或把 SQLite 狀態獨立改版以清空佇列。
- 4 項舊主版本精確符合既有測試丟棄政策。它們分別是兩個 `artifact-auto-artifacts-*`
  與兩個 `legacy-vast-return-*`，屬舊效能／smoke 測試；不將其缺件當成金融資料重抓。
  授權匹配不代表已執行退休，本輪沒有刪除其 head 或改寫完成收據。
- 1 項固定研究資料已修正篩選並納入原排程，詳見下節。
- 其餘 85 項舊主版本、1 項混合主版本，仍由原有界探索、來源及退休 owner 逐項判定；
  metadata 診斷不把它們宣稱成全部阻塞或全部可刪。
- 1 項無主版本的 metadata 無法解析，保留原證據，不選舊 head 偽裝最新。

較大的舊引用包括新聞全文狀態約 39.30 GiB、固定 FinLab 台股研究歷史
28.98 GiB、歷史 Vast 回傳約 19.11 GiB、TEJ 狀態 14.93 GiB、兩份 FinMind
舊狀態 13.71／5.72 GiB。這些數字仍是 D 參照長度，不是獨占或可刪容量。
`training-dataset-recipes` 舊 E 準備版本繼續標為 `source_head_advanced`，
保留約 2.46 GiB，不覆蓋現在的新 head。

## 已實作的兩項修正

**交易日曆跨年。** 官方 feed 已發布下一年度行事曆；本機同時保存 2026／2027
兩年的版本。原驗證器先取全檔最新 `_as_of_date`，因此拿到 2027 發布版本後，
誤報 2026 沒有資料。現在先選事件年度，再選該年度最新的完整官方版本，保留
同年度更正、截斷、來源與發布時間檢查。[TWSE 官方 API](https://openapi.twse.com.tw/v1/holidaySchedule/holidaySchedule)

本機官方 parquet 的 SHA 維持
`6e64340b73d4782cc98cdac82775b7d3f35e42ae7892a5cd03c0405bb3dc1f1f`，
沒有改寫原始資料。原 ExecCondition 已自然載入修正，實際 journal 回報
`official TWSE schedule as-of 2026-09-16: ordinary weekday session`。
本輪沒有重啟當沖、公開 gateway、監控或儲存 worker；未宣稱所有長駐消費者已熱載入。

相同排程檢查三次觀測的平均 wall time 由約 **0.532 秒降至 0.075 秒**，
約減少 86%；修正後可重用原年度證據快取。這是檢查子程序的暖快取測量，
不包含外層 shell 啟動，也不是整庫遷移倍數或硬體極限。

**固定研究資料被 provider 名稱篩選排除。**
`tw-public-research-finlab-2014-v4` 已有可讀的固定冷庫 head，卻被 `finlab` 名稱
排除，造成它的 288 份舊版本歷史持續留在舊布局。
現在只放行精確 dataset、`data_tw_public_research_finlab_2014_v4` 根目錄、
`private-owner-research-training-not-live-or-strict-pit` 角色的組合；
其他 live、TEJ、factorized 及未知 FinLab 名稱維持原 owner。
探索快取升為 v8，註冊內容加入指紋，避免沿用舊排除結果。

真實 metadata 唯讀規劃已找到固定 SHA
`4df23dfe8ee9ebc6091534673b3860680c2bf592a7a3c0683948f750427be121`，
16 個來源檔、1,166,343,153 logical bytes。原串流 repacker 讀這份固定冷庫版本，
不碰 `/srv/stockagent-live` 的研究來源。目前只是已納入候選，**尚未執行本次實體改裝**。
完成新格式發布後，舊歷史仍須通過原引用及退休條件，不把 28.98 GiB 當作保證釋放量。

## 自動排程、並行與預估

已核對原三條 timer 均在運行：D→E 位置搬移、E→D source-local 封裝、D 舊封裝退休。
目前服務的 `exec-condition` 表示交易保護暫停，而非 deadlock 或正在處理資料。
封裝／退休有 120 分鐘 runway，今日 06:20 起不新開；位置搬移有 20 分鐘 runway，
08:00 起不新開。**最早 13:30 後由原 timer 重新檢查並自動續跑**，仍須當時容量、
來源與短交接鎖通過，不需另發手動命令。

E 的 metadata／壓縮可用既有有界工作池並行；D 保留單一順序輸出，避免多工作在同一
HDD 上互相尋道。原正進展波次可連續處理，波次間釋放 owner；固定容量上限維持
`maximum_wave_bytes: null`、來源包 `pack_target_bytes: 0`，只受真實可用量、
既有 reserve／lease 與成員 metadata 界限約束。普通增量合併仍在 03:00–07:00，
與初始遷移補跑分開。

網站原 `/data-monitor/api/storage` 已實際讀回三條排程的
`tw_day_trade_priority_window` 與 `work_not_before_utc=2026-11-13T05:30:00Z`，
監控服務持續每 60 秒更新。最近完整新舊盤點的時間仍顯示 06:31，不將容量刷新冒充
重掃完成。尚有缺少完整工作量、來源依賴與速度的階段，總完成時間維持待估；
13:30 是開工條件，不能顯示成抓完／遷移完時間。

來源備份暫停、lab203/NAS 新格式採用與逐批驗收維持獨立；lab203 舊封裝仍等完整
遷移及其驗收後回收，Penguin 繼續按自己的原 owner 邊遷移邊回收。
Vast 備份驗證未恢復。本輪無新的 NAS 資料 ACK，也沒有新增遠端交接需求。

## 驗收證據

日曆修正涵蓋跨年度、未發布年度、同年度截斷及無效日期；研究註冊涵蓋名稱／根／角色
負例、快取失效，以及經原串流封裝、固定指紋一致、原檔保留的微型端到端重建。
只有測試 fixture 解出兩個小檔，沒有對真實歷史展開全量驗證。
排程、日曆、快取與退休共 **226 項測試通過，0 失敗、0 略過**，測試耗時
6.564 秒，含完整啟動的監督命令耗時 7.936 秒；兩種時間口徑分開保留。
完整測試與最終 source SHA 見本輪 `acceptance.json`，保留初次測試缺少 `Path` 匯入、
一次測試檔名錯誤的失敗證據及其修正重跑，不把無測試執行當作通過。

全部本輪證據位於 `artifacts/data_quality/storage_migration_20261113/`。
