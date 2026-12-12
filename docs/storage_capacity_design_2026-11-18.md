# Penguin 本機資料清冊、每日增量與容量設計

2026-11-18（台北）。C、E 是 SSD，D 是 HDD。每 GiB 為 1,073,741,824 bytes。資料引用量、實體配置、暫存尖峰與下載配額各有自己的計量方式。

11 月 20 日補上本機完整清冊、實際可用量、舊回存完成證據及準備封裝的容量排程。[最新 Penguin 本機容量與回收](penguin_local_storage_capacity_2026-11-20.md)

11 月 19 日已將 FinMind 試驗接入正式封存，完成九組新舊版本的逐檔還原。新的量測分別列出實際少寫、D 釋出與 E 待回存量。[正式分塊與回收結果](frozen_sqlite_block_delta_2026-11-19.md)

## 要保存的資料

本機發現的 33 個頂層 data_* 目錄均登錄了來源儲存規格。正式封存計畫有 66 個具名工作，另有按鍵產生版本的研究資料族。冷庫還包含歷史封存和已完成研究的獨立命名空間。三個數量有包含關係。[逐來源工作與狀態](../artifacts/data_quality/storage_footprint_20261118/source_roots.csv)、[33 個來源的落盤位置](../artifacts/data_quality/storage_footprint_20261118/landing_volumes.csv)、[逐資料集封存清冊](../artifacts/data_quality/storage_footprint_20261118/archive_datasets.csv)

| 資料 | 應保留的內容 |
| --- | --- |
| 台股、期貨、選擇權 | TW 公開資料、財報、交易日曆、TAIFEX 公告與行情、永豐歷史與即時擷取、日／分／逐筆／簿事件、FinLab、FinMind、TEJ。保存來源、精度、單位、發布與觀測時間、修訂、缺件及使用權限。 |
| 加密、外匯、海外行情與經濟 | Binance 與歷史歸檔、OKX、Bybit、加密參照／ETF／Dune／CoinMetrics、FRED、CFTC、Frankfurter、Pepperstone、Yahoo、OpenBB、政府與其他公開來源。不同交易場所的成交及同日不同發布版保有各自身分。 |
| 新聞及原文 | 文章、正文、來源版本、時間、授權與取得證據。網站只讀彙總或准許提供的欄位。 |
| 服務及控制資料 | 目前程式、網站、服務投影、交易狀態、帳本及資料庫的一致快照。已封閉的日誌物件、模式與決策物件、已完成金融提交憑證進入私有每日發布流程。可執行的救援還需要同一提交的指標、設定和帳本。 |
| 研究、訓練及救援 | 研究確實引用的版本、完整來源清冊、模型、最佳化器、RNG、程式及環境。可重建 panel、回放、解壓工作集依 reader、租約與救援引用管理。 |
| 未歸屬與在途資料 | 247 個未確認物件約 51.56 GiB 留在 E。進行中的索引、封裝、還原及傳輸各自依原收據交接。 |

23 個來源根位於 E。另 10 個根位於 C，其中 5 個下面有可見的 E 子掛載。根位於 C 且未觀察到 E 子掛載的來源是 data_tw_public、data_tw_shioaji_history、data_tw_futures、data_tw_index_derivatives_ticks 和 data_openBB。這是根與掛載點的盤點，目錄內另行引用的物件須依各自位置解析。

## 容量與穩態需求

20:30 的本機容量樣本如下。目錄清點在服務運轉期間進行，封存及磁碟配置保有各自的觀測時鐘。[固定容量樣本](../artifacts/data_quality/storage_footprint_20261118/capacity_2030.json)、[最近匯出](../artifacts/data_quality/storage_footprint_20261118/capacity.json)

| 卷 | 已用 GiB | 可用 GiB | 主要用途 |
| --- | ---: | ---: | --- |
| C／WSL ext4 | 1,694.17 | 1,155.66 | 服務與待交接的既有檔案 |
| C 實體 | 3,570.52 | 243.82 | Windows、其他資料與 WSL VHDX |
| E／工作 ext4 | 3,310.93 | 63.80 | 下載、增量、封裝、還原與當時待回 D 的舊封包 |
| E 實體 | 3,423.37 | 392.06 | 包含工作 VHDX |
| D 實體 | 3,693.51 | 32.49 | 穩定冷庫及同卷其他目錄 |

**同一編碼只留一份的容量下限**可由全部必要版本的 payload 和還原清冊求得。同一 SHA-256 與長度只計一次。20:22 完成全部 1,535 個命名空間的盤點，涵蓋 1,703 份版本清冊。1,534 份現行版本合計 **2,772.19 GiB（2.707 TiB）**。所有留存版本合計 **3,219.47 GiB（3.144 TiB）**，其中 **447.29 GiB** 僅有歷史版本引用。直接將每一版大小相加會多算 **683.10 GiB**。估算採用現有編碼，實際部署還須計入未發布資料、清冊外的控制檔、實體配置成本、獨立備份份數與服務熱工作集。更換編碼能省多少，須用實際資料和可還原的新格式驗證。

本輪有 **1,559** 個新格式、**118** 個舊格式、**26** 個增量或混合格式待確認版本。D 上已識別封存 payload 依 inode 計一次為 **2,711.67 GiB**，登錄在 E 的封存為 **488.65 GiB**。舊格式有 103 個未見其物理位置的名字，約 578.4 MiB。現行版本的 82 個缺少位置的資料集引用全部落在已授權處置的測試紀錄。編碼聯集反映還原需求，實際還原另依原收據驗收。

| 卷 | 穩態容量如何估算 |
| --- | --- |
| C | 已點名的程式、兩個交易服務、監控、服務模型、Discord 與 PostgreSQL 共 **169.49 GiB**。另加 OS、環境、其他在用資料與服務寫入尖峰。當沖目錄 **151.90 GiB**，其中 signals.jsonl 配置 **131.68 GiB**，有兩個硬連結。兩個名字共用同一份區塊。[服務工作集實測](../artifacts/data_quality/storage_footprint_20261118/active_service_roots.json) |
| E | 需要未歸檔增量、必要暖資料、同時獲准工作的尖峰、按需還原和預留。假設暖封存均已回 D、247 個未知物件按現有邏輯長度預算，一次處理最大的 **137.14 GiB** 封包，另留 **96 GiB**，單一輸出情境共 **284.70 GiB**。同時新建同大小的輸入和輸出則約 **421.84 GiB**。還要加當時的其他活躍來源、增量與還原租約。 |
| D | 假設所有留存編碼均在 D，扣除 **3,219.47 GiB** 和 32 GiB 預留，3,726.01 GiB 卷剩約 **474.53 GiB** 可容納其他資料、索引與新增量。20:30 D 已用扣除本輪已識別的 payload 後約 **981.84 GiB**，內含其他目錄與磁碟配置。回存 E 暖封存需分批准入。 |

上述單批情境合計約 **3.619 TiB**，涵蓋已點名的 C 工作集、E 單包工作空間與預留、D 一套留存版本及預留。仍要另加 OS、未封存的來源與同時使用的工作集。先前 **6.288 TiB** 是把 3.144 TiB 乘以兩個完整副本的比較算例。Penguin 採 **D 一份**的容量預算。僅存於 D 的歷史內容隨該實體磁碟的可讀性而存續。

### D 單份冷庫與跨版增量

22:22 已在原放置排程啟用 D 單份冷庫。C 保有程式、交易中帳本與服務常用資料。E 接收下載和服務封閉後的增量，依資料集整理、壓縮與暫存研究的解壓工作集。D 保存各資料集可獨立定位的版本清冊，以及所有必要版本共用的內容物件。清冊依序指向已編碼物件，還原任一固定版本可直接依清冊讀取。原先登錄的 E 封包會在 D 有足夠實體容量時逐批順寫、核對、切換讀取位置，最後回收原 E 副本。96 GiB 是 E 工作卷可用空間的營運目標。完成回存的判準是所有已登錄封包及未完成的交接筆數歸零。保留的 247 個未歸屬物件另計。[已生效設定](../artifacts/data_quality/single_d_cold_20261118/residency_adoption.json)

21:36 完整盤點涵蓋 1,535 個命名空間、1,704 份清冊。現行版本需 **2,772.19 GiB**，全部現存版本需 **3,219.48 GiB**。兩者相差 **447.29 GiB**，相當於現行版本量的 **16.1%**。這個差額同時包含真實舊觀測、歷史還原清冊、舊壓縮方式和包邊界造成的額外位元組。SHA 相同的編碼在聯集裡已只計一次。兩版的 SQLite 若壓成兩個 ZIP，即使大部分頁相同，也可能有兩個不同的 ZIP SHA。[固定完整盤點](../artifacts/data_quality/single_d_cold_20261118/encoded_baseline_2136.json)

逐資料集歸因另從各自有觀測時鐘的收據匯出。較大的歷史獨用編碼為台指期貨 **174.62 GiB**、新聞資料庫 **43.12 GiB**、台股分鐘訓練集 **26.22 GiB**。九個大包在這次觀測中合計 **5.34 GiB**，它們各自由至多 512 KiB 的現行成員引用。其中一個新聞 ZIP 的現行引用只有 **168 bytes**。新版本可把這些小檔與當次同資料集的變更一起封裝。處理已封閉的 SQLite 時，維護程序必須匹配原操作、原快照、內容及讀取權限，原研究綁定照常有效。當所有較早的必要版本也解除引用，原回收程序才可把減少的引用換成實際可用空間。[歷史成本明細](../artifacts/data_quality/single_d_cold_20261118/version_history_costs.csv)、[大包與實際引用量](../artifacts/data_quality/single_d_cold_20261118/head_sparse_packs.csv)、[明細觀測範圍](../artifacts/data_quality/single_d_cold_20261118/version_cost_observation.json)

每日整理沿用 03:00–07:00 的原排程。未變檔共用前版物件。已有原始區塊索引的檔案會重用相同區塊。可驗證為追加的資料，舊前綴和各區塊完整 SHA 都吻合後，才只存新增的尾段。尾段尚小時可與下一個增量合併。已經壓成 ZIP 且任意位置被重寫的大資料庫，仍可能需要重新編碼。同一來源和資料集的真實 SQLite 各抽 32 個同位置的 1 MiB 區塊，OpenBB 有 19 個吻合、FinMind 流量庫有 30 個吻合、FinMind 的補充更新觀測庫為 0。初次按檔名配對曾混入 TEJ 和新聞各一份 queue.sqlite3，已從版本比較中排除。抽樣只能評估適合採用哪種增量，無法得出全庫最佳壓縮率。[實際區塊抽樣與來源核對](../artifacts/data_quality/single_d_cold_20261118/sqlite_revision_samples.json)

再對同一份 FinMind 流量庫的兩個完整快照逐區塊實測。以 1 MiB、zlib level 1 獨立壓縮，新版單獨儲存需要 **178.66 MiB**。已有前版時，996 個區塊中有 801 個可以直接重用，新增的壓縮資料為 **34.19 MiB**，減少 **80.86%**。實驗逐 byte 還原新版並吻合原始 SHA-256，容量比較扣除了雙方的索引。這是此資料庫、兩個指定版本與這種編碼的實測，既有 ZIP 版的正式占用仍以已提交的 D 清冊為準。[完整雙版本重建結果](../artifacts/data_quality/single_d_cold_20261118/sqlite_delta_full_finmind.json)

研究可用 `data_cache.py use` 指定固定版本。首次在 E 解壓並驗證，第二次讀取檢查同一版本的 READY 並展延租約。預設租約七天，現有 GC 依引用、保留登記與使用狀態回收。公有與私有還原目錄獨立。正式研究的版本交由研究 pin 保留。當時的台股測試資料含 2 個檔案共 272,002 bytes，已透過實際 D、E 連走兩次完整入口。[D 讀回與 E 租約證據](../artifacts/data_quality/single_d_cold_20261118/d_to_e_demand_readback.json)

23:02 的本機交接收據顯示，切換單份政策後已有 2 個 FinLab 封包完成 D 獨立讀回，核對 D 的檔案身分後回收 E 副本，共釋出 **1.31 GiB**。另有 **1,882 個**已登錄封包，合計 **485.34 GiB** 待回 D。當時 D 可用空間約 **32.00 GiB**，可寫入的保留線以上空間為 0。已查得原始來源的 9 個 SQLite 工作全部在原佇列。原 worker 和 reader 版本已配對，讀取端 329 項驗收通過，本輪整合測試 2,117 項通過。下次可提交的時間取決於舊版持有者解除引用並實際回收多少 D 空間。網頁每分鐘顯示兩種容量、剩餘封包、當前原因及估時狀態，已核對桌面與手機顯示。[本機交接收據](../artifacts/data_quality/single_d_cold_20261118/local_policy_readback.json)、[載入版本及讀取驗收](../artifacts/data_quality/single_d_cold_20261118/operational_acceptance.json)、[整合測試](../artifacts/data_quality/single_d_cold_20261118/combined_acceptance.log)、[公開頁讀回](../artifacts/data_quality/single_d_cold_20261118/dashboard_readback.json)

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/data_cache.py use "$dataset" --snapshot-id "$snapshot_id"
run_fintech_python scripts/report_local_storage_capacity.py --version-costs --output artifacts/data_quality/single_d_cold_20261118
```

### 使用量差額

- D 上 15 個 StockAgent 專案目錄另外用 Windows 原生目錄列舉盤點，跳過 32 個重解析點，讀取檔案長度合計 **3,090.75 GiB**。其中主冷庫 **2,909.48 GiB**、獨立 lake **133.86 GiB**、歷史效能工作區 **37.71 GiB**，舊還原與遷移目錄分別為 **5.79、3.69 GiB**。這個數字按路徑計算，硬連結各有一個名字，不能直接用作可釋放量。主冷庫與本輪封存清冊共用大量實體區塊。[D 逐目錄統計](../artifacts/data_quality/storage_footprint_20261118/d_project_directories.json)
- 其中 11 個已完成試驗的 CSV 均經 Windows 原生全檔 SHA 與原收據核對，長度均為 **290,283,144 bytes**，內容逐份吻合。20:53 保留一份正本後，以原清理程序回收 10 份，D 實際釋出 **2,902,835,200 bytes（2.70 GiB）**。已重新讀回保留的完整 CSV，逐筆確認舊副本已移除、相鄰驗收與研究記錄仍在。另有一份試驗缺完整驗收紀錄，仍保留。[回收前固定清冊](../artifacts/data_quality/storage_footprint_20261118/d_benchmark_donor.json)、[回收後與正本讀回](../artifacts/data_quality/storage_footprint_20261118/d_benchmark_retirement.json)
- E 單次去硬連結盤點得到下載工作區 **1,942.68 GiB**、遷移區 **555.35 GiB**、封存目錄 **488.85 GiB**、傳輸 **133.04 GiB**、還原 **103.72 GiB**、build **72.02 GiB**、verify **8.15 GiB**。遷移中的版本工作區單項約 **368.2 GiB**。已封閉的 SQLite 快照資料檔約 **175.22 GiB**，其中不同 inode 的相同收據 SHA 與長度合計有 **21.77 GiB** 重複量。各自的恢復及執行引用仍有效。八個最大快照各抽 512 頁均無全零頁。E 盤點完成 650／652 個固定根，另兩個狀態檔在掃描中替換，運作中的 WAL／SHM 也有變動。[E 目錄盤點](../artifacts/data_quality/storage_footprint_20261118/e-census/result.json)
- C 的舊 FinMind、FinLab、TEJ 根約 **170.33、159.54、15.7 GiB**，artifacts 約 **188.76 GiB**。FinMind 的舊複製收據列有排除的美股分鐘等子樹，整個舊根不能共用一份局部交接收據。宿主回執中當前 WSL VHDX 配置約 **2,760 GiB**，高於 ext4 當時已用約 **1,073 GiB**。釋出 guest 區塊、回收 Windows 實體配置和資料去重採用不同證據。[宿主回讀](../artifacts/data_quality/storage_footprint_20261118/web_samples.json)
- 真實訊號檔取 32 個均勻分布的 256 KiB 視窗。Zstd 3 編碼剩原長 **1.98%**，解碼逐 byte 相等，整檔依樣本外推約 **2.60 GiB**。同法測開盤修復延遲記錄為 **5.59%**、一個現存 Parquet 檔為 **85.71%**。訊號 reader 仍使用原始 JSONL 位移，也有硬連結與回滾引用。原檔保留。[可還原壓縮樣本](../artifacts/data_quality/storage_footprint_20261118/compression_sample.json)
- 21:03 完成 C／WSL 同一檔案系統的單次全目錄計量。2,843 個規劃根均有回報，硬連結區塊只計一次，合計 **1,690.82 GiB**。專案占 **1,488.44 GiB**，其中 service_data **581.13 GiB**、artifacts **188.76 GiB**、OpenBB **142.53 GiB**、台指衍生品逐筆目錄 **109.05 GiB**。Miniforge 整個根 **40.57 GiB**。掃描時服務與維運目錄持續更新，總量是運轉中盤點。CSV 的父目錄包含其子目錄，各層請分開讀。[C 逐目錄](../artifacts/data_quality/storage_footprint_20261118/c_directory_usage.csv)、[C 掃描收據](../artifacts/data_quality/storage_footprint_20261118/c-census/result.json)、[E 逐目錄](../artifacts/data_quality/storage_footprint_20261118/e_directory_usage.csv)

## 每天會增加多少

| 範圍 | 實際觀測 |
| --- | --- |
| 永豐 10 組資料 | 88 個間隔日實測淨增 **1.30 GiB／日**。近 30 日依現存檔案修改日計算的活動量平均 **1.29 GiB／日**，包含整檔改寫。 |
| FinMind | 近 30 個台北完整曆日，一般補充與 Sponsor 目前完成／部分完成任務的帳列量分別平均 **0.312**、**0.016 GiB／日**。分別有 23、20 日仍有相應紀錄，依最近一次任務時間歸日。 |
| FinLab | 30 個完整配額日的官方已用量取樣，日最高值平均 **1.93 GiB／日**，最高 **4.88 GiB**。此數字計入網路配額。 |
| 原排程已完成的日常增量 | **11/11–11/17 共 24.88 GiB**，每日 **1.15–9.03 GiB**，平均 **3.55**、中位數 **1.99 GiB／日**。每日有 8–17 個來源可對帳。只計有固定前版、完成來源檢查、且版本發布時鐘落在該次工作的新增編碼。同一 manifest 計一次，未變動的檢查計零。11/10 曾出現 **160.14 GiB**。[逐日封存收據統計](../artifacts/data_quality/storage_footprint_20261118/observed_daily_merges.csv) |
| 全封存 | 最近 7 個完整曆日，留存封包依首次可見發布日計算，平均 **193.17 GiB／日**、最高 **475.53 GiB**，包含歷史回補及重封裝。 |
| 本機各卷 | 同 7 日的平均淨變化為 C／WSL **−42.23**、E **+189.73**、D **−12.72 GiB／日**，當中包含搬移、暫存與回收。 |

以上數值的母體、時鐘與單位不同，全專案歷史的唯一新增觀測量無法直接相加還原。以七日日常封存均值規劃，假設每天 3.55 GiB 全數長期留存，一年需要約 **1.27 TiB**。未完成基線與其他來源仍會增加需求。現在完整封存盤點會記首次觀測的內容身分，首份建立基準，後續區間分別計新增編碼與留存量淨變化。原日常發布也開始記相對固定前版的異動檔案量和實際新增編碼。跨日缺樣保留原區間。早期缺少原始收據的日子留空。[逐日計量](../artifacts/data_quality/storage_footprint_20261118/daily_activity.csv)

## 寫入、還原及實作驗證

1. C 執行下載器和服務。已完成 E 交接的來源在原生 ext4 工作目錄接增量。現行帳本及活躍資料庫沿原 owner 提交。下載器各自的 downloads 子目錄也屬於 E 增量入口。
2. 每日 **03:00–07:00 台北時間**由原排程開始整理。一般追新只新增異動，完整清冊可直接定位各資料集。D 依來源集中循序提交，穩定大包只在整理有實際收益時重寫。研究和救援保留固定版本，跨版內容重用。
3. 當沖的私有排程已納入封閉的 journal 物件、模式／決策物件與金融提交憑證。原發布器在 E 組包，再向 D 提交。目前的訊號全檔與同次提交指標仍由原服務保存。三組新增項目的實際狀態列在工作清冊。
4. 已在 E 的整檔 blob 可透過固定的開啟描述符直接送 D，目的端仍驗證完整 SHA。C 等其他卷的整檔先在 E 以內容身分封閉，可在 D 恢復容量後接續。相同已編碼 ZIP 共用同一個待提交名字。小型還原清冊在一次讀取後驗證及解碼。遇同一全域鎖只花一輪有界等待，其他 authority 仍可前進。
5. D 持久提交、reader 交接及原引用檢查通過後回收對應工作副本。還原時先由 D 順讀至 E，將服務需要的工作集裝入 C。來源待釐清、容量不足或有持鎖者時，排程保留證據與原版本。

針對偶爾取整個資料集的研究，穩定基底與後續增量依來源、資料集及時間相鄰配置。依版本清冊尋址，共用相同的內容物件。一般日更新沿用未變動的物件，保留研究或救援真正引用的版本。每夜用當日變更建立增量，只有合併能實際減少尋道或可回收舊區塊時才重寫基底。小型隨機更新、控制交易與索引在 SSD 完成，HDD 主要接收大型循序串流。原生 Parquet、ZIP 等已編碼資料依實測選擇直接保存或重新編碼。還原保留原始檔位元組與硬連結關係。

若 D 與 E 合計能調度的空間低於下一批的輸出與保留量，單純把物件在兩卷間搬移不能增加合計容量。21:13 原回存排程累計已交接 **483 個物件**，E 實際回收 **35.71 GiB**。同期服務與下載仍有寫入，E 當下可用 **63.26 GiB**，距 **96 GiB** 還差 **32.74 GiB**。D 可用 **34.50 GiB**，扣除 32 GiB 預留，當下可調度 **2.50 GiB**。原排程會先讓已取得交接證據的 D 舊封包回收，再繼續回存。全量穩態的完成時間取決於可實際回收的 D 位元組與每日新增量。[最新容量及原排程讀回](../artifacts/data_quality/storage_footprint_20261118/final_readback.json)、[worker 與 reader 驗收](../artifacts/data_quality/storage_footprint_20261118/capacity_worker_readback.json)、[SQLite 封閉快照盤點](../artifacts/data_quality/storage_footprint_20261118/sqlite_snapshot_footprint.json)

在 E 低於工作預留時，原 v3 還原會替幾個檔案建立磁碟 SQLite 分組索引。現在對上限 128 個檔案、實際序列化 metadata 合計不超過 256 KiB 的小工作使用記憶體索引。大工作和 chunk 串流仍使用原有路徑，資料檔寫入與逐檔 SHA 驗收照常進行。

16 MiB 真實行情樣本的跨檔案系統對照包含發布、還原與全 SHA。額外中轉寫入從 16 MiB 降至 0。ABBA 四次測量，組內中位數由 0.158 秒降至 0.097 秒。介質為 tmpfs 與 WSL ext4。實體 HDD 上限和全庫完成時間仍須依運作收據量測。[端到端實測](../artifacts/data_quality/storage_footprint_20261118/publication_benchmark.json)

在實際 D 槽用 Win32 無緩衝循序讀取四段互不重疊的 64 MiB。1 MiB 區塊兩次為 **132.55、159.76 MiB/s**，8 MiB 區塊兩次為 **163.96、160.28 MiB/s**。這是運轉中主機的唯讀樣本，涵蓋實際控制器與儲存裝置。大封包採用現有 8 MiB 串流有實測依據。大量小檔的 metadata 掃描只用於基準盤點，網站每分鐘從收據讀取。獨立 SHA 讀回、清冊提交與來源回收都另計耗時。[D 槽實測](../artifacts/data_quality/storage_footprint_20261118/d_sequential_read.json)

本輪 **1,708 項**封存、遷移、回收、監控和還原測試通過。執行中的 worker 版本和讀取端驗收綁定吻合，原讀取端的 **329 項**驗收通過。三個新服務封存工作已進原排程，首次 D 提交仍在等 E 容量。另一次跨網站回歸有兩個既有的服務頁版本字串、systemd 啟動逾時斷言失敗。[功能測試](../artifacts/data_quality/storage_footprint_20261118/accepted_storage_stack.log)、[跨網站測試](../artifacts/data_quality/storage_footprint_20261118/regression.log)

網頁每分鐘讀容量及進度。封存與日統計標示各自的觀測時間。例如 20:58 的新盤點遇見台指期貨發布者持鎖，只觀測到 1,534 個命名空間。容量預算沿用有獨立時鐘的完整盤點，頁面另顯示新一輪已清點的小計與待查數。重建 CSV 與 JSON 可執行下列指令。[全資料監控](https://penguin72487.ddnsgeek.com/data-monitor/#storage-inventory) [實際桌面與手機讀回](../artifacts/data_quality/storage_footprint_20261118/web_complete_budget.json)

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/report_local_storage_capacity.py --output artifacts/data_quality/storage_footprint_20261118
```
