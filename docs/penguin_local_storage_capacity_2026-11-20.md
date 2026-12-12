# Penguin 本機單份冷庫容量與回收進度

2026-11-20 台北時間。本報告以 C 執行服務、E 接收與整理增量、D 保存一份正式冷庫為容量目標。清冊的觀測時間、實體可用量、已退休檔案與正式封存的提交分別計量。

## 需要保存的資料

已清點 33 個來源目錄、66 個具名發布工作，以及 D 封存清冊中的 1,549 個命名空間。來源、下載根與發布工作的粒度各有用途。[33 個資料根與磁碟](../artifacts/data_quality/storage_footprint_20261120/landing_volumes.csv) [66 個工作、寫入者與實際狀態](../artifacts/data_quality/storage_footprint_20261120/source_roots.csv) [逐資料集封存清冊](../artifacts/data_quality/storage_footprint_20261120/archive_datasets.csv)

| 資料 | 保存範圍 |
| --- | --- |
| 台股、期貨與選擇權 | TWSE、TPEx、MOPS、TAIFEX、永豐、FinLab、FinMind、TEJ 的原始觀測、交易日曆、修訂、報表、分 K、逐筆、簿事件及取得收據。 |
| 加密、海外行情、外匯與總經 | Binance、OKX、Bybit 依交易所分開。保留 CoinMetrics、Dune、ETF、Yahoo、Frankfurter、Pepperstone、OpenBB、FRED、CFTC 及公開目錄各自的來源身分。 |
| 新聞 | 資料、文章版本、原文、來源與時間，以及私有讀取限制。 |
| 服務 | C 上仍須讀寫的帳本、模型、設定、狀態庫與網站投影。封閉的交易 journal、模式／決策物件與金融提交憑證每日經 E 歸檔。 |
| 研究與救援 | 研究確實使用的固定來源、模型、最佳化器、RNG、程式、環境和恢復清冊。封閉候選與可重建工作集依使用中的原始路徑、引用及租約處理。 |
| 待辨識資料 | E 上這一輪的 20 個待辨識原物件共 100.71 MiB。其餘 31 件已由原流程驗證後回收，釋出 149.96 MiB。[逐項驗證和剩餘原因](../artifacts/data_quality/staged_fragments_20261120/final-readback.json) |

## 容量下限與差額

03:18 的完整清冊包含 **1,725 份版本**。其中 1,566 份是新版、114 份是舊版、45 份屬混合或其他待確認編碼，1,548 份為現行版本。[固定清冊與算法輸出](../artifacts/data_quality/storage_footprint_20261120/capacity.json)

| 計量範圍 | 容量 |
| --- | ---: |
| 現行版本的編碼聯集 | 2.706 TiB |
| 所有現存版本的編碼聯集 | **3.006 TiB** |
| 只由歷史版本引用的編碼 | 306.89 GiB |
| 跨版本共用所避免的重複計量 | 416.60 GiB |
| D 所有現存版本的編碼聯集加 32 GiB 寫入預留 | **3.037 TiB** |

聯集以完整 SHA-256 與長度計一次。3.006 TiB 是按目前可查到的封裝與保留版本計算的一份冷庫預算。若只留下實際被固定研究或救援引用的舊版本，仍須逐筆重算聯集。舊基底可裁減的部分須有來源覆蓋與版本交接證據。未封存增量、immutable lake、服務控制檔、D 的其他項目與實體配置差異另計。使用者選擇 D 單份時，只有 D 保存的內容由該磁碟負責持久性。[逐資料集歷史成本](../artifacts/data_quality/storage_footprint_20261120/version_history_costs.csv)

- **C／WSL** 的 02:59 盤點約有 655.49 GiB 落在 `service_data`，194.15 GiB 在 `artifacts`。舊 FinMind、FinLab、TEJ 根分別約 170.33、159.54、15.74 GiB。FinMind 的美股分鐘仍有三個現行子掛載讀 C 舊副本。收盤回滾候選目錄中大量檔名與其他服務資料共用 inode，依最後一個連結的配置量計回收。[C 的逐路徑清冊](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/c-census/path_usage.csv) [收盤候選的固定交接](close_rollback_partition_2026-11-15.md)
- **E／工作卷** 的 02:28 盤點至少找到 2,259.04 GiB 下載工作資料、692.06 GiB 遷移、133.04 GiB 傳輸、103.72 GiB 還原、79.34 GiB 建置。已登錄的回存封包已清空，E 的大宗仍是工作來源和遷移副本。`offline-candidates` 中 193 個過期租約大多是原路徑的 E 工作集。需逐批確認掛載、寫入與固定版本後才能改按需載入。另有約 145.91 GiB 舊的原生 SQLite 凍結副本尚待逐版 D 還原及引用核對。[E 的逐路徑清冊](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/e-census/path_usage.csv)
- **D** 的清冊對已登錄封存 payload 依實體 inode 計約 2,794.92 GiB。與同日整卷用量相比，差約 896 GiB，當中包含 lake、其他備份、傳輸、Windows 其他資料及清冊時差。D 的實體配置受透明壓縮影響，與封裝內容的 SHA 長度聯集分開看。這個差額沒有整批回收依據。[D 物件與版本清冊](../artifacts/data_quality/storage_footprint_20261120/archive_datasets.csv) [其他磁碟資料用途](penguin_wsl_storage_layout_review_2026-11-20.md)

## 每日新增與目標工作空間

11/11 至 11/17 已有固定前版及提交收據的日常封存共 24.88 GiB，平均 **3.55 GiB／日**、中位數 **1.99 GiB／日**、範圍 **1.15–9.03 GiB／日**，每天對帳 8–17 個來源。11/18 和 11/19 缺可比較的已完成日常合併收據。歷史回補、整批重編碼、FinLab 的網路配額及磁碟可用量淨增各自計量。以同平均持續一年估算，D 約新增 **1.27 TiB／年**，30 日約 **106.5 GiB**。[每日封存明細](../artifacts/data_quality/storage_footprint_20261120/observed_daily_merges.csv) [各類每日用量](../artifacts/data_quality/storage_footprint_20261120/daily_activity.csv)

| 卷 | 目標 |
| --- | --- |
| C SSD | 保留程式、服務狀態及當前投影。用現行服務工作集和寫入尖峰估算容量。C 舊來源逐資料集以固定收據交接，完成後釋出實際最後一份配置。宿主 C 與 WSL guest 分開量。 |
| E SSD | 接收已封閉的下載及服務增量，負責增量索引、封裝、校驗與按需還原。舉例保留 96 GiB 工作空間、三天每日峰值 27.08 GiB，加上最大現行資料集整套展開約 443.91 GiB，共約 **567 GiB**。需要額外留最大封包的同卷暫存時約 **704 GiB**。仍在運作的來源基底與同時還原的工作另算。 |
| D HDD | 每日 03:00–07:00 沿原發布順序收 E 已封閉的增量。原始資料夾內的資料與必要清冊按資料集集中成包，循序寫入與讀回。日常異動共用前版的不可變物件與相同區塊。讀取固定版可直接依完整清冊定位，研究及救援保留需要的版本。封包大小由整批實際容量准入決定。 |

用 SSD 保留會隨機改頁的活躍 SQLite、下載器控制與查詢索引。已封閉的 SQLite 在實測有重疊的資料集採區塊重用。Parquet 或 ZIP 以已編碼內容直接串流，重編碼、合併穩定基底與掃完整個 HDD 都需要有量測的收益。讀資料到 E 時先預留輸出和最大同時暫存，C 只取服務那部分。D 每批切換讀取位址後由原期程按檔核對並回收原工作副本。[原架構與端到端 I/O 實測](storage_capacity_design_2026-11-18.md)

## 本輪實作與目前瓶頸

1. 已登錄的 E→D 舊回存共 **1,698 包**驗收，剩餘 0，E 累計釋出約 **370.98 GiB**。研究配方的新 D 版完成，已退休編碼量約 **1.41 GiB** 的 E 準備副本。D 的過期物件與清冊另回收 **18.58 MiB**。[實作後固定讀回](../artifacts/data_quality/storage_footprint_20261120/implementation-readback.json)
2. 原 E→D installer 記下各代最近持鎖時間，跨分鐘輪替，使暫時無法取得鎖的資料集不會次次重選。中斷未完成的 D 交接依原順序優先。
3. E 回存清空後，原 D 壓縮程序也讀取已封裝且有實測缺口的本機提交工作。依原 owner 協調以 native XPRESS16K 壓縮適合的 D 物件，保留所有原始位元及 SHA。14:25 三個物件完整讀回後，D 配置實減 **5.74 GiB**，單包歷時約 130–279 秒。整批壁鐘時間另包括原鎖、讀回及同時寫入，須累積同批可用量的淨增加速度才能估時。[14:25 原排程讀回](../artifacts/data_quality/storage_footprint_20261120/D-funding-readback-1425.json)
4. 14:25 新聞與台指衍生逐筆約 **126.80 GiB** 的 E 封裝已準備，直接提交 D 尚需空間，另受資料集版本程序與發布鎖。17:46 兩批已完成 D 提交與 E 回收。C 舊來源、E 工作基底與未辨識片段各有獨立回收條件。[本輪解卡、容量帳與讀回結果](penguin_storage_runway_2026-11-20.md)
5. 14:22 的已部署面板確認每 60 秒更新。新封包的 D 缺口與已完成的舊回存分列顯示。用桌面與手機讀回該列並確認當沖、Discord、儲存監控和儲存 worker 的程序身分保持一致。回歸測試共 252 項通過。[部署讀回](../artifacts/operations/storage-capacity-funding-20261120/gateway-readback.json) [桌面與手機讀回](../artifacts/operations/storage-capacity-funding-20261120/browser-readback.json)

14:25 的實體與工作卷可用量為 C 實體 **274.68 GiB**、C／WSL **1,065.26 GiB**、E 實體 **367.99 GiB**、E 工作卷 **97.27 GiB**、D **38.56 GiB**。D 扣除原提交保留量後約可另寫 **6.56 GiB**。新聞封包準備工作觀測到的直接提交缺口約 **21.17 GiB**。[同時段磁碟及提交收據](../artifacts/data_quality/storage_footprint_20261120/D-funding-readback-1425.json)
