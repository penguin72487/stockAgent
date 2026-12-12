# Penguin：WSL 與 C／D／E 空間清冊與回收判定

11/20 台北時間盤點 Penguin 的 Ubuntu WSL、StockAgent 的 E 工作卷、Windows C／D／E，以及相關封存與還原證據。這是運轉中的清冊，不是停機快照。容量、可重建性、實際配置及刪除許可是不同的證據；名稱相同、修改日較早或平常沒有開啟，皆不代表可以刪除。

最新一輪見 [C 槽內部 Ubuntu WSL 分布與優化順序](#ubuntu-wsl哪一層在占用)與
[D 中斷流的無損合併進度](#1120-下午中斷流無損合併實體回收分開驗收)。上方容量表保留其原量測時點。

## 磁碟做什麼，還剩多少

| 量測層 | 已用／總量（十進位） | 可用（十進位） | 主要責任 |
| --- | ---: | ---: | --- |
| Windows **C:** | 3,795.11／4,095.62 GB | 300.51 GB | Windows／使用者檔案、Ubuntu WSL 約 2,963.57 GB 的 VHDX、Wazuh 約 53.25 GB 的獨立 VHDX |
| **C 上的 WSL `/`** | 1,908.04／3,081.38 GB | 1,151.94 GB | Linux、程式與環境、正式服務狀態、當沖當日帳本、部分原始行情及被掛載覆蓋的舊資料 |
| Windows **D:** | 3,957.94／4,000.77 GB | 42.83 GB | 封存權威位置、不可變資料庫、備份與少量已註冊搬運／還原工作區；不適合盤中大量小檔隨機讀取 |
| Windows **E:** | 3,669.78／4,096.79 GB | 427.01 GB | 約 3,647.06 GB 的 E 工作卷 VHDX，以及 Windows 原生檔、診斷轉儲、獨立還原封包 |
| **E 的 ext4 工作卷** | 3,504.93／3,640.78 GB | 118.65 GB | 下載器的可寫工作資料、建置、傳輸、驗證、遷移與還原暫存；`/srv/stockagent-workspace` 與 `/mnt/wsl/stockagent-workspace` 是同一份 |

以上是 [01:36:26 截點](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/after/capacity.json)；亦可比對 [01:16:47 運轉中截點](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/capacity.json)。Windows 用量已包含 VHDX，所以不能再把 Linux 用量相加。ext4 的已用加可用和總量可能有檔案系統保留區的差額。E 工作卷從早先 **68.54 GB** 變為 **118.65 GB**，此刻高於 **96 GiB** 寫入目標約 **15.57 GB**；這段客體波動不歸因於本次 Windows 原生檔清理。D 扣掉 **32 GiB** 保留量後約 **8.47 GB** 可供新封存。Wazuh 只辨識其宿主 VHDX，未盤點其安全服務私有內容。

Windows 自身檔案亦計入上表：C 的 `Windows`、`Program Files`、`ProgramData`、`Users`、分頁檔、`Recovery` 是系統、應用或使用者資料；`SecurityServices`、`wsl-backup` 和 `TejPro` 分別屬資安、舊恢復套件與軟體資料，未授權以目錄名推定可刪。D 除了 `stockagent-cold-primary` 還有舊 C 搬運、Windows 備份、安全、同步及個人資料；E `StockAgentDiagnostics` 放 CPU／資源追蹤、符號及快取，`StockAgent` 放工作卷 VHDX、Windows 診斷件及專案封包。整卷的 NTFS 回收桶和系統中繼資料不能用本專案封存清冊推算，也未清空。

## WSL 目錄與檔案的用途

| 路徑／群組 | 做什麼 | 整理原則 |
| --- | --- | --- |
| `/usr`、`/bin`、`/sbin`、`/lib*`、`/etc`、`/boot`、`/init`、`/opt`、`/snap` | Ubuntu 系統、執行檔、函式庫、服務設定、WSL 啟動與額外套件 | 由套件或部署管理，不能逐檔猜測；符號連結不另計成一份 |
| `/var/lib`、`/var/log`、`/var/cache`、`/var/tmp`、`/tmp` | 應用與套件狀態、日誌、下載快取、短命工作檔 | `lib` 可包含唯一狀態；只用原工具對可重建及已到期的內容做有限量輪替，不刪開啟中的日誌或工作檔 |
| `/proc`、`/sys`、`/dev`、`/run`、`/mnt`、`/media`、`lost+found`、根下 `/wsl*` | 核心與裝置視圖、程序／掛載狀態、跨卷入口、ext4 還原區及宿主整合暫存候選 | 不把虛擬視圖、掛載別名算成資料副本；根下未識別的目錄先保留，不按名稱刪 |
| `/home`、`/root`、`/private`、`/srv` | 使用者和工具設定、專案、私有執行資料、服務入口；`/srv` 同時有 C/E/D 的掛載別名 | 依實際裝置與服務所有者分開計量；不讀出或搬動憑證、私鑰和 `.env` |
| `/root/miniforge3`、`/envs`、`/pkgs`、`/conda-meta` | Python 環境、套件下載、安裝索引；另有 `/root` 工具快取 | 先核對 systemd、下載器、訓練與測試的實際啟動環境；套件快取不等於可刪的舊執行環境 |
| `stockAgent/{stockagent,downloader,scripts,services,configs,deploy,schemas,test,docs}`、`.git` | 程式、下載與執行器、服務契約、測試和 Git 歷史 | 保留；`build`、`node_modules` 和測試快取另由使用者／建置腳本判別，不把未提交工作移除 |
| `stockAgent/service_data/live` | 正式執行狀態、版本、模式快照、帳本追加、快取引用、服務恢復所需資料 | 按模式／交易日落盤，舊帳本走正式封存、隔離恢復、回收護欄；不刪目錄、不直接改正式帳本 |
| `stockAgent/data_tw_*`、`data_finlab`、`data_finmind`、`data_tej`、`data_openBB`、`data_{binance,bybit,okx,yahoo,...}` 等 | 台股／期權、供應商 API、加密貨幣、總經與公告原始資料或衍生表；部分路徑在 E 上 | [來源、粒度、寫入者及實體卷清單](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/source_roots.csv)。`.*.pre-e-*` 和 C 上被蓋住的底層路徑，逐來源核對交接與排除項，不能整棵刪 |
| `stockAgent/artifacts/{markets,cache,operations,data_quality,benchmarks}`、`reports` | 模型權重／訓練成品、讀取快取、回復／發布收據、資料驗收和測速 | 子項用途不同；固定版本、有效租約、獨立還原樣本或未提交研究成果皆保留。`/root` 的舊 Git／同步備份有部分已是同一集中備份的連結，不按路徑數乘算 |
| E ext4 `downloads`、`build`、`migration`、`transport`、`verify`、`restore`、`archives` | 原下載器工作資料、衍生建置、移轉、在途包、獨立讀回、還原、封存中繼 | 工作區應以可掃尾的有期限租約管理；源資料須交接，暫存須等正式收據；保留仍在跑、未覆蓋或用途未知的部份 |
| D `stockagent-cold-primary` 下 `packed`、`stockagent-immutable-lake`、`stockagent-backup`、`remote-artifact-incoming` 與已註冊工作區 | 單份權威封存、版本索引、恢復／交付資料，以及精確生命週期中的暫存 | 依 manifest 和內容身分算唯一實體區塊；歷史版本不等於多餘備份。同磁碟的兩個名稱也不算獨立故障備份 |

判別檔案時，`.vhdx` 是整顆客體磁碟；`.sqlite` 的 `-wal`／`-shm` 可能含尚未落入主檔的資料或活躍狀態；`.parquet` 是原始、正規化或衍生資料；`.jsonl` 可能是唯一原始事件／模擬帳本，不能當一般日誌；manifest、版本雜湊、收據、`.lock` 是索引、追溯及協調；`.pt`／`.safetensors`／`.npy` 可以是權重、資料張量或快取；`.zst`／`.zip`／`.tar` 可能是唯一可還原封包；`.dmp` 是事後 Windows 當機分析。副檔名不決定刪除權限。

## 逐目錄數量與覆蓋範圍

- **C ext4：** [持續更新摘要](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/c-census/inventory_summary.md)・[逐路徑 CSV](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/c-census/path_usage.csv)。盤點工具新增唯讀的私有掛載視圖，能量到被 E 或 D 掛載遮住的 C 原始資料，不切換正式掛載、也不重算 E/D。舊 11/18 完整掃描可作量級參照：`service_data` **581.13 GiB**、`artifacts` **188.76 GiB**、OpenBB **142.53 GiB**、台指衍生品逐筆 **109.05 GiB**、Miniforge **40.57 GiB**。舊 C 的 FinMind／FinLab／TEJ 約 **170.33／159.54／15.70 GiB**，其中有交接排除範圍；不能當清理量。
- **E ext4：** [持續更新摘要](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/e-census/inventory_summary.md)・[逐路徑 CSV](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/e-census/path_usage.csv)。11/18 下載 **1,942.68 GiB**、遷移 **555.35 GiB**、傳輸 **133.04 GiB**、還原 **103.72 GiB**、build **72.02 GiB**；不是 11/20 的當前分布，封存搬遷後會變。這次先量到完整 build 子群 **79.34 GiB**，不是已判定可回收。
- **D Windows：** [最新已註冊封存清冊](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/after/archive_datasets.csv)和 [11/18 Windows 原生專案目錄表](../artifacts/data_quality/storage_footprint_20261118/d_project_directories.json)。後者的 `packed` **2,909.48 GiB**、immutable lake **133.86 GiB** 是當時路徑長度，會含硬連結的別名；前者按唯一封包計數，當前快照仍有一個不完整資料集，不能拿已測範圍反推未知空間。D 根目錄已唯讀列出，個人檔未做逐檔內容或遞迴計量。
- **掃描覆蓋：** 主 WSL 與 E ext4 合計約 **7,800 萬已用 inode**。兩個低優先級逐目錄掃描仍在跑；CSV 列已量與未量到的計畫項目，不逐 inode 顯示，也不把缺測寫成 0。若仍在跑，07:15 的定時截止只會停止本次兩個掃描，以免與盤前作業競爭。父子目錄不能相加；硬連結只計第一次看到的 inode。舊對照見[容量設計與歷史全掃描](storage_capacity_design_2026-11-18.md#使用量差額)。

## 可刪、可合併、必須保留

| 對象 | 目前判定 |
| --- | --- |
| E 重複的 Windows 診斷轉儲 | **01:34 只移除後建立的單一副本。** Windows 獨占兩個不同的單連結檔，全檔 SHA-256 均與原收據相同。保留原 E 副本、兩次移轉收據與原生操作紀錄。移除配置 **6,514,290,688 B**，Windows E 同時段可用量淨增 **6,514,286,592 B**。八模式讀回與當沖、面板、Discord、期交及儲存程序身分前後一致。C 桌面同名檔再次出現，未查明來源、未動；10/17／10/22 不同事故的轉儲保留。[實際回收收據](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/dump-retirement.json) |
| 當沖 C 的舊訊號前綴 | **既有帳本流程在 01:15 已退役**該單一原檔，不是此次 E 清理。原流程在遮蔽原檔時比對三個交易日的面板內容、八模式重啟，並核對正式安裝的已收盤前綴與 39,130 個壓縮區塊。配置回收 **164,121,780,224 B**，WSL ext4 可用量淨增 **164,115,611,648 B**；沒有量到宿主 VHDX 實體縮減。路徑已不存在，E 約 **2.11 GB** 的獨立還原基線仍在。此證據僅適用於已收盤前綴，11/20 真實 08:30／09:00 和當日新增段仍待原排程驗收，不把基線或其他 E／D 備份刪掉。[原帳本回收收據](../artifacts/operations/tw-signal-tiering-20261119.TzC8to/formal-signal-tier-v2/original-retirement.json)・[遮蔽等價收據](../artifacts/operations/tw-signal-tiering-20261119.TzC8to/formal-signal-tier-v2/no-original-equivalence.json) |
| E 遷移區相同內容的封閉 SQLite 快照 | 舊盤點約 **21.77 GiB** 同內容，仍由各自回復鏈／版本引用。下一步是以原所有者對凍結頁塊做內容定址，保留各版本 manifest、租約、校驗及能還原的對照，不硬連結活躍 SQLite 或刪 WAL。 |
| 目前自動快取清理 | 原清理器預檢 5 份有版本引用，另 1 份租約未到期；沒有合格候選。「.old」「.bak」或目錄顯示容量大並不改變此判定。 |
| D 歷史與額外備份、C 舊 provider 根、E 未識別檔 | 只退休已證明無引用且獨立可還原的確切版本，不清整根。D 當前封存中的非 head 範圍包含歷史、切換與來源證據；保留仍唯一或未完成 NAS／獨立還原的資料。 |

## 建議的實作順序

1. **先解除 D 寫入瓶頸。** 讓既有封存所有者只做可驗證的版本去重／原地增量，保留寫入與失敗恢復空間。若增量超出頭寸且沒有合格可清物件，增加獨立冷盤比刪唯一備份或搬盤中熱資料安全。NAS 傳輸完成、NAS 真能還原和 D 可退休不是同一件事。
2. **E 減掉重建中間態，不移走正在讀寫的資料。** 下載按原所有者直接追加，建置與 SQLite 用凍結的內容定址增量（先做單個已完成來源，測原地合成／完全還原與故障注入）。過期物件只走同一個租約／引用回收流程；保留 E 的寫入保留量。避免同時多個大型工作都認為自己可以使用整個可用空間。
3. **C／E ext4 留熱讀取，D 留可定位的冷封存。** 當日訊號、持倉及最近索引放本地 ext4；收盤後按日凍結，新日期只封存新尾段。冷資料按資料集／日期與內容索引讀取，避免每日重掃長歷史或讓盤中請求跨 Windows 掛載做大量小讀。這是結構建議；用相同資料重新測服務重啟、盤中 p95、日封存、冷還原及 SHA 等價後，再推廣到其他資料，不宣稱本輪已量到效能增益。
4. **回收物理空間分兩次驗收。** 先量 `stat` 配置、卷 `df` 可用量、獨立還原、程序與功能；再量 Windows `Get-Volume` 和 VHDX 檔案。動態 VHDX 變大不代表刪客體檔會自動變小；`compact vdisk` 要求分離或唯讀掛載。這一輪不關閉、不壓縮使用中的 WSL，也不為 Windows 層回收犧牲服務。[Microsoft：WSL 磁碟空間](https://learn.microsoft.com/en-us/windows/wsl/disk-space)、[Microsoft：compact vdisk](https://learn.microsoft.com/en-us/windows-server/administration/windows-commands/compact-vdisk)

## 11/20 上午續作：D 寫入餘量與 E 封閉快照

**D 實際回收 19,633,537,024 bytes。** 10/27 的搬運收據指出，六份 `Completed-Windows-Traces` 診斷追蹤搬到 D 後，C 原件仍保留。這次重新獨占開啟每對 C/D 檔案，完整 SHA-256 都與原搬運收據相符；D 目標亦未受服務或程序引用。只移除 D 的六份副本，C 原件與原搬運收據皆留存。作業窗口 D 可用量由 41,736,265,728 增至 61,369,753,600 B；扣除 32 GiB 寫入保留量，當時可調度 27,010,015,232 B。前後服務程序及八模式讀回相符，主冷庫與 Syncthing 收斂核對通過。[原生操作收據](../artifacts/operations/penguin-d-e-recovery-20261120.LrL18JsN/D-trace-retirement.json)

D 的舊效能測試清單 375 件已在 11/19 完工，不重複計算；舊編碼工作區沒有可新計入的已驗收配置。兩份 `.tar.zst.partial` 合計 50,421,299,136 B 保留，理由見[中斷檔來源與備份追查](#1120-中斷檔來源與備份追查)。歷史清冊、原始備份、NAS 快照與權威 D 物件均未刪除；既有 NAS 缺口不視為已備份。

E 的 [封閉 SQLite 清冊](../artifacts/operations/penguin-d-e-recovery-20261120.LrL18JsN/E-sqlite-inventory.json) 重新識別 62 個快照，觀測到同來源、同完整 SHA 重複配置約 20.39 GB。這個數字不涵蓋不同來源的相同內容，也不是可直接刪除的量。[本次固定批次](../artifacts/operations/penguin-d-e-recovery-20261120.LrL18JsN/E-sqlite-plan.json) 選定 13 個非當前工作、已有固定 D 版本的 E 快照；目前操作中的快照不轉換。使用原 packed writer 的 1 MiB 內容定址區塊，完整保留每一版原生 SQLite 備份證據、大小、模式與 D 版身分。工作區還原依新入口按需重建，正式讀取和來源 SQLite／WAL 不切換。共享區塊不等於用硬連結把兩個可寫資料庫綁在一起。

指定已轉換清冊中 `file` 的父目錄作為 `exact_snapshot_stage`，用原 Python 執行環境還原到新的私有目錄；不覆蓋線上資料庫：

```bash
source scripts/runtime_env.sh
sqlite_restore_target=$(mktemp -d /var/tmp/stockagent-sqlite-restore.XXXXXXXX)
run_fintech_python -m stockagent.data_sync.frozen_sqlite_workspace \
  "$exact_snapshot_stage" --output "$sqlite_restore_target"
```

還原器不需要原始鬆散 SQLite、D 掛載或線上遷移程序。它從 E 固定版本清冊核對區塊，另外再讀該版本的原 `snapshot.json` 與 `backup-intent.json`。若區塊不一致，直接拒絕，不從旁邊仍存在的原檔補讀。D 歷史清冊、原始備份收據及未轉換原檔的優先路徑不變。

**11:24，13／13 個選定版本轉換完成。** 五種不同的資料庫內容都從 E 區塊獨立還原，以原生 SQLite 唯讀檢查及完整 SHA-256 驗證。已驗 D 的獨立相同內容可供相同 SHA 的各版本使用，但各版保留自己的原 D manifest 與原始控制檔；沒有把替代 D 封裝都宣告成重新解碼。測得 FinMind 的兩個不同 SHA 版本實際共用 **801 個 1 MiB 區塊（839,909,376 B）**。389 項儲存／遷移回歸通過，另驗共享區塊損壞時還原拒絕且不會讀原始快照來通過。沒有進行中的 SQLite／WAL、權威 D 物件或既有 NAS 版本被移除。

| 本次實測 | Bytes |
| --- | ---: |
| D 上六份 Windows 診斷重複配置回收 | 19,633,537,024 |
| E ext4 解除的 13 份整檔配置 | 31,468,572,672 |
| E ext4 新共享區塊及封存配置 | 7,254,147,072 |
| E ext4 新版本指標配置 | 53,248 |
| **E ext4 淨配置釋放** | **24,214,372,352** |

11:24:44 最終讀回：D 可用 **60.89 GB**，扣 32 GiB 保留量後 **26.53 GB** 可寫；E ext4 可用 **118.65 GB**。Windows E 可用 **413.85 GB**，VHDX 在此窗口並未縮小（同期配置增加約 9.50 GB，含其他正常寫入），不把 ext4 內部釋放記成 Windows E 實體回收。前後八模式、面板、Discord、期交與儲存程序核對一致，C 保留六份診斷原件。[E 逐版轉換與故障護欄收據](../artifacts/operations/penguin-d-e-recovery-20261120.LrL18JsN/E-sqlite-result.json)・[最新容量、版本指標和跨版區塊讀回](../artifacts/operations/penguin-d-e-recovery-20261120.LrL18JsN/final-volume-readback.json)

## 11/20 中斷檔來源與備份追查

**兩份中斷檔都原地保留；本輪 D 回收 0 B。** 實體位置是
`D:\stockagent-cold-primary\remote-artifact-incoming\20261004T092245-37019868fb81`。
原收據指出 10/04 `vastai1T` 一次性回傳時遇到 WSL 9p 寫入 `ENOMEM`。
檔案現為各一個連結，合計 50,421,299,136 B 邏輯大小、50,421,301,248 B 配置空間。

| 中斷檔 | 邏輯大小 | 可核對的後續回傳與備份 |
| --- | ---: | --- |
| `markets.tar.zst.partial` | 30,042,815,336 B | `20261004T102032-b371004176fb` 從零重傳 71,140,449,081 B；現存 D 為該包重封後的固定版本。10/08 NAS 清冊及目前驗收帳記錄舊編碼的 38／38 個必要檔案，**但後續來源打包退出碼仍為 1**，只證明收到的包可保存，不能證明整個遠端來源範圍已完整。 |
| `ablations.tar.zst.partial` | 20,378,483,800 B | `20261004T102138-5cc3c20ef8b2` 從零重傳 26,301,075,282 B，退出碼 0；現存 D 為該包重封後的固定版本。10/08 NAS 清冊及目前驗收帳記錄舊編碼的 17／17 個必要檔案。 |

兩個原始中斷檔都被正式收件清冊明列排除，所查已驗收的 NAS 帳也沒有它們的精確路徑。
10/10 的停機保全包有獨立還原收據，但只涵蓋選定來源，不能代替這兩檔的逐版證據。
10/08 的 NAS 證據屬後續重傳的舊編碼版本；11 月 D 重封版本在所查 NAS 帳沒有同一批
物件的驗收，本次未重新從 NAS 還原。

對照現存 D 固定版本的有序分段，抽查的 24 個壓縮資料位置全異，確定不是從重傳包可直接
切回的前綴。以唯讀串流解碼約 766.45 MB 原內容，`markets` 的 18 個與 `ablations`
的 170 個當時可讀檔案都對上後續清冊的 SHA-256；`markets` 根目錄的 mtime 不同。
沒有檢查其餘成員或中斷尾段，不將樣本相符視為整份可替代。

舊 bulk／legacy 回傳單元已移除，兩個掛載別名的 WSL 程序引用掃描未命中；這不是
Windows 全機開檔證明，也不能代替資料等價。沒有搬移、刪除、大檔落地還原或重啟服務。
全量核對及 Windows 引用判定見下方[盤後逐檔與尾端核對](#1120-盤後逐檔與尾端核對)。

[中斷檔唯讀稽核收據](../artifacts/operations/penguin-vast-failed-prefix-20261120.u9fCAExi/audit-receipt.json)・
[後續回傳的 NAS 查核](../artifacts/operations/penguin-vast-failed-prefix-20261120.u9fCAExi/retry-nas-coverage.json)

## 11/20 盤後逐檔與尾端核對

**兩個原檔都全量讀到實體 EOF，均原地保留．本次 D 槽實際回收 0 B。**
正式讀取於 13:43:30～14:28:26 完成；只串流讀取 50,421,299,136 B 原始壓縮片段、
逐一計算 218,312,998,912 B 可解碼的 tar 資料，並讀取固定 D 封裝來驗證最後的
兩個成員。沒有將解壓內容寫入磁碟、執行封裝內容、搬運或修改備份。

| 原檔 | 完整 tar 成員／內容相符的完整檔案 | 最後可解碼的檔案前綴 | 留下的未證明壓縮尾端 |
| --- | ---: | --- | --- |
| `markets` | 42,712／40,811 | `checkpoint_best.pt` 的 2,995,712 B 相符，備份完整檔案 SHA-256 也通過 | 原末區塊含標頭 1,820 B；到該區塊聲明的末端仍缺 119,123 B |
| `ablations` | 27,839／26,177 | `test_backtest_continuous_surrogate.npz` 的 513,536 B 相符，備份完整檔案 SHA-256 也通過 | 原末區塊含標頭 22,202 B；到該區塊聲明的末端仍缺 34,523 B |

所有 66,988 個完整檔案都對上固定備份的路徑、大小和 SHA-256。70,551 個完整 tar
成員各有後續封裝未保存的 PAX `atime`／`ctime` 欄位，`markets` 另有三個
`mtime_ns` 差異；這不是檔案內容遺失。兩份舊 Zstandard frame 都尚未結束，末區塊
殘段已記錄偏移、長度和 SHA-256，與新封包同偏移的位元組亦不相同。不同壓縮流
的偏移沒有內容等價關係；證據只證明可解碼前綴相符，不能證明殘段已可替代。
沒有對原有資料發出新的 NAS 還原認證。

前後 WSL 路徑／inode、相應 Windows 排他唯讀開檔和當時的服務設定、傳輸程序／鎖
核對未發現活動引用。既有手動續傳仍須指定同一批次並通過完整壓縮前綴比對；未變更
其狀態。本次沒有啟停正式服務。公網面板 gateway 在同時段有單獨的 14:18
systemd 啟停紀錄；事後本機讀回仍有八個模擬模式，不把盤後工作描述成全程服務未重啟。

掃描開始與完成時 D 槽可用空間為 37,618,921,472 → 44,451,033,088 B。
兩個原檔的 inode、大小、單連結及配置量皆未變；同期可用空間增加的
6,832,111,616 B 不歸因於本次。本次無可安全刪除項。

[盤後總收據](../artifacts/operations/penguin-vast-failed-prefix-20261120.u9fCAExi/post-close-pass-2/after-close-full-audit.json)・
[markets 逐檔差異](../artifacts/operations/penguin-vast-failed-prefix-20261120.u9fCAExi/post-close-pass-2/markets-full-differences.jsonl)・
[ablations 逐檔差異](../artifacts/operations/penguin-vast-failed-prefix-20261120.u9fCAExi/post-close-pass-2/ablations-full-differences.jsonl)

## 11/20 下午：C 槽占用、用途和整理優先順序

**Windows C 槽 16:39:16 已用 3,807.22／4,095.62 GB（92.96%），剩 288.39 GB。**
Win32 掃描 29 個頂層群組，用 NTFS 檔案 ID 去重，未把 71,358 個已計過的硬連結別名
或 234 個 reparse point 當另一份檔案；不走連結、不讀檔案內容、不繞過 ACL。
分母是 C 槽整卷，GB 為 10 億位元組。表內列互不重疊；VHDX 從其父群組扣除。
[原生 Windows 清冊與例外](../artifacts/operations/penguin-storage-merge-20261120.T7ttcN8y/windows-c-census.json)。

| Windows C 群組 | 配置 GB | 占全槽 | 用途與處置 |
| --- | ---: | ---: | --- |
| Ubuntu-26.04 VHDX（`C:\Users` 內） | 2,963.57 | 72.36% | 主 WSL 服務與資料。只在 Linux 內移除已驗證可回收的物件，並另驗 Windows 是否真的縮減。 |
| `C:\Users` 扣主 Ubuntu VHDX | 288.78 | 7.05% | Windows 個人檔、AppData、應用狀態與使用者快取。未讀個資或清理。 |
| `C:\app` | 116.16 | 2.84% | 安裝／驅動包、解開的工具、應用資料。少量名稱含成對的封包／資料夾，但需逐包核對內容、用途及恢復方式。 |
| `C:\Program Files` 與 `C:\Program Files (x86)` | 113.29 | 2.77% | 已安裝軟體、函式庫、應用更新介面；只用正式解除安裝器。 |
| C 根層檔案 | 68.74 | 1.68% | 主要是 `pagefile.sys`（原生配置 65,536 MiB）。這是 Windows 記憶體承諾的一部分，不能按目前用量直接刪或縮。 |
| `C:\gitproject` | 58.24 | 1.42% | Windows 開發工作樹、Git 歷史或建置；先核對未提交工作、LFS 內容和可重建目錄。 |
| `C:\Windows` | 54.90 | 1.34% | 系統、元件與更新；Windows 及跨目錄硬連結依掃描順序歸屬，不手刪。 |
| Wazuh-Security VHDX | 53.25 | 1.30% | 資安 WSL；不納入主 Ubuntu 整理，不動磁碟或服務。 |
| `C:\ProgramData` | 17.59 | 0.43% | 服務設定、快取與共用應用狀態；未列項不視為空。 |
| `C:\SecurityServices` 扣 Wazuh VHDX | 2.60 | 0.06% | 其餘資安服務部署與檔案；保留。 |
| 其他有量到的路徑 | 5.25 | 0.13% | msys64、TEJ、工具等；小目錄及重新導向詳見原生清冊。 |
| 未歸類占用 | 64.85 | 1.58% | Windows 整卷已用減去可計量檔案。可能含 NTFS 中繼資料、未納入資料流、保護區或活掃描差異；716 次未解決觀測，不是可回收量。 |

| 實體角色（Windows） | 裝置 | 適合的存取 |
| --- | --- | --- |
| C／Windows＋主 WSL | 磁碟 2，NVMe | OS、程式、線上資料庫、當沖現行追加帳本及展示熱索引 |
| E／工作卷 | 磁碟 1，NVMe | 下載增量、建置、驗證和有租約的本機還原；Windows E 與 E ext4 配額分開 |
| D／私有及正式冷庫 | 磁碟 0，SATA | 依固定版本的大區塊循序讀取、不可變封存；不要把盤中小檔隨機查詢或重算放進 D |

原生 `Get-Partition`、`Get-Disk` 回讀三者是不同裝置；仍共用主機，不能取代離機備份。
截至 16:40:21，主 WSL `/` 檔案系統已用 **1,935.88／3,081.38 GB**、可用 **1,124.10 GB**。
主 Ubuntu VHDX 的 Windows 配置比客體已用多約 **1,027.69 GB**；這是兩個量測層的差額，
不等於能壓縮移除的空間。動態 VHDX 配置、ext4 保留區、寫入位置與可修剪區塊都會使兩者不同。
客體根盤點使用私有唯讀 mount namespace，沒有移除正式掛載或重算 E 上同一路徑；
Windows 與 WSL 兩張表**不可相加**。

### Ubuntu WSL：哪一層在占用

**17:08:23，C 槽主 Ubuntu 的 `/dev/sdd` 已用 1,936.24／3,081.38 GB（總容量的 62.84%），
客體可用 1,123.74 GB，當時 Windows C 可用 288.48 GB。** 兩層的限制不能互換；guest 顯示還有
1 TB，不代表 Windows C 還能承受 1 TB 的 VHDX 新配置。ext4 保留區約 21.38 GB；使用約
4,301 萬／1.91 億個 inode（約 22.50%）。這裡不算 Wazuh、E 工作卷或 D 冷庫。

目錄分布採 **11/20 01:15:50～02:59:33** 的完整規劃範圍掃描，以已歸到目錄的配置
**1,907.05 GB** 為各表「占 WSL」分母。20,345／20,345 個規劃根回報，惟一次短命的
`/var/tmp` 子項在遞迴中消失、運作中的 `service_data/operations` 有變動，故收據為
`partial`，不是凍結快照。17:08 `df` 與該清冊相差 29.19 GB，時間與量測口徑都不同，
不列為遺失、可清或某個目錄的增量。日間重掃正在進行，未完成的路徑不填零。
[逐目錄 CSV](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/c-census/path_usage.csv)・
[掃描收據](../artifacts/operations/penguin-storage-audit-20261120.1FVnmh/c-census/result.json)。

計量使用 C 根 ext4 的私有唯讀視圖、`du -x` 的配置區塊及同次掃描 inode 去重；把被掛載
遮住但仍實際占 C 的舊根算入，E/D 掛載內容與額外硬連結不重算。
[GNU `du` 的配置與硬連結口徑](https://www.gnu.org/software/coreutils/manual/coreutils.html#du-invocation)。

| C 上的 WSL 主結構（各列互斥） | 配置 GB | 占 WSL | 用途 |
| --- | ---: | ---: | --- |
| `/root/stockAgent` | 1,687.38 | 88.48% | 主專案、資料、模型、服務、工作與帳本；下方拆開。 |
| `/srv` | 78.98 | 4.14% | C 上的冷庫按需快取 48.04、熱產物 16.97、模型 10.66、回傳暫存 2.77 GB；不含 D/E 後端。 |
| `/var` | 53.01 | 2.78% | `/var/tmp` 22.31、`/var/lib` 20.95、`/var/log` 8.08、`/var/cache` 1.47 GB；工作暫存、資料庫/套件狀態、日誌。 |
| `/root/miniforge3` | 43.51 | 2.28% | Python/Conda 已用環境和套件快取，不能把環境直接當作可清。 |
| `/root` 其餘 | 28.33 | 1.49% | 約 14.09 GB Codex 工作狀態，另含 IDE、工具、使用者設定；內容保留、不外傳。 |
| `/usr` | 11.26 | 0.59% | Ubuntu 系統執行檔、函式庫、套件。 |
| `/lost+found` | 2.71 | 0.14% | ext4 的檔案復原區；不明來源，保留待查。 |
| 其他（含 `/opt`、`/home`、`/etc`、根層項） | 1.87 | 0.10% | 額外套件、使用者根、設定、少量主機根資料。`/dev`、`/proc`、`/sys` 為虛擬視圖；不將 `/mnt` 上的宿主盤算入。 |

#### StockAgent：資料和服務狀態分開看

| `/root/stockAgent` 子群組 | 配置 GB | 占 WSL | 用途與可處理邊界 |
| --- | ---: | ---: | --- |
| `service_data` | 703.83 | 36.91% | 正式帳本、服務 DB/索引、運作收據、快照、候選和快取；不把整棵當熱路徑。 |
| `artifacts` | 208.46 | 10.93% | 訊號、建置、模型、品質與程式版本；實際被覆蓋的 `operations` bind 不重算。 |
| `.data_finmind.pre-e-20261103` | 182.89 | 9.59% | C 的舊來源根；美股分鐘子樹和收據仍是正式唯讀來源，必須分開保護。 |
| `.data_finlab.pre-e-20261103` | 171.30 | 8.98% | FinLab 舊版本／回復副本；不能以現有 E 入口取代逐件相等和回復證據。 |
| `data_openBB` | 153.06 | 8.03% | OpenBB 原始/衍生資料與來源紀錄，目前仍在 C。分清實際讀寫與歷史使用才移轉。 |
| `data_tw_index_derivatives_ticks` | 120.06 | 6.30% | 台指衍生品逐筆原值、歷史回測和核對；不降採樣或因日期已久刪除。 |
| `data_tw_index_futures`、`data_tw_futures` | 69.14 | 3.63% | 台指期與期貨來源、研究工作集；同日同名不代表相同粒度、版本或資料語義。 |
| `data_news_fulltext` 與 `data_news.7z` | 34.54 | 1.81% | 新聞全文及封存。尚未證明兩者內容／歷史可完全互還原。 |
| `.data_tej.pre-e-20261103` | 16.90 | 0.89% | 舊 TEJ 來源與版本，另有授權及固定歷史邊界。 |
| `data_tw_shioaji_history`、`data_tw_microstructure` | 19.70 | 1.03% | 永豐歷史、微結構採集與證據。活躍來源與舊分區分流。 |
| `.git`、程式及其他小群組 | 7.50 | 0.39% | Git 歷史、程式、設定、測試和其餘小項；工作樹和服務鎖不直接清。 |

| `service_data` 子層 | 配置 GB | 占 WSL | 用途 |
| --- | ---: | ---: | --- |
| `live` | 290.29 | 15.22% | 當沖、期交、行情、面板狀態及歷史重播候選。同層的 `tw_day_trade_simulation` 歸到 29.28 GB、TAIFEX 模擬 9.99、開盤快照 6.18、資料監控 5.48 GB；不代表其全部依賴或獨占空間。 |
| `stockagent-live` | 182.75 | 9.58% | `/srv/stockagent-live` 目前的正式連結目標及該根工作狀態。保留現行服務所需內容。 |
| `operations` | 131.72 | 6.91% | 稽核收據、工作 staging、恢復與封存交易的紀錄。先分有效 journal、可移的封閉產物及已到期 scratch。 |
| `cache` | 89.14 | 4.67% | 投影／其他執行快取；先查 rebuild 起點、實際 cold/warm latency、租約、讀取頻度與重啟需求。 |
| `stockagent` | 8.24 | 0.43% | `/var/lib/stockagent` 控制與常駐服務狀態的實體位置。 |
| 其他 | 1.68 | 0.09% | `storage-discard`、Discord 狀態與其餘小項；名稱不是清理條件。 |

| `artifacts` 子層 | 配置 GB | 占 WSL | 用途 |
| --- | ---: | ---: | --- |
| `live_signals` | 57.02 | 2.99% | 訊號來源、封存輸出與目前發布依賴，按版本和交易日封閉。 |
| `data_preparation` | 49.03 | 2.57% | 衍生資料建置和中間資料，建置只處理改變分區。 |
| `data_quality` | 27.68 | 1.45% | 來源覆蓋、核對、回放與驗證產物；留收據，分流可重建的重 payload。 |
| `code_releases` | 22.88 | 1.20% | 用於部署、開機與回滾的固定程式版本；先驗 pins 和當前程序身分。 |
| `markets`、`candidates` | 22.20 | 1.16% | 訓練/研究結果、策略候選；正式版本和可重建的工作集分治理。 |
| 其他 | 29.66 | 1.56% | 修復、維護、來源重建及其餘產物；細目見 CSV。 |

17:15 日間重掃截至此時，`artifacts` 已回報 757／757 個規劃項，配置 **210.59 GB**，其中
`live_signals` 58.98 GB、`data_preparation` 49.26 GB。這是單一子樹的新讀數、不是凍結點，不混入
凌晨全卷百分比分母。其餘全根的 18,702 個規劃項當時只有 763 個已發出記錄，正在掃美股分鐘樹。

三組同 inode 的路徑已在運作中重新核對：`/srv/stockagent-live` ↔ `service_data/stockagent-live`、
`artifacts/operations` ↔ `service_data/operations`、`/var/lib/stockagent` ↔ `service_data/stockagent`。
FinMind、FinLab、TEJ 主入口在 E，但 FinMind `complement/{parquet,receipts,receipt_history}/USStockPriceMinute`
三個子入口均用 `findmnt` 實測為 `ro` 且指到該舊 FinMind 根，真實資料仍在 C。
[原遷移的來源例外](provider_e_workspace_migration_2026-11-03.md)。
`official-close-settlement-*` 顯示約 158.06 GB，主要是已知的 45,588 個共用名稱；
其約 **148.07 GB 邏輯內容不是第二份**，原獨立子集已另封存，不能把量轉成可清額度。
[硬連結實證](close_rollback_partition_2026-11-15.md)。

17:05 WSL 內唯讀掃描 210 個程序／3,748 個 FD：只見 1 個 ext4 上已 unlink 但尚開啟
的常規檔，配置 8,392,704 B，未計只有 mmap 的檔；不是 29.19 GB 差額的主要解釋。
活躍與封存 journald 合計約 4 GiB，不能把 `/var/log` 8.08 GB 全當 journald。
既有 `fstrim` 於 17:03 記錄 guest 發出 65 GiB discard，沒有配對的宿主前後縮檔驗收，
不列入物理 C 回收。未執行修復、TRIM、vacuum、壓縮或清理。
17:13 現行 cache owner 的唯讀預檢檢查 6 個已登錄項目，5 個 `pinned`、1 個 `lease-active`，
可回收 0。這不涵蓋 `service_data/cache` 或任何未登錄項目的所有內容，也不把快取占用報成可刪。

### 更省且不犧牲效能的實作順序

1. **先把真重複與活躍資料分開。** 先查 `service_data/operations`、`service_data/live` 中已封閉的大型
   工作版本／回測，及 `artifacts/data_preparation`，將必要收據與可重建工作副本分開。既有輸出能以
   固定生成輸入或冷庫 exact SHA 重建才回收。再按來源分區證明舊 FinLab、TEJ、FinMind 的交接；
   三個舊根合計 **371.09 GB（19.46%）** 只是盤點基數，FinMind 的 C 唯讀子樹先從可搬候選排除。
   不從系統套件、帳本、原始逐筆資料、`lost+found` 或人工不明檔起手。
2. **縮小常駐熱資料，而不是降低讀取速度。** 當日追加、交易恢復需要的 DB/WAL、現行模型和面板
   最近讀取索引留 C ext4；E 做下載、同一來源增量核對和有租約的還原工作；D 只接已封閉的不可變
   歷史，版本共享相同 payload。面板按日讀小索引，不同步等待全歷史 D 隨機讀；發布只重建改變的分區，
   不重寫整份歷史。記錄快取省下的讀取時間，沒有 cold/warm 比對不把移到 D 稱為加速。
3. **用增量收據觀測容量，不反覆全盤遍歷。** 這台主 WSL 有約 4,301 萬 inode；17:04 重掃光是
   經過舊 FinMind 子樹時，該 `du` 已有約 15.87 GB Linux `read_bytes` 及 13 分鐘 CPU，前者不是
   Windows 實體磁碟的獨立 I/O 量測。一般狀態頁只讀
   `statvfs`、各 writer 封閉清冊的新增/退休 bytes 與 cache 租約，重掃放低優先級、固定範圍、不同時間。
   同時告警 C NTFS / root ext4 / E 工作卷 / D 冷庫可寫餘量，先延後大型可重建批次，不用硬限速掩蓋
   重複 I/O，也不占用正式採集、當沖或資安的容量。D/E 都在同一主機，不當作離機備份。
4. **以重啟／還原和兩層實際空間驗收。** 對固定工作量記錄冷/熱讀 p50/p95、每日新增位元組、實際
   last-link 釋放、重啟到健康訊號的時間，以及從固定版本可還原的最新交易日；比較前後，不能犧牲任何
   正式輸出或回復資料。VHDX 物理回收另安排維護窗口，先驗備份、客體檔案系統與重啟端到端；
   不直接改 `ext4.vhdx`、不在線 compaction、不使 Wazuh 或主 WSL 無通知中斷。
   Microsoft 說明動態 VHDX 與 ext4 容量層不同，`Optimize-VHD` 需卸載或唯讀，執行成功也可能未縮小。
   [WSL 磁碟管理](https://learn.microsoft.com/en-us/windows/wsl/disk-space)・
   [Optimize-VHD 條件](https://learn.microsoft.com/en-us/powershell/module/hyper-v/optimize-vhd)。

本輪未清 C、未做縮檔，也未重啟正式服務。

## 11/20 下午：中斷流無損合併、實體回收分開驗收

不把原本就沒收到的資料補猜成原位元組。改以 Zstandard 壓縮區塊為可驗證的去重單位：
從同一固定備份版本索引所有完整區塊，能精確相等者記「既有壓縮流的偏移＋長度」，不同者記原位元組。
舊檔兩個截斷區塊（1,820 B 及 22,202 B，含區塊標頭）原樣存作 literal。在此做法下，受影響的
TAR 延伸欄位、排序、未完整檔的前綴與舊壓縮編碼，全部由原 `*.partial` 全檔 SHA-256 判定，
不依賴從已恢復檔案重打包成看似相同的封包。

`markets` 首 192 MiB 的測試：4,177 個完整區塊有 4,154 個能在後續包的不同或相同位置找到，
以區塊位元組計 **98.94%** 相符；先前只比相同偏移會錯過。以目前編碼器重壓縮小樣本只到
117,143 B 就有首個差異，不採為原編碼還原依據。`ablations` 初次有界 9p 取樣遇到 ENOMEM，
全量作業沿既有 Windows 原生順序讀取，不從取樣估計兩份的全量或實際回收量。

盤後受監督工作先建私有增量候選，再由第二個程序僅透過候選與固定備份**串流重組、逐位元組驗證**；
兩組完整原檔 SHA-256 與截斷尾端 SHA 各自核對，不讀兩份舊原路徑來通過驗收。
覆蓋相同、尾端為 literal、錯誤 donor 和截斷候選拒絕等 16 項針對性測試通過。
另用 D 現存固定備份的真實 ZIP 區段做 297 B 合成候選原生寫入／讀回，三個 SHA 均相符；
這是資料路徑的實測，不是正式候選的全量驗收。[原生路徑驗證](../artifacts/operations/penguin-storage-merge-20261120.T7ttcN8y/native-wire-slice-fixture.json)。
工作是 staging，不修改既有備份或發布版本。新版本／donor 固定、離機獨立還原及最新程序／續傳／
精確 unlink 預檢都通過，才可替換並回收原檔。17:05 重新確認原有兩個備份 timer 停用，且存在明確
的上游 C/E/D 遷移暫停標記，目前不開新複寫波次；本次沒有擅自恢復或另外開外部 writer。

**17:16:35，`markets` 第一份的完整差異已寫完。** 71,140,449,081 B 固定備份已索引，
30,042,815,336 B 原檔已全讀並核對原 SHA-256，21,487,431,046 B 由既有區塊供應；
8,555,384,290 B 保留原位元組，含完整收到的 1,820 B 尾段；加上索引後的候選長度
**8,555,705,159 B**，NTFS 實際配置 **8,555,708,416 B**。比這份原檔小約 **21.49 GB（71.52%）**，
不是抽樣的 98.94%，也不是可立即計入的回收量。[`markets` 封閉候選收據](../artifacts/operations/penguin-storage-merge-20261120.T7ttcN8y/markets-wire-candidate.json)。

`ablations` 已進入 26,301,075,282 B 固定備份索引；其原檔仍待全量去重。
兩份候選完成後，由原已排程的獨立驗證只讀差異與固定備份，核對完整原檔及截斷尾 SHA；
正式備份仍未合併。兩個舊檔 **50,421,301,248 B 配置均保留，已釋放 0 B**，
也不把其他 D 工作同期回收量計入此批。

[盤後候選作業日誌](../artifacts/operations/agent-workflow/runs/vast-exact-failed-wire-candidate-20261120T083554-254532f0/run.log)・
[獨立精確還原作業目錄](../artifacts/operations/agent-workflow/runs/vast-exact-wire-independent-read-20261120T083936-a3cf6295/)・
[當前 `ablations` 區塊建置進度](../artifacts/operations/penguin-storage-merge-20261120.T7ttcN8y/ablations-wire-progress.json)。

## 11/20 續作：E 擴容、來源歸位與 C 服務資料細盤

17:32 已在線擴容 E。Windows VHDX、Linux 裝置與 ext4 均讀回
**3,999,999,721,472 B**，比舊 VHD 上限增加 **265.64 GB**。ext4 UUID、16 GiB
保留區、Windows E 64 GiB 工作保留線與 WSL boot ID 均保留。沒有停 WSL，也沒有
調整 C。成功當下，E ext4 可寫 **412.82 GB**，Windows E 實體可寫 **393.04 GB**；
這是兩層的可用量，不相加。擴容增加客體上限，沒有增加實體容量。
[原生 Windows／Linux 讀回收據](</mnt/c/Users/agari/AppData/Local/StockAgent/WslStorage/online-e-provider-workspace-20261120-dispatch.json>)・
[Microsoft Resize-VHD 的線上條件](https://learn.microsoft.com/en-us/powershell/module/hyper-v/resize-vhd)。

三個舊 provider 根與 OpenBB 的舊 C 配置合計約 **524.15 GB**；原三根已有
**5,367,574** 個檔案、**299.12 GB** 邏輯內容的固定 E 複製收據。這些不是今天的
去重量。去重稽核沿用原索引的固定成員及來源生成；只有舊 C 檔案的 inode／時間／
權限等生成未變才重用原 SHA，對 E 的當前檔案實際重算 SHA，對同大小異版做 byte
驗證，對路徑衝突、子樹缺漏與讀取期間變動分開列出。原排除子樹及後來新增的 C
檔案不在舊清冊分母內。即使同一時刻內容相同，也不能以會被覆寫的 E 活檔當作
已封閉的舊版本。合併與回收是後續獨立驗收。
[三個來源的固定清冊比對與異版清單](../artifacts/operations/penguin-storage-merge-20261120.T7ttcN8y/provider-e-overlap-scoped/)。

| 來源／工作 | 已落實 | 下一道驗收 |
| --- | --- | --- |
| FinMind、FinLab、TEJ 正式主入口 | 三個入口維持原 E mount，沒有換掉現行檔。FinLab 的另外一棵期貨子樹本來就在 E。 | 依固定清冊比對，有差異的舊路徑按版本保留；未索引 C 內容另查。使用相同 bytes 的不可變物件，不把舊版本覆蓋到現行同名檔。 |
| FinMind 美股分鐘行情／收據 | 原 C 三棵唯讀子樹由獨立、續傳式工作逐棵搬到 E；先完成 `receipt_history` 4 檔、8,131 B 的讀回。仍從 C 對正式路徑供應。 | 每棵必須獨立讀回、原 owner 註冊唯讀 E 來源及重啟重掛，確認所有 reader 都看到同一根之後再處理 C。 |
| OpenBB（約 153.06 GB） | 沿用三把現行 writer 鎖、固定右界與原下載器的檢查點；E 建可續傳索引，估算尚未寫入的 ext4 區塊，保留宿主及 OpenBB 自己的空間線。已修正正常下載入口在鎖前改寫日期的競態。 | 全檔來源 SHA、獨立 E 讀回、SQLite `quick_check`、原路徑與開機驗證；本階段沒有切換下載入口。舊有未解任務／資料驗收失敗與搬移分開。 |

### C 的 `service_data`：17:34–17:41 活卷樣本

分母 **723,969,118,208 B（723.97 GB）**。1,853 個規劃項均量過，無讀取錯誤；
`live` 及其中的正式當沖子目錄在掃描中有變化，所以是 **非原子樣本**，不作
精確可刪證明。配置塊使用同次 inode 去重；跨目錄硬連結的配置歸給先遇到的一側。
所以個別路徑「配置」不代表其資料的完整邏輯大小或移除後可回收。啟用路徑的
bind alias 不計第二份。[1,860 個路徑完整細目與變動排除說明](../artifacts/operations/penguin-storage-merge-20261120.T7ttcN8y/c-service-data-late/result.json)。

| C 目錄 | 配置 GB | 占 `service_data` | 角色／處置 |
| --- | ---: | ---: | --- |
| `live/` | 296.83 | 41.00% | 正式帳本、開盤資料、TAIFEX、監控和舊候選混放。先分版本、引用與最後一個連結，不整棵移。 |
| `stockagent-live/` | 192.92 | 26.65% | `/srv/stockagent-live` 的實體根，含正式讀取的官方行情和舊面板來源組。固定 E inlet 取代前不可停用。 |
| `operations/` | 127.13 | 17.56% | 也是 `artifacts/operations`；部署、歷史修復、來源封裝、執行與還原收據。少量控制記錄留 C；已封閉的大型輸出才分級。 |
| `cache/` | 97.04 | 13.40% | 模型輸入與已完成推論、近期面板索引；查 pin、租約、冷啟動後再決定期限與移放。 |
| `stockagent/` | 8.37 | 1.16% | `/var/lib/stockagent` 的實體根；啟動、任務／資料庫控制、備份、容量租約。留 C，不搬 SQLite/WAL 或鎖。 |
| `storage-discard/` | 1.03 | 0.14% | 清理／中斷保全；無確切對應版本不回收。 |
| `discord_bot/` | 0.63 | 0.09% | Gateway、排程和發布狀態；留 C，不清理活檔。 |
| 其他 | 0.03 | <0.01% | 中斷開機保全、封包 spool、退役 journal、配置與相容別名控制。 |

下表為父節點的細分；不能再拿來加在上一張表上。百分比仍以整個 `service_data` 為分母。

| 路徑 | 配置 GB | 占比 | 作用／保留或轉層條件 |
| --- | ---: | ---: | --- |
| `live/official-close-settlement-atvdxj97` | 158.06 | 21.83% | 盤後回復點。45,588 名稱與正式帳本共用約 148.07 GB 邏輯內容；不是獨立複製。 |
| `live/tw_day_trade_simulation` | 30.89 | 4.27% | 正式追加和索引。其下 `addition_evidence` 11.17、開盤觀測日誌 10.94、`journal_objects` 2.52 GB。只做封閉日分區，保留原時鐘、事件及可還原性。 |
| `live/tw_day_trade_unit_mgda_projection_l1.addition.s06xjidx` | 10.75 | 1.48% | Projection L1 上架回放候選。要先分它是不是現行讀取、回滾或獨有的回放證據。 |
| `live/shioaji_taifex_volatility_simulation` | 9.99 | 1.38% | 期交模擬帳本、狀態。留當前資料，歷史按各市場原 owner 封存。 |
| `live/tw_opening_snapshots`、`live/data_monitor` | 12.12 | 1.67% | 開盤快照和資料品質狀態。近期做可讀索引，已封閉的快照才可封存。 |
| `stockagent-live/data_tw_public` | 134.72 | 18.61% | 正式台股公開資料源；拆冷歷史前先驗開盤工作集、來源發布與回復。 |
| `stockagent-live/data_tw_daytrade_*_20261004_*` | 各約 1.66–5.32 | 約 0.23–0.73%／份 | BASE、資料補漏、面板輸入不同版，不等同可重複整包刪除。 |
| `operations/service_code_releases` | 34.22 | 4.73% | 凍結的服務版本與回復檔；先約束 live unit、進程與 rollback pin。 |
| `operations/tw_ytd_history_20261018` | 10.21 | 1.41% | 舊全年曲線、訊號、回放輸入與驗收；有人曾採用，必須分正式來源與當時測試副本。 |
| `operations/root-backup-consolidation-20261028` | 7.05 | 0.97% | 真實根目錄備份交接與保全工作，不能只按日期或後綴刪。 |
| `operations/taifex_recovery_20261104` | 6.38 | 0.88% | 期貨來源及回復交接。 |
| `operations/day-trade-unit-mgda-deployment-20261021`、`operations/tw_day_trade_factorized_fold11_deployment_20261013` | 10.05 | 1.39% | 策略部署的中介資料、產物與驗收；先比對現行模型、固定 release 與恢復引用。 |
| `operations/tw-1118-repair-and-projection-l1.JSNiVp` | 4.05 | 0.56% | 新上架的候選、盤後修復、瀏覽器驗收，屬近期工作，不急於搬移。 |
| `operations/tw_overnight_history_20260225_20260909` | 3.69 | 0.51% | 隔日沖研究回放與已交付回執；適合優先驗固定交付與回復，這不是刪除權。 |
| `cache/tw_day_trade_v8_annual_log_cash` | 40.56 | 5.60% | V8 推論工作資料，清冷快取可能讓開盤重新建置。 |
| `cache/tw_factorized_scale_cash_live_v1`、`cache/tw_factorized_live` | 36.33 | 5.02% | Factorized／相關暖機輸入；先驗每一份 generation，不跨版共享不相容 key。 |
| `cache/completed_live_inference` | 13.63 | 1.88% | 推論結果和耐久發布；保留有效鍵、租約及 receipts。 |
| `cache/live_signal_panels`、`cache/tw_day_trade_dashboard_indexes` | 3.19 | 0.44% | 熱面板投影和索引，留 C。 |
| `stockagent/backup-stream`、`stockagent/lakehouse-control`、`stockagent/environments` | 6.42 | 0.89% | 備份控制、Lakehouse 控制、服務環境；保留與原 owner 同步。 |

### 速度、容量與恢復驗收

- **C 留熱工作集。** 正式帳本、恢復 DB/WAL、固定現行模型與近期讀索引不動。
  降低開盤的同步 I/O：讀小型最新版本索引；封閉日按交易日只建新增／變更的物件。
  對約 10.94 GB 的開盤觀測日誌，下一步用原 journal reader 做日分區與完整順序讀回，
  不能輪轉一個仍被還原工具讀取的檔案後假設等價。
- **E 是唯一活動下載與建置層。** 逐來源沿原路徑、共享容量租約、可續傳；空間不足延後
  大型 staging，不讓寫入落回 C。批次共用相同內容要保留來源／日期／版本／收據及雜湊。
  `artifacts/data_preparation` 17:15 盤點約 49.26 GB；若還在部署或訓練配置中就保留，
  後續建置在 E 輸出版本化分區，而不是從 C/E 兩地重複寫全量。
- **D 保留可獨立還原的已封閉歷史。** 版本相同的物件共用，不把動態 SQLite 或資料夾日期當
  版本證據；暫停中的外部複寫不在本次恢復。用精確來源、冷版 pin、程序／設定引用與復原
  試讀逐層驗收；C guest 區塊回收與 Windows C 物理 VHDX 回收分開計。
- **只釋放已驗證多餘的配置。** 兩個較早的隔日沖／全年回放工作根先走逐檔 dry-run，
  不把這些或 `service_data/cache` 全部當作冗餘。沒有完成切換／恢復驗收前，本節涉及的
  C 配置實際回收為 **0 B**。

17:55，隔日沖歷史根的本次範圍查到 0 組重複；10/18 全年回放查到 **225 組、
327 個重複 inode、6,669,008,896 B** 的潛在重複配置。最大三組（特徵、TWSE、
TPEx Parquet）已把來源逐檔 SHA 核對後在 E 共用：**15 個原路徑、3 個唯讀物件，
8,316,031,975 B 邏輯資料只需 1,663,206,395 B 內容**。清冊仍各自記錄
原路徑、權限和時間；獨立程序只從 E 重讀這三個物件，完整 SHA 均相符。
這是 E 資料讀回，不是 C 舊讀路徑的替換或 D／NAS 還原驗收，原 C 名稱未刪。
[兩個工作根 dry-run](../artifacts/operations/penguin-storage-merge-20261120.T7ttcN8y/c-closed-dedup/)・
[E 清冊獨立讀回](</srv/stockagent-workspace/migration/tw-ytd-20261018-closed-source-objects-v1/readback.json>)。

搬移遇到 `WSL UtilAcceptVsock … accept4 failed 110` 時，只對 Windows 實體容量
**唯讀**查詢有限重試，仍每次重新驗證 E 的掛載身分和餘量。不使用舊數字、不同身分
或寫入配額不足不重試放行。OpenBB 標準下載入口與 supervisor 共用同一把 writer
鎖，被其他 owner 占用時不再改寫右邊界日期。
