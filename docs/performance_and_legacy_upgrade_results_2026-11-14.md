# 2026-11-14 全流程效能與舊資料升級實作

依 [事先固定的計畫](performance_and_legacy_upgrade_plan_2026-11-14.md) 執行。
原始資料、失敗、比較、正式採用與讀回證據都保留在
`artifacts/operations/performance_upgrade_20261114/`；不新增 CPU、RAM 或 I/O 佔用上限。
這是有界的工程改善與格式升級，不是「所有軟體瓶頸已消失」或硬體極限證明。
判斷順序是必要讀寫量、metadata 次數、重複運算與序列等待；換語言本身不會
消除重複掃描、完整 JSON 發布或來源變更驗證。本輪入選的是減少工作且原值相符的改動。

## 當下負載歸因

**最新 Windows 為 04:14:21–04:14:25，Linux 為 04:13:57–04:14:13**。
已修正取樣器：用完整 PDH instance path 分開同名程序，再依 image 合計；
舊版用 `InstanceName` 會摺疊部分同名程序，其單 PID／總機樣本保留，但不再用來
宣稱整個應用程式排行。修正後每個區間 648 個程序，無效值保留且不補零。

| Windows 程序群 | CPU 核心數 | private working set |
| --- | ---: | ---: |
| WSL 全體 | 6.21 | 89.62 GiB |
| Codex／ChatGPT | 2.96 | 1.27 GiB |
| HWiNFO | 0.98 | 0.019 GiB |
| Defender | 0.76 | 0.38 GiB |
| WMI provider | 0.63 | 0.083 GiB |
| Discord 桌面 | 0.60 | 0.42 GiB |
| VS Code | 0.11 | 5.69 GiB |
| Chrome | 0.037 | 1.78 GiB |

分母是 16 個邏輯核心；WSL 已包含下述 Linux 工作，不相加。
Windows CPU 仍 **100%**，核心模式 79.9–86.5%，尚未取得特定核心呼叫的堆疊。
Linux 當時主要是原 lakehouse worker 0.94 核、服務快照 0.87 核、
行情目錄 `find` 0.67 核、新聞全文 0.63 核、FinMind complement 0.62 核。
最大觀測 I/O 是 lakehouse worker 讀約 187 MiB/s；流程／子程序可能重疊，不能相加。
Linux PSS 最大仍為 Discord bot 約 2.8 GiB；桌面 Discord 與 bot 是不同程序。

主機可用 RAM **10.54–10.71 GiB**，Linux MemAvailable 約 81.04 GiB，
Cached 約 53.87 GiB、Buffers 約 15.34 GiB。04:13 的有限 cache 回收實驗見後文；
兩段工作集合不同，不能把所有 RAM 變化或 CPU／I/O 差異歸因於該實驗。
04:14:35 的 C／D／E 實體可用量分別 **141.82／526.08／865.83 GiB**；
E native 容量另存 `capacity_final_linux.txt`。當時 C idle 78–81%、D 48–90%、
E 86–89%，沒有持續滿載證據。GPU 為 **4%、4,082/16,303 MiB、13.18 W**。
最新原值在 `windows_post_reclaim_counters.json`、`monitoring_post_reclaim_summary.json`、
`post_reclaim/linux.json`、`capacity_final_windows.json`、`gpu_final.json`。

以下是中間觀測，不作為修正後應用程式總量排行：

中間一組 Windows 有效區間為 **03:49:34–03:49:38**，Linux 為
**03:49:39–03:49:54**；冷庫完整讀回已於 03:43 結束，未混入該驗收工作。
16 個邏輯核心中，Windows CPU 仍為 100%，核心模式約 74.8–76.9%。
WSL 4.68 核、Codex 2.71 核、MuMu 1.11 核、HWiNFO 0.85 核、
Defender 0.79 核；Codex 其中約 2.60 核落在核心模式。
這只能定位系統呼叫／驅動路徑的後續調查範圍，尚未取得可指認特定呼叫的堆疊。
無效 counter 保留且不當成零；表列主要程序三個區間皆有效。

Linux 當時最大的是 `snapshot_data_refresh_services.py` 0.98 核、新聞全文
0.79 核、lakehouse worker 0.69 核、FinLab 0.66 核、FinMind complement 0.51 核。
I/O 較大者為 FinLab 約讀 4.62／寫 4.88 MiB/s、備份 transport 通知流程寫
7.33 MiB/s、TEJ 原重封裝約讀 0.63／寫 6.58 MiB/s。程序 I/O 可能含等待的
子程序，不能與子程序相加；跨 Windows／WSL 的同一 I/O 也不能再次相加。

RAM 最大的容器是 WSL：Windows private working set 約 **90.35 GiB**，
主機可用量僅 **4.45–4.53 GiB**，但 guest 的 MemAvailable 仍約 **80.47 GiB**，
Cached 約 52.73 GiB。Linux 程序以 PSS 排序則是 Discord bot 約 2.81 GiB、
服務快照約 1.01 GiB、公開 dashboard 約 0.95 GiB。這是主機壓力與 guest 可回收
記憶體的落差，不能將 90 GiB 全算成程序不可回收使用量。
03:52 讀到 `.wslconfig` 已有 `autoMemoryReclaim=gradual`；檔案設定不證明本次
VM 已套用或當下已回收，沒有重啟 WSL、清空全域快取或新增記憶體上限。

03:50 容量：C 約剩 **142.22 GiB**、D **528.83 GiB**、E 實體 **865.83 GiB**，
E native 約 **423.34 GiB**。03:49 磁碟樣本 C idle 49–62%、D 84–99.9%、
E 91–93%，沒有持續滿載證據；C 空間緊張仍是另一個限制。
GPU 03:50 為 **3%、4,308/16,303 MiB、13.82 W**。
完整目前樣本為 `monitoring_latest_summary.json`、`windows_latest_counters.json`、
`final/linux.json`、`capacity_latest_windows.json` 及 `gpu_latest.json`。

以下保留起始與中間觀測，避免用不同工作集合冒充固定比較：

01:36:17–01:36:33 Linux 完整區間，三個分鐘更新器分別約使用 Binance 2.02、
OKX 1.39、Bybit 1.38 核。另有 FinMind、新聞、Monitor、封存與盤點。
02:26 重測三者合計約 2.82 核，但當時工作集合及系統核心負載不同，不能以兩段
即時取樣推定全機改善百分比。可比較的速度證據採下述固定輸入平衡試驗。

Windows 01:56:22–01:56:26 的三次有效區間：總 CPU 100%，核心模式約 69.8–77.6%。
WSL 約 5.31 核、Codex 的 ChatGPT 程序約 1.60 核、MuMu 約 1.47 核、
Defender 約 1.25 核、AMD User Experience Program 約 0.96 核、MAA 約 0.82 核。
這些是同一 Windows 分母；WSL 已包含 Linux 工作，不能再次相加。
程序 CPU 是區間增量，沒有以生命週期累積時間當成現在佔用。

Windows 01:54 的 WSL working set 約 60.6 GiB、Memory Compression 約 14.5 GiB；
Linux 01:36 的 MemAvailable 約 83.2 GiB，且有大量檔案快取。
working set、RSS/PSS、可回收快取與 committed bytes 分別保留，沒有相加成實體 RAM。
初測 C 僅約剩 145 GiB、D 約 548 GiB、E 實體約 867 GiB、E 原生工作卷約 437 GiB；
WSL 虛擬根目錄可用量不是 C 的實體 headroom。磁碟容量和 I/O 壅塞是兩個指標。

GPU 初測為 RTX 5070 Ti 11%、6,673/16,303 MiB，02:24 重測為 18%、
3,679/16,303 MiB。Windows GPU 程序計數器曾出現大於這張卡容量的數字，
尚未完成 adapter 對應，不將它當成個別程式的 resident VRAM。
初版 Windows 全量採樣被 CIM 查詢拖住；改以獨立 performance counters 取得有效資料，
保留原逾時紀錄。未停止模擬器、MAA、Defender、原收集器或遠端訓練。

## 完成本機讀取、合併、寫回與讀回的比較

改動合併日期驗證的原生運算，減少重複排程；Binance 的獨立收盤時間修復優先權
仍逐值檢查。空值、重複／亂序日期、次秒、時區及異常值維持原處理或原例外。
沒有更改行情、來源時鐘、重試／provider 配額、交易或訓練 ABI。

完整保存 Bybit 927、OKX 544、Binance 576 個熱尾檔，共 2,047 個、
1,213,763,355 bytes。以實際已觀測的最後三列恢復被移除的最後兩列；每一案例
都完成讀取、原規則合併、原 Parquet writer、完整讀回與日期 coverage。
兩組平衡 A/B/B/A 共 8,188 次私有測試寫回，完整型別、validity、有效數值位元與
輸出 digest 一致：`98a44025e20489c0bcc5c6d1cd73eaffe79fee356159b89d1fa9c7b99e1b0236`。

| 完整本機範圍 | 原版中位數 | 候選中位數 | 改善 |
| --- | ---: | ---: | ---: |
| wall | 180.249 秒 | 160.656 秒 | 少 10.87% |
| CPU | 467.450 秒 | 386.376 秒 | 少 17.34% |

證據 `normalization_comparison.json`。這不是 provider 網路、整個下載輪次或全機的
速度證明。初次凍結來源失敗及三檔微基準的負向 wall 結果均保留，未當作入選依據。

## 移除重複的政策身分掃描

原 `private_source_enrollment_sha` 為了算政策雜湊，再次完整列舉 private heads；
動態集合的 length hint 也會觸發列舉。改用完整政策登錄、原目錄 inode／模式／
擁有者／mtime／ctime 世代，避免把政策身分當成另一輪清冊。
來源探索仍由原 owner 依 cursor 列舉、檢查每個 head 與完整固定來源；這不是
內容或退休許可。新／刪除／替換的資料集目錄及登錄摘要變動均使身分失效。
既有資料集內的 head 內容另由原候選 generation 檢查與原 discovery 週期處理，
這個摘要不能證明每次 head 內容變更都立即失效；原未入選者轉為合格時仍可能
等到原 discovery 重查。沒有延長原週期，也不將其描述為完整來源內容增量證明。

固定 namespace 的 A/B/B/A，每例三次完整 fingerprint：wall 0.2522→0.0764 秒、
CPU 0.03316→0.01715 秒。這是小範圍身分計算，不外推整輪遷移速度。
證據 `enrollment_fingerprint_comparison.json`。

基準輸入 owner 也改為在 commit receipt 前，逐一確認檔案後、按目錄一次 fsync，
包含所有新建中間目錄；不再每個檔案重刷同一目錄。檔案自身 fsync、原始 hash、
唯讀與 commit 檢查保留；失敗或未 commit 的副本不能成為 donor。

## 凍結 SQLite 的原 owner 升級

修正原 `_private_preparation` 新一致性狀態沒有收到目前格式參數的接線；既有狀態
沿原固定 SQLite backup、原 staging 與原 manifest 做 exact repack，不重抓 live DB。
新增原 `manage_lakehouse.py upgrade-sqlite-layout` 有限維護入口，先預覽再 `--apply`，
使用原 activity lease、版本 owner 及 operation owner，保留 cycle、來源、舊版本與 pins。
不同觀測的較新 head 不會被覆蓋；發布後、綁定前中斷可以按完整邏輯 inventory 接續。

大型 SQLite 不能只改成 whole-file blob，否則仍是不壓縮的全量寫入。實跑保留了
這個候選的失敗與中斷，改為完整凍結觀測的串流 ZIP/ZIP64，沒有固定容量切包。
141.7 MB 真實固定來源的完整本機發布及還原 A/B/B/A：level 6 為
6.315 秒／5.772 CPU 秒／23.54 MB；level 1 為 3.092 秒／2.809 CPU 秒／26.69 MB。
採用較快設定以減少 CPU 與冷庫傳輸；這組試驗在 E 執行，沒有冒稱 D 全流程速度。
完整原值、模式與原檔 SHA 相同，證據 `sqlite_encoding_comparison.json`。

03:10:51 原入口完成 17 份凍結狀態的格式核對：14 份本輪改版、3 份已合格；
55,508,207,019 邏輯 bytes，封裝共 14,807,289,038 bytes、18 個物件。
新封裝量約為邏輯量 26.68%；舊版與引用仍保留，**不是已回收 40.7 GB 磁碟**。
證據 `sqlite_upgrade_compressed_apply.json`。原來源備份仍暫停，沒有恢復 Vast 備份驗證。
新增純本機 `remote_workers=0` 的原 reader 模式，不會初始化 SSH 或遠端 session；
**03:43:23 已用同一 reader 完成冷庫獨立串流讀回**：17 份狀態、51 個原檔、
55,508,207,019 原始 bytes 的 SHA 全部一致，亦驗證封裝 member CRC。
耗時 815.79 秒，未產生原始資料樹，遠端連線與來源寫入皆為零。
證據 `sqlite_cold_readback.json`。這是本機冷庫完整還原證明，NAS ACK 與舊版
退休仍是不同 gate；發布收據本身不代替此證明。

## 剩餘舊主版本與驗證界線

00:09:55 完整清冊仍固定為 1,303：1,266 新、35 舊、混合與無 head 各一。
後續原流程的 12 份固定封存已有發布，最後 smoke 的原退休收據亦已完成；這些
各有自己的時鐘，不用加法冒充新的原子全庫清冊。

原 observer 在 **03:28:43** 的更新為同一分母 1,303：**1,291 新、7 舊、
2 未觀測、1 混合、1 無 head、1 未確認**，有兩個 dataset 未完成觀測。
這是跨資料集非原子清冊，沒有讀取 payload，也不授權退休。
保存為 `layout_latest_receipt.json`；03:34 開始的後續原清冊仍在進行，不另開掃描器。
保留版本的缺件與目前 head 缺件分開，不能由主版本統計推定歷史已全升級。
**03:58:37** 原 observer 的後續收據仍為上述統計與兩份未觀測；再下一輪已由
原 owner 接續，04:15 時 620 項中有 612 項 metadata cache hit，但仍在等待 owner。
這是原流程現況，不把尚未完成的一輪累加成新的全庫數字。

進一步接續 private TEJ 的 `data_tej`、原 licensed role 與 observed-cohort 合約；
只處理不可變 cold head，保留 live producer、SQLite、一致性及 private export 界線。
兩份 `tw-daytrade-panel-sources-20261004-gaprepair-v1/v3` 則按登錄的完整原 manifest
SHA、來源 root／role／portable fingerprint 開放 exact repack，拒絕其他觀測／alias。
後續 TEJ frozen head 仍需相同 typed root／role，避免每日 head 前進後永遠排除。
三者已出現在原佇列：TEJ 1,652,161 個來源項目、6.43 GB 邏輯量；兩個 panel 各約
5.07 GB。保留原 expected generation、E 準備／D 發布／退休各自 gates，不開第二個 publisher。
**03:53 原佇列已確認 TEJ published**，安裝進度共 52 項，archive 本身為
51 個 pack、3,273,985,211 encoded bytes；
兩份 panel 當時仍等待原 owner。這是來源驗證與發布狀態，不擴張成獨立冷庫讀回、
舊版退休或 NAS 接收證明，證據 `queue_latest_status.json`。
**04:21 再按實際 head、原來源 SHA、原發布收據與來源格式 proof 核對**：
TEJ 與 panel v1 皆已發布且 `source_layout_confirmed=true`；v1 的 5,612 個來源檔案
封裝為一個約 5.02 GB 的 pack。v3 的 5,614 個檔案已完成 E 準備，仍等待原
發布／退休公平窗口，當下 head 仍是舊版；沒有把 E 完成當成 D 發布。
證據 `fixed_private_head_layout_final.json`；三者仍保留原 private export 界線。

仍需完成：v3 與各版本的後續交接／退休、被引用的舊歷史、原缺件、測試處置、混合／無 head、
NAS ACK 與完整全庫清冊。11/12 的精確缺件請求尚未找到相符的新回執；
本輪找到的 11/02 舊 lookup 不屬於該請求，不能拿它宣稱已修復。
CPU 仍有 Windows 核心／其他應用負載；完整熱尾重寫、部分來源／日期 audit、
metadata 物化、完整來源 SQL 與 header/stat 編碼仍需分別測量及增量證明。

**03:52:23 正式 code-only 採用已通過**：原 publisher 邊界確認後載入
`f00363f3645d4a4eb26856af396b9891e46b6a830e3a5910ebc39617cbe8893e`，
新 worker PID 376555；原 24 份遷移 release、三條 Temporal chain 與私有設定 SHA
均保留，PG／Temporal server 未重啟，未強制中斷 active owner。
證據 `final_owner_adoption.json`。採用當時 placement reader 有其他驗證持鎖，
其 gate 另行按原入口核對；後續 `accepted_owner_reader_gate.json` 已確認 current。
再由正式 role 讀回，worker 載入身分與 reader 綁定均符合目前來源，原 reader
語義驗證 **290 項通過、0 失敗／錯誤／略過**，完整收據為
`final_worker_reader_readback.json`。這仍不等於 NAS 或全庫 payload 驗收。

正式採用以最新 worker/readers 收據與實際執行為準；未通過的 code-only 等待與
主環境缺少 Temporal SDK 的 13 條失敗均保留。生命週期改用正式 role runtime，
143 項通過；其他相關 SQLite、來源 scope、純本機 reader 測試分別保存，不將重疊
案例累加成全 suite 成績。沒有聲稱所有舊資料、所有瓶頸或硬體極限已完成。
最後相關 suites 分別為 CEX 206、SQLite／相關儲存 387、來源 scope 275、
純本機 reader 51、正式 lifecycle 143 項通過；原 placement reader gate 另有
290 項通過。這些有重疊，也沒有宣稱執行整個 `test/` 全套。

## 後續依實際工作量排序

04:04 修正 Windows 同名程序的採樣後，主機可用 RAM 僅 800–981 MiB；
在結束本輪前先做一個有限的冷檔快取實驗。由已完成冷庫完整還原的 17 份凍結
SQLite 收據反查原準備狀態，只選同一 manifest／snapshot identity、大小相符且
沒有目前程序開啟的 `snapshot.sqlite3`；逐檔用原 inode 的只讀 descriptor 提交
`POSIX_FADV_DONTNEED` 提示，前後核對原檔身分與 metadata。
先保存預覽，再實際提示、取樣 Linux 與 Windows；不更動來源、配額、鎖、程序、
匿名記憶體、原版本或全域 drop_caches。提示成功不等於主機已回收，必須看後測。

上述 17 個來源提示全部成功，但 Linux Cached 僅下降約 1.42 GiB，未解決主機
壓力。進一步按原 cgroup 盤點，lifecycle service 約持有 11.1 GiB file cache，
其中約 9.24 GiB 是 inactive file；程序匿名記憶體約 0.16 GiB。
下一個有限實驗只對此原 service 提交一次 `memory.reclaim`，數量由當下
`inactive_file - file_dirty - file_writeback` 算出，設定該次 `swappiness=0`。
這個觸發入口與 `memory.max/high` 不同；核心可能多回收或少回收，錯誤與實測
均須保留。依據 [Linux 官方介面](https://docs.kernel.org/admin-guide/cgroup-v2.html)，
不改任何 CPU／RAM／I/O 上限或優先權，不對 root、其他 service 或全域 drop cache 操作。
前後保存 controls、swap、memory.events、cgroup 與 Windows 樣本；不能從提示推定
所有負載改善，也不把這個有限處置裝成定期全域清快取服務。

**04:13:02–04:13:12 有限實驗完成**：原服務 file cache 減少
10,728,939,520 bytes，約 9.99 GiB；耗時 9.64 秒，swap 增量零、OOM／high／max
事件增量皆零，CPU／RAM／I/O controls 逐字未變。這是實際頁面回收，沒有刪除檔案。
後測 Windows 可用量約 10.5–10.7 GiB，CPU 仍滿載；MuMu 等程序集合也已變動，
不能將全部主機記憶體改善歸給此實驗。後測 worker 的讀取量較高，亦可能包含
失去快取後的重讀成本；沒有固定輸入比較，不宣稱本實驗提高工作流吞吐量。
證據 `lifecycle_cache_reclaim_preview.json`、`lifecycle_cache_reclaim_apply.json`。
這次回收不解決後續完整遍歷與快取再累積，持續改善仍須回到來源增量與 reader 生命週期。

1. 主機 CPU／記憶體落差：針對已定位的 Codex 核心模式及 WSL cache／buffer
   生命週期取樣，先證明呼叫與冷資料的重用情形；再測試原串流 reader 的 cache
   存取提示或局部淘汰。全域 drop cache 會引入重讀，不能作為既定加速方案。
2. Monitor／OpenBB：為 header、schema、唯一 stats、公開投影及日期 audit 各建
   原來源世代的重用證明；任何來源變更、漏事件或不明世代回退原驗證。這些仍未
   在本輪完成，不能把日期驗證減少成本外推到整個 Monitor。
3. 舊版交接：先完成原佇列 panel v3 與已發布 v1 的交接／退休、被原 state／pins 保留的 TAIFEX 舊狀態，
   再接續父版本、缺件與測試處置；各自保留發布、完整還原、退休與 NAS 的驗收。
4. 並行與鎖：沿同一 owner 對不可變 E 準備和純本機驗證平行化；原發布／退休的
   衝突必須按 journal 接續，不能刪鎖或同時開另一條 writer。所有新候選均需固定
   輸入的完整工作流 CPU／wall／I/O／原值比較，未測的候選不列為已優化。
