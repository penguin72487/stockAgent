# 2026-11-15：全機監測、工作減量與舊資料升級／回收

接續原 `performance-legacy-upgrade-20261114`，保留既有工作與未完成範圍。本輪的
「刪除舊資料」按完成升級、原值可還原、沒有現行 consumer/pin/lease 的精確舊名稱
執行；舊版獨有值先保全到新格式，再由原退休 owner 回收，不按日期或目錄名稱刪除。
維持現有 local-only source continuation 與遠端備份暫停，不額外啟動 lab203 備份。

## 第一性原理與完整工作圖

總等待時間來自必要工作、重複工作、資料搬運、序列化、同步／鎖與外部等待。
先量出每段真正的工作量／相依性；獨立工作可並行，同一 mutable source 或 publication
只保留 canonical owner。成功條件包括完整結果、常駐成本及未完成清單；不以 CPU/RAM/
I/O ceiling、降低優先級、停止必要工作或丟棄驗證來製造加速。

| 範圍 | 先取得的證據 | 實作方向與相稱測試 |
| --- | --- | --- |
| Windows/WSL CPU、RAM、GPU | 固定區間 counter、PID/start、cgroup 含短生命 worker、RSS/PSS/anon/file/kernel、有效與無效採樣 | 沿實際熱點 profiler 判斷；不把 vmmemWSL 與 Linux 子程序加總。Windows bridge 失敗保留為缺值，需當前主機採樣後才能判斷核心／桌面負載 |
| 磁碟容量與 I/O | C/E/D 分層容量、裝置 busy／latency／queue、當前 owner、既有完整及 partial 盤點 | 先減少重複讀寫／編解碼與掃描，再按完整吞吐選並行度；不以單一程序 I/O 累計當全機實體吞吐 |
| FinLab／FinMind／Monitor | 目前忙碌區間 stack、原 worker 的實際載入版本、查詢／journal／發布計數 | 對重複 SQL、全量載入與重編碼做反例；固定相同 source/輸出／durable readback 的 ABBA，保留回歸。原 provider 不強制中斷，必要時走 canonical idle handoff |
| 鎖與平行化 | holder、waiter、PID/start/boot、stage/progress、可獨立的 source/device | 縮短與資料正確性無關的鎖區間／預備工作；保留唯一提交邊界，不刪鎖、不讓第二 writer 同時改同一資料集 |
| 全部舊格式與保留歷史 | 原 full catalog、當前隊列、固定 manifest/inventory/generation、old-only／unknown、實際 process／pin references | current、historical、staged unknown 分別沿原 repack/attribution/retirement owner。已知 moving head 不能使固定歷史失去升級機會；缺證據者保留具體原因 |
| 實際刪除與空間 | fresh dry run、完整原值／SHA 恢復、當前 references、原 unlink journal、實際 blocks | 先驗後由同一 canonical owner apply；D authority/NAS/source/transport 是不同 scope。只記本輪新增回收，不重算既有 tombstone 或把 reference bytes 當淨空間 |

## 本輪順序

1. 固定 Git／原 task／所有權現況；Windows/WSL/GPU/磁碟同時短區間唯讀取樣，
   不重做每分鐘全樹掃描。對漏掉的短 worker 用 cgroup 區間補足。
2. 依 CPU、PSS、實體 I/O 與鎖關鍵路徑排序，建立可以失敗的語義／效能反例；
   量測 profiler 自身成本，將來源等待與純計算分開。
3. 固定候選與原版，先測試，再修改共用責任入口。部署前確認沒有覆寫其他 dirty
   work，沿原服務或 idle reload 採用；包含常駐 actor 的完整流程再測一次。
4. 舊資料沿原只讀清冊／queue 對帳，先處理可執行項目；活躍交易自然完成。
   逐項完成升級、獨立／原值讀回與可適用的 pin/reader handoff，再沿原 owner 刪除。
5. 記錄新舊／未確認數量、真正新增 retired names/allocated bytes、保留原因與
   owner；Windows、NAS 與全歷史尚未驗收的部分明列，不宣稱達到計算極限。

原始及失敗證據根：`artifacts/operations/performance_cleanup_20261115T0532/`。
首段 13:28:57–13:29:12 的 WSL CPU 約 46–57%，長程序熱點為 FinLab sync、Monitor、
FinMind complement 與 observer；大量短 worker 需補 cgroup 採樣。初次 Windows
interop 回傳 `Invalid argument`，不是零使用率，也不是已取得 Windows 核心堆疊。

本輪實作、36 個完整 fixture flow、正式採用、Windows 空間回收及剩餘負向結果見
[測速與採用結果](/root/stockAgent/docs/performance_cleanup_results_2026-11-15.md)。
