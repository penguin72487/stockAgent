# 2026-11-15：整機歸因、程序校驗減量與舊資料回收

接續 `performance-legacy-upgrade-20261114`，工作圖與判準見
[原計畫](/root/stockAgent/docs/performance_cleanup_plan_2026-11-15.md)。本輪已採用
修正並完成相應讀回；整機 CPU 滿載與全部舊資料升級仍未完成。沒有新增或調低
CPU、RAM、I/O 配額，沒有停止原取得、交易或訓練程序，也沒有清空全機快取。

原始、失敗與負向證據位於
[本輪收據](/root/stockAgent/artifacts/operations/performance_cleanup_20261115T0532/)。
GB 為十進位；CPU 秒是實際計算時間，與 wall 秒分列。

**當前資源歸因。** 使用者補齊的首次有效 Windows 採樣為 13:53:54–13:53:58，
後續已透過驗證過的既有 interop 自行補測。14:58:36–14:58:40 的 Windows CPU 為
67.69–92.89%，privileged time 64.91–88.05%；`vmmemWSL` 約 7.52–10.65 cores、
102.1 GB private working set。這確認主要負載在 WSL 範圍，尚不能直接指認 Windows
核心元件或驅動。Windows 與 Linux 的數字不可相加。

| 14:58 Ubuntu 的 15 秒程序區間 | 平均 CPU cores |
| --- | ---: |
| source observer，PID 3997645 | 0.964 |
| Shioaji 歷史取得，PID 4157700 | 0.911 |
| Bybit 增量，PID 4160004 | 0.697 |
| OKX 增量，PID 4160007 | 0.478 |
| news fulltext，PID 18171 | 0.367 |
| FinMind complement，PID 3318 | 0.272 |

同時 Linux 整機 CPU 為 44.00–64.37%。PID 區間表會漏掉期間已退出的短 worker，
因此另新增有限時間的
[systemd 區間取樣器](/root/stockAgent/scripts/sample_workflow_resources.py)：依
invocation／出生時間分辨重啟，計入已退出 descendants，未知 I/O 保留 null。
14:45 的 30 秒服務樣本依序為 registered intraday 1.37 cores、Monitor 0.65、
FinLab 0.57、FinMind complement 0.48、退休 owner 0.33、observer 0.26。
不同時間窗不可逐項相除或加總，PID 與所屬 cgroup 也不可重複計算。

14:58 的較大 RSS 是 Discord bot 約 3.07 GB、gateway 1.15 GB、Shioaji 歷史取得
1.05 GB；Discord 在較早樣本曾約 4.33 GB，單次波動不能判定 leak。
14:45 Linux Cached 約 52.50 GB、SReclaimable 9.24 GB、MemAvailable 87.15 GB；
這是 Linux 可回收口徑，Windows 當時仍只有十多 GB 可用 RAM。例如 storage-monitor
十多 GB 的 cgroup charge 主要是 file cache，並非同量 Python heap。
原有 WSL `memory=96GB`、`autoMemoryReclaim=gradual` 未被改成降負載手段。

也對另一個已執行中的 `Wazuh-Security` 做獨立 PID namespace 的 10 秒取樣：
indexer 約 0.006 core、PSS 1.04 GB，其餘主要程序接近閒置，排除為該時段主要 CPU
來源；未修改安全服務。GPU 另一次 NVML 讀值為 1%、2912/16303 MiB；Windows CIM
出現超過實體 VRAM 的不合理程序數值，沒有拿來歸因。

Windows 13:53 的 C 槽讀取約 20–33 MB/s、寫入 10–23 MB/s、busy 約 18–37%，
延遲低於 1 ms；D 有短暫讀取尖峰，不能宣稱所有磁碟持續飽和。容量、吞吐、busy、
等待分開紀錄；PID 1／shell 的子程序累計 I/O 不視為另一個獨立磁碟負載。

**實作與子流程實測。** GIL 採樣指出 observer 的 `/proc` 校驗花費明顯。舊版對每個
程序完整產生、讀回、切分 maps 文字，再讀 fdinfo。新版本使用目前 6.18 核心的
`PROCMAP_QUERY`，只取共享、具檔案 backing 的映射，省去無關私有 VMA 的文字工作；
仍逐程序重新查詢，不快取 PID、映射或權限結果。唯讀共享映射也保留，以偵測之後的
`mprotect`。ABI 與觀測邊界依
[Linux 官方 proc 說明](https://docs.kernel.org/filesystems/proc.html) 及
[固定 6.18 UAPI](https://raw.githubusercontent.com/torvalds/linux/v6.18/include/uapi/linux/fs.h)。

[共享映射讀取器](/root/stockAgent/stockagent/live/source_process_mappings.py) 在不支援
的舊核心完整退回文字讀取；權限、異常 I/O、不前進的回覆會拒絕證明。初版測試發現
SysV `vm_file` 可具有 inode 0，已修成與原判準一致地略過並繼續，保留失敗 log。
FD 遍歷改用 scandir、binary fdinfo 行讀取，保留全部 descriptor、hardlink、mapping
與最後 barrier 校驗；程式指紋包含新模組。

| 原生只讀索引，ABBA 各四次，單次中位數 | 原版 | 修正版 |
| --- | ---: | ---: |
| wall 秒 | 0.344450 | 0.120454 |
| CPU 秒 | 0.328037 | 0.114289 |
| system CPU 秒 | 0.165147 | 0.069921 |

子流程 CPU 減少約 65.2%。原生來源持續寫入，前後 live writer 集合會變動，不能拿
不同時間點的集合當相等證明；固定 fixture 的共享／唯讀／私有映射、mprotect、
hardlink、權限、並行 writer 與重啟反例另測。

**完整流程與負向結果。** 凍結 4,176 個 Python 檔案，兩組僅
`source_event_index.py` 的 bytes 不同，新模組在原版未使用。沿用真正工程 fixture：
1,800 個 Parquet × 50 欄、每 provider 1,200 receipts；包含 producer、常駐 actor、
writer、durable publication、約 55.7 MB 完整公開 JSON 寫入／讀回及逐值 oracle。
暖流程採 ABBA，每組兩次，沒有省略讀回來縮短時間。

| 首輪完整流程 | wall 秒：前→後 | producer + writer + actor CPU 秒：前→後 |
| --- | ---: | ---: |
| cold | 35.082→41.214 | 33.499→38.442 |
| unchanged | 6.197→6.337 | 5.919→6.196 |
| queue | 7.083→6.513 | 6.848→6.361 |
| sparse | 10.737→9.219 | 9.713→8.399 |
| grow | 8.930→8.117 | 8.485→7.798 |
| broad | 12.261→8.809 | 13.097→9.455 |
| burst | 5.719→6.871 | 5.657→6.669 |

26 個流程全部逐值相等，兩組 10 秒 idle actor CPU 均為零。針對負向結果，再於
保留 fixture 做完整恢復與 ABBA 定點複測，另 10 個流程全部相等，未覆蓋首輪。

| 複測 CPU 秒 | 原版 | 修正版 |
| --- | ---: | ---: |
| recovery | 4.218 | 4.152 |
| unchanged | 4.513 | 3.945 |
| burst | 5.875 | 6.231 |

burst 複測仍增加約 6.1% CPU；cold 首輪也退步，均未解決。子流程的 65% 不代表
整機下降 65%，也不能宣稱所有情境已變快。

實驗另排除兩項猜測：相同 ACK 在目前 SQLite 不會改變 peer data_version，未部署
無效的 ACK 改寫；FinMind dispatch UNION 雖改善冷讀，暖讀反而由 0.00422 增至
0.00527 秒，保留原查詢。systemctl 單次 wildcard 查詢也未穩定降低 children CPU。

**正式採用與完整成本。** 等待原 publication 結束，只在交接期間暫停 Monitor／
OpenBB timer，由同一 observer 做必要的一次明確重登錄。原 FinMind Python
3318／3351 的 start ticks 未變；沒有另開 provider。新 PID 3997645，前後每個 owner
的成員數皆一致，合計 336,561；原程式也完成初次 selector parity。timer 已恢復，
臨時 reconcile override 已移除，有效 CPU／memory／I/O quota 讀回通過。

重登錄本身花 205.082 wall／189.641 CPU 秒，不能隱藏。另保留 480,985,088 bytes
coherent 私有索引 rollback，備份／quick-check 花 2.894 wall／2.726 CPU 秒；仍佔
空間。fingerprint 交接期間舊 actor 拒絕新 client 的 OpenBB 失敗保留，採用後原
service 已成功重跑。

採用後原生 OpenBB unit 為 1.140 wall／1.187 CPU 秒；同期共享 actor 0.115 CPU
秒，共 1.302 CPU 秒。獨立讀回完整 67 列、13 欄 catalog、66 個持久 SQL SHA 與
status Parquet 一致；暖路徑 task source rows、selected segments、footer opens
為零。沒有掃描所有原生 payload cells，也不是與上輪不同時窗的因果 A/B。

Monitor 後續一輪只讀 36 個 header、4 個 stats、1 個 schema／9 欄，寫入 36 個變動
列及 9 個公開 field rows，完整 service 約 9.06 秒。來源 cohort 與早先 21 秒樣本
不同，不直接相除。generation 1035 的 89,860 欄、56,615,651 bytes 經完整 durable
readback 與 owner HTTP 讀回，logical SHA 相等。本機讀回 2.090 wall／1.886 CPU
秒；HTTP client 5.274 wall／2.081 CPU 秒，後者不包含 server CPU。

**核心與觀測證據。** Windows 提權啟動回報取消，沒有 ETL，未重複提權。另以
Linux software cpu-clock 取 15 秒全 guest 堆疊，共 11,760 samples、lost 0，26 筆
沒有 frame。4,837 筆 top frame 為 idle halt，不能算運算熱點。非 halt kernel self
samples 為 2,937；futex inclusive 836、GIL inclusive 786、9p inclusive 120。
inclusive 類別可重疊，不能相加；仍未證明全部 Windows privileged CPU 的根因。

perf 安裝 9.31 wall／3.25 CPU 秒；recorder 約 17.38 wall／1.73 CPU 秒，產生
6.14 MB trace。py-spy 每次 20 秒約用 0.30–0.35 CPU 秒。30 秒 systemd 取樣本身
約 4.67 CPU 秒，含 systemctl children；沒有新增常駐監測器。首輪 Linux 完整 raw
因診斷副本的固定輸出名被後次覆寫，13:29 摘要仍在；後續 raw 均獨立保存，工具
已改成拒絕覆寫既有收據，不用缺少的 raw 做逐項因果比較。

**舊資料與刪除。** 兩個完成 E preparation 的 recipe 世代一直因 moving head 前進
而 source_head_advanced。確認精確 manifest、原 source pin、prepared identity、
封包與成員後，登錄到既有 historical publication，重用完成封包，保留完整舊值，
沒有將舊觀測發布為 latest。

| 原 manifest 前綴 | files | logical bytes | 原 owner 結果 |
| --- | ---: | ---: | --- |
| 0bef92fa76ca | 16,906 | 2,936,632,711 | 歷史發布、保護 pin、舊編碼退休 |
| 5898fa465df1 | 16,878 | 2,930,032,352 | 歷史發布、保護 pin、舊編碼退休 |

共 33,784 files、5,866,665,063 logical bytes。receipt 的 moving_head_updated=false、
old_release_removed=true 已讀回；independent_D_readback=false、NAS_accepted=false
也保留。既存獨立 recovery 暫停 marker 仍在，沒有冒充獨立恢復或 NAS 驗收。

從本輪 13:29 界線至最後盤點，原退休 owner 新完成 11 個 journal、134 個精確名稱，
gross allocated estimate 合計 27,465,801,728 bytes，包含同時進行的 Yahoo 等原有
工作。獨立重開其中 10 份閉合 plan，130 個名稱皆已不存在；另外四個 private handoff
名稱沿原 owner 收據分列。未把 queue 消失項、舊累計 tombstone 或 logical bytes 當
新回收。這不是 D 槽淨增加：期間仍有新封包安裝、位置共用及其他 writer，Windows D
free 未同量增加。

Windows Temp 另有超過 101 小時未用、可獨占開啟、不屬目前 VM、目錄只含單一普通
swap.vhdx 的 GUID 目錄。沿
[原 swap 清理器](/root/stockAgent/scripts/cleanup_windows_wsl_temp_swap.ps1) 先 audit，
再重新檢查 VM ID、age、shape、signature、exclusive open 後 apply。第一次 interop
launch accept4 timeout；確認 launcher 結束、Windows 沒有該 cleanup 程序、候選未變
且沒有新 apply receipt，才重試，沒有盲目重送。

實際刪除一個舊 swap，長度 33,122,418,688 bytes；Windows C free 在 apply 前後由
126,292,066,304 增至 159,411,728,384 bytes，實測增加約 33.12 GB。獨立檢查舊目錄
不存在、active swap 仍在，保存 canonical Windows receipt；沒有廣泛清空 Temp
或停止 WSL。

原 root-only fstrim.timer 未啟用，已恢復原 hourly 排程並執行一次原 service。通知
286,614,106,112 bytes unused blocks，花 42.575 wall／6.689 CPU 秒；隨後 Windows
容量未同量增加。TRIM 數字不和 swap 回收相加，沒有 sparse 轉換、VHD 邏輯縮小
或強制 WSL shutdown。

**驗證與剩餘範圍。** 來源／程序／daemon／scope／watch 等回歸 52 項、歷史流程
11 項通過；最後 24 項語義複驗及 sampler 5 項通過，彼此重疊，不加總成獨立測試數。
完整 fixture 36 flows 的 oracle 全部相等。源碼、config、測速、部署與刪除收據有
固定 SHA／manifest；沒有 commit 或 staging 其他 dirty work。

14:58 只讀 migration projection 仍為 63 sources：24 verified、20 recovery deferred、
18 waiting retry、1 waiting source owner、active 0；與上述固定歷史世代是不同分母。
未完成包括 v3 reader capability、moving source 封閉世代交接、正確 publication／
source locks、old-only 值合併、unknown attribution。沒有新做全 cold payload 盤點，
不能拿先前格式清冊冒充本輪全資料驗收。

接續原 task：處理 burst／cold 完整讀回回歸，將 futex／GIL 樣本綁回有限 worker
工作量，減少其他公開投影、日期 audit、來源事件 proof 的實際工作。Windows 核心仍
缺管理員 ETL；全量來源 SQL、首次恢復、全部舊資料與 NAS 也未完成，未達計算極限。
常駐取得持續接收新資料，沒有可信的全域完成 ETA。
