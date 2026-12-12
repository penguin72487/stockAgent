# 2026-11-15 晚間效能、增量發布與舊資料回收實測

沿用 `performance-legacy-upgrade-20261114`，計畫見
[本輪計畫](performance_kernel_followup_plan_2026-11-15.md)。本輪實作三項縮減工作量的
修正，沒有增加 CPU、記憶體或 I/O 上限。整機 CPU 滿載尚未消除，不能宣稱已到
計算極限；下面保留完整流程的負向結果與尚未通過的驗收。

原始證據位於 `artifacts/operations/performance_kernel_followup_20261115T0957/`，
包含程式變更前快照、固定輸入、原生狀態、失敗輸出及計時。未提交或覆寫工作區
其他變更；舊資料操作沿原有 owner 和讀取指向執行。

診斷本身也有成本：本輪工作區證據配置約 371 MB、E 測試 fixture 約 644 MB、
Windows ETL／匯出目錄約 1.864 GB、已下載 symbols 約 977 MB、symcache 約
192 MB。這些仍保留供重測與未完成的符號歸因，沒有把診斷暫存當成免費空間。

**負載歸因。** Windows 18:16:25–18:16:29 三個有效區間樣本：整機 CPU
99.91–100%，privileged time 72.64–89.82%；`vmmemWSL` PID 23320 為
7.37–10.84 cores、private working set 約 94 GiB，ChatGPT PID 82440 為
0.85–0.97 cores。System 約 0.32–0.65、Defender 約 0.29–0.45 cores。
16 個邏輯核心的一個 core 等於整機 6.25%；不能把 Windows vmmem 和 Linux
程序再相加。40 個失效 counter 已排除，原始失效資料保留，沒有補零。

Windows 管理員 WPR retry1 已成功，啟動／停止 exit 都為 0，ETL 為
1,814,036,480 bytes。xperf 讀回實際時段是 17:48:23–17:49:10，共
46.836 秒，lost events/buffers 都為 0；不是只算名義 sleep 15 秒。此 trace
沒有 DPC/ISR events，因此不能聲稱該成本為零。無符號模組匯出已完成，
但 idle、guest 執行及不同時窗不能直接拿來除出上述整機 CPU 的根因比例。
WPA 第一次 profile 匯出失敗、第一個 xperf 參數錯誤均保留。

線上符號解析已下載 ntkrnlmp、NTFS、Hyper-V、vhdmp 等符號，仍在外部查找
等待，沒有完整匯出。曾取到此診斷 xperf 自身 24.828 CPU 秒、約 425 MiB RSS。
後續 WSL Windows 呼叫再次 `accept4 failed 110`；本機符號解析的自動啟動
沒有成功，不能標成已執行。已備好具 PID/creation-time/command-line 核對的
`analyze_cached_symbols.ps1`，只終止本次分析程序並解析同一 ETL，待使用者從
一般 PowerShell 執行。符號採本機 store 的方式依
[Microsoft symbol path 文件](https://learn.microsoft.com/en-us/windows-hardware/drivers/debugger/symbol-path)，
沒有停用防護軟體或修改核心設定；函式級 Windows 根因尚未驗收。

Linux 18:18:09–18:18:24 的 PID/start-time 區間歸因如下。這是 15 秒平均，
不是 `ps %CPU` 的程序生涯平均；短命程序另以 systemd 帳務補充。

| 原始工作 | 平均 cores | 實際讀取 MiB/s | 寫入 MiB/s |
| --- | ---: | ---: | ---: |
| FinLab 分鐘資料更新 | 0.638 | 0.06 | 10.24 |
| 離線 replay 舊資料遷移 | 0.591 | 327.37 | 1.16 |
| Shioaji 歷史行情補檔 | 0.510 | 30.61 | 0 |
| source-local 原格式退休隊列 | 0.466 | 39.72 | 0.05 |
| FinMind complement | 0.424 | 0.13 | 0.89 |
| Monitor snapshot | 0.268 | 0.76 | 0.39 |

18:20:27–18:21:01 systemd 樣本包括已退出子程序：registered-data-intraday
3.08 cores、storage-monitor 0.74、offline migration 0.69、workspace handoff
0.64、Syncthing 0.55、FinMind 0.54、source observer 0.40。採樣器本身共
4.53 CPU 秒，已另記；有些 unit 沒有 I/O counter，保持 null。unit、PID、父
cgroup 不重複加總。storage-monitor 的原 `du -x --max-depth=3` 當時仍在遍歷
整個工作區，是尚未消除的成本，沒有用增加採樣週期掩蓋。

RAM 必須分開計：Linux anonymous pages 約 7.27 GiB，Buffers+Cached 約
75.72 GiB，SReclaimable 約 8.12 GiB，MemAvailable 約 84.28 GiB，swap 使用
約 7.81 GiB。Windows 大量 vmmem 佔用不能全部歸給 Python heap。Linux RSS
較高的是 Discord bot 約 1.04 GiB、public gateway 0.90 GiB、news 0.53 GiB、
Shioaji 0.51 GiB；PSS、swap 與 cgroup file cache 均在原始收據中另列。

磁碟容量與磁碟忙碌是兩個問題。18:16 Windows C 最後一個區間讀取約
245 MB/s、寫入 10 MB/s、平均 read latency 0.403 ms；D 該區間沒有實際讀寫。
Linux 的大量順序讀取主要來自原始封裝、雜湊與退休驗證。GPU 初始 NVML 為
18%、3,906 / 16,303 MiB、20.1 W。Windows GPU process memory counter 對
Sunshine 回報超出實體 VRAM 的數值，因此不拿它當成實體顯存歸因，保留異常。

**FinLab 收據重複解析修正。** `bar_inventory` 已經讀取並保存窄收據，公開
投影卻又逐檔讀 JSON。本輪以同一次 publication 的 `ReceiptProjection` 共用
實際需要的欄位，持久化仍由原 `_Sources` cache 負責。每次公開讀取重驗
device/inode/size/mtime/ctime；新增、刪除、原地寫入、同 mtime 改寫與原子替換
仍失效並走原始讀取。變動中載入的結果不可進入共用投影；舊 v2 cache key 退休，
沒有另造常駐 cache 或 observer。來源目錄 glob/stat 尚未消除。

先有失敗測試，再有 132 項語義測試通過。1,800 個固定收據、同程序 ABBA ×3
的公開收據步驟中位數：wall 0.488→0.255 秒，CPU 0.484→0.255 秒，所有值相同。
這只是該步驟，不是整輪加速比例。原生 Monitor 已自然採用；最近穩定收據為
1,708 筆合格、1,708 筆重用、0 筆額外 JSON 讀取。新變動仍可見 1 筆回退讀取。

完整流程固定 1,800 個寬 Parquet、1,200 個 FinMind 待辦，包含真實 writer、
常駐 observer、record/bar/public status、feature 發布、完整 55.77 MB JSON
durable 寫入、重新讀取、解析與值比較。每個暖模式 ABBA，表中各版本兩次平均；
CPU 包含 writer+producer+同期 observer。沒有省略完整 JSON。

| 完整模式 | wall 舊→新（秒） | CPU 舊→新（秒） |
| --- | ---: | ---: |
| 無變動 | 13.192→11.827 | 11.421→10.890 |
| 少量變動 | 14.182→10.669 | 11.663→9.847 |
| 新增檔案 | 13.564→12.937 | 12.356→11.977 |
| 批次待辦 | **10.461→14.771** | **10.077→12.161** |
| 恢復後完整流程（各一次） | **11.545→15.709** | **10.440→12.736** |

18 次流程的完整資料值相同；只從 A/B 邏輯比較排除
`bar_inventory.collection.cold_work_seconds` 這個耗時欄位，原始值仍保存。
第一輪把這個不同的實際耗時算進相等判斷而失敗，其 18 次原始測量、例外與
負向結果均保留在 `full_flow/`；修正 oracle 後的收據在 `full_flow_validated/`。
因此沒有宣稱第一輪通過，也不把 cold 和 recovery 混為同一個模式。

候選 producer peak RSS 增加約 2.0–5.0 MiB，observer 暖態約 48.5 MiB，
10 秒真正閒置區間兩版 observer CPU 都為 0（受 counter 解析度限制）。重登錄
observer 的 4.752→7.080 wall、4.33→6.34 CPU 秒另記，沒有藏在暖路徑之外。
待辦 writer 在 grow 模式 CPU 0.958→1.045 秒、burst 1.274→1.463 秒仍增加。
burst/recovery 的額外時間也出現在未修改的完整讀回及其他階段，當時同機有
遷移與採集負載；目前不能把全部差異歸因於收據修改，更不能宣稱回歸已解決。

原生 generation 1222，89,860 欄、56,615,687 bytes，經本機完整 durable
讀回及 owner HTTP 8771 讀回，所有資料值相等且前後 generation 相同。本機
3.939 wall / 3.615 CPU 秒；HTTP client 8.872 wall / 3.419 CPU 秒，不包含
server CPU。第一次誤用公開 listener 8770 得到 403，保留失敗；沒有改存取權限。

**私有 v3 發布與提早失敗。** 私有發布器原本遺失已登錄的
`allow_content_alias_v3`；whole-root preservation 也把同根來源的 v3 能力退回
v2。本輪修正傳遞，只有 exact-root v3 binding 才傳給 whole-root，子樹不會
自動擴張權限。CoinMetrics 私有來源明確登錄現有 v3 reader，publish=false
與原始來源範圍不變。新的測試完整還原新增 alias 並確認沒有多存一份 payload。

另一個根因是 v3 不相容檢查位於 `_collect_entries` 之後。原生歷史失敗曾先
遍歷 4,674,058 檔、473,727,344,224 logical bytes 才拒絕。本輪在既有鎖內先
解析一次 immutable head，提前拒絕不相容 reader/repair/repack；有效發布沿用
同一個已解析 head，保留原本的 object-presence、來源與退休鎖檢查。

5,000 個實體檔案、8 次 ABBA 測試，完整新程序中位數 wall
0.430→0.247 秒、CPU 0.363→0.188 秒；publisher 本體 CPU
0.127→0.0093 秒。失敗請求的來源遍歷由 5,000→0，拒絕原因完全相同。此
測速不含 migration preparation，不能外推為整個 467 萬檔工作已變 O(1)。

儲存能力修正第一輪 428 tests passed；提前檢查後 shared publisher／migration
相關 738 passed、17 個 SQLite 測試未重跑（已含在前一輪完整測試）。原 worker
已自然載入與目前 source 相同的 code identity。CoinMetrics 原先反覆拒絕，
本輪 18:18:26–18:23:23 成功發布 17,025 檔、18.576 GB 邏輯資料，新增
1.658 GB payload；約 297 秒為本次完整發布 wall，沒有相容的成功舊版速度可比。
manifest `a079ad040b05ca8976d49ce1d24e60e734d24a4e2368d97fd8f9408c92fc354b`，
獨立 recovery 仍依先前設定暫停，來源工作區未刪除。

**舊離線資料升級與刪除。** 原 owner 已完成
`offline-candidate-recovery-20261111`：134,678,195,146 logical bytes、7,599 檔
封裝成 3,882,628,747 bytes，固定 D manifest
`dfc16a7be3c45ac280f696ed616c30032b36096d237c0f0fe2d6a0a98e83a3b2`。
第一次退休遇到開機後不存在的 canonical lock。工作區既有入口已補上不替換
inode 的建立與競爭檢查；本輪另驗 22 項相關測試，原服務下輪自然載入，沒有
強制終止進行中的封裝或刪鎖。

18:21:44 原 owner 完成退休，獨立依固定 SQLite index 逐一檢查 7,599 個原始
檔名都已不存在，root inode、原 `.download.lock` inode 與固定 reader pin
均通過。估計釋放配置 134,695,350,272 bytes；E 的封裝暫存也由原 owner
清掉 3,884,620,904 bytes。這是本輪新增的退休結果，沒有重複計入前輪
33.12 GB Windows 舊 swap 清理。獨立 D 全量還原與 NAS 接受仍為 false。

原有 root-only TRIM 於 18:23:26–18:23:38 執行，12.064 wall / 1.849 CPU 秒，
回報 discard 193,576,239,104 bytes。WSL root 可用空間由 689.13→823.37 GB；
同時其他工作仍有寫入，所以淨增加不是退休配置數的精確等值。Windows C
實際可用空間 159.191→159.183 GB，**尚未觀察到物理回收**；不能把 discard
數字當成 VHDX 壓縮結果，沒有為此關閉 WSL 或工作程序。

18:25:49 最新 63 來源狀態為 14 verified、23 recovery deferred、17 retry、
7 pending、1 processing、1 waiting source owner。版本契約切換保留先前收據；
原 24 verified 中只有仍可驗證固定版本的 14 筆直接承接，其餘重新排隊，不能
沿用過時接受標記。這個分母不是所有歷史世代／孤立物件的全球清冊。
另一份約 121.4 GB 的離線資料由原 owner 持續雜湊／封裝，沒有宣稱全部舊資料
升級或刪除完畢，也沒有可以涵蓋所有等待與來源變動的可靠完成時間。

**待續驗證。** Windows 核心符號歸因、storage-monitor 全工作區遍歷、部分
發布的全來源雜湊／SQL、完整公開 JSON 讀取、burst／recovery 變慢與索引容量
仍需各自的實測與來源失效證明。不能用省略驗證、把快取當作永遠有效或改資源
上限來宣稱改善。Linux 檔案配置、Windows 實體空間與常駐 RAM 回收也仍分開驗收。
