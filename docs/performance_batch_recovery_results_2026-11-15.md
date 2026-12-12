# 2026-11-15 待辦、恢復、Windows CPU 與快取續行實測

沿用 `performance-legacy-upgrade-20261114`，
[本輪計畫](performance_batch_recovery_plan_2026-11-15.md)與
[前輪結果](performance_kernel_followup_results_2026-11-15.md)保留。
本輪五項修改已進原服務：待辦零淨變動省略、同版恢復重用索引、完整 JSON 分批
編碼、退休過期完整回應，以及 OpenBB 增量查詢使用既有主鍵。沒有新增或調小 CPU/RAM/I/O 上限，也沒有全域
`drop_caches`。千筆待辦已改善；恢復的整段 wall time 尚未穩定改善，整機 CPU
仍滿載，不能宣稱所有瓶頸已解決。

全部原始證據在 `artifacts/operations/performance_batch_recovery_20261115T1427/`。
時間均標明 Asia/Taipei。固定程式、輸入、完整數值讀回、常駐程序帳務、失敗與
負向結果都保留；沒有覆寫先前測量。工作區同時出現另一項 C inventory 接線，
已保留，未算成本輪修改或宣稱它已由本輪部署。

**Windows 歸因。** 前輪 ETL 的符號解析在 18:40 完成、exit 0，現在已解析
52,066 筆函式紀錄。原 trace 是 17:48:23–17:49:10、46.836 秒、lost 0；
不是目前時窗。非閒置樣本的熱點包含 `RtlpUnwindPrologue`、
`RtlpLookupFunctionEntryForStackWalks`、`KeQueryValuesThread`、
`PsQueryStatisticsProcess`、NTFS／FLTMGR。整份 Windows trace 的堆疊展開
權重約 4.29%、程序／執行緒統計查詢 1.22%、NTFS／FLTMGR 1.99%。這些是
Windows trace 的權重，不能直接當成含 VM 的實體 CPU 百分比；stackwalk
也包含觀測工作。沒有 DPC/ISR events，不能由此聲稱沒有中斷成本。

依 [Microsoft 的 Hyper-V 計數器契約](https://learn.microsoft.com/en-us/windows-server/administration/performance-tuning/role/hyper-v-server/configuration)，
root/guest 的一般 Processor counter 不代表完整實體 CPU 使用率。本輪新增
可重用的唯讀 `scripts/sample_windows_virtualization.ps1`，同步採 logical
processor、root virtual processor、guest virtual processor，保留無效值為 null。

| 實測區間 | 實體 LP busy | root VP total | guest VP total |
| --- | ---: | ---: | ---: |
| 22:30:19–22:30:27 | 94.45–99.93% | 32.47–43.29% | 56.54–67.45% |
| 23:28 左右五個樣本 | 99.99–100.00% | 50.21–57.79% | 42.24–49.81% |

第一段 hypervisor 層約 6.23–9.57%。不能把一般 `% Privileged Time` 的
84–93% 全歸給 Windows 核心程式；也不能拿 Windows root trace 的 Idle
直接宣稱整機有同等比例的空閒。不同 partition 指標與 Linux 程序不得重複加總。
這次修正沒有讓實體 CPU 脫離滿載。

23:35:39–23:35:43 的 Windows 程序採樣：`vmmemWSL` PID 23320 約
5.97–7.16 cores、ChatGPT PID 82440 約 1.67–1.79、Defender 約 0.39–0.53、
System 約 0.39–0.53、Task Manager 約 0.26–0.28。`wpr -status` 回報未錄製，
本次先前的啟停與解析收據完整；未停止任何其他應用或追蹤。這項查詢不擴張成
「全系統不存在任何 ETW 工作」的證明。不能用較早的堆疊推定現在所有 root CPU
都屬同一個原因；其餘 Windows 核心、驅動與當下程序關聯仍待更精確歸因。

Linux 22:27 的主要 service 是註冊行情更新 2.91 cores、原格式退休 0.96、
source observer 0.72、FinLab 0.68、Shioaji history 0.56、FinMind complement
0.45。23:28 時原工作組合已不同，以 FinMind complement、離線遷移、storage
monitor、workspace symlink closure 為主。這是現況觀測，不能將兩個時窗的
下降比例當成修改的因果效果。兩次有限 systemd 採樣包含短命子程序與採樣器
成本，後次採樣器約 4.46 CPU 秒；未提供的 unit I/O 保持 null。

**待辦的實際工作量。** 先更正前輪名稱：`burst` 是同檔 24 次連續替換，加
兩個 provider 各一筆待辦，不能稱為千筆待辦。本輪真正 `queue` 模式每個
provider 更新 1,000 筆，共 2,000 筆，來源 journal 與 SQL 同一 transaction。

profile 找到列數改變時，舊／新 receipt 引用相抵為 0，原程式仍為這些 key
走完整 proof lookup。本輪只在建立查詢集之前移除零淨變動；非零正負引用、
群組啟用／停用、PK 搬移、來源 journal、日期與舊 contribution 認證都保留。
舊 contribution 只解碼一次。沒有改觸發器、來源待辦值或 provider 的寫入契約。
先失敗的 1,200 筆語義測試已重現多餘查詢，相關 23 項測試通過。

**恢復索引。** 相同 implementation／rules 的明確 reconcile 仍重新建立
watch coverage、遍歷並重驗來源身分、補齊 downtime 的新增與刪除、重建
dependency 關係、修復衍生 inode lookup，並驗證 owner／成員數與原 proof。
保留未改變的 `source_files` 與 proof nodes，避免先刪除再全量寫回。新 epoch
與失效舊 cursor 不變，沒有把停機前事件連續性當成仍有效。

首次、code 或規則改變仍完整登錄；損壞的可重用索引會拒絕接受，不可略過
完整性檢查。離線同 mtime 改寫、增刪、derived inode 損壞、缺列、錯誤證明與
中斷恢復均有測試；41 項恢復／事件測試和另 23 項共享 writer/mmap/pin 測試通過。

**完整流程測速。** 固定 1,800 個寬 Parquet、每檔 50 欄、兩個 provider 各
1,200 筆初始待辦。真實 writer／常駐 observer／producer，完整 record/bar/
public status/feature 發布、約 55.8 MB JSON 的 durable 寫入、重新讀取、解析
與值比較均納入。暖模式各 ABBA，數值為各版本兩次平均；CPU 含 writer、producer
及同期 observer。22 次完整邏輯值比較全部一致，原始每階段 CPU/I/O/RSS 保留。

| 模式 | wall 舊→新（秒） | CPU 舊→新（秒） |
| --- | ---: | ---: |
| 無變動 | 11.036→9.244 | 10.737→8.956 |
| 真正 2,000 筆待辦批次 | 11.437→9.362 | 10.474→9.006 |
| 同檔連續更新 | 12.615→11.956 | 11.922→11.519 |
| 新增檔案 | **11.897→12.222** | **11.027→11.654** |

負向結果：同檔更新 writer CPU 1.002→1.288 秒、新增檔案 writer CPU
0.995→1.130 秒。暖態整輪 producer peak RSS 增加約 6–7 MB，並沒有得到
整輪記憶體下降；observer 約 44–47 MB。兩版 10 秒 idle 的 actor CPU／I/O
counter 都沒有增加，這不是所有常駐成本為零。

首次 actor 啟動為 1.914→2.525 wall、1.46→1.70 CPU 秒，另有冷 producer
流程 66.360→53.323 wall、59.410→48.432 CPU 秒；它不是經 ABBA 的冷啟動
結論，造 fixture、source capture 與完整 actor lifetime 另存在 preparation 收據。

原測速工具在等待 observer 時反覆啟動 Python probe，與正式 Type=notify
的就緒路徑不同。本輪保存那組恢復測量，再改成正式相同的 `READY=1` 通知，
最後只做一次真的 protocol barrier。另做六次完整讀回，包含四次 A/B/B/A
停機、恢復與完整 producer，全部資料值一致。

| 正式通知方式的恢復成本 | 舊→新 |
| --- | ---: |
| 整段 wall | **18.931→19.438 秒** |
| 整段 CPU（含啟停、就緒 client、actor、producer） | 18.109→17.958 秒 |
| actor 啟動 CPU | 6.160→5.425 秒 |
| actor 啟動寫入 | 26,054,656→188,416 bytes |
| 重驗／重寫 source rows | 新版重驗 6,610、重寫 0 |

因此可證明索引重寫少 99.3%、actor CPU 少約 11.9%，但不能宣稱恢復整段
耗時已解決。全量來源校驗、完整讀回與同機工作仍有成本。舊 probe-loop 結果
14.913→14.611 wall、17.742→17.223 CPU 秒也保留，沒有只選較漂亮的一組。

**完整輸出與快取生命週期。** `materialize_body` 在同一個 SQLite snapshot
中，逐批套用原 checksum 與 renderer，保持 key 順序、浮點拼字、所有欄位與
原始輸出 bytes。末批損壞仍失敗，不會回傳部分輸出；來源更換仍被 export
fence 擋住。此路徑供原 HTTP gateway 和離線 full export 共用。

同一固定來源 ABBA×2、八個新程序的 export 中位數 wall 2.535→2.393 秒、
CPU 2.379→2.222 秒，producer export peak RSS 303,489,024→197,144,576 bytes。
但加入後續完整 JSON 解碼驗證與程序成本，CPU **4.379→4.567 秒**，完整
驗證峰值只由 373,747,712→371,251,200 bytes；沒有拿局部峰值當整段效果。

gateway 完整 features 端點只會再查目前來源。新版本成功進 cache 時，刪除
已無法由此端點取得的舊 generation 回應；晚完成的舊 builder 不得刪掉或
重占新 generation。進行中的 caller 保留自己的回應參照。沒有調小既有 cache
容量設定。真實 handler 的三世代完整 JSON ABBA：末次常駐回應
112,513,990→56,256,995 bytes，峰值 RSS 平均 603.7→536.0 MB，CPU 平均
11.224→7.986 秒。完整內容 SHA 相同，冷匯入與所有原始樣本保留。相關
54 個 feature／cache 測試通過；最早 benchmark fixture 匯入失敗也有紀錄。

WSL 的大宗還是 filesystem cache。22:27 Buffers+Cached 約 68.72 GiB，
23:28 約 61.52 GiB；Windows WSL working set 約 95.09→89.43 GiB。同期採集、
退休與其他工作都在變動，不能把差額全歸因於本輪修改；anonymous pages 反而
增加。原 `.wslconfig` 的 96 GB memory／32 GB swap／gradual reclaim 未改。
本輪處理的是不必要重寫、暫存解碼圖與無用途回應，不是清空全域頁面快取。

**OpenBB 的增量參數仍造成全量工作。** 23:16–23:25 的原生完整 compactor
共 534.075 秒，其中 `status_task_count` 531.971 秒，只接到 18 個 task ID。
唯讀 EXPLAIN 證實 SQLite 選 `idx_tasks_schedule_age_v2(active,status,...)`，
因而遍歷大量成功列，再判斷 ID 是否符合；`source_rows_queried=18` 只是輸入
key 數，不能拿它當實際訪問列數。此輪 process 實際讀取約 1.72 GB，service
共 49.923 CPU 秒，原始完整 receipt 保留。

修改在原 `openbb_l1_task_counts.py` 的來源 snapshot 內驗證 task_id 的唯一
BINARY 主鍵，僅增量 SELECT 使用 `INDEXED BY` 指定它。沒有加索引或 trigger，
沒有改輸出值、journal cursor、舊 index 格式、交易／耐久性或初次登錄契約。
首次一批也記錄 EXPLAIN，避免之後只觀察 logical key 數。rowid 與 WITHOUT
ROWID 的 20,000 列測試原先都因約 200,900 個 source VM 指令失敗，修正後
通過；相關 93 項及 compactor／事件／索引 174 項測試通過。

100,000 列、每次相同 24 個 key 各增加 7、ABBA 兩輪的完整 fixture 結果如下。
計入 source writer、整段 authenticated contribution 更新、完整結果 fsync／
讀回／解析，以及獨立全量 SQL oracle；fixture 沒有常駐 daemon，原生 observer
另記，不能把此 fixture 冒充整個 OpenBB 的端到端服務時間。

| OpenBB 固定 fixture | 舊→新平均 |
| --- | ---: |
| 完整流程 wall | 0.171284→0.148523 秒 |
| 完整流程 CPU | 0.145177→0.119451 秒 |
| count CPU | 0.062295→0.041039 秒 |
| source SQLite VM 指令（100 為計量單位） | 1,000,700→900 |
| source writer CPU | 0.000840→0.000759 秒 |

八次均通過獨立全值 oracle，來源索引集合完全相同。暖檔案 fixture 的 block
read counter 皆為 0，不推論冷儲存吞吐。初始 100,000 列 proof 登錄另花
17.023 wall／16.410 CPU 秒，不算進任一暖樣本。第一個複製 fixture 因 inode
改變被正確拒絕，保留失敗證據；改成同一合法來源歷史順序執行 ABBA。

00:03 的原服務驗收為完整 attempt 65.329 秒，啟動至結束觀察 71.850 秒，
service 2.196 CPU 秒；同期原 observer 28.930 CPU 秒，含其他 producer 的工作，
不是只有本次 OpenBB。這輪沒有新 task 變動，count 0.098 秒不能直接和 18 個
變動的 531.971 秒當作等條件比較。獨立唯讀驗證則在同一 snapshot 以 18 keys
查出 13 個合格結果，與逐 key 主鍵讀取加 Python predicate 的 oracle 相同，
查詢為 0.001866 wall／0.000774 CPU 秒。

另保留本次的部署負向：為補齊原先沒有記錄的 `segment_event_prepare` 計時，
主 compactor 增加三行後整檔 hash 改變。現行 view／footer 證明綁定整個主程式
檔案，因此 00:09 的原 timer 觸發完整 code 變更校驗，即使改動只有計時。
00:09:41–00:12:30 的 attempt 花 169.167 秒、service 126.661 CPU 秒；讀取
1,300,496,384 bytes、寫入 70,680,576 bytes。遍歷 186,227 個 metadata proof，
全部 proof hit，實際 footer opens 為 0。準備 30.717、metadata 100.017、完整
stale audit 122.314、view 12.328 秒；這些有包含關係，不能全部相加。此輪
530 個 task 變動的 count 為 3.504 秒，確認使用既有主鍵，全部為未成功 task，
所以合格 source row 為 0；成功 task 與 compacted member 都為 7,336,594。
這比原 18 keys 查詢避免了大量工作，但也不是相同來源 cohort 的 A/B。
observer 從中途附加採樣到結束花 11.22 CPU 秒，明確不當作完整 lifetime。
這是本輪修改造成的一次性工作，不能算成一般增量更新的成本，也不能隱藏。
當前仍遵守原證明失效規則；縮小計時與語義變更的失效範圍需要另有可驗證的
相容性契約，不能直接把 code hash 拿掉。

接著相同已接受 code 的暖態完整 attempt 為 31.963 秒，從啟動觀察到結束
34.384 秒；service 1.745 CPU 秒、同期 observer 23.110 CPU 秒。這輪 3 個
新 journal key 的 count 0.178 秒，主鍵 query plan 生效；metadata 選取 0、
footer opens 0、view 0.183 秒並重用已驗證輸入。`segment_event_prepare`
31.123 秒成為主要剩餘 wall 成本，已保留含 observer 的成本，不能只報 0.178。
其後獨立一次 SourceFrame barrier 是 1.790 wall／1.470 observer CPU 秒，
取樣器 0.166 CPU 秒，沒有更新 source identity 的 progress 訊息。這個較短
樣本不能解釋整個 31 秒準備階段，排隊、同步 scope 與同期其他 consumer 的
工作還需分開追蹤；未因短樣本就修改全域 owner／mmap 驗證。

00:09:08–00:09:29 的有限 systemd 採樣另記：短命 code namespace probe 約
1.70 cores（稍後自然完成），storage monitor 1.12、workspace source handoff
0.96、Shioaji storage monitor 0.68。採樣器本身 2.80 CPU 秒，I/O counter
缺值仍為 null。不可把這些 cgroup 與 Windows vmmem／子 PID 再相加。
00:07 後準備了同窗 Windows process user／privileged、DPC／interrupt 和
Hyper-V counter；橋接 admission 回報 unavailable／busy，未執行到採樣。
保留失敗，最新成功 Windows 程序採樣仍為前述 23:35；不冒稱 00:09 的現況。
已提供只讀 Windows PowerShell 命令，結果抵達後可沿原 task 續接。

00:16 左右最後一次 Linux 讀回，Buffers+Cached 為 69.53 GiB，SReclaimable
10.98 GiB，AnonPages 8.84 GiB，MemAvailable 82.67 GiB。中間的一次性 metadata
校驗及其他 owner 工作使檔案快取再次增加；整段不能宣稱 WSL cache 已下降。
可確認的是回應 cache／解碼 heap 與恢復重寫工作已減少。Windows C 最後可用
158.43 GB，仍不把 guest 的邏輯釋放當成 VHD 實體收縮。

**原生採用與成本。** observer 原程序在原 publisher 邊界交接，短暫暫停兩個
讀取發布 timer，等待原工作結束後才停原 observer。保留 483,696,640 bytes
一致 SQLite rollback，備份／quick_check 3.449 wall、3.198 CPU 秒。因
implementation 變更，首次新版本不能走同版重用：23:01 就緒前共約
341.066 wall、290.261 CPU 秒，寫入 338,277 source rows。它比前輪較早
205/190 秒觀測更貴；來源與機器負載不同，不當成相同條件 A/B，但成本不能隱藏。
source barrier 一度等候持續變動，日誌保留。observer cgroup memory peak
約 1.905 GB，包含 file cache，不等同程序 RSS。

新 PID 4008530、implementation 讀回相符，暫時 reconcile override 已移除，
兩個原 timer 已恢復；FinMind／Discord／行情／交易 owner 身分未變。
HTTP gateway 沿原 unit 載入修改。generation 1453 的 89,860 欄、56,615,693
bytes，在本機完整 durable readback 與 owner HTTP 全值相等。第一次剛好碰到
來源換代，不接受為 parity；第二次前後 generation 相同才通過。HTTP 命中
目前 cache 時 client 2.335 wall／2.088 CPU 秒，gateway 該區間 0.10 CPU 秒；
此觀測含同期其他 gateway 工作，不能當獨占 request CPU。

**舊資料。** 原 owner 在兩輪之間另完成
`offline-candidate-mgda-addition-20261103`。本輪依固定 SQLite index 獨立核對
3,887 個原始檔名均已不存在，原 root／lock inode 與固定 reader pin 相符。
logical 121,368,589,038 bytes、估計配置釋放 121,380,200,448 bytes，另由原
owner 清掉 E 暫存 3,505,268,889 bytes。此處重新驗證的是既有流程的進展，
不宣稱由本輪效能修改加速完成；也不重複計入前輪 134.7 GB 回收。
固定 manifest 為 `1e30168972a99885ddd65d46b07f4aff5fde5d4e3fd48d991a7f6368e97c25d5`。
獨立 D 全還原及 NAS 接受仍為 false，沿用先前暫停設定。

22:26 之後原退休 owner 又完成 11 個已登錄 candidate／selection，本輪再從
各自固定 source index 逐一查原檔名，核對 index SHA、原 root／lock inode、
canonical reader pin 與 manifest。**22,439 個預期退休的檔名全部不存在**，
原 owner 估計配置回收合計 **75,865,882,624 bytes**，E 暫存另清掉
**2,698,839,432 bytes**。這些與上述較早 MGDA 的 121.38 GB 分開，不把它們
當作本輪效能修改的效果，也不把 estimated blocks 當 Windows 實體回收。

11 項之中 `offline-candidate-close-independent-20261112` 僅移轉原 close
候選的 5,850 個獨立檔案；其 receipt／lock 與原 45,588 個 shared live names
的保留契約不變，不代表整個 close 來源已退休或完整還原 ready。第一版獨立
檢查錯把必須保留的 `receipt.json` 算作待刪檔，count assertion 正確失敗；
保留錯誤紀錄後，按 canonical `PRESERVED` 範圍修正並驗證該 receipt 的 SHA，
11 項重新全數通過。未執行新的全還原或 NAS 驗收。

`offline-candidate-close-20261112` 仍因外部 hardlink 連到 live source 而保留。
23:28 的 63 來源投影為 14 verified、32 recovery deferred、16 retry、1 source owner
wait；不是所有歷史世代的全域完成率。23:36 Windows C／D／E 可用空間約
157.92／493.82／923.64 GB；WSL root 內部約 963.33 GB 可用。沒有把 WSL
內部釋放量當作 Windows C 實體回收。舊資料升級／退休仍由原隊列繼續。

後續優先項仍為：恢復完整 wall time、新增檔案／writer 退步、必要全量來源
校驗與完整 consumer JSON 成本、code 指紋失效範圍，以及 Windows root／中斷的當下歸因。
現有數字支持階段性改善，不支持「已達計算極限」或「所有舊資料都已刪除」。

11 月 16 日續接的 [UAC 採樣與核心呼叫證據](performance_windows_uac_2026-11-16.md)
已補齊成功的管理員採樣與新的 CPU／DPC／ISR trace；Windows bridge、counter、
trace 及私有符號缺口以該時窗的收據為準。
