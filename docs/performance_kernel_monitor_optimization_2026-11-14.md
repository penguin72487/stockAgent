# 2026-11-14 核心 CPU、快取與 Monitor／OpenBB 第二輪

接續原任務 `performance-legacy-upgrade-20261114`，不新增 CPU、RAM、I/O 佔用上限。
先保存來源、dirty baseline 與實測，再在原入口實作；原始資料與舊版本依各自 owner 保留。
本輪證據根目錄為 `artifacts/operations/performance_kernel_round2_20261114T0855/`。

## 已確認的起點

- 08:57 Linux 固定區間 CPU busy 約 79–82%，iowait 約 3.5–5.8%；三個分鐘更新器
  約用 3.44 核，服務快照約 0.85 核，另有原發布、資料處理與 Syncthing 工作。
- Monitor 最新完整單輪約 68.33 秒／62.33 秒 process CPU；inventory 22.36 秒、
  public projection 26.80 秒、feature projection 18.82 秒。日期盤點約 15.32 秒。
  僅四個資料群有 delta，一輪 feature cache 重建 237 個群；後續證明這是
  loaded-code ABI 換版的冷重建，一般輪次可重用 231–236 群，並非持續失效。
- OpenBB 08:50 的完整輪次：metadata audit 約 30.66 秒、view publication 約
  8.78 秒、status task counts 約 7.62 秒。186,188 份 footer proof 命中，沒有重開
  footer；仍有完整 metadata／身分遍歷，不能把 proof 命中當成沒有工作。
- Windows 已有 WPR 與 WPA exporter，但目前原 native bridge 的 token 非管理員。
  先測試既有命名取樣入口；沒有堆疊前不把核心模式百分比當成特定 driver 根因。
- 較早已完成的 SQLite／TEJ／panel v1 不重做；panel v3、原缺件與引用以本輪
  原 head／收據重新核對，不能用空佇列推定已完成。

## 本輪執行與驗收

1. 同時量測 Windows processor／utility／Hyper-V、程序群 CPU、記憶體、磁碟與
   Linux PID/start 增量；必要的 kernel sampling 使用獨立 instance，只停止自己
   成功建立的 recording。權限失敗保留原錯誤，繼續不依賴它的工作。
2. 從原服務的完整 timing 與實際堆疊決定修改。Monitor 先核對跨 cache 世代的
   feature shard 重用失效，再建立每群實際輸入的證明；來源身分、footer/schema、
   日期／null／整數計算、完整公開 JSON 與缺件狀態都要保留。
3. OpenBB 保留完整來源／footer／外部變動驗證。先定位已存在 proof 上的重複
   materialization、SQL 或查找；只有能隨真實變動失效的證明才能省掉來源工作。
4. 快取改善優先在一次性串流與完成工作生命週期釋放冷資料；不使用週期性全域
   drop cache，也不以佔用門檻或降低工作的並行能力代替演算法改善。
5. 固定真實輸入，原版／候選平衡 A/B/B/A；比較完整受影響交易的 wall、CPU、
   I/O、記憶體與讀回結果。現場前後輪次另記，變動工作集合不外推成全機倍速。
6. 沿原 timer／發布／退休 owner 接續舊格式；核對實際 head、source-layout、
   原 SHA、發布／完整讀回／退休／適用 NAS 驗收。仍在使用的鎖與 pin 不強制移除。

既有輸出、失敗及負向結果保留；本輪尚未驗證的項目不標為完成或計算極限。

## Windows 與 WSL 的當前歸因

09:14 與 **10:20:07–10:20:11** 的 Windows 取樣皆為 CPU 100%；後者核心模式
76.23–81.36%，DPC 約 0.69–1.24%、interrupt 約 1.52–1.66%。Hyper-V physical
logical processor 約 99.99%，不是只憑工作管理員畫面認定滿載。
核心模式百分比還不能指認特定 driver；須配合實際 CPU stack。
[Microsoft 的 Hyper-V 量測說明](https://learn.microsoft.com/en-us/windows-server/administration/performance-tuning/role/hyper-v-server/detecting-virtualized-environment-bottlenecks)
也區分 guest、root VP 與 physical logical processor，這些不能直接重複加總。

10:20 Windows 前列是 vmmemWSL 約 7.24–7.44 核、ChatGPT 約 1.52–2.13 核、
Discord 的單一 process instance 約 0.51–0.60 核；不是整個 Discord 程序群總量。
vmmemWSL 已包括 Linux 子工作，不再加一次。完整 instance path、原 invalid／
error 資訊保存於 `windows_current.json`，沒有以缺值當零。
同一取樣 Windows available RAM 約 22.63–23.06 GiB；09:14 約 11.8 GiB。
背景工作同時變動，不能將 RAM 差額全歸於本輪程式修改。

10:19:52–10:20:07 Linux busy 74.65–92.97%、iowait 1.58–2.99%。主要是原
Binance 約 1.24 核、OKX 1.23、Bybit 0.88、Monitor 0.71；本輪有限 benchmark
另約 0.97 核，已明確列出，不能隱藏量測本身的負載。這些分鐘下載器是持續
服務，沒有共同的「幾分鐘後全完成」ETA。Linux available 78.76 GiB、Cached
48.33 GiB、Buffers 11.62 GiB；與 Windows available 的定義不同。

`.wslconfig` 現有 `autoMemoryReclaim=gradual`、memory 96GB／swap 32GB；本輪
沒有新增或調低任何上限，也沒有重啟 WSL、週期性全域 drop cache 或關閉應用。
較早的 lifecycle cgroup 有限回收不等於根治 CPU，本次亦沒有再次盲目清快取。
原串流雜湊路徑已有 NOREUSE 建議；是否真正回收須由現場觀測確認。

非管理員 WPR 實測回傳 `0xc5585011`：Failed to enable the policy to profile
system performance，保留於 `windows_cpu_capture_v2.json`。準備的
`capture_windows_cpu.cmd` 使用獨立 `StockAgentCPU20261114T0855` instance，
只停止自己成功建立的 recording，符合
[WPR instance 語法](https://learn.microsoft.com/en-us/windows-hardware/test/wpt/wpr-command-line-options)。
使用者已答覆會執行管理員取樣；截至本輪後段 `E:\StockAgentDiagnostics\CPU20261114T0855\cpu.etl`
尚未出現，不能聲稱取得核心堆疊或已解決 Windows 滿載。

## 已實作與固定來源完整測速

| 受影響工作流 | 原版 wall → 候選 | 原版 CPU → 候選 | 驗證範圍 |
| --- | ---: | ---: | --- |
| Monitor record 讀取、feature 發布、完整讀回 | 29.720 → 27.108 秒 | 27.925 → 25.688 秒 | 四個新 process，A/B/B/A，85,457 份原身分觀測、89,847 欄位 |
| 日期 audit caller 的完整快取交易 | 8.279 → 7.419 秒 | 8.182 → 7.304 秒 | 八輪 ABBABAAB，公開 JSON／私人 cache bytes 全同 |
| OpenBB task 計數、完整狀態發布與讀回 | 3.824 → 0.034 秒 | 2.438 → 0.021 秒 | 最終四輪 A/B/B/A，全部 7,335,562 筆合格 task、67 端點 |

第一項是 `count_delta_comparison_final.json`，wall 約少 8.8%、CPU 約少 8.0%。
前一組相同真實輸入的四輪在 `count_delta_comparison.json`：28.266→26.286 秒、
27.806→24.165 CPU 秒，亦保留候選單輪 30.425 秒慢於原版 23.630 秒的結果。
目前樣本少且共同機器負載變動，不宣稱穩定全機倍速。最終四輪公開 JSON 均為
56,607,210 bytes，SHA `3d337b93e5b69b35f458fe56abbcc1f6cd7953fe656351c4e1463e7d2d4f0034`。
每輪實際寫入仍約 113.6 MB；本改動**沒有消除完整公開 JSON 發布量**。
候選還須多讀上一份約 52.7 MB shard；固定輸入的 process rchar 約從 357.4 MB
增至 410.1 MB，不代表 I/O 各項都下降，也未證明冷快取下的相同改善幅度。
process lifetime peak RSS 約 2.08 GB，包括未計時的 fixture 準備，不能作為
這段交易的獨立增量 RAM。

算法沿原 record／feature owner：只有同 ABI、精確上一個 cache 身分、已驗證
來源 root 與原 shard SHA 符合時，才以「上一版整數總量 − 舊變動檔 + 新變動檔」
更新 known/null 統計。新增／刪除須重現舊 owner 的 order-sensitive membership
hash；不能重現的重新歸屬、世代缺口與不完整來源全部完整重算。欄位、型別、
列數、範圍、缺值狀態與完整公開輸出仍按當前已驗證 frame 建立；保留 Python
任意精度整數。只解碼舊 shard 的四個計算欄位，未知／超界整數回原 decoder。
共用 frame 的無變動快路徑另釋放上一份觀測，避免保留或誤用舊 verified frame。

這組包含 canonical cache 讀取、delta 比對、完整 JSON／sidecar 發布與完整
讀回；85,457 次 source identity 使用原 owner 已封閉的觀測重播，**不含新的
實體來源 I/O／discovery、record refresh、日期 audit、HTTP 或 browser**。
不把重播結果當作當前來源 freshness。測速入口是
`scripts/benchmark_data_monitor_count_delta.py`，可重用保留的 `inputs.json`。
初版捕捉曾把共享 footer 展開成完整 legacy JSON，另一版在 moving head 反覆
失敗；只中斷本輪自有 benchmark，保留 v1/v2 日誌與 PID 證據，未中斷 producer。
最終先 SQLite 一致性 backup，再解碼共享 metadata，仍驗原 feature／receipt／
revision／label／source-root 綁定，不放寬 generation gate。

日期改動只把 loaded-code member/chunk policy 移出逐檔迴圈，在每群取一次。
仍做全部 89,781 次 source stat、3 SQL、6 date projections、18,736 次原稽核
clock；50,973 hits、31,678 pending、17 invalid 均保留。完整讀取、聚合、atomic
cache 寫入、公開 JSON 及讀回都在計時內；實體 SQL／來源 I/O 使用同一份原
觀測重播，沒有把前面 cProfile 的 29 秒當作加速基準。證據
`bar_policy_comparison.json`；canonical retained capsule 保留在 E benchmark 卷。

OpenBB 的真實 warm task COUNT/SUM 原本已走 covering index；本輪沒有新增
另一個大型 task index。現在沿原 mutation journal 綁定計數 SQL／參數、DB
device/inode、schema、完整 hook SQL、單調 seq、結果 checksum 與 24 小時 age。
完全無相關變更時重用；INSERT／DELETE／REPLACE／欄位或 plan 變更、DB／schema／
hook 異常、競態、age 到期皆回原完整 SQL。補抓 plan-only 變更的 hook 只為原
update hook 未涵蓋的情況寫既有 journal。可選 cache checkpoint 遇 writer busy
立即略過並恢復原 busy_timeout，不等待新鎖，也不提交 caller transaction。

該比較把原 read-only SQLite transaction 中所有合格 task 的實值投影到 E：
ID、endpoint、plan、rows 全數保留；其他未用欄位是明示未觀測的 nullable
欄位。原 member／segment 彙總以同一 transaction 的觀測重播，完整 status
Parquet／JSON 與獨立讀回仍計時。**不是完整 compaction／view／source audit
倍速**。原始來源沒有寫入，cold bootstrap 與捕捉成本另列；證據
`openbb_task_counts_comparison_final.json`，入口 `scripts/benchmark_openbb_l1_task_counts.py`。
此前同一輸入的 v2 為 2.746→0.039 秒；原結果與較慢試次都保留。

另用 1,024 筆真實 task 在私人索引，重播 canonical claim、executing、completion
batch、durable checkpoint、獨立讀回。四輪總量皆為 3,072 journal rows／6,144
direct+trigger changes，原 task／journal hash 相同；中位 wall 0.456→0.406 秒、
CPU 0.424→0.382 秒。小索引與短時間有快取／排程差異，只證明本次沒有觀察到
普通完成工作新增 journal／CPU 退步，不能外推正式大 B-tree 寫入倍速。
證據 `native_writer_plan_hook_comparison.json`。

## Runtime 相容性與首次採用

此環境實測為 Python 3.12.16、PyArrow 26.0.1、DuckDB 2.0.0、SQLite 3.54.1。
原 physical schema 白名單只有 Arrow 25，造成新 runtime 退回 ordinary view。
已核對本機 `_parquet.pyx` 的 ToString／Equals binding，保存來源 SHA，並比對
[Arrow 26.0.1 原始碼](https://github.com/apache/arrow/blob/apache-arrow-26.0.1/python/pyarrow/_parquet.pyx)
與 [ParquetSchema API](https://arrow.apache.org/docs/python/generated/pyarrow.parquet.ParquetSchema.html)。
47 項含 INT96 精度、巢狀／group ID、GeoParquet metadata、requiredness、
完整 native grouped readback 的重審通過後，才明確加入 26.0.1；其他未知版本
仍保守回原 reader。未只憑 Arrow schema 相同就合併 physical groups。

DuckDB 2.0 的 boolean SQL rendering 及部分 conversion 行為已變；測試改為
比較當前 canonical reader 的完整結果或實際錯誤，接受 native true/false 或
先前 CAST rendering；未改金融值或默默假定原錯誤依然存在。初次 8 項與重審
2 項失敗均保留；相容性修正後 232 項相關測試通過，另有最終 lifecycle／Monitor
回歸。physical proof 增加能力政策綁定；白名單變更只使需 physical 證明的資料
重審，不讓原先 unsupported 的 None 永久被快取為已支援，也不重開無關 footer。

原 oneshot 在閒置時經原 condition／archive guard 於 10:44 啟動採用，未強停
任何進行中工作。首次新 schema cookie 觸發原 pending-index 全量 bootstrap，
堆疊與耗時已保存。後續把原 private-DDL 的 schema checkpoint rebind 共用到
這個 hook 安裝：只有完整前後 schema 除新增 hook 外逐字相同，才沿原 owner
更新三份相容 cookie；保留 cutoff／full clock，任何原先 gap 繼續完整重建。
本次已在進行的 bootstrap 不強制中止；不可把初始化成本藏在暖測速之外。
**10:52:04** 首次正式 attempt 完成：480.599 秒，其中 member bootstrap 37.303、
pending bootstrap 330.704、50,722 份 physical footer 重審 87.222、view 17.955、
task COUNT 4.124 秒。這份負向初始化成本完整保留於 `openbb_adoption_attempt.json`。
其後 **10:56:54–10:57:30** 正式暖輪完成 35.858 秒，兩份 bootstrap 均為零、
task COUNT 0.001 秒且狀態為 `unchanged_journal_reused`，view 7.833 秒、完整
metadata scan 24.041 秒。原 10:22 的暖輪曾為 28.613 秒、metadata 9.917 秒，
因此**現場整輪並非一致變快**；不能把移除 COUNT 的效果冒充完整 compaction
穩定倍速。新 Arrow physical 分組已正式發布並讀回 catalog，完整所有值另核對。

## 完整 view 值讀回與額外複製

對原正式 SEC view 的 **50,722 檔／5,961,515 列／21 欄**，完整普通 reader
與已發布 grouped view 均依 `ORDER BY ALL` 讀出每個值、null、型別與 primitive
float bit，來源與 catalog 前後身分相同。完整值 SHA 為
`0960242c2ef518338e298513e486f781636a56e7e39e22cd85a12f2b07c7d51a`。
證據 `openbb_published_values_acceptance.json`。這是目前實際資料，不是只查
COUNT、schema、LIMIT 或少量 sample。

驗證初期保留 import／DuckDB 2.0 API 改名錯誤，以及實際 `combine_chunks`
超過 32-bit string offset 的失敗。原完整欄位雜湊改為按 chunk 串流 null mask、
nonnull 原始 bytes 與 uint64 value lengths，省去整欄複製；未知巢狀值仍完整
JSON 編碼。診斷用 `ORDERED_ARROW_VALUES_CONTRACT` 明確由 v1 換 v2，舊收據
不改寫、兩種 hash 不直接比較；財務資料與公開欄位 ABI 都未更動。
[Arrow 的 chunk API](https://arrow.apache.org/docs/python/generated/pyarrow.ChunkedArray.html)
與 [64-bit string 型別說明](https://arrow.apache.org/docs/python/generated/pyarrow.large_string.html)
僅提供實作背景，實際驗收來自完整值及邊界測試。

22 項 hash 測試含 signed zero／NaN payload、uint64／decimal／時鐘、slice、
null 垃圾 bytes、字串邊界與 chunk independence。另以共享的約 1 MiB buffer
建立大於 2 GiB 邏輯字串欄，對照獨立逐值 SHA，沒有配置巨型測試資料。
64 MiB 邏輯共享字串的四個新 process A/B/B/A：完整 hash wall
0.4704→0.0789 秒、CPU 0.4351→0.0648 秒，process peak RSS
189.17→119.72 MB。這只是完整 hash 元件；v1/v2 各自對獨立完整值 reference
一致，不能把這個約 6 倍元件結果外推為 SQL 或系統倍速。
證據 `ordered_hash_comparison.json`。

本機 DuckDB 2.0 還明確警告 DB-API result 轉 Arrow 多複製一份資料。
同批完整值的單次讀回紀錄如下，包含 bind、完整排序、Arrow 輸出與新 hash：

| 讀取 | wall | CPU | process lifetime peak RSS |
| --- | ---: | ---: | ---: |
| 普通 SQL → DB-API Arrow | 85.029 秒 | 304.199 秒 | 33.014 GB |
| 已發布 grouped SQL → DB-API Arrow | 59.846 秒 | 313.651 秒 | 同一 process 的 33.014 GB 峰值 |
| 已發布 view → native relation Arrow | 41.203 秒 | 204.214 秒 | 新 process 的 20.503 GB 峰值 |

前兩項共享一個 process，最後一項為新 process，且為順序單次驗證；不是
平衡 A/B/B/A，**不可宣稱穩定相對 RAM／整輪倍速**。grouped DB-API 的 CPU
反而較高也保留。native relation 完整值 SHA 與獨立普通 reader 相同，證據
`openbb_relation_values.json`；本機 native API docstring 另存。

避免整份 DB-API copy 的修改沿既有 `columnar_lake.read_daily_projection` 的
explicit DuckDB 離線分支實作：相同 SQL／bound parameters，直接 relation
輸出後仍轉回原 source Arrow schema。沒有加入 panel／training backend、
更改 defaults 或新增佔用限制。44 項相關回歸通過，包含實際 native reader、
symbol 注入字串、日期範圍、null 與 signed-zero／NaN／uint64 位元對照。

## 舊格式的本輪核對與剩餘工作

10:15 的原 resolver／source-layout 證明：panel v1、panel v3 與 TAIFEX 凍結
狀態的新 head 均已確認；`legacy_readback_current.json` 保存原／新 SHA。
TAIFEX 新 `261243a4…` 對原 `0b6d29dd…` 的 install／cleanup 已由原 queue 完成，
舊版仍有 retirement pin，沒有把 cleanup staging 當作刪除歷史資料。
這裡是 head／encoding 證據，沒有冒充這三份本輪的完整 payload cold restore。
較早 17 份 SQLite 的 51 個原檔 SHA 讀回沿既有報告保存，不重複升級。

原 observer 的 10:45:29 layout 與 10:46:12 presence 已保存於
`legacy_presence_current.json`：分母 1,303，1,294 新／4 舊／1 未觀測／1 無 head／
2 未確認／1 混合，仍有一項 incomplete；逐項主版本
分類、D/E 參照與缺件不能合併成可回收 bytes。`training-dataset-recipes` 來源
持續換版，舊 E prepared 與 current SHA 不同；原 queue 保留 mismatch 並重新
探索，未用較舊封裝蓋過新 head。保留的歷史缺件、pins／父引用、NAS ACK 與
當前主版本各自有原 owner；來源備份暫停與 Vast 驗證暫停均未解除。

仍可改善／待證明：Windows kernel stack、WSL 的跨 owner 冷 cache 生命周期、
Monitor 完整 header／唯一 stats 解碼與新 stats 編碼、完整 JSON bytes、其餘
public/date 投影、來源持續變動造成的 feature defer；OpenBB 全檔兩次 fresh
stat、view proof traversal、定期完整 SQL，以及有真正 task 變更時的完整 COUNT。
目前沒有把這些工作消除，不宣稱計算極限或所有歷史升級完成。

## 最後觀測與交接

**11:38:56–11:39:06**，本輪大型驗證與測試退出後，再以原 counter／Linux
sampler 重測：Windows 96.93–99.86%、privileged 80.09–85.73%，available
16.86–17.04 GiB；vmmemWSL 約 5.62–8.20 核、ChatGPT 2.51–3.07 核，部分
區間 dllhost／WMI 亦約一核。同期 Linux 5 秒窗口 busy 46.10–79.41%，iowait
0.59–0.98%（精確原值見 `final_idle_resources/linux.json`）；available 83.89
GiB、Cached 47.68、Buffers 18.61 GiB。這些新觀測**仍不證明 Windows 滿載
已消除**，高 privileged 百分比本身也不能指認特定 Windows driver。
管理員 ETL 尚未產生，原錯誤與使用者承諾取樣各自保留。

11:26 Windows 再測仍 100%、privileged 81.27–89.87%；vmmemWSL 約
7.82–8.91 核、ChatGPT 約 2.20–2.54 核，available 約 18.34–18.39 GiB。
本輪大型 view 驗證已退出，短暫 pytest 的負載亦列於 Linux 原觀測。另用
12 秒 cgroup／softirq 計數納入已退出子工作的 CPU；該後續不同時窗約四核
busy，不能與前一個 Windows 時窗直接相減。system.slice 的 residual 可能
含已退出／新生子 cgroup，不當作 systemd 本身耗用。這也說明常駐工作以
分鐘起伏，單點 CPU 與 PID 排名不能提供完整全機歸因。

原 compactor／Monitor／heavy-data slice 的 CPUQuota、MemoryHigh、MemoryMax
讀回皆為 infinity，見 `resource_policy_after.txt`。本輪沒有新增資源上限、
清除鎖／pin、停止其他應用、解除原來源備份或 Vast 暫停。Git 原 dirty work
保留，測速輸出留在 ignored artifacts／E 工作卷，沒有 staging 或 commit。
原任務維持 active，待 Windows ETL 與剩餘工作流；逐項接續見
`remaining_workflows.csv`，本輪整合證據見 `acceptance.json`。
