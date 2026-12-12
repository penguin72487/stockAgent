# 2026-11-14：來源、owner、日期與 OpenBB 增量化實作與實測

本輪已接到原 Monitor／OpenBB 路徑，沒有新增 CPU、記憶體或 I/O 佔用上限。**這是有明確範圍的增量化，不是「所有剩餘工作已經增量化」或「整台機器已加速到極限」。** 變動世代的 record header／schema 完整物化、未納管來源的日期成員整理，以及其他 OpenBB 全量查詢仍存在。owner 完整流程與正式環境變動世代也保留退步結果。

設計與測試順序見 [本輪計畫](incremental_remaining_plan_2026-11-14.md)。沿用工程任務 `performance-legacy-upgrade-20261114`；原取得、交易、訓練與來源寫入 owner 沒有為本輪測速被停止，來源資料沒有被刪除。

## 為什麼需要持久化「舊貢獻」

檔案集合完全相同不是增量更新的必要條件。需要的是知道哪些輸入改變、改變前的貢獻，以及該證據從哪個完整狀態連續延伸而來。本輪將成員加入、刪除、身份改變、owner 遷移、SQL DELETE／REPLACE 都視為扣除舊貢獻、加入新貢獻。

首次看見一批資料仍須建立 baseline；失去事件佇列也不能推導出資料未變。正常路徑不因 TTL 或成員集合改變自動改跑全庫計算。沒有連續證明時明確延後，修復局部 owner，或由顯式來源重新登錄建立新 epoch。這些冷啟動與恢復成本另外計入，沒有藏進準備階段後宣稱省掉了。

## 實作與實際範圍

| 路徑 | 已實作 | 尚未涵蓋 |
| --- | --- | --- |
| Monitor 來源探索／身份 | `source_event_index.py` 維護選檔規則、來源身份、owner Merkle 根與連續 journal；獨立 pump 在慢速登錄期間持續收事件；凍結 SourceFrame 供 record／feature／日期共用 | 變動世代的既有 record builder 仍會讀全部快取與列舉已索引路徑；這不是完整消除 O(N) 物化 |
| owner 完整校驗 | `incremental_proof_map.py` 綁定 namespace、路由、值與基數；只驗證變動欄位／檔案／block 的舊值與路徑；owner cursor 與原公開世代 ACK 合併提交 | 完整公開值讀回仍須讀全部欄位；完整工作流本輪仍有退步 |
| 日期 audit | `incremental_date_groups.py` 保存成員舊貢獻與日期 reference counts；刪除不會誤刪仍被其他成員引用的日期；bit-sliced bigint 加法避免逐檔逐日期 Python 迴圈 | 未有 SourceFrame 對應的 FinMind receipt／成員集合仍走完整 membership reconciliation；FinLab receipt 整理也仍有全量部分 |
| 日期快取發布 | `incremental_kv_cache.py` 以 SQLite namespaces 只發布 dirty keys；舊完整 JSON 一次匯入，小 descriptor 原子啟用；完整離線讀取走 `read_cache_snapshot()` | 完整邏輯匯出仍 O(N)；舊日期／chunk key 的增量回收尚未實作，不能把空間增長當成已解決 |
| OpenBB task COUNT／SUM | `openbb_l1_task_counts.py` 沿用原 task-ID journal，不新增來源 triggers；保存私有舊 contribution、精確 endpoint／plan 聚合與認證根；compactor 正常 status 路徑已選用 | `monitor_openbb_archive.py` 其他 integrity／duplicate／provider backlog 等查詢未全部轉換；derivative metadata proof 的全池讀取／身份遍歷／24 小時 footer audit 仍存在 |

OpenBB journal 保留到 source audit 與已登錄 counts consumer 都越過的共同 cursor；Monitor 來源 journal 同樣等 record、features、dates 三者成功提交才回收。忙碌時保留事件，不能將鎖忙解讀為已消費，也不增加另一組取得執行者。

日期的 OR bitmap 不能相減；本輪採用 reference counts。OpenBB SQL 保留 NULL SUM、plan／active 邊界與整數語意，未知型別、collation、trigger 或 journal 缺口會拒絕增量證明，不截斷或默默改用全量 SQL。數字與公開列 ABI 沒有為了測速而縮減。

## 固定輸入的完整流程測速

下表是獨立新程序、平衡 A/B 順序的中位數，單位秒。每筆 raw trial 都保存 CPU、wall、RSS 與 `/proc/self/io`。各實驗的範圍不同，不能串接百分比或視為整台主機的加速比例。

| 實驗 | 完整流程 wall 前 → 後 | 完整流程 CPU 前 → 後 | 驗證／範圍 |
| --- | ---: | ---: | --- |
| owner 欄位認證樹 v1，4 次 | 28.0057 → 17.0377 | 24.4842 → 16.6738 | 完整發布與 89,847 列公開值讀回，輸出 bytes 相同；來源身份以保留觀察 replay |
| owner source contribution v3，4 次，負向 | 18.9689 → 22.4622 | 18.3331 → 18.8602 | 每個未變 owner 都開寫交易，額外 fsync 抵消局部節省 |
| owner 合併 ACK v4，4 次，仍負向 | 17.4007 → 18.2891 | 16.2444 → 17.5415 | 完整 bytes 相同；背景發布本身 2.7895 → 2.3972，不能據此聲稱整體加速 |
| 日期快取 v2，4 次 | 12.0742 → 6.7541 | 10.5604 → 6.7331 | 69,281 個既有日期觀察，包含完整快取 transaction 與完整邏輯讀回，結果完全相同 |
| OpenBB task-status，8 次 | 2.5028 → 0.2590 | 2.4539 → 0.1933 | 7,335,562 tasks、100 task 更新，包含來源副本 writer commit、聚合、完整 status Parquet／JSON 發布及讀回 |
| OpenBB 2-task smoke，8 次，負向 | 0.0310 → 0.0390 | 0.0370 → 0.0397 | 小資料上持久化增量證明的固定成本較大 |

測速邊界：owner 實驗保留完整身份 replay、公開發布與讀回；不量 kernel event capture／RPC。日期 fixture 只是 reducer 工程比較，沒有把不同市場資料合成金融日報，也沒有量新日期欄位讀取或 provider SQL。OpenBB 實驗對來源副本做真實更新；其他 member／segment SQL 使用保留觀察，footer、view I/O、真實來源 capture 不在計時內。因此 **0.259 秒不是整輪 OpenBB compaction 時間**。

原始比較：

- `/srv/stockagent-workspace/benchmarks/incremental_remaining_20261114T083406Z/owner-v1/comparison.json`
- 同目錄 `owner-event-v3/comparison.json`、`owner-event-v4/comparison.json`
- 同目錄 `date-cache-v2/comparison.json`
- 同目錄 `openbb-delta-v1/comparison.json`、`openbb-smoke/comparison.json`

每組比較含輸入／源碼 SHA、逐次結果與 parity。後續來源 lifecycle 修正沒有冒用舊測速的 code pin；各組實際源碼 closure 另保存在本輪 operations artifacts 的 `*_source/` 或 benchmark `code/`。

## 冷啟動、I/O、空間與失敗成本

| 項目 | 實測／影響 |
| --- | --- |
| OpenBB 冷登錄 | 315.162 wall／303.385 CPU 秒；7,335,562 rows；私有索引 5,012,680,704 bytes；初始 RSS 137,576,448 bytes；實體寫入約 6.47 GB。以本次 wall 節省估算，約需 141 輪才攤平這項冷成本，未計儲存成本 |
| OpenBB 更新寫入負向 | 固定 100-task 更新，完整流程 `rchar` 約 960 MB → 12.2 MB，但實體寫入約 0.13 MB → 4.1 MB；用較多索引寫入換掉全表讀取 |
| 日期冷登錄 v1 失敗 | 逐 bit 舊實作停在 Python 日期迴圈；362.47 wall／356.97 CPU 秒後，只中斷本輪 benchmark child，未完成的結果不冒充成功耗時 |
| 日期冷登錄 v2 | 改用 bit planes 後兩次 32.63／28.44 wall 秒、32.19／28.19 CPU 秒；fixture 私有檔案約 264.8 MB；實體寫入約 302–344 MB |
| 日期快取空間負向 | 正式升級前原 JSON 105,151,950 bytes，已完整保留並驗 SHA；2026-11-14 22:35 左右新 SQLite 約 413 MB，descriptor 214 bytes。新增索引／日期引用與未回收舊 key 都須計入，不能只報 descriptor 縮小 |
| 日期完整讀回負向 | 本次 fixture 的 `rchar` 約 199 MB → 646 MB；程序 peak RSS 約 967 MB → 1.38 GB，後者包含登錄；背景少寫入不等於完整讀取或記憶體也減少 |
| owner v4 I/O 負向 | 完整流程實體寫入約 52–53 MB → 78–79 MB；程序 lifetime peak RSS 約 2.28 GB → 2.34 GB；包含 replay 與登錄，不能當成單次 sparse 更新的記憶體峰值 |
| observer 冷登錄 v1 失敗 | 249.251 wall／229.765 CPU 秒後事件 overflow；失敗索引、源碼、journal 已保留，當時未啟用 consumers |
| observer 修復 | compiled selector 減少規則比對，獨立 pump 持續讀 kernel queue；18,000 個新檔事件壓測沒有丟事件。第二版正式登錄約 139 秒，這是另一批現場工作量，不能當固定輸入 A/B |
| mount guard 負向 | 起初用整份 mountinfo 判斷，無關 mount 變動也會令 epoch 失效，造成發布延後。已限於來源／依賴真正的 mount 綁定；原失敗 journal 與後續修復均保留 |
| symlink 差分失敗 | 新增測試先得到 3 failed：`**` 多選目錄 symlink 內容、刪除 symlink 後未退出舊成員。已對齊 `Path.glob`，並覆蓋多 owner 共用 watch；這次顯式重登錄成本另留正式 journal |
| 尚無目標的 symlink | 4 個差分反例先重現：未存在的外部目標未被事件覆蓋，卻可得到未變證明。已改為明確拒絕 epoch，要求建立完整覆蓋後顯式重登錄；沒有把不可觀察的來源標成 fresh。來源 focused regression 40 passed |

inotify 的 overflow、watch 遺失與 mmap 不能當成普通修改通知。來源 observer 對 shared writable mmap 留持久 quarantine，解除 mapping 本身不構成來源未變證明，需新 canonical artifact identity。依據見 [Linux inotify 說明](https://man7.org/linux/man-pages/man7/inotify.7.html)。這是證明資格，不是限制 writer CPU 或停止 writer。

## 正式採用與獨立讀回

已安裝並啟用 `stockagent-monitor-source-events.service`，Monitor 原 oneshot 的 dependency 與環境選用 source event frame／SQLite 日期快取；OpenBB 原 compactor 的正常 status 路徑選用 incremental task counts。observer 是唯讀來源的索引角色，不是第二組下載器。

2026-11-14 22:08 的獨立完整公開讀回，固定公開 projection writer 的 shared flock，分別用工作區新 reader 與 **正式 gateway PID 2456165 的實際 mount namespace／固定源碼版本**讀取全部公開值：

- 89,847 列，56,607,294 bytes，SHA-256 `28af94a1cfcc9e27c2050814efb4117f7380f7f35aaf430c4030e9a0b904a88c`，兩邊完全相同。
- `files_total=85706`、`files_with_schema=85687`，原本 summary 仍為 `partial`；本輪沒有把缺資料改標完整。
- receipt：`artifacts/operations/incremental_remaining_20261114T083406Z/native_public_readback.json`。這證明這個已發布世代的完整讀回相容，不代表全部歷史來源取得完成，也不代表 native gateway 已載入工作區新碼。

正式觀察另外保存完整 journald JSON（必須加 `--all`，否則長 MESSAGE 會消失）。初次未加 `--all` 的不完整抽樣保留，修正後統計使用 `native_complete_final_journal.jsonl`。截至 22:18 的兩批現場中位數如下；來源持續寫入、其他工作負載變動，**不是固定輸入因果 A/B，也尚未加入常駐 observer 的 CPU**：

| 世代類型 | 前 wall／CPU 秒 | 後 wall／CPU 秒 | 樣本／工作量 |
| --- | --- | --- | --- |
| 有變動發布，負向 | 40.381／36.015 | 46.223／39.938 | 前 28、後 31 輪；refreshed files 中位數 1015／1011 |
| 全快照重用 | 25.321／23.350 | 19.114／17.229 | 前 14、後 12 輪；兩邊 refreshed files 均 0 |

範例 22:18 正式發布：record／feature source root 一致、inventory matches cache、同一 record frame 內驗證，三 consumers ACK 後刪除已消費的 854 個事件；不是以「queue=0」作唯一完成證明。單輪 timing 的 `process_time` 排除 subprocess，observer 是獨立 actor，不能把這個數字稱作整台機器總 CPU。

目錄 symlink 修正後的正式 observer，22:32:12 開始、22:33:57 通過選檔 parity 並 ready，冷登錄約 105 秒。該 epoch `7921f738b4a64d14bda59198ac62a87e`、PID 465045；237 owners、85,706 個含 owner 重數的成員。讀取根證明 0.4154 wall／0.0370 client CPU 秒，成員 body 載入為 0；這個 client CPU 不包括 actor。

接著原 Monitor 已自然完成新 epoch 的 record／features／dates 同世代發布與 ACK（22:36:28、22:37:29 的完整 timing 留存）。另外 85.499 秒現場區間，**常駐 observer 本身用了 15.975 CPU 秒、區間末記憶體約 475 MB**。這個新增背景成本必須與每輪節省合計；沒有完整相同負載的全機 A/B，不能宣稱總 CPU 已下降。兩輪有變動發布分別 29.290／65.744 wall 秒、27.564／45.125 process CPU 秒，工作量與讀回／其他程序干擾不同；慢的一輪也完整保留。

修正後再以 gateway 原 PID 的 mount namespace 做第二次全部公開值讀回，89,847 列、56,607,294 bytes 仍完全相同；canonical sorted encoding SHA-256 為 `8c2ca68e9bd90821bb0eedc54171178c870aeb2c632abf20152c0e691b1864e6`。兩次 receipt 對應不同世代／encoding，不能拿不同 SHA 直接判定資料錯誤。證據見 `native_public_readback_after_symlink.json`、`source_native_after_symlink.json`、`native_after_symlink_timings.json`、`native_actor_window.json`。

有效 service 及 system.slice／根 cgroup 逐層讀回：`cpu.max=max`、`memory.high/max=max`、`pids.max=max`、`io.max` 空白。一次性 `--reconcile` drop-in 已移除；常態不會在同 boot 事件遺失時偷偷全量重建。服務已 boot-enable；新 kernel boot 的冷登錄有單元測試，尚未做實際主機重啟驗收。

加入 unresolved-symlink 拒絕後，最終正式 epoch 為 `3b603cd5fe5249ecacc052ac101e7cd5`、PID 621414。22:46:22 → 22:49:34 的再次冷登錄約 **192 秒**；當時來源持續寫入、pump 處理 42,494 個事件，沒有將這筆較慢結果省略。22:50:58／22:52:02 起始的兩筆自然發布完整耗時 **62.301／47.205 wall 秒、49.805／44.464 process CPU 秒**；record／feature source 與 cache 一致，三個 consumer 成功 ACK，分別回收 2,896／1,163 個事件。最終查核三個 cursor 都在新 epoch 的 4,197，另有 1,892 個後續事件保留待處理；事件量並不是歷史資料完整性指標。

最終 source 根查核仍未物化任何成員 body，237 owners／85,706 成員、無 mmap quarantine。`source_native_complete.json`、`native_complete_adoption_timings.json`、`source_native_complete_journal.jsonl` 與 `*.final.effective.txt` 留存實際進程、來源根、cursor 與有效資源設定；`native_public_readback_final.json` 再次保存原 gateway namespace 與新 reader 的完整公開值一致性。先前每組 native 世代與源碼 closure 另外保留，沒有用最終版本覆蓋較早的測速原件。

## 回歸與可重現性

最後一輪 shared contract 回歸 **566 passed in 181.61s**；較早版本的 557／562 passed、每輪 red／green 與失敗日誌全部保留，沒有刪除測速反例。涵蓋認證樹碰撞／損壞／回滾、owner 加刪／schema／null／跨世代／outbox、日期重疊／加刪／未知與 maintenance cursor、SQL NULL／整數／plan／DELETE／REPLACE、來源 queue loss／mmap／manifest dependencies／mount scope／symlink／daemon lifecycle，以及完整公開投影 oracle。

最終 log：`artifacts/operations/incremental_remaining_20261114T083406Z/final_regression_complete.log`。測試命令沿用 `source scripts/runtime_env.sh`、`run_fintech_python -m pytest -q ...`，範圍是本輪影響的 21 個 test modules；沒有用 unrelated training 來充當發布驗證。原測速版本與最終部署版本有分開的源碼 SHA closure；沒有把後來修改的源碼當成已測速版本。

## 尚需完成的增量設計

1. **record header／schema 物化**：以固定 SQL read transaction 的 lazy header／schema map，綁定每 owner 的 source cursor、檔案舊貢獻與聚合根；變動只更新相關檔案、schema 引用、日期 bounds reference counts。現有 sequential source digest 也須改成獨立有版本的可更新根；不能僅跳過迴圈卻沿用舊 hash。首次登錄、局部損壞修復與舊 reader 的完整物化分開測。
2. **未覆蓋的日期來源**：FinMind task／receipt 選取必須有來源 owner 提交的連續 membership journal，receipt path 與 payload identity 同世代綁定；讀者保存上次 contribution，處理新增、刪除、queue 狀態與路徑更換。只監測 queue.sqlite3 mtime 不足以省略 SQL。
3. **OpenBB 其餘完整 SQL**：依 query 的 sufficient statistics 分類。COUNT／SUM 用可扣除的 contribution；MIN／MAX、duplicate output path 用 value→reference count；provider backlog 除 task 事件外，還須處理 `retry_not_before` 跨時間的到期事件。unknown JSON／collation／schema 明確拒絕，不能以 task journal 未變代表時間條件未變。
4. **OpenBB derivative 檔案 audit**：把 segment 成員、manifest contract、實體來源身份納入獨立事件覆蓋與 epoch，保留顯式 payload／bit-rot audit。現有 24 小時 footer expiry 與完整檔案身份遍歷仍要在這項證明完成後才能移除。
5. **空間與完整工作流**：為日期 chunks／inactive keys 建 reverse references，與消費 cursor／世代保留共同決定回收；舊資料回收仍須原 storage recovery gates。每項新實作都必須再量含 writer、cold enrollment、公開發布、完整讀回與常駐 actor 的整段流程；負向結果是採用與否的依據。

上述項目尚未實作完；本輪沒有以停用驗證、限制佔用或只挑較快子階段掩蓋它們。Windows 核心呼叫堆疊與全部舊資料遷移也沒有因本輪增量索引通過而被宣稱完成。
