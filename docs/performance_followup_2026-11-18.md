# 11/18 E 容量與資料服務效能續作

沿用 `performance-legacy-upgrade-20261114`。[上一輪基線及負向結果](performance_inventory_results_2026-11-18.md)按原窗口保留。所有工作沿用現在的 CPU、RAM、I/O 和 pool 資源配置。證據位於 `artifacts/operations/performance_followup_20261118T1211/`。

| 順序 | 驗收 |
| --- | --- |
| E 回收、CEX 最終版 | 原卷與容量政策、已完成回收和可安全處理的固定物件分開核對。使用原排程完成 Binance、OKX、Bybit 每一標的、Bybit 最終清點與公開收據。保留失敗輪、工作集和時鐘。 |
| Monitor | 實測 socket 排隊、程序資格、事件與 SQLite 成本。相同檔案來源驗證增量、併發、寫入／mmap 和失效，避免為觀測重建正式索引。 |
| OpenBB | 核對各查詢讀取集合、值及資料世代。固定來源量前後時間、CPU、VM steps 和公開輸出，並量首次或冷路徑。 |
| 台股優先 | 找同一次更新的不可變世代、當日正確日期、驗收收據與狀態最後寫入者。以原 owner 完成缺失環節，保持收盤時鐘。 |
| Yahoo 與舊 close | 核對原 14 名稱及備份回傳、最後一批實際引用與同 inode 名稱。有原值和恢復證明才接續原 owner。 |

## E 工作卷與 CEX

原 SDK owner 於 11:57:30 完成補充驗收。D 原生端核對 231 拷貝封包及 inventory，共 26,707,677,837 bytes。E 原路徑讀回兩個實際資料樣本，分別 266 與 11,955 列。11:51 的 C 退休已回收 39.55 GiB 的配置估計，獨立的 E 工作卷以自己的配置計量。NAS 驗收仍待回執。

E 的一般工作快取 dry run 檢查 5 筆，5 筆都是固定 pin，0 筆可回收。盤點 E `benchmarks` 已配置 7,015,948,288 bytes，最大成員含原 benchmark 的 rollback、備份及對照資料。現有收據未給這些成員安全退休資格。另有 193 份原路徑工作集的租約已到期，原路徑仍經其專屬 reader 接到 E，普通快取退休範圍不含這些工作集。

12:24 原封包配置 owner 的 dry run 找到 2,457 個已登錄可逐件核對的候選，首件屬 `local-tw-index-futures`。當時 E 可用 77,560,860,672 bytes，距 96 GiB 目標 25,518,354,432 bytes。12:49 觀測 E 一度跌到約 68.63 GB。原 owner 的 13:30 盤後時段及 D 32 GiB 實體保留仍生效。完整移轉需逐一核對 D SHA、resolver 位置及 E 原物件是否有 reader，再提交退休收據。[E dry run](../artifacts/operations/performance_followup_20261118T1211/e_archive_headroom_dry_run.json) · [工作快取](../artifacts/operations/performance_followup_20261118T1211/e_cache_gc_dry_run.log) · [測試資料配置](../artifacts/operations/performance_followup_20261118T1211/e_benchmark_census.tsv)

已保留現行 CEX 基底證明及同鎖粒度做法。原 SDK owner 結束後自行回復原日常 64 GiB 容量保留。從 11:56 至 12:15 同一最終版本的四次正式完整週期，Binance、OKX、Bybit 合計每輪 2,036 標的，含 Bybit 最後清點。前輪舊版兩次完整週期的牆鐘為 309.392／316.537 秒，CPU 為 929.535／950.291 秒。不同現場窗口含實際新增線與不同同機競爭。

| 原入口開始時間 | 牆鐘秒 | CPU 秒 | cgroup 記憶體峰值 |
| --- | ---: | ---: | ---: |
| 11:56:55 | 253.422 | 706.301 | 10.5 GiB |
| 12:02:08 | 251.669 | 719.585 | 12.9 GiB |
| 12:07:20 | 211.873 | 723.371 | 6.7 GiB |
| 12:11:52 | 224.733 | 745.086 | 6.9 GiB |
| 12:27:26 | 250.915 | 616.554 | 4.8 GiB |
| 12:32:37 | 267.822 | 651.461 | 7.0 GiB |

成功輪保留同窗失敗。12:16 與 12:21 開始的兩輪於 253.093／276.155 秒後退出，第二輪檢出 Binance 32、OKX 18、Bybit 24 個寫入容量拒絕。12:38 與 12:42 開始亦失敗，分別 234.067／245.640 秒，隨後也出現約 5 秒退出的容量拒絕。12:28 單次獨立容量採樣通過，只能證明當時狀態。[正式輪與失敗窗](../artifacts/operations/performance_followup_20261118T1211/cex_rounds_through_1253.log) · [程式雜湊](../artifacts/operations/performance_followup_20261118T1211/cex_source.sha256)

13:16 三個來源同時回傳 `filesystem_reserve`，E 實際可用 68,620,902,400 bytes，距既有 64 GiB 門檻 98,574,336 bytes，三個收據的 provider calls 皆為零。另實際盤點 2,049 個 CEX reference 明確保留的 legacy baseline，唯一 inode 計 185,020,366,848 配置 bytes。檔案大小與原收據一致只足以列清冊，最後的等值讀回、完整可恢復和原 reader 引用仍須驗證。[容量拒絕](../artifacts/operations/performance_followup_20261118T1211/cex_e_provider_deferral_live.json) · [legacy 配置清冊](../artifacts/operations/performance_followup_20261118T1211/cex_legacy_allocated_inventory.json)

13:30 第一輪原 placement 開始，13:44:46 兩件 D 已核對、resolver 已交接、E payload 已退休。原收據合計釋放 13,661,450,240 配置 bytes。E `available` 自 68,619,677,696 升到 82,278,936,576 bytes。整個原服務 877.767 秒、CPU 123.423 秒、峰值約 4.0 GiB。13.65 GB 封包的舊版 D 跨層 SHA 與交接窗口約 769.83 秒。精確的 D 已登錄內容位址 ZIP 可沿原 16 GiB 批次封套走 Windows `FileStream` 完整 SHA。相同已提交封包的資料與 SHA 完全一致，原生讀回 29.65 秒、WSL 呼叫程序 CPU 0.053 秒。原生讀為接續暖讀，Windows CPU 和完整後續回收另待同條件測速。釋放前最後一輪 CEX 於 13:44:40 先行退出，13:45:08 循原服務重跑。[E 閉環收據](../artifacts/operations/performance_followup_20261118T1211/e_first_large_return_readback.json) · [原回收定時](../artifacts/operations/performance_followup_20261118T1211/e_first_wave_service.log) · [位元組一致的原生讀回](../artifacts/operations/performance_followup_20261118T1211/e_large_pack_native_readback.json) · [工作卷容量時序](../artifacts/operations/performance_followup_20261118T1211/e_capacity_timeline.jsonl)

13:45:08–13:51:11 的空間回復後首輪具完整原 systemd 成功及三個 step 收據。2,036 標的全更新，抽取三個固定標的逐一獨立核對底部、尾段 manifest 與最後兩列。整輪 363.654 秒、CPU 736.245 秒、cgroup 峰值 13.8 GiB，獨立讀回再用 0.434 秒。與舊兩次平均 312.9645／939.913 秒相比，首輪牆鐘增加 16.2%，CPU 降 21.7%。Bybit 在 13:49:12 已報 914 個更新，13:51:08 才寫完摘要，約 116 秒包括原 stored inventory 等後處理。實作目前仍會對 932 個現存名稱呼叫邏輯列數讀取，即使 914 個已由同輪更新完畢。回補與同時回收的 I/O 增量尚未做同素材拆分。13:51 E 可用約 84.57 GB，原 placement 累計已退休 3 件、釋放 17,954,828,288 配置 bytes，其餘按原 publication lock 等待。[正式 CEX 完整日誌](../artifacts/operations/performance_followup_20261118T1211/cex_post_reclaim_service.log) · [三來源讀回](../artifacts/operations/performance_followup_20261118T1211/cex_post_reclaim_readback.json)

13:52:11–13:56:29 原定時器接續跑完第二輪，2,036 標的也全更新，牆鐘 258.624 秒、CPU 630.424 秒、cgroup 峰值 12.1 GiB。比舊兩輪平均少 17.4% 牆鐘和 32.9% CPU。Bybit 最後發布前仍有約 62 秒後處理，三來源另行讀回耗時 0.568 秒。七個保留來源程式檔的 SHA 與本輪開工時相同。其後原盤後 owner 已驗證 19 件、回收 26,654,560,256 配置 bytes，E owner 觀測可用 92,988,125,184 bytes，仍在向 96 GiB 目標接續。期間原來源退休與 FinMind 出版鎖曾退讓，保留了相關理由。[穩態完整日誌](../artifacts/operations/performance_followup_20261118T1211/cex_post_reclaim_steady_service.log) · [穩態讀回](../artifacts/operations/performance_followup_20261118T1211/cex_post_reclaim_steady_readback.json) · [E 原收據截面](../artifacts/operations/performance_followup_20261118T1211/e_current_reclaimed.json)

13:59 原 owner 已核對並回收 31 件、26,755,223,552 配置 bytes。E 當時 `statvfs` 可用 92,426,649,600 bytes，足夠已驗收的 CEX 週期，距 96 GiB 目標仍差約 10.65 GB。D 可用 34,622,013,440 bytes，來源回收已正確在 D 的 32 GiB 保留條件前進入 `D_capacity` 等待。[13:59 原回收收據](../artifacts/operations/performance_followup_20261118T1211/e_1359_reclaimed.json)

## Monitor

上輪實際取得來源快照等了 299 秒。本輪正式 socket 前 12 次接通約 0.1 ms，全部由 observer 回報 `source opened during process qualification; retry barrier`，共 11.67 秒。新的來源開啟會令現行寫入／共享 mmap 資格回到重查。CEX 的分鐘來源在實際監看範圍內，單次 socket 收據無法把每次開啟歸給某一程序。

保留候選改為先用裝置／inode 索引找實際資料描述，再讀相符 fd 的 flags，並複核寫入 fd 身分。實際映射、別名、關閉／unmap、最後事件確認維持原語義。相同資格測試 0.244→0.131 秒、CPU 0.234→0.121 秒。固定來源 DB 搭配現場 `/proc` 的逐次唯讀重播 0.235→0.164 秒；現場程序數會變動。實際隔離 observer RPC 測試含 12 次受控讀取開啟，牆鐘平均 0.263→0.089 秒、observer CPU 0.258→0.078 秒。小型 observer RSS 約增加 0.65 MiB；現行常駐 PID 仔細採樣 RSS 約 964 MiB，cgroup 約 2.5 GB，包含 cache／核心帳。隔離測試首次遇到 socket bind/listen 的啟動競態，已修正量具並保留日誌。

原常駐 observer 的 proof 以六個程式檔的 SHA 組合為 implementation。現行程式承認一個已量測、證明語義相同的前版指紋。新 reader 可繼續讀原 PID 2649810，新 observer 仍須重新核對來源並建立 watches，已驗證未變的索引列可被保留。77 項回歸通過，包含相容前版、拒絕未知指紋及重新核對變更。12:59 新 reader 實際向同一原程序 pin 237 owners，完整回傳 0.134 秒，此時 CEX 因容量多次早停。CEX 恢復後另取樣 54.38 秒、12 次均待寫入資格再查，仍由原 observer 執行。上次重新登錄約 62 分鐘並讀取約 179.6 GB，本輪保持現行程序。實際持續開啟下能否消除原 299 秒，要以原服務下次採用新程式後量得。[現場重試](../artifacts/operations/performance_followup_20261118T1211/monitor_baseline.jsonl) · [資格 A/B](../artifacts/operations/performance_followup_20261118T1211/monitor_qualification_comparison.json) · [整段 RPC](../artifacts/operations/performance_followup_20261118T1211/monitor_socket_comparison.json) · [原程序新 reader](../artifacts/operations/performance_followup_20261118T1211/monitor_compatible_reader_live.jsonl) · [CEX 恢復窗](../artifacts/operations/performance_followup_20261118T1211/monitor_recovery_window.jsonl)

## OpenBB

實際 8,931,543 任務的完整狀態收集基線為 592.50 秒、CPU 208.17 秒、峰值 RSS 439.4 MiB。主 `GROUP BY` 367.13 秒，永久 provider 結果前 50 筆 131.71 秒，兩段合併約佔 84.2% 牆鐘。切成多個 status／endpoint 掃描的候選在 220,000 筆固定資料上全發布 4.02→6.07 秒，已捨棄。實際資料對兩段強制順掃仍為 620.15 秒，CPU 199.94 秒，輸出 SHA 一致，整體耗時增加，同樣捨棄。

現行實作沿用原 SQLite task journal。查詢收據綁定來源 inode、boot、schema、原觸發器、已提交的游標和查詢範圍。不變的靜態抽樣與邊界計數直接讀回；聚合另外要求無 pending、running 或尚在 15 分鐘窗內的已驗收任務。來源欄位、日期條件、合約或世代無法證實時，原 SQL 仍負責當前結果。檔案 audit 保持獨立完整驗證。

相同 191,130 筆計畫內資料，含公開狀態、歷史與該結果實際存在的 catalog，兩組原版平均牆鐘 3.44 秒、CPU 3.31 秒；首次 3.25／3.18 秒，暖讀平均 1.18／1.16 秒。輸出逐欄及 catalog SHA 一致。收據 898,773 bytes，兩次暖讀都未重寫；暖峰值 RSS 約多 0.48 MiB。4,096 筆同一 claim、執行、完成、durable WAL checkpoint 和讀回工作，新增 trigger 後全流程平均牆鐘 1.961→2.001、CPU 1.577→1.596 秒。12,288 筆 journal 與任務輸出完全相同。這筆寫入退步與大讀取的節省分開記錄。

另對 declared-limit audit 加入原合約已限定的 endpoint 條件，既有索引可直接定位 route。實際同一 pinned 資料庫 ABBA，充分暖的原版 7.58／CPU 7.32 秒，新版兩次 2.33／2.12 秒、CPU 2.09／2.11 秒。SQLite VM steps 約 232.13M→18.38M。原第一輪 103.13 秒反映不同頁面快取，保留在原比較中。FRED、FMP 無待接續的完整頁面時省略後續 scope 查詢，合併實際 VM steps 約 129.33M→44.68M，充分暖的原版 9.57 秒，兩次新版 2.38／2.99 秒，缺頁數皆零。13:05 現行程式完整收集同一個實際 DB 102.10 秒、CPU 74.53 秒，輸出 SHA 完全同於 592.50 秒基線。來源 journal 尚未安裝新 hook，主查詢 VM steps 相同，現場頁面快取和同機檔案稽核不同。這個差距不能分派給演算法。[實際完整基線](../artifacts/operations/performance_followup_20261118T1211/openbb_live_before.log) · [否決順掃](../artifacts/operations/performance_followup_20261118T1211/openbb_live_sequential.log) · [完整發布 A/B](../artifacts/operations/performance_followup_20261118T1211/openbb_quiet_comparison.json) · [寫入成本](../artifacts/operations/performance_followup_20261118T1211/openbb_monitor_hook_write_cost.json) · [實際 SQL A/B](../artifacts/operations/performance_followup_20261118T1211/openbb_declared_comparison.json) · [缺頁查詢](../artifacts/operations/performance_followup_20261118T1211/openbb_pagination_comparison.json)

原獨立檔案 audit 已讀完 7,338,156 個成功 Parquet、339,205,656 列。所有成功檔的缺檔、解碼、列數及 metadata 錯誤皆為零。另有 611 個存在但無成功 owner 的 shard，以及 25 個待處理 repair 任務，正式服務以 exit 2 保留未驗收狀態。該次索引重建耗時 1,528.90 秒、配置約 1.51 GiB，所有權途徑盤點另用 596.78 秒。這些成本不包含在一般狀態查詢暖讀的改善裡，需保留實檔和變更世代證據才能增量化。[正式 audit](../data_openBB/_state/monitor_latest.json)

永久結果抽樣沿用相同 pinned aggregate 已證實有命中的 `(status, endpoint)` 群。實際 454 個永久結果落在 6 個群組，原 50 筆的內容與順序完全一致，原查詢平均 5.379 秒降至 0.0154 秒，VM steps 約 53.5935M→0.1555M，使用既有 `idx_tasks_active_plan`。有此改動的現行正式資料收集唯讀樣本 66.91 秒、CPU 65.74 秒，輸出與基線相同。[實際抽樣 A/B](../artifacts/operations/performance_followup_20261118T1211/openbb_permanent_sample_comparison.json) · [現行完整收集](../artifacts/operations/performance_followup_20261118T1211/openbb_live_sparse.log)

最終 SQL 在實際 893 萬任務，以原輸入快照和固定計算時鐘完成隔離發布 ABBA。完整 JSON、兩個實際產出的 catalog 的 SHA，以及兩份歷史輸出列數一致。原版 91.79／115.67 秒，新版 95.29／85.79 秒，平均 103.73→90.54 秒，CPU 101.21→88.34 秒。新版第一輪較第一個原版慢 3.50 秒，已保留。這組比較使用已在同機讀過的頁面，未啟用 journal 收據，單輪無法隔離 OS cache 與同機工作競爭。[最終實際發布 ABBA](../artifacts/operations/performance_followup_20261118T1211/openbb_actual_final_publication_comparison.json)

13:36 原 L1 owner 已原子安裝監控 hook。真實資料庫首輪建立 162,101 bytes 私有收據，牆鐘 120.00 秒、CPU 82.00 秒。兩次實際收集為 18.73／15.74 秒、CPU 18.30／15.47 秒，三輪完整狀態 SHA 相同。以同一正式 DB 和已驗證收據做兩次隔離發布，牆鐘 16.97／13.22 秒、CPU 16.50／13.11 秒，公開檔值及 SHA 和既有 ABBA 完全一致。主要聚合 SQL 的 VM steps 在暖輪為零。仍有查詢 unavailable 證據、日期 scope 等剩餘工作。[真實首次](../artifacts/operations/performance_followup_20261118T1211/openbb_live_enroll.log) · [暖讀一](../artifacts/operations/performance_followup_20261118T1211/openbb_live_warm1.log) · [暖讀二](../artifacts/operations/performance_followup_20261118T1211/openbb_live_warm2.log) · [完整暖發布](../artifacts/operations/performance_followup_20261118T1211/openbb_actual_warm_publication_comparison.json)

L1 壓縮另外留有 `database_replaced`。舊游標記 `(2112,721961)`，目前為 `(2096,721961)`。兩次已觀察的開機掛載把同一 ext4 UUID 分配給不同裝置名，但舊游標建立時的檔案世代及其各衍生索引仍須做原 owner 修復證明。已把來源身分拒絕提前到準備 segment observer 之前。第一次失敗程序 47.66 秒，其中預建 47.59 秒；新版同一來源、同一失敗理由，程序 0.041 秒。原 systemd 全入口 53.08→3.61 秒，CPU 41.40→3.47 秒。此修正降低失敗輪成本，後續發布還未驗收。[壓縮失敗前](../artifacts/operations/performance_followup_20261118T1211/openbb_compaction_device_refusal_before.json) · [壓縮失敗後](../artifacts/operations/performance_followup_20261118T1211/openbb_compaction_device_refusal_after.json)

## 台股優先與舊資料

先前共享 `updater_status.json` 可能在已發布後被平行 preopen 更新覆蓋。現行還原子程序把完成相位的收據寫到該次私有目錄，父程序核對指向實際 `current` 的同一世代，再驗收已完成交易日，將通過證據原子持久化為 `completed_source_acceptance.json`。12:30 原台股優先服務無模型執行，現行世代檢查成功，牆鐘 40.64 秒、CPU 35.92 秒。另循原資料發布指令取得 12:37 專屬收據，驗收 11/17 正式收盤與六個資料日期，對應 11/18 決策世代。獨立驗收重跑牆鐘 111.94 秒、CPU 87.25 秒。先前 11:57 的完整失敗輪牆鐘 105.72 秒、CPU 113.57 秒。這次驗收的時間沒有改善，其中來源身分與 admission 仍佔 67.96 秒。持久化另在併發 preopen 的回歸中驗證，原服務已無待修請求。相關回歸 109 項通過。[舊失敗與新排程](../artifacts/operations/performance_followup_20261118T1211/priority_before.log) · [實際原發布驗收](../artifacts/operations/performance_followup_20261118T1211/priority_after.log) · [單次收據](../artifacts/operations/performance_followup_20261118T1211/priority_actual_receipt.json)

Yahoo 固定來源工作表仍為 101,500／101,514。14 項包括 6 項帶數字尾碼但未在 Yahoo 目錄驗證、7 項無已確認代號、1 項同名但合約不同。已查 10/18 與 10/23 的原封套身分和反向 receipts，尚無該 request identity 的讀回。待證實的 14 張及 247 個未知 E 物件仍在原保護範圍。[逐表狀態](../artifacts/data_quality/source_working_repair_2026-11-18/yahoo-legacy-daily-resolution.csv) · [原備份查找](lab203_yahoo_inventory_lookup_2026-11-18.md)

最後 close 的獨有部分先前已經退休 5,850 個 C 名稱，原回收收據估計釋放 10,449,514,496 bytes。本輪依固定 D pin 完整獨立解碼並驗證 5,852 個成員、10,440,760,981 bytes，牆鐘 36.13 秒、程序 CPU 25.89 秒。全量 close 仍待原 owner。12:44 精確讀回兩個 `signals.jsonl` 名稱同為 `2096:72470914`，連結數 2，現行帳本仍成長。這個共用 inode 足以否決退休。原 timer 每分鐘曾因這個已知阻塞和 193 個無回收資格的租約啟動整個程序，現沿用相同 inode 檢查並與原回收範圍對齊。兩個原名稱分離、其他已登錄工作待跑、原 SDK 驗收尚欠或合格快取已到期任一情況，都沿原條件啟動程序。12:54 原輪用 2.35 秒、CPU 2.21 秒，其後原排程持續正常略過不必執行的階段。新前置條件獨立讀回牆鐘 0.313 秒、CPU 0.303 秒，56 項相關回歸通過。[獨立 D 復原驗證](../artifacts/operations/performance_followup_20261118T1211/close_partial_D_readback.json) · [原排程等待](../artifacts/operations/performance_followup_20261118T1211/close_pending_before.log) · [新排程](../artifacts/operations/performance_followup_20261118T1211/close_pending_after.log)
