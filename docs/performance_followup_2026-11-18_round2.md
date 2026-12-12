# 11/18 Bybit 清點、Monitor 接手、OpenBB 與磁碟回收

同一輸入做逐檔相等檢查，再讀原服務的實際收據。實體可用量以各卷的同期讀值計算，另保存逐件回收收據。資源調度沿原 CPU、RAM 與 I/O 設定。[13:59 基線](performance_followup_2026-11-18.md)

## Bybit 與 CEX

原一分鐘 writer 的互斥鎖涵蓋採集、發布、遷移和摘要。新版結算先確認現存成員，沿用同鎖內已完成且只有一筆結果的現行標的列數。下市、輸出缺件、失敗、同名多筆結果及特殊版本選擇各走相應的原清點邏輯。正式快照包含 932 檔、850,638,146 列與 18 檔下市資料。ABBA 各輪逐檔列數及摘要 SHA 相同。[同資料 ABBA](../artifacts/operations/performance_followup_20261118T1535/bybit_inventory_abba.json)

| 固定資料 A/B | 舊版秒 | 新版秒 |
| --- | ---: | ---: |
| 最後清點牆鐘 | 73.118／61.465 | 4.383／1.826 |
| 最後清點 CPU | 63.223／53.642 | 2.991／1.812 |
| 本機來源驗證、CSV 編碼、清點牆鐘 | 129.226／104.116 | 39.647／44.574 |
| 本機來源驗證、CSV 編碼、清點 CPU | 164.881／122.284 | 55.688／71.810 |
| 最後清點實讀檔數 | 932 | 18 |

上表的本機比較不發送 provider 請求，使用同一程序執行 ABBA，累積 RSS 峰值不可做單輪歸因。15:36 的正式容量失敗輪仍經全清點，整輪 198.558 秒、CPU 315.945 秒。E 恢復後由原排程完成 Binance 578、OKX 544、Bybit 914，直接讀回三個實際基底、尾端封存 SHA、時間與收盤值。正式回補跨越約三小時的容量中斷，和之前通常間隔一分鐘的更新有不同的回補工作量。[正式回補及獨立讀回](../artifacts/operations/performance_followup_20261118T1535/cex_first_recovered_readback.json)

| 原入口起始時間 | 全輪牆鐘秒 | CPU 秒 | cgroup 記憶體峰值 | Bybit 最後清點秒 |
| --- | ---: | ---: | ---: | ---: |
| 13:52:11 舊版同日完成輪 | 258.624 | 630.424 | 12.1 GiB | 約 62 |
| 16:42:21 新版恢復輪 | 181.065 | 736.311 | 5.9 GiB | 1.750 |
| 16:46:23 新版後續完成輪 | 179.002 | 678.195 | 3.2 GiB | 1.613 |
| 16:50:22 E 容量在寫入途中不足 | 138.525 | 534.754 | 6.6 GiB | 20.780 |

新版兩次成功輪的 CPU 比舊輪增加 16.8% 和 7.6%，已保留負向結果。16:50 的 Bybit 有 444 筆成功與 470 筆失敗，結算復查 488 檔。接下來原排程在正常 64 GiB 門檻前退出，實測 4–5 秒。完成輪、容量不足和重新排隊的證據分開保留。[第二輪及後續容量失敗](../artifacts/operations/performance_followup_20261118T1535/cex_second_and_capacity_failure_service.log) · [失敗輪原 Bybit 摘要](../artifacts/operations/performance_followup_20261118T1535/bybit_late_capacity_failure.json)

之後部分容量失敗的原輪仍復查 786 或 898 檔，分別耗時 43.646 及 43.334 秒。衍生改善在原寫入鎖下沿用同一路徑的基底證明，並允許當輪剛驗證的身分直接進入結算。固定 914 筆皆失敗的正式報告做 A/B，932 檔逐檔列數和摘要 SHA 相等。共有的 worker 基底驗證為牆鐘 30.490 秒、CPU 49.936 秒。其後清點牆鐘 31.269→16.344 秒、CPU 31.011→16.488 秒，重新完整驗證的基底從 932 降為 0，尾端與成員復核仍執行。合計本機階段牆鐘 61.759→46.834 秒、CPU 80.947→66.423 秒。這組是正式來源及固定終局報告的本機重測，容量不足仍影響最後版的端到端採集。

路徑別名錯開時，實際 ABBA 命中數為 0。修正別名後首次使用仍遇到舊 proof 身分，單次全失敗組合 44.700→51.959 秒，這段重新驗證的成本仍保留。第一次實測遇到原 owner 持鎖而在 12 秒退出。另一輪為維持逐檔相等對照而持有原鎖，17:08 的正式採集多等 141.405 秒，整輪 277.603 秒、CPU 191.038 秒。[晚段容量失敗](../artifacts/operations/performance_followup_20261118T1535/bybit_capacity_existing_failure_cycles.log) · [別名負向 ABBA](../artifacts/operations/performance_followup_20261118T1535/bybit_capacity_inventory_wrong_alias_abba.json) · [首次重驗成本](../artifacts/operations/performance_followup_20261118T1535/bybit_capacity_inventory_ab.json) · [最終固定來源 A/B](../artifacts/operations/performance_followup_20261118T1535/bybit_capacity_inventory_worker_verified.json)

## Monitor

現行快照消費者排空後，15:56:21 請原 `systemd` 單元接手。舊程序正常退出用 28 秒。新程序保留已認證的索引，同時重建監看並與獨立選擇器比對，16:27:09 對外就緒。新 PID 966936 起始至就緒 30 分 20 秒，重新驗證 340,328 筆、寫入 14 筆，原入口已恢復開機自動模式。新冷接手的當下 cgroup 累計 CPU 1,376.84 秒、實體讀取 220.37 GB、寫入 3.54 GB，記憶體峰值 28.38 GiB；這段冷路徑的 I/O 和記憶體峰值偏高。程序從 allocator 收回後的 RSS 為 0.955 GB；cgroup 同時包含頁面快取。[接手日誌](../artifacts/operations/performance_followup_20261118T1535/monitor_switch_journal.log) · [接手 cgroup](../artifacts/operations/performance_followup_20261118T1535/monitor_after_enrollment.systemd)

歷史擁塞樣本 299 秒後 pin 成功。同日切換前的穩定樣本 0.311 秒，切換後 0.026 秒，均讀回 237 個 owner。新版切換後的首個擁塞窗口 12 次全待寫入資格重查，共 1.425 秒；這是一組失敗嘗試的合計。[切換前](../artifacts/operations/performance_followup_20261118T1535/monitor_before.jsonl) · [新版穩定](../artifacts/operations/performance_followup_20261118T1535/monitor_live_retry.jsonl) · [新版初始重查](../artifacts/operations/performance_followup_20261118T1535/monitor_after.jsonl)

16:47 三家採集均活躍，第 228 次請求在 101.175 秒時成功讀回 237 個 owner，CEX 當時仍在跑。前 227 次均因來源開啟觸發資格重查。客戶端 CPU 0.153 秒；同一時間窗 observer cgroup 增加 85.996 CPU 秒，包括其他正式消費者與本次取樣，cgroup 記憶體約 9.4 GiB。切換後公開 snapshot 原入口在所記錄窗口仍用過 115.074 及 151.280 秒，CPU 27.288 與 21.593 秒；後者比切換前 15:51 的 101.619 秒慢。穩定窗口的新舊差值與 CEX 擁塞樣本具不同競爭條件。[擁塞完整取樣](../artifacts/operations/performance_followup_20261118T1535/monitor_actual_cex.jsonl) · [observer 同期資源](../artifacts/operations/performance_followup_20261118T1535/monitor_actual_cex_after.systemd) · [正式快照完整流程](../artifacts/operations/performance_followup_20261118T1535/monitor_public_full_service_timings.log)

## OpenBB

原 cursor 標記 `[2112,721961]`，目前為 `[2096,721961]`。固定舊 primary-key A/B 結果及原成功發布收據，核對 ext4 UUID、掛載變更、資料庫 inode 和建立時間、SQLite schema、觸發器及 `117050–122445` 共 5,396 筆連續日誌。在原壓縮鎖下只換三份游標的裝置身分，保留日誌位置與統計樹，再用獨立連線讀回。修復交易 0.118 秒、CPU 0.018 秒。[舊游標預檢](../artifacts/operations/performance_followup_20261118T1535/openbb_cursor_dry_run.json) · [修復收據](../artifacts/operations/performance_followup_20261118T1535/openbb_cursor_repaired.json)

| 原 L1 入口 | 牆鐘秒 | CPU 秒 | 結果 |
| --- | ---: | ---: | --- |
| 上一輪原失敗 | 53.083 | 41.404 | `database_replaced` |
| 提前檢查後仍失敗 | 3.610 | 3.474 | `database_replaced` |
| 16:27 修復後首個正式發布 | 308.024 | 201.912 | 以主鍵追上 1,274 個變動任務，21 次 footer |
| 16:43 正式暖輪 | 95.628 | 3.221 | 0 個變動任務、0 次 footer，準備 observer 78.152 秒 |
| 16:58 來源暫停寫入時的正式暖輪 | 1.950 | 1.801 | 0 個變動任務、0 次 footer，準備 observer 0.067 秒 |

首輪仍遍歷 186,268 份既有 segment 記錄，衍生 metadata 階段 221.144 秒。暖輪全量來源 SQL 與 footer 均為零，view 階段由 16:43 樣本的 14.126 秒到 16:58 的 0.008 秒。獨立讀回實際 DuckDB 的 66 個 view，兩個實檔資料樣本可讀，7,338,156 檔、339,205,656 列和原 file audit 相等。FRED 視圖仍延後，需支援 103,223 個 schema 變體的長表。與來源寫入交疊的等待仍計入完整流程成本。[首輪原發布](../artifacts/operations/performance_followup_20261118T1535/openbb_first_recovered_publication.json) · [寫入期間暖輪](../artifacts/operations/performance_followup_20261118T1535/openbb_warm_recovered_publication.json) · [穩定窗口暖輪](../artifacts/operations/performance_followup_20261118T1535/openbb_quiet_recovered_publication.json) · [獨立讀回](../artifacts/operations/performance_followup_20261118T1535/openbb_live_independent_readback.json)

獨立歸屬檢查掃到 7,485,342 檔。原 audit 標記的 611 檔皆有唯一精確路徑 owner，屬已停用的舊計畫 `cc16145cd494c06f87cb6604`，狀態皆 `pending`。611 檔內首列的端點及標的鍵和原任務一致，歸屬涵蓋 9 個端點。前次同規模歸屬子步驟約 2,125.68 秒；本次含逐檔歸屬輸出為 1,780.49 秒，CPU 1,433.50 秒，私人索引暫占 1.62 GB。逐一檢查非成功任務路徑的診斷曾用 635 秒、CPU 415 秒、RSS 約 8 GiB，已停止這個診斷。611 檔無退休授權收據，保留在原位置。[完整 611 檔清冊](../artifacts/operations/performance_followup_20261118T1535/openbb_all_shard_ownership.json) · [負向診斷](../artifacts/operations/performance_followup_20261118T1535/openbb_terminal_path_negative.log)

## D／E 與待修舊資料

D 的舊編碼副本原退休收據固定在 10 月版本，現行封存已更換物理編碼。四組逐一固定退休收據、原 manifest 和現行冷庫的 SHA，沿原 owner 獨立解碼現行冷庫，核對資料、控制檔、引用以及前後兩版 pin。新增合法底線名稱的登錄檢查後，四組 dry run 完整通過，合計牆鐘約 191 秒。原 systemd 確認回收共 7,763,394,560 bytes（7.23 GiB），牆鐘 191.264 秒、CPU 66.134 秒。初次 dry run 因既有 native 路徑契約拒絕底線名稱，保留錯誤。[四組新舊登錄](../configs/data_sync/legacy_stage_retirement.json) · [原 owner 回收](../artifacts/operations/performance_followup_20261118T1535/d_prune_original_service.log) · [dry run 負向結果](../artifacts/operations/performance_followup_20261118T1535/d_stage_reclaim_dry_run.log)

16:35、16:44 的 E 可用量分別 68,608,884,736 與 71,455,485,952 bytes，D 分別 34,362,830,848 與 37,552,328,704 bytes。其間原 E owner 已再核對並退休 E 註冊來源，總收據由 80 到 85 件，累計可回收配置量 31,868,788,736 bytes。原 D 保留約 32 GiB，E 96 GiB 請求仍待足夠物理空間。舊 lab203 D 傳輸路徑的精確原回收收據已處理 44,257 檔，現存目錄配置量量得 0。既有舊還原目錄約 5.8 GiB，仍有來源／引用與恢復身分需核對。[D 舊編碼盤點](../artifacts/operations/performance_followup_20261118T1535/d_stage_inventory.json) · [D 路徑配置](../artifacts/operations/performance_followup_20261118T1535/d_known_scratch_allocated.log) · [E 原 owner](../artifacts/operations/performance_followup_20261118T1535/e_headroom_after_D_prune.json)

17:01 最新實測 E 可用 68,661,731,328 bytes（63.95 GiB），距 96 GiB 尚差約 32.05 GiB。D 可用 37,012,230,144 bytes（34.47 GiB），保留 32 GiB 後有約 2.47 GiB 可供原 owner 配置。此時已累計 115 筆 E 回收收據，32,407,044,096 bytes；同期採集和其他原 owner 的實際寫入仍會使用可用量。原配置程序繼續報告 D 物理空間不足，兩個卷的保留門檻均生效。[最新兩卷容量](../artifacts/operations/performance_followup_20261118T1535/final_capacity.log) · [最新原 owner](../artifacts/operations/performance_followup_20261118T1535/e_headroom_final.json)

17:20 從原 owner 的掛載檢查再次同時核對 E guest 與 Windows backing。E 實際可供原資料卷使用 63.82 GiB，距 96 GiB 尚差 32.18 GiB。Windows E backing 可用約 392.06 GiB，目前瓶頸在 guest；D 依現有保留可配置 1.88 GiB。E 回收累計達 153 件、33,045,139,456 bytes。新增的寫入使淨容量再次小於採集正常保留，現有已驗證回收量不足以完成 96 GiB。[收尾實體容量](../artifacts/operations/performance_followup_20261118T1535/capacity_at_close.json) · [最新 E 回收收據](../artifacts/operations/performance_followup_20261118T1535/e_latest_owner.json)

Yahoo 固定來源修復為 101,500／101,514。14 張仍待來源證明，其中 7 張無已確認代碼，6 張尾碼代碼不在已驗證目錄，1 張同名但合約不同。10/18 與 10/23 完整索引在本地 D 正本及私有歷史路徑都缺失，反向收據目前未帶回本次 request identity。最後 close 獨有部分已由原輪處理 5,850 個名稱；剩餘 root 確認與現行 `signals.jsonl` 共用 inode 72470914、連結數 2、共用檔 141,390,216,969 bytes，原 owner 仍拒絕退休。[Yahoo 原表](../artifacts/data_quality/source_working_repair_2026-11-18/yahoo-legacy-daily-resolution.csv) · [備份查找](lab203_yahoo_inventory_lookup_2026-11-18.md)

16:55 再讀回 Yahoo 14 張，原內容 SHA 均一致。最後 close 的獨有部分有正式 D 提交收據，未完成部分依現行帳本引用保留。針對 E `restore/offline-candidates` 的 dry run 檢查 193 筆、0 筆可回收，193 筆都缺原租約所指的精確 D manifest。另在 Linux 根卷的管理快取有 5 筆 pin、0 筆可回收。[逐項舊資料讀回](../artifacts/operations/performance_followup_20261118T1535/legacy_followup_live.json) · [E 工作快取 dry run](../artifacts/operations/performance_followup_20261118T1535/e_gc_final_dry_run.log) · [根卷管理快取 dry run](../artifacts/operations/performance_followup_20261118T1535/c_managed_cache_gc_dry_run.log)

## 測試

Bybit 範圍 23 項、Monitor 54 項、OpenBB 18 項、冷庫退休 195 項通過。另驗證實體重包祖先關聯和含底線的正式名稱。相鄰的台股 preopen 契約測試一項與 OKX 假客戶端缺少 `candle_route_activity` 三項仍失敗，都已保留。[相鄰失敗](../artifacts/operations/performance_followup_20261118T1535/known_adjacent_regressions.log)
