# C 舊候選按資料集封存與讀取交接（2026-11-15）

本輪沿用 `storage-single-authority-20261025`、原 offline replay owner 與分鐘觀測器。
247 個來源未確認物件保留；不操作 lab203，不啟用已暫停的來源複寫。

## 計畫與驗收

1. 固定三份候選的根 inode、完成收據 SHA、檔案清冊與硬連結範圍。
   每次封裝及退休前重新檢查服務、研究／救援設定、程序 FD／mmap 引用。
2. 優先處理無硬連結的 recovery candidate 及 MGDA addition；official-close
   rollback 的硬連結必須證明全部在該資料集內，否則保留並顯示原因。
3. C 原檔直接循序讀入 E 的資料集封包與索引，不額外複製完整未壓縮工作樹。
   沿既有 SHA、來源 generation、容量租約與 D 單一寫入 owner；封裝完成才發布 D。
4. 發布後固定可供保留器識別的版本 pin；按需讀取沿原 materialized cache 還原至 E，
   不追隨 moving latest、不退回 C。原 C 目錄保留鎖與明確的讀取交接描述。
5. 原 journalled retirement 逐批回收 C 名稱，內部硬連結只計一次實體回收；
   每批重查固定 D 安裝 generation 及引用。中斷重跑保留同一 journal。
6. 原 timer 自動接續其他候選；網站區分來源 SHA、E 封裝、D 發布、讀取交接、
   C 回收與 E 清理。未取得該階段速率時明示未估算，不以分鐘輪詢時間冒充完成時間。

初次 metadata 觀測（非資料內容驗收）：

| 資料夾 | 檔數 | logical bytes | 硬連結 |
| --- | ---: | ---: | --- |
| `official-close-settlement-atvdxj97` | 51,439 | 158,512,657,010 | 45,588 個名稱 nlink=2；另查完整範圍 |
| `tw_day_trade_simulation.recovery-20261111.candidate` | 7,599 | 134,678,195,146 | 無 |
| `tw_day_trade_unit_mgda_2m_20261103.addition.av7q5_3p` | 3,887 | 121,368,589,038 | 無 |

本表的 logical bytes 不能直接當作釋放空間，硬連結名稱可能共用 inode。
現行服務帳本、未確認物件與救援 hold 不因這份計畫而取得刪除授權。
測試、實際進度與回收證據寫入同目錄報告及
`artifacts/data_quality/c_old_candidate_handoff_20261115/`。

## 已釐清的現況與實作

- 45,588 個硬連結全部找到另一個名稱，位於現行
  `service_data/live/tw_day_trade_simulation`。共用內容為
  **148,071,896,029 bytes（137.90 GiB）**；候選另有約 9.72 GiB 獨有內容。
  完整候選尚未取得無服務引用的條件，整份保留，其他兩份獨立候選繼續。
- 原 replay owner 登錄三個精確 inode／收據 SHA。原 journalled retirement
  處理單來源及資料集內的硬連結，不允許跨資料集硬連結；不是擴大 rm 範圍。
- `admission-audit.json` 是獨立的唯讀前置觀察，不覆蓋正在執行的交易狀態。
  網站可在前一份仍封裝時，顯示後續候選的容量和已知阻塞。
- 固定版本 pin 位於原 retention registry。原 materialized cache 增加寫入 admission
  context：在同一個 cache lock 內決定是否需要配置，避免 READY 與回收競態。
  已存在的 READY 命中只續租，不再重讀整份 raw；明確驗證選項仍可全檔核對。
  E 預設一天租約，原 migration timer 經原 cache owner 回收過期且未使用的副本。
- 原 timer 為 60 秒；網站也每分鐘重新觀測。六階段進度分開，SHA／壓縮／傳輸
  使用位元組速度，不將大型單檔當成平均小檔；未量測階段不捏造 ETA。

按需讀取已完成候選（在 PID 1 的正式 E mount namespace 執行）：

```bash
nsenter -t 1 -m -- /bin/bash -c 'cd /root/stockAgent; source scripts/runtime_env.sh; run_fintech_python scripts/run_offline_replay_pair_migration.py --restore offline-candidate-recovery-20261111'
```

回傳的 `target` 位於 E 的 `restore/offline-candidates`；呼叫者只使用該固定版本。
`--verify-existing` 額外要求完整核對已有 E 工作副本，不是一般 cache hit 的預設。
未完成候選不會用半份 C 或 moving latest 假裝成功。

## 效能量測與適用範圍

實際候選 256 MiB 固定片段，4／8／12／12／8／4 工作緒順序測試，
每次解碼與完整 SHA 一致，壓縮位元組數相同：
4 個平均約 374 MiB/s，8 個約 512 MiB/s，12 個約 511 MiB/s。
這是壓縮子步驟，不是完整遷移加速倍數。這批候選的後續工作使用最多 8 個，
仍依觀測 CPU／記憶體裁減；其他 caller 保留原預設 4 個。正在寫入的封包不打斷。

本機另量測 E 掛載檢查約 5–7 ms，D 掛載與 private authority 合計約 0.61–0.69 s。
原程式在 C→E 階段每 5 秒也做 D 檢查，會讓壓縮等待與此階段無關的 HDD metadata。
已把 D 完整檢查放回 D 寫入及 C 回收階段；C→E 仍檢查來源 generation、E UUID、
容量與當沖優先權。新設定沿原 owner 的下一次工作採用。

完整頁面既有回歸在無關的冷庫政策文字斷言中提前失敗，未稱整頁全驗收。
這次另用真實公開頁面驗證三個候選、六階段、桌面／手機無水平溢出及分鐘更新；
瀏覽器無 JavaScript 錯誤，實際觀測時間從 18:07:14 前進至 18:08:12。

## 實際完成與剩餘範圍

11/15 18:32（台北）兩份獨立候選已全部完成六階段：

| 資料集 | 原始 logical bytes | D 封包 bytes（另有小型索引） | 回收 C 檔數 | 原檔 allocated bytes |
| --- | ---: | ---: | ---: | ---: |
| `offline-candidate-recovery-20261111` | 134,678,195,146 | 3,882,628,747 | 7,599 | 134,695,350,272 |
| `offline-candidate-mgda-addition-20261103` | 121,368,589,038 | 3,504,301,067 | 3,887 | 121,380,200,448 |

合計回收 **11,486 檔、238.49 GiB 配置塊**，D 封包合計 **6.88 GiB**。
兩個 C 原路徑重新逐檔檢查後，只剩 `.download.lock` 與 `COLD_SOURCE.json`，
原始 payload 已無殘留；空目錄與控制證據保留。兩份 E 暫存封包已由原 owner 清理。
18:33 左右 WSL `statvfs` 可用約 **879.84 GiB**；這不是 Windows VHDX 已縮檔的聲明。

實際 D 讀取另外核對第一份 `rebuild_receipt.json` 的 3,396,503 bytes，
SHA 與原固定收據一致。這個有界讀取驗證了對應壓縮物件及指定原檔，
沒有展開完整 raw 工作樹，也不代表所有真實檔案都做過獨立解壓或 NAS 驗收。
按需整份還原已接原 D 原生 pack reader，先計入原檔與最大壓縮暫存所需 E 容量；
一般 READY 命中不重抓、不重新雜湊整份工作集。

本輪實際修復的接續問題：

- `/run` 重建後共用回收鎖不存在；原程式只開既有檔，導致 D 已發布卻無法回收。
  改為與原 artifact owner 相同的首次原子建立方式，核對 inode、owner、nlink，
  保留非阻塞 flock，不移除或替換既有鎖。已於第二份 SHA 檢查點停止原程序，
  原始 D 提交與 SQLite 索引保持，原服務載入修正後先完成第一份回收。
  原停止收據保留 `SIGTERM`，沒有改寫成成功。
- 排程優先處理已發布 D 的回收工作。共用現行帳本是正常延後（exit 75），
  不再標成 worker 失敗，也不阻塞其他資料集。
- 已知仍共用的帳本用兩個當前 inode 的相等性快速確認阻塞；只用來保留，
  不能用來授權刪除。若不再相等，仍回到完整來源清查與所有引用檢查。
- 原監控每分鐘獨立讀取這六份小型狀態與前置觀察，不再等深層 D 盤點完成。
  投影有固定 identity 與白名單，保留慢盤點自己的時鐘；不假裝其他資料也已更新。
  網頁前方顯示本批回收量和仍待處理的候選，詳細六階段可展開。

仍保留 `offline-candidate-close-20261112`（與現行帳本共用）及 247 個未確認物件。
前者待引用條件解除後原 timer 才能接續，沒有可誠實承諾的完成時間。
本輪沒有聯絡或操作 lab203。

最後驗收：**827 項相關測試通過**，JavaScript 語法檢查通過；公開頁面的
桌面與手機檢查無 JavaScript 錯誤、無水平溢出，前方顯示本批 238.49 GiB 回收量、
兩份完成與一份共用帳本阻塞。原監控的逐候選檢查時間實際由
18:36:11 前進至 18:37:11，與慢盤點的原時間分開。
已知阻塞的待機重試由約 18.2 秒／輪降至實測 1.16–1.50 秒／輪，
原 timer 維持啟用，exit 75 視為正常延後，不重建已完成封包。
最後公開 metadata 中 `staged_source_unresolved_objects=247`、
`staged_source_unresolved_bytes=55,357,416,101`；原整批歸屬統計的 276 包含其他狀態，
不得把兩個不同口徑混稱同一份未確認清冊。
