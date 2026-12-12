# 收盤回滾候選分區封存（2026-11-15）

沿用 `storage-single-authority-20261025` 與原 offline candidate owner。先固定清冊及引用，
再實作同一來源中的精確選取；247 個未確認物件保留，不處理 lab203。

## 現況及計畫

候選 `service_data/live/official-close-settlement-atvdxj97` 有 45,588 個名稱與現行
`tw_day_trade_simulation` 共用 inode；另有 5,851 個獨立原檔，合計 10,440,760,981 bytes。
原 `.download.lock` 是零長度控制檔，另計。共用名稱不是獨立備份，不能把其
137.90 GiB logical bytes 計為可釋放空間。

原收盤收據另指向 E 的 `paper-ledger-recovery-v1/close-m1swn0yp/before-image`，
這是當時的獨立救援封包，與今日仍跟著現行檔變動的硬連結視圖不同。本輪保留該救援來源。

1. 完整清點來源名稱、inode、nlink 與現行對應名稱；查原服務、研究／救援與程序引用。
2. 固定只含獨立 regular files 與必要祖先目錄的索引。原收盤收據及鎖保留在 C。
   索引明確標為部分來源，不將共用檔的內容當成已封存或完整歷史還原。
3. 延伸原 indexed archive／journalled retirement 的**明確選取合約**；預設完整來源
   檢查保持不變，選取只限這個已登錄 root、收據 SHA 與資料集。每個選中檔仍核對
   完整 SHA、generation、nlink=1、來源引用與 D 安裝，未選中的名稱完全不動。
4. C 直接循序封裝至 E，同資料集一包；原 D writer 發布後建立固定 pin。
   用原 retirement journal 回收選中的 C 名稱，再清理 E 暫存包。
5. 原按需 reader 還原選中資料至 E，保留原相對路徑並明示 partial scope。
   C 留部分交接描述；原完整候選繼續保留共用引用，不宣稱完整回滾已還原。
6. 原分鐘 timer 自動接續；網頁分列獨立檔封存與共用檔保留，顯示各階段、
   計量、阻塞及有實測依據的 ETA。

驗收包含：固定選取不能擴張、共享檔變動不阻塞獨立檔封存、選中檔新增硬連結／
內容變動即拒絕、引用重新出現即保留、中斷續跑、D 交接與部分按需還原。
原始盤點及後續證據：`artifacts/data_quality/rollback_candidate_partition_20261115/`。

## 實際結果（2026-11-15 22:50，台北）

| 項目 | 實測結果 |
| --- | ---: |
| 本批回收的 C 原檔 | 5,850 檔 |
| 回收的原檔 logical bytes | 10,438,231,550 |
| 回收的配置塊 | 10,449,514,496 bytes，約 **9.73 GiB** |
| D 新封包 | 431,872,595 bytes，約 **411.87 MiB**，另有索引 |
| 仍保留的共用檔名 | **45,588** |
| 共用檔名與現行服務的 inode／nlink 複核差異 | **0** |
| 選中原檔在 C 的殘留 | **0** |

回收後，C 候選中的獨立檔只剩零長度 `.download.lock`、原 `receipt.json`
（2,529,431 bytes）及 `COLD_SOURCE_PARTIAL.json`（1,223 bytes）。
其他原檔仍是現行服務的硬連結；它們不是另一份 137.90 GiB 的實體副本。
E 的本批暫存封包已清理，固定來源索引與交易 journal 保留。

與原 E 救援清冊交叉核對：5,836 個選中原檔 SHA 相同，另有 14 個不在原清冊的
檔案，全部保存在新 D 封包；沒有不同值被覆蓋。原救援封包與清冊保留，
本次只重新確認其身分／大小，未重做整份救援封包的 payload 驗證。

新 D 固定版本為
`93c4cd9fb151933ec3d91ad556fdfc32139d4ab84fc1be1d3430e1a9a9736a3b`。
實際讀回 D 中的 `receipt.json`，核對壓縮物件及原檔 SHA 均相符；
沒有建立完整 raw 解壓樹，也沒有宣稱整份回滾或 NAS 還原驗收。

## 自動化與讀取

沿原 `stockagent-offline-replay-pair-migration.timer` 每分鐘檢查；
已完成的選取不重封裝，共用現行資料是正常延後而非 worker 失敗。
若後來不再共用，剩餘來源仍須連同這份固定部分版本交接，不能把只剩一部分的
C 目錄稱為完整歷史來源。原始完整回滾另使用收據指定的獨立救援來源。

只需這批獨立舊檔時，原按需入口還原至 E，回傳明確的 partial scope：

```bash
nsenter -t 1 -m -- /bin/bash -c 'cd /root/stockAgent; source scripts/runtime_env.sh; run_fintech_python scripts/run_offline_replay_pair_migration.py --restore offline-candidate-close-independent-20261112'
```

SHA 索引沿用原雜湊流程；每完成 256 筆，或在完成一檔時距前次提交已達 2 秒，就提交 metadata，
中斷只會重算未提交的尾段，最後完整提交與 checkpoint 完成後才能封裝及回收。
選取索引使用 WAL，減少小檔逐筆 journal 重寫。未選中子項的修改不再被誤判為
獨立檔內容變動；必要父目錄仍固定 inode、device、type/mode 與 owner，
選中檔的 SHA 與完整 generation 檢查不放寬。

驗收：**833 項相關測試通過**；公開頁面桌面／手機無 JavaScript 錯誤或水平溢出。
候選觀測時間實際由 22:58:13 前進至 22:59:11，維持分鐘更新；
頁面分列「獨立舊檔完成」及「共用現行資料保留」，六階段與估計／實際完成時間各自顯示。
247 個未確認物件未動，本輪未操作 lab203。
