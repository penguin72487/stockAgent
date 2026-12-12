# 11/28：當沖未套用候選的回收查核、分鐘清冊事件重放

本輪只處理先前列出的五個候選，以及原資料監控快照服務。操作與驗收使用台北時間。證據位於 [本次私有作業目錄](../artifacts/operations/wsl-repair-monitor-20261128.fkIqqu/)；正式模擬帳本、交易規則及下載器資料不改寫。

## 五個回收候選

用原回復作業的 `application.json` 驗證 exact 路徑、原始收據 SHA、先前盤點的 inode、同一 ext4、`blocked_not_applied` 和 `live_ledger_replaced=false`。讀取每個目錄的完整 metadata 清冊，做 canonical 服務、運行中設定與程序（含 FD／mmap）查核。詳細檔案量、引用及 journal head 在 [逐件預檢](../artifacts/operations/wsl-repair-monitor-20261128.fkIqqu/candidate-preflight.json)。

| 驗證候選尾碼 | 檔數 | 可釋放的檔案配置量，尚未釋放 | 原收據阻擋 |
| --- | ---: | ---: | --- |
| `f0s0v94t` | 157,075 | 78,797,287,424 B | 複製中來源變動；候選訊號 head 未綁到候選 inode |
| `no51asd_` | 150,887 | 72,952,635,392 B | Discord 有在途╱未知工作；做過合成，未交換 |
| `qy3h6ihd` | 150,882 | 72,944,332,800 B | 1 億模式維持帳戶錨點不符；未交換 |
| `ta_tw_40` | 150,882 | 72,943,005,696 B | 同上；獨立的候選 inode |
| `ot1oooxu` | 508 | 12,890,034,176 B | Windows backing headroom 未確認、複製中止；缺候選訊號 head |
| **合計** | **610,234** | **310,527,295,488 B** | 非「已回收」 |

在該次觀測沒有發現引用、跨卷或不支援的成員。先前 310.67 GB 為子樹（含目錄等）刻度；本表為當次核對的正規檔案最後連結配置量，不混入目錄配置。既有 `retire_local_offline_artifacts inventory` 對這些限用 `live` 路徑拒絕入列。現行帳本 revision 580277 的本機提交 fence 通過（12 journals、3 projections），**不是具有相同歷史／狀態的獨立還原**。之後實作原隔離重啟稽核，結果為 `paper commit changed during independent restore audit`，未確認同一世代，未更動正式服務。11/27 22:50 正式封存收據是 `waiting_terminal_proof`，八組有缺平倉時鐘或同交易日委託簿；先前獨立 D 還原只覆蓋固定的舊訊號前綴。沒有新的固定完整還原／正式回收收據，不重命名、不隔離、不 unlink、不啟動離線 VHDX 壓縮，本次可歸因的 WSL、Windows C 釋出皆為 **0 B**。

下一步是讓原帳務 owner 取得缺少的終態並驗證固定全帳本副本，或以現有支援的獨立保全程序封存指定候選的精確原值；完成 envelope、配置規則、恢復、共享鎖與精確退役資格審查後才執行。僅有在用帳本可讀或「候選未上架」不能代替復原證明。

Windows 原生 `GetCompressedFileSizeW` 09:21 和 09:35 讀到 Ubuntu 的 VHDX 實配皆為 **3,086,614,528,000 B**。09:35 Windows C 可用為 72,583,000,064 B；可用量會受其他工作影響，不當作本次釋出量。最後重新核對五個目錄，裝置與 inode 均仍存在。

## 分鐘清冊問題

11/28 的當前重現：09:05 原程式從 FinMind complement 第 1,259,193 個游標起讀取 331,593 筆事件（主要是台股／期貨分鐘及美股分鐘），分鐘清冊花 243.04 秒，最後 `source event journal coverage lost`、回滾；09:15 新一輪仍從同一舊游標開始、耗時 333.15 秒又因同類 `source event journal gap` 回滾。前一輪報告的 425.04 秒為另一個早期慢樣本，不假設知道該輪所有來源鍵。舊路徑在個別 FinMind savepoint 回滾後仍確認全域 dates cursor，讓觀測器按共用 confirmed floor 裁剪了該帳號尚需的歷史；之後每輪既重做任務，又不能提交。

已隔離驗證的改動：

1. 只在兩個來源日期投影都持久提交後確認全域 dates；record／feature 的確認獨立，維持原資料、輸出與 30 秒排程。
2. 同一來源世代的舊游標若落在已由原 observer 三個消費者確認的裁剪邊界以前，先驗剩餘事件尾段，再只對受影響的已認證 scope 重核身分。確有變化的 payload 及原未完成工作才跑日期投影。確認邊界以後真有缺口／損毀就拒絕，不以全量重建冒充證明。
3. 任務 delta 保留完整游標鏈與貢獻雜湊；來源按 tuple 主鍵順序讀、私有 B-tree 按索引順序批次讀寫，不重寫同內容 head。這不減少實際新增任務數，不改全量來源 bootstrap 或費率。

隔離相關回歸 **406 passed**：包含同一 epoch 正常裁剪、一個 payload 變化而其餘不重算、保留尾段缺事件拒絕、事件交易、原公開 handler 與 cache。A/B 固定同一 production 刷新前的 3.12 GB 私有索引，以及 1,259,193 → 1,590,790 的 FinMind 原始事件與完整變動鍵快照；僅隔離副本可寫。

### 固定輸入的任務層 A/B

| 331,597 事件、328,416 個相異主鍵 | 舊 | 新 |
| --- | ---: | ---: |
| 任務增量、聚合、SQLite FULL 提交 wall | 142.48 秒 | 123.07 秒 |
| CPU | 114.97 秒 | 100.84 秒 |
| 程序讀取量 `rchar` | 7.79 GB | 3.58 GB |
| 程序寫出量 `wchar` | 4.80 GB | 3.18 GB |

原始資料、所有變動鍵的獨立讀回、統計 SHA 及四個認證根一致（[舊](../artifacts/operations/wsl-repair-monitor-20261128.fkIqqu/fixed-delta-baseline.json)、[新](../artifacts/operations/wsl-repair-monitor-20261128.fkIqqu/fixed-delta-candidate.json)）。兩個量測程序皆生成讀回收據；收尾的 shell `jq` 表達式跳脫錯誤另留原失敗紀錄，改以獨立驗證執行，不重跑資料以掩蓋錯誤。這是相同原生輸入與種子的 tmpfs 任務層對照，不是 Windows 物理 I/O 或整個分鐘清冊端到端時間。

固定測速索引 SHA-256 為 `c2fc0941f39866a370e0cb725b5ef9503ebeafb8f317b3c67bbef2945f6d36cf`。A/B 後移除本次建立的 3.12 GB tmpfs 索引；三份只讀來源擷取改保留 gzip 檔，逐份解壓 SHA 相同才移除用於本次測速的 JSON 暫存原件。不計入五個候選的 ext4／Windows 回收數。

### 正式發布

09:27:07，在原 oneshot 自然結束後，以精確程式碼比對載入已通過測試的四個檔案，保留原 30 秒計時器。沒有重啟當沖、Discord、來源觀測器或 WSL。正式 checkout 另通過 37 個重測。發布後最早幾個週期是 `retained_observer_unavailable`，不能當作分鐘清冊完成。09:28:43 開始的輪次已有實際新版 FinMind 路徑取樣。

09:28:43 的正式補進度輪次在 09:37 完成。分鐘清冊 **443.66 秒**、快照整體 **528.01 秒**，含一次性重資格與 scope barrier，**並未把首次補進度壓到 425 秒以下**。兩個 FinMind 投影皆成功；complement 實際提交並由原 queue ACK 1,259,193 → 1,590,819，共 331,626 筆事件。觀測器重核兩個 scope 合計 67,948 個身分；只有 3,284 個 payload 進入日期查核（變動或原待處理）。三個共享事件消費者在這次耐久提交後才確認，cutoff 2,805,872。這與先前跑 243／333 秒後回滾的舊輪次是不同結果，不將它們混成同工作量的節省倍數。

本機 member summary HTTP 200 讀回新發布時間 09:37:12，但整體 health 仍為 `degraded`；不能用路由可達或兩個 FinMind 日期投影成功推定所有來源健康。

09:40 再讀，complement 的已提交游標及 queue ACK 仍為 1,590,819，來源上限 1,590,843，只剩 **24 筆後來事件**；舊積欠沒有重跑。下一階段須另計上游觀測可用性；遇 `retained_source_head_advanced`／`retained_observer_unavailable` 的週期照原契約保留上次證明，不列入分鐘清冊速度樣本。
