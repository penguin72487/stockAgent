# 2026-11-15 續行：Windows CPU 歸因、待辦與恢復退步

沿用 `performance-legacy-upgrade-20261114`；前輪結果見
[實測報告](performance_kernel_followup_results_2026-11-15.md)。本輪先修正歸因與
比較分母，再減少必要輸入以外的運算與重寫，不加 CPU/RAM/I/O 上限。

1. 解析已成功的 46.836 秒 WPR 符號輸出，區分 stackwalk 的取樣成本、查詢
   counter 的成本、實際檔案系統／虛擬化工作。補採 Hyper-V physical logical
   processor 與 root/guest counters，不能將 root Processor 的 100% 直接稱為
   實體 CPU 全滿。舊採樣時窗與目前狀態分開。
2. 固定現在的 source baseline 與完整輸入。原 `burst` 是單一檔案連續替換
   24 次加兩個 provider 各一筆待辦更新，不是 1,000 筆待辦批次；本輪保留
   舊標籤錯誤證據，增加真正 `queue` 模式，不能混用兩種分母。
3. 先測 source observer 恢復、writer 與完整 producer/readback。恢復時仍
   重新建立 event coverage 並校驗來源；研究重用已校驗索引，避免刪掉整個
   SQLite 索引再插回。列／proof 損壞、移除、新增、替換、規則改動與中途
   失敗均需語義測試，成功後才評估原生採用。
4. 常態變動合併同一批事件的重複工作，保留來源變動失效、schema/stat/date
   及完整公開值的驗證。ABBA 記錄包含 writer/observer 的整輪 wall/CPU/I/O、
   RSS、索引配置與 cold/recovery；不把減少測試驗證工作當 production 加速。
5. WSL 快取分成應用 heap、檔案頁與 metadata；先定位真正讀寫者，再針對
   已完成且不用再讀的 owner 自有緩衝或檔案生命週期處理。不做全域 drop_caches，
   不縮小 RAM 上限，不以重讀磁碟換低 RAM 數字。沿原升級／退休隊列核對
   新進度、固定 reader pins、剩餘內容及 WSL／Windows 實體空間。

證據目錄：`artifacts/operations/performance_batch_recovery_20261115T1427/`。
Windows 物理 CPU 的計數器語義依
[Microsoft Hyper-V configuration](https://learn.microsoft.com/en-us/windows-server/administration/performance-tuning/role/hyper-v-server/configuration)。

續行至 11 月 16 日的實測發現與先測項目：OpenBB 18 個變動 task ID 的計數
查詢耗時 531.971 秒；實際 query plan 使用 active/status scheduling index，
所以增量參數仍導致全成功群組遍歷。先以 20,000 筆 rowid／WITHOUT ROWID
資料重現，使用 SQLite progress handler 驗證物理指令量，再將已驗證的既有
task_id 主鍵綁進增量 SELECT。保持 journal、aggregate、來源 predicate、
持久化格式與索引集合不變；另外做 100,000 筆 ABBA、完整結果寫出／讀回及
獨立 SQL oracle，最後沿原 systemd owner 驗收。原生有變動／無變動、observer
同期工作與一次性 code 指紋失效分開記錄。
