# 2026-11-14 全流程效能與舊資料升級執行計畫

## 目標與驗收

由使用者要求，先規劃、再實作：監測 CPU、RAM、GPU、磁碟容量與 I/O，
減少實際工作、解除可證明的阻塞，改善平行化與空間效率，沿原 owner 推進舊資料升級。
不以新增 CPU、RAM、I/O 佔用上限達成改善；不省略來源驗證、公開讀回或還原驗收。
「計算極限」必須有硬體及完整工作流證據，本計畫不預先宣稱達成。

遵守 [效能](agents/performance.md)、[Runtime](agents/runtime.md)、
[資料](agents/data.md)、[儲存](agents/storage.md) 合約，沿用
[原遷移計畫](storage_migration_execution_plan_2026-11-14.md) 與
[原遷移進度](storage_migration_progress_2026-11-14.md)。
原始測量放在 `artifacts/operations/performance_upgrade_20261114/`，
任務為 `performance-legacy-upgrade-20261114`。測量屬於當下工作集合，不能推算所有時段。

## 已固定的起點

- Linux 01:36:17–01:36:33：CPU busy 約 83–85%，iowait 約 2.9–3.8%。
  Binance、OKX、Bybit 分鐘更新各約 2.02、1.39、1.38 核心，合計約 4.8 核心；
  另有 FinMind、新聞、Monitor 與封存工作。完整區間 CPU 由增量計數計算，
  不使用 `ps` 的生命週期平均冒充當下負載。
- 每個 PID 保留啟動身分、CPU 秒、RSS、swap、讀寫量；RAM 另看 PSS、
  MemAvailable、page cache 與壓力，避免重複計算共享頁。
- 容量初測：C 約剩 145 GiB、D 約 548 GiB、E 實體約 867 GiB、
  E native 工作區約 437 GiB、WSL 根檔案系統約 667 GiB。
  WSL 虛擬可用量與 Windows 實體 backing 分開驗證。
- Windows 直接 interop 啟動失敗；沿已驗證 bridge 重試。未成功前，
  Windows CPU、RAM、實體磁碟逐程式歸因標為未知，不沿用昨天數字。
- 原封存完整清冊時鐘為 00:09:55：1,303 個主版本，1,266 新、35 舊、
  1 混合、1 無 head。後續 11 個固定封存已有原發布讀回；此分母不代表
  所有保留版本、NAS 接收或 payload 還原已完成。
- 已存在多份重疊未提交修改；逐檔檢查差異，不覆寫、不重設、不混入提交。

## 執行順序與通過條件

| 順序 | 原 owner／流程 | 從第一性原理減少的工作 | 實作與驗證 |
| --- | --- | --- | --- |
| 1 | 系統與原服務 | 先區分有效計算、等待、快取、交換與儲存層級 | 固定區間取樣；Windows／Linux 不相加；記錄時鐘、PID、失敗及完成數，沒有進度分母則不編造 ETA |
| 2 | 分鐘下載器共用路徑 | 對新增少量列避免重複完整日期解碼、排序與 tail 重寫 | 先取實際堆疊；選最高 CPU 熱點；固定真實輸入比對原值、null、dtype、日期、來源時鐘與完整更新交易；保留負向結果 |
| 3 | Monitor／公開投影 | header、唯一 stats、JSON、日期 audit 各需來源變更失效證明 | 以原來源身分／manifest 世代綁定重用；變更與不明狀態回退原驗證；不得以延長觀測間隔冒充減少工作 |
| 4 | 封存／placement／retirement | 重複命名空間掃描、鎖內準備、重複等待與飢餓 | 先讀原 owner／lease／進度；沿既有公平窗口與精確候選 cursor；獨立 E 準備可平行，D 磁碟讀寫由實測決定，不盲增並行 |
| 5 | 舊固定封存 | 在已有來源與不可變證明下轉換剩餘舊格式 | 原 repacker 的固定來源 SHA、manifest、讀回、退休收據逐項接續；不啟動第二個 publisher 或解除使用中的鎖 |
| 6 | 舊狀態、父版本與例外 | 來源 producer 改成新格式才不會持續產生舊版 | 逐類核對原 producer／引用鏈／一致性快照；固定副本可升級，live SQLite 使用原一致性 owner；缺件保留原身分並查找，不能製造資料 |
| 7 | 空間效率 | 消除已證明可回收的舊副本，保留可還原的最少必要位元組 | CAS 重用、自然資料集封裝與容量驅動波次；原退休 owner 檢查 pins、leases、process references、恢復證明後才回收；保留實體容量 admission |
| 8 | 實際接線與持續驗證 | 原服務必須真正採用已驗證程式 | 沿原 idle／timer 或正式 code release 採用；核對載入程式、完整一輪輸出與當前收據；針對改動驗證，不重複跑無關大型工作 |

## 舊格式的完整分類與依賴

00:09:55 清冊的 35 舊主版本：12 固定封存、6 父版本引用、13 原來源／一致性
狀態、2 原缺件、2 已授權測試回收；另有 1 混合、1 無 head。
原逐項分母在 `artifacts/data_quality/storage_migration_20261114/remaining_owner_plan.csv`。
固定封存已完成部分不得重做；其餘逐項追蹤原發布與退休證明。

父版本需要重新固定完整引用鏈及 reader 恢復驗收，不能直接重寫 head。
來源狀態需要由原 producer 取得一致性來源，不擴張 private provider 到 public。
原缺件需要來源查回或明確缺件處置，不能僅改格式標籤。
原來源備份暫停、lab203 只新增確認新格式、保留 NAS 舊版到當地驗收及 Vast
訓練不中斷等既有使用者要求持續有效。

## 測速、收斂與未完成判定

先跑有語義區別的 focused tests，再以固定來源做完整相關交易比較；
入選候選用平衡 A/B/B/A 或足以排除明顯回退的重複測量。
同時記 wall、CPU 秒、讀寫 bytes、記憶體、輸出 parity；環境競爭納入限制。
每次實作完成更新結果文件與原任務 evidence；不以微基準或 service active 宣稱全流程完成。

持續列出：已測／未測、候選／實際採用、主版本／保留舊版、來源缺件／不可觀測、
本機發布／NAS ACK／完整還原。只有缺件、相依引用與每個 owner 的驗收均解除後，
才能把「全部舊資料升級」標成完成。長期工作沿原 timer 接續，保留原進度與失敗證據。
