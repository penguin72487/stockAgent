# 2026-11-15：首次登錄、writer 與索引常駐成本優化

接續 `performance-legacy-upgrade-20261114`，保留上輪原生 OpenBB 首次登錄 1,451.300 秒／773.388 CPU 秒及暖流程 14.889 秒的完整證據。本輪先凍結當前軟體，使用隔離候選建立反例及 A/B；原下載、交易、訓練 owner 沿用，不以 CPU/RAM/I/O ceiling、降低優先級或清空快取改善數字。

## 清冊與測試設計

| 成本 | 要減少的實際工作 | 實作前測試／驗收 |
| --- | --- | --- |
| OpenBB 首次成員登錄 | 普通列先批次寫入，認證樹各祖先只建立一次；避免對每個 path 分別改寫整條祖先 | 冷／暖、成員新增刪除／換 path、rollback、部分提交恢復；全部 contribution、root、footer／SQL／status 差分，首次 proof node writes 隨實際節點數成長 |
| writer capture CPU | 檢查 SQLite VM 的重複 key 編碼、同 PK 更新仍執行的空分支；既有 UPDATE OF 本身不算新改善 | 原生 table/index schema 的生成資料，ABBA 重複，insert/delete/PK move、正值／非正值、same values、reschedule；journal token chain、key binding、回滾與移轉連續性維持 |
| 私有索引空間 | 大型 proof node 用可無損還原的儲存 codec，canonical digest/ABI 保持；評估 task key/digest 的 binary 表示，不壓縮約 36-byte 小 body | 混合舊新讀取、每個原始 node/hash 值相等、損壞拒絕、交易中斷；包含編解碼 CPU、完整 owner 與公開讀回。舊 cache 原件保留，active index 空間與仍保留的備份分列 |
| observer RSS／啟動 | 移除沒有依賴者的 dictionary entry（原值為共用空 tuple）、一般 file 的單成員 watch set；同一批來源的重複 directory watch/identity 工作 | hardlink、多 alias、目錄替換、symlink、queue loss、IN_IGNORED、mmap/mprotect、process FD 與 restart；真實 actor 全生命週期、idle/busy CPU、RSS、cgroup anon/file/kernel 與 watch 數 |

## 量測與採用

1. 保存 native unit/ancestor cgroup、actor 身分、索引大小、實際記憶體與既有 writer；先測成本，未證實的 reschedule 歸因不沿用。
2. 先 red，再在隔離候選實作；沿用上一輪完整 Monitor/OpenBB benchmark，保留 writer、imports、常駐 actor、durable publication、完整指定讀回及 oracle。
3. 對首次登錄另外做 native-sized contribution/scope replay；它是明確子流程，不冒充 7.3M source tasks 與全部 payload 的完整原生 compaction。完整工程工作流另行量測，失敗與退步均保留。
4. 私有 codec／layout 的交接先備份、全值校驗與 capacity admission。需要更換 actor 時只做一次已驗證版本的 canonical re-enrollment；等原 publisher 完成，保留來源資料、原 writer 與舊 cache，檢查真正有效的 unit 參數。
5. capture hook 若變動，僅允許精確已知的舊→新契約交接；不能把未知 trigger/schema 當正常來源。原 collector 必須使用相容實作，沿既有 idle reload owner 交接，不強制中斷進行中的 provider call。
6. 原生持續變動來源的前後觀察與固定 fixture A/B 分列。若 rollout、冷 CPU、writer 或常駐成本仍有退步，明列限制；不宣稱達到計算極限。

證據根目錄：`artifacts/operations/incremental_costs_20261115/`。本輪不授權刪除 raw、舊-only 資料或未驗收的 cache 原件。
