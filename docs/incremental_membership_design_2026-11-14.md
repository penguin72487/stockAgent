# 持續新增來源的增量更新

本次以使用者要求為準：新增、刪除、改名、換 owner、跨過數個來源世代，都不能因「成員不完全相同」而自動重算全庫。不使用資源佔用上限。保留來源、失敗紀錄與原服務執行者。

## 因果分層與盤點

| 層 | 現有失效條件 | 正確的增量單位與驗證 |
| --- | --- | --- |
| Monitor 檔案發現／身分 | 成員 hash 改變、quick index 缺失，重新列舉與 stat | 成員變更與值變更分開；沒有連續事件覆蓋時仍不能聲稱免掃描 |
| Monitor footer／metadata | 新 footer、schema、完整 header 解碼 | 原 SQLite 分區 cache 與內容定址 stats；保留來源身分驗證 |
| Monitor 特徵統計 | 前一世代不緊鄰、owner 轉移、舊成員無法重建 | 每 owner 的 stats 區塊多重集合；對區塊 multiplicity 做正負差分，不依賴相鄰 cache 世代 |
| Monitor 特徵物件 | 一個物件損壞即停用全部重用；整份程式 hash 失效 | 只修復受影響 owner；統計 ABI 與公開格式 ABI 分離 |
| Monitor 公開資料 | `files_total` 等 owner 共用值重複在每列；完整 JSON 重寫 | 共用 context 與欄位事實分離、SQLite 版本化事實、小型原子 descriptor；舊格式輸出有輸出位元組下界 |
| 日期 census | 新成員、cache 換版、union 全量解壓 | 日期 reference counts；刪檔不能從 OR bitmap 直接相減；來源 coverage 不足保留 unknown |
| OpenBB task／來源 | task 變更、journal gap、每日過期退回完整 SQL | 交易內 OLD/NEW contribution 或完整前後值 journal；完整覆蓋證明不能以 TTL 代替 |
| OpenBB footer／view | schema 能力、完整身分探測、定期完整 catalog | 每來源與群組的可失效證明；未知型別保留正確 reader，明列實際遍歷成本 |
| FinLab SDK／歷史輸出 | 上游缺 recent／hash 不符、完整表寫出 | 上游只提供完整回應時無法憑空還原差分；與本地監控重算分開計量，不移除 source check |

## 實作與測試順序

1. 先保存 Git／來源基線，寫新增、刪除、修改、schema／型別改變、owner 轉移、多世代跳躍與損壞測試。
2. 特徵統計以唯一 stats 區塊和 schema 內容為 key。每 owner 保存區塊 multiplicity 與欄位 sufficient statistics。刪除先扣舊 contribution，新增再加新 contribution；Python 整數保留精度。相同區塊不重讀 non-null vector。
3. 既有來源驗證先完成，才可更新統計／公開物件。資料庫 transaction 回滾保護中斷；物件先寫、manifest 最後原子切換。跨世代比較目前多重集合，不要求出版者剛好讀到前一個 cache。
4. 將全庫物件恢復改為 owner 局部恢復。首次新 owner 建立索引的成本為新輸入量；不得把重新掃遍歷史的工作改名為增量。統計狀態損壞必須留下明確恢復證據。
5. 使用原完整實作作為**隔離測試 oracle**，逐列比較值、null、型別、bounds、metadata 和 row order。全量 oracle 不進入正式自動回退路徑。
6. 完整工作流測速包含讀取、差分、發布與獨立讀回；同時保存 wall、CPU、讀寫量、負向結果。核心問題未實作／未部署前不宣稱已消除。

## 發布與恢復證明

數學輸入根綁定 schema、stats 內容與區塊 multiplicity，不能只用檔案身分根判斷統計相同。每次數學狀態提交，同一交易保存待發布欄位名稱與其校驗根；公開 SQL 交易提交後，才確認這批差分。中間失敗或來源再次改變，重試仍能讀到累積差分。待發索引損壞只從受影響 owner 的欄位索引重建公開投影，不重新歸約所有 null vectors。

公開資料庫的欄位事實採 MVCC 世代，owner 共用 metadata 每代各存一份。讀取者先固定小型 descriptor，再在唯讀 SQL 交易內讀該代資料；發布者提交資料庫並驗證 preview 後，最後原子切換 descriptor。原 hardened gateway 沒有寫入權限，短生命週期 writer 須保留 WAL／SHM sidecars；維持 FULL 同步與自動 checkpoint。只按過期版本索引回收歷史，不掃所有現行欄位。

相容部署順序為：凍結且測試讀取端、採用並驗證實際 gateway namespace、安裝原 Monitor 的格式設定，讓原 timer 下一輪採用。完整 JSON 僅保留明確要求的匯出與隔離 oracle。缺少增量證明時保留上一個可驗證世代並報告 repair_required／deferred，不靜默全庫重算，也不把舊資料標示為最新。

## 不能省略的資訊下界

新欄位向量有 k 個實際變動值時，至少須讀取這 k 個值。完整舊格式 JSON 有 B 個輸出位元組時，產出它至少須寫 B 位元組。缺失的初始狀態、被截斷的事件或未納管 writer 不能產生「沒有變更」的證明；應修復受影響分區並明示 coverage，而非靜默執行全庫工作或宣稱資料最新。

實作結果與尚未移除的全量路徑另記於本次測速收據；本文件是設計，不是完成宣告。
