# Yahoo 日行情舊備份查找

這是 `storage-yahoo-history-lookup-20261117-v1` 的續件。Penguin 已從 DuckLake 固定
清冊讀回 10/18 與 10/23 兩個原 manifest，逐一核對其長度、SHA-256 和資料集身分。
同包的 `yahoo-inventory-lookup-request.json` 可直接定位各版的原始索引物件，兩件
共 5,503,006 bytes。11/07 的索引已驗證，17 個名稱都是同一組已知損壞 SHA。

1. 用原 lab203 驗證器讀回此控制包封套和 READY，並核對既有 producer、receiver、
   repository、上一份請求 identity 及本次 `parent_request_identity_sha256`。
2. 使用原 NAS reader 依 `inventory.relpath`／`inventory.sha256` 查已驗收的 immutable
   archive。若在原 Restic 資料庫查找，只使用現有配對的私有設定和固定 snapshot／索引。
   manifest 的 snapshot 提供版本身分，索引物件可能封存於另一批次，應記錄實際來源。
3. 先比對索引物件原長度和壓縮 bytes 的 SHA，再以原 packed inventory validator
   確認完整清冊，核對請求中的 17 個精確名稱。候選須填舊 SHA、長度、原邏輯路徑、
   原 manifest SHA、儲存物件 descriptor 與實際 NAS snapshot 或 archive 識別。
4. 兩版查完後，沿既有反向 receipts 通道傳回小型 JSON，包含本次 request identity、
   實際讀回範圍及 `candidate_found`、`same_damaged_bytes`、`not_found_in_checked_scope`
   或 `not_checked`。有不同 SHA 的候選時，接續安排原資料讀回及 Parquet 完整核對。

本次封套供原 owner 查找，維持私有證據與原封存。清冊收據只表明查找範圍和結果，
資料修復驗收另須原始 Parquet 完整讀回、schema、粒度、標的身分與來源時間證明。
