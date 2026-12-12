# lab203：E 舊物件精確來源查找

由原 owner 讀取 `tools/storage-orphan-source-lookup-20261114-v1/`，先依原
`verify_backup_delivery` 核對 READY、envelope 與 handoff manifest。封包只含
固定物件 SHA／長度／原 CAS 名稱與本文件，不含新聞原文或其他資料負載。

固定查詢在
`artifacts/operations/storage-single-authority-20261025/staged-object-source-lookup-20261114-v1.json`。
其 `identity_sha256`、producer／receiver／repository 三項配對身分、全體
`objects` 都必須原樣綁定。這 276 個物件仍保留在 Penguin E；來源查找不阻塞
其他資料集，也沒有要求啟動已取消的 Vast 驗證服務或恢復暫停的來源複寫。

請先以既有 NAS metadata／recovery index、原始 manifest 與 inventory 做 SHA、
長度、relpath 交集。由原 owner 在可續跑、有界時段取得必要固定 Restic snapshot
的 metadata；不要取任意 latest 或把逾時當不存在。此階段不要求完整解壓、
原始大資料轉回或原 NAS prune，也不要刪除 lab203 舊包、清除 pins 或改記帳。

回覆使用原反向回執資料夾，檔名
`lab203-staged-object-sources-v1-<identity_sha256>.json`。
契約 `stockagent.lab203_staged_object_sources.v1`，以下欄位：

- `request_identity_sha256`：固定查詢 identity。
- `paired_producer_device_id`、`paired_receiver_device_id`、`repository_id`：查詢原配對。
- `not_NAS_or_recovery_ACK: true`、`deletion_authorized: false`。
- `manifests`：去重的 manifest 清單；每筆有 `manifest_sha256`、`raw_base64`
  （原始 JSON bytes 的 base64，不重序列化）及 `nas_snapshot_id`（64 位完整 snapshot ID）。
- `source_records`：查詢全體 276 個物件各一筆，原樣 `sha256`／`bytes`／`relative`；
  `state` 為 `matched` 或 `unresolved`。matched 另帶上述 `manifest_sha256`；
  manifest 必須真的引用相同 SHA、長度與 relpath。未解項目保留搜尋範圍與原因，
  不以候選來源、檔名前綴或同 envelope 其他成員當作 release 證明。
- `observed_at_utc`、已查範圍／續跑游標，及去除 `identity_sha256` 後依既有
  backup envelope canonical identity 計算的 `identity_sha256`。

Penguin 的原 `stockagent-staged-cold-attribution.timer` 每分鐘沿既有 owner
檢查回執；只有完整配對、清冊與原始 manifest 雜湊都吻合才加入來源關聯。
回覆是來源 metadata 證據，仍不是 NAS 獨立讀回、完整 release 重建或刪除授權。
