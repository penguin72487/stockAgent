# lab203 新封裝遷移：遠端保留舊版，Penguin 持續回收

這是使用者已授權的執行交接，不是資料接收、NAS ACK 或刪除證明。

使用者最新指示只要求 **lab203／NAS 的舊封裝**等完整遷移後再刪除。
**Penguin 不暫停本機搬移與回收**，仍沿原 owner 逐資料集邊遷移邊回收。
C 留服務及控制，E 負責工作與已登錄封存，D 保持資料集封裝。

## 固定政策

來源：`configs/data_sync/lab203_archive_format.json`。
政策的 canonical JSON identity（不是排版後檔案 bytes 的 SHA-256）：

`6e32ae4f7346404f0f7b1ec198b688ac1a53c9ce9e3683beba2060d45f373d87`

Penguin 原公開冷庫、私有冷庫及 DuckLake source-wave 管線只新增已確認
`source-dataset-v1` 的封裝。沿用原資料集／物件／manifest 身分、位置索引、
收據、研究 pins、隱私與來源授權，不整庫重傳；同內容共用原物件。
舊格式的孤立物件與歷史 metadata 補傳不再另外排入。code/config/SQL
備份維持原管線。已封閉的原傳輸及 ACK 繼續保留身分，不重新命名。

## 請 lab203 原 owner 執行

1. 核對此固定政策，確認既有 producer、receiver、repository 配對。
   新封裝沿原接收／NAS owner 增量接收，不新增第二個 backup owner。
2. 保留 lab203／NAS 已有的舊封裝、舊固定版本與原始回執；未完整遷移前
   不執行它們的 prune／刪除。請回報實際保留範圍及原排程如何套用政策。
   既有已驗收傳輸暫存的 GC 與 NAS 正式封存是不同層，不能把暫存回收
   當作刪除 NAS 舊封存，也不能用移動／忽略／改記帳假裝接收背壓消失。
3. 沿原 owner 更新 readiness、容量及鎖的真實觀測。來源先前看到的過期
   readiness 不是目前容量或鎖的證明；不強制 unlock，也不降低實體 reserve。
4. 依原 manifest／inventory 核對新封裝的固定成員、摘要、可解析性，完成
   原 NAS 配對驗收；採用政策本身不會替代任何逐批資料 ACK。
5. 建立有限、固定的遷移清冊與切換水位，列出每個舊資料集、完整新版本、
   對應 NAS ACK、尚缺的成員及保留引用。後續新下載另走增量，避免不斷變動
   的 latest 讓「完整遷移」永遠無法判定。
6. 全部固定清冊已驗收後，才由原遠端退休 owner 產生逐項刪除計畫；仍被
   研究／救援引用或尚無完整新對應的舊版本繼續保留。此交接不授權直接
   刪除整個歷史根目錄。Penguin 的本機退休條件完全不變。

## 回傳政策採用與資料進度

請沿既有反向回執通道回傳以下政策採用 JSON，檔名為：

`lab203-archive-format-adoption-6e32ae4f7346404f0f7b1ec198b688ac1a53c9ce9e3683beba2060d45f373d87.json`

必要欄位：

```json
{
  "contract": "stockagent.lab203_archive_format_adoption.v1",
  "state": "adopted",
  "policy_identity_sha256": "6e32ae4f7346404f0f7b1ec198b688ac1a53c9ce9e3683beba2060d45f373d87",
  "producer_device_id": "沿用原配對",
  "receiver_device_id": "沿用原配對",
  "repository_id": "沿用原配對",
  "legacy_remote_deletion_enabled": false,
  "penguin_local_retirement_changed": false,
  "observed_at_utc": "實際採用時間，含 UTC 時區",
  "identity_sha256": "下述 canonical JSON 摘要"
}
```

`identity_sha256` 是移除此欄後，使用 Python
`json.dumps(value, sort_keys=True, separators=(',', ':')).encode()` 的 SHA-256。
只在原 owner 實際採用後回傳 `adopted`；未採用則沿原診斷回執報原因。
另回傳固定遷移清冊、逐批 NAS 驗收及下一次工作時間，不能只回覆採用政策。

Penguin 網站每分鐘觀測採用回執；只顯示同政策身分的送件候選統計。
遠端舊封裝總數、完整遷移剩餘量及 ETA 尚未回傳時維持未知。
