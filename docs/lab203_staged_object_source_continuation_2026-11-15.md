# lab203：276 個 E 物件查找續跑交接

請沿原 owner、原 repository 與反向回執通道接續。新控制包是
`tools/storage-orphan-source-continuation-20261115-v1/`，先用原
`verify_backup_delivery` 核對 READY、封套及全檔 SHA；沒有資料負載，
也不授權刪除 NAS 舊包或恢復暫停的來源複寫。

包內 `staged-object-source-continuation-20261115-v1.json` 固定原查詢 identity、
完整 276 個物件與配對身分、已核對的 lab203 回執與 15 個固定 Restic snapshot，
以及 Penguin 找到的兩份完成交易、原計畫 SHA、29 個 blob 與兩個舊 manifest SHA。

兩個精確 manifest 優先查找，不必重新漫遊全部原始資料：

| 資料集 | 原 manifest SHA-256 |
| --- | --- |
| local-tw-public | `4ecbb9bef99425f350d25be5b6b46f94e38801735733162b1c3c0a09ad81a22a` |
| local-tw-public | `56bccf073a2057d92433187eee416eec747b13319e4017016f3e36f61ee879b5` |

Penguin 的閉合交易已能確認 29 個 blob 的資料集歸屬；其原始位元組按該來源
另存私人保留封包，完整串流核對後才回收 E 名稱。這不是原 manifest、原路徑、
整個舊版資料集或 NAS 已驗收的證明。其餘 247 個未確認物件繼續保留。

原回執記錄 snapshot metadata 尚未開始，且
`individual_job_next_retry_at_utc` 與 `next_scheduler_check_at_utc` 均為 null。
請將查找接進**現有 backup owner 的週期工作**，不要建立競爭 repository owner。
每次有界取得原鎖，只讀一個固定 snapshot 的 metadata，保存游標及已查範圍後
釋放；若 owner 或 repository 忙碌，記下本次真實觀測與下一次重試時間。
不可移除鎖、使用 `--no-lock` 或把逾時／先前 exit 11 當作目前物件不存在。

先查固定 metadata／catalog 中的精確 manifest SHA；需要讀回時只讀小型 manifest，
不要解開原始大資料。只要仍未查完 15 個 snapshot，就不可回報全域不可恢復。
請回覆原 `stockagent.lab203_staged_object_sources.v1` 契約和完整 276 列，保持原
request identity；matched 項附原 JSON bytes 的 base64 與固定 snapshot 身分。
補上來源觀測時間、`resume_cursor`、已查範圍、每次鎖結果及下次真正執行時間。
Penguin 原單一 owner 每分鐘接收核對；來源身分相符後接續本機保存流程。

請沿原回執通道回報：本包是否完整接收／核對、是否已由原 owner 排程、下次執行
時間、15 個 snapshot 的已查數，以及兩個精確 manifest 查找結果。控制包傳到與
原始資料驗收是不同狀態；請勿發送 NAS ACK 代替來源查找回覆。
