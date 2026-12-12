# lab203：Yahoo 17 個毀損歷史工作檔查找

請原 NAS／Restic owner 接手這個有限的來源修復查找。本包不執行程式，
不替換 relay、不開另一條備份管線，也不授權刪除資料或變更鎖、配額、容量保留。
本機其他來源的格式轉換與下載器追新照常進行。

精確請求在同包的
`artifacts/data_quality/source_working_continuation_2026-11-17/yahoo-history-lookup-request.json`。
其 canonical identity、來源／接收端配對、固定舊清冊 SHA、NAS snapshot
及 17 個檔名都在該檔。damaged SHA 僅用來排除已知壞副本，
**不同 SHA 的舊版本也必須檢查**；不能只按壞檔 SHA 搜尋。

本機已核對 11/07 私有與 11/15 兩個公開 Yahoo 清冊，17 個檔案的 SHA
均與目前毀損檔相同；16 個檔案全零，另一個缺完整 footer。
11/17 原 Yahoo 下載器對全部 17 個標的的一分鐘查詢均回報 HTTP 404。
這不證明 NAS 沒有有效舊版本，也不代表其他粒度能重建原分鐘資料。

請依序執行：

1. 以現有 reader、repo／device 配對與私有 NAS policy 驗證本包身分。
   恢復索引是歷史候選證據，不是當前 restore ACK。
2. 先由請求內兩個固定 NAS snapshot **只讀回 10/18、10/23 的 Yahoo manifest**，
   合計預估 1,929,802 bytes。用原 Restic backend 查固定 snapshot 的檔案清冊，
   依批次與精確相對名稱找路徑，不猜主機絕對位置、不使用 `latest`。
   核對各 manifest 的完整 SHA／長度後，保留原 bytes 與讀回診斷。
3. 依 manifest 的 inventory 描述定位這 17 個精確路徑；若另需 inventory，
   才讀回該固定 metadata 物件並驗證 SHA。第一階段 metadata 總量上限 64 MiB；
   超過時回報物件描述及估計容量，不能直接解出整庫。
4. 逐檔回報候選舊 SHA、長度、粒度／時間覆蓋、固定 manifest／inventory／pack
   與 NAS snapshot 的對應。如果仍為已知壞 SHA，繼續查更早的已有版本。
   若有不同 SHA 候選，先回傳其 metadata；原 bytes 提取與完整 Parquet
   解碼、schema、自然鍵、數值、來源時間驗證是後續獨立步驟。
5. 沿既有反向 receipts 通道回傳小型 JSON，綁定本請求 identity；
   記錄實際查過的固定範圍及 `candidate_found`、`same_damaged_bytes`、
   `not_found_in_checked_scope`、`not_checked`。原 manifest 可放原有允許的
   recovery 回傳區，但不要把原始金融資料塞入公開診斷。

不要改原 snapshot、publication head、pins 或 NAS 歷史。
本機收到完整候選後，才由原 Yahoo writer fence 保留毀損證據、驗證並修復。
目前 **17 個歷史缺口仍未驗收完成**；清冊命中、檔案已傳送與可訓練資料恢復分開回報。
