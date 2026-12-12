# 三項阻塞的執行與驗收結果

2026-11-14，台北時間。接續
[處理計畫](storage_remaining_three_execution_plan_2026-11-14.md)。
期貨舊版與三份已封閉的舊配方世代，已完成本機重封裝、保留、交接及舊編碼回收。
E 的 276 個未知物件仍保留；本機查找完成，等待 lab203 的原始歷史 manifest。
整體來源歸屬與遷移目標尚未宣稱全部完成。

| 工作 | 現況 | 完成時間／後續時間 |
| --- | --- | --- |
| 期貨舊版完整保留及重新封裝 | 14,705 個來源檔案完整保留；新版獨缺的 5,798 個檔案、5,392,920,606 bytes 均在新歷史版本。原 peer/head 交接及 38 個舊物件回收已完成 | 17:03:55 舊編碼回收完成 |
| 舊配方與新版比較、整理 | 三個固定舊世代均已保護及回收舊編碼；舊版獨有檔案均為零，差異分別為 4、4、5 個檔案 | 16:56:48、17:04:09、17:06:30 分批完成 |
| E 的 276 個未知物件 | 約 51.69 GiB，保留原 SHA、長度、搬移與來源名稱回執；尚無足夠證據確認各自的資料集版本 | 等待 lab203 查找回執；目前沒有可靠的完成 ETA |

本輪 E 工作檔案刪除長度合計 **9,882,318,746 bytes，約 9.20 GiB**；D 原回收器
報告舊名稱配置量 **10,284,650,496 bytes，約 9.58 GiB**。這些是本輪固定交易的
工作量與回收量；全磁碟淨可用量另受其他持續工作影響。
四份新歷史版本的八個物件目前合計約 **9.19 GiB** 配置量；與移除的舊配置相比，
差額約 **0.386 GiB**，不能把 9.58 GiB 舊名稱回收量當成 D 淨節省量。詳見
[`selected-space-accounting.json`](../artifacts/data_quality/storage_remaining_three_20261114/selected-space-accounting.json)。
這輪先保存完整來源包；三份配方歷史的容器內相同檔案尚未另外改寫成跨版本共享
增量。這是後續可壓縮的空間，尚未宣稱全庫已達最小儲存量。

四份受保護的新歷史版本如下。各版本仍位於原資料集；moving head 保持其當時
正式最新版，沒有以新的發布時鐘把舊觀測升成最新資料。

| 資料集 | 原 manifest SHA 前綴 | 新歷史 manifest SHA 前綴 |
| --- | --- | --- |
| `tw-futures` | `011243f6` | `e239cbb6` |
| `training-dataset-recipes` | `5efe233e` | `43c1a6bc` |
| `training-dataset-recipes` | `1c6c6949` | `5bc96355` |
| `training-dataset-recipes` | `153e9f7f` | `fe18fae8` |

完整 SHA、manifest、研究 pin、prepared/install/cleanup/retirement journals 及逐項
比較保存在
[`native-acceptance.json`](../artifacts/data_quality/storage_remaining_three_20261114/native-acceptance.json)
與同目錄的 `receipts/`。期貨新版為一個循序資料包加 inventory；舊版獨有資料
集中在原 `taifex_portfolio_daily_v3`、`taifex_portfolio_daily_v4` 目錄，目錄邊界保留。

最舊配方與當時固定新版的完整清冊比較，只有以下五個 `heads/` 檔案內容不同：
`tw-factorized-four-channel`、`tw-factorized-value-only`、`tw-mixed-frequency`、
`tw-public-core`、`tw-stock-minute`。另對較新的固定 current 做完整清冊及這五個
原檔的有界記憶體讀取，確認改變的是 `path`、`recipe_id`；其餘舊固定配方檔案
內容仍一致，該較新 current 另增加 995 個清冊條目。原比較所參照的普通中間版本
已由既有歷史政策退休，因此此次追加比較獨立綁定實際可用的 current SHA，保留
前一次比較證據。詳見
[`recipe-head-semantic-current.json`](../artifacts/data_quality/storage_remaining_three_20261114/recipe-head-semantic-current.json)。
這次有界讀取驗證五個原檔 SHA，沒有建立完整解壓樹。

本機歸屬器已核對 1,466 份當時可用的正式或封閉傳輸 manifest，未補出上述 276 個
物件的精確版本關聯。原配對 recovery index 有 38 個額外歷史封套線索，尚不足以
確認資料集。封包前綴也只列為候選；沒有把線索提升為完整版本或不可恢復證明。

查找控制包已發布至原通道
`tools/storage-orphan-source-lookup-20261114-v1/`，共五個封閉成員、59,112 bytes。
封套 identity：
`271465088390aa5e1afaa28427db746fcc03b86ad0e9875982445814b5270b43`；
查詢 identity：
`dbfc91523d2af1ee0f953be19283e854b349afce5280b369c6fd5e37c79aedd0`。
另已核對五個成員均在配對接收端相同 Syncthing 索引代可用，詳見
[`lookup-transport-observation.json`](../artifacts/data_quality/storage_remaining_three_20261114/lookup-transport-observation.json)。
這仍是傳輸索引觀測，尚無 lab203 原來源回覆或新的 NAS 驗收。
請交接 [lab203 查找說明](lab203_staged_object_source_lookup_2026-11-14.md)。

原歸屬 owner 會自動核對回執的固定 query、producer/receiver/repository、276 個
精確成員、原始 manifest bytes SHA 及 CAS 引用。缺檔、配對或雜湊錯誤會保留
來源並記錄，不阻塞其他資料集。只有原資料來源證據到齊才增加歸屬計數；來源
回覆不帶刪除權限。原 timer 已改為每個整分鐘觸發，保留單一 oneshot 與原鎖；
執行中的一輪不另起副本。原本「完成後再等一分鐘」會把例行約 16 秒的工作時間
加到週期上，此次也已修正。

實作沿原 `stream_repack`／回收器加入明確歷史模式。歷史版本須先有原來源 pin，
完成 SHA 串流、原 install journal 及 retention 可見的新 pin，才釋放原 pin。
E 清理及 D 回收各自重驗 pin、固定新版本、實體 generation 與引用；不同來源的
head 交接另綁定「歷史 exact successor」和「當前 winner」。已提交的歷史交易
可在原版本已退休後續跑；一般 head 安裝不能誤接歷史 journal。比較使用 E SQLite
與有界舊路徑集合，按固定來源 SHA 快取；歷史登錄不會遮蔽後續正式來源的發現與追新。
只登錄這次的四個版本，普通中間版本持續沿原保留政策處理。

[全資料面板](https://penguin72487.ddnsgeek.com/data-monitor/#storage-inventory) 已加入
歷史保留階段、四份獨立版本識別、獨有／內容／metadata 差異及舊編碼回收狀態。
E 項目顯示等待 lab203 原歷史來源、控制包已發布、剩餘數量及無可靠 ETA；原
head 佇列無候選時標示背景監測。既有分階段工作量、估計、重試時間各自顯示。
取樣設定為 60 秒；實際公開 readback 的流程觀測時間由 17:41:13 推進至
17:42:16，沒有把 HTTP 取樣時間當作新資料或完成時間。
當次固定主版本清冊為 1,298 個新格式、4 個已明確分類的舊測試紀錄與 1 個
無 head 隔離歷史；原期貨 mixed head 已消失。這是格式及來源清冊範圍，
沒有推論全庫原始觀測或 NAS 還原都已驗收。

驗收包含 888 個不重複的相關語義／回歸案例、107 個瀏覽器檢查（CPU 2D，資料
供應商 API 呼叫為零）、公開與本機 API 200、四份歷史完成列及等待原因的實際
讀回。worker 預期／載入 fingerprint `b6eaa4f9…`，reader `d08702c0…`，兩者的
worker 綁定一致；public source 的唯讀掛載也獨立核對。檔案掛載、實際 API／
瀏覽器行為與資料／NAS 驗收各自保存證據。

驗收中發現的新任務缺少 `SCOPES` 欄位所致 API 503 已修正，並新增所有 task
種類須有公開 scope 的檢查；測試副本不再隱含掃描正式 D。工具交接包的依賴
閉包也補齊；三個指定原始碼 profile 的上限調為 3 MiB，其餘維持 2 MiB，原
磁碟 reserve 與已封閉包不改寫。失敗及修復前證據保留於同一驗收目錄。

本次是使用者指定的快速封裝、遷移及回收驗收。沒有以完整解壓樹再做全庫獨立
還原，也沒有宣稱四份新歷史版本已在 NAS 完成獨立驗收。原來源複寫暫停與
lab203 舊包保留政策保持其各自既有狀態。
