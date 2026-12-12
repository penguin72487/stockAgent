# 配方歷史版本共用內容

本輪沿用既有 `storage-single-authority-20261025`，處理三個已保留的
`training-dataset-recipes` 歷史版本。C 保留服務與控制，E 用於準備和中轉，
D 保存不可變物件。現行 moving head 不因歷史編碼更新而改動。

1. 固定歷史及 donor manifest，原 dataset owner 與持久 pin 防止處理期間退休。
2. 驗證完整清冊，按 SHA-256／長度共用既有物件。保留所有原路徑、mode、mtime、
   空目錄、symlink 與獨有內容；不同版本的舊 head JSON 仍按原值保存。
3. 唯一新內容沿既有 stream builder 寫 E 大包與 checkpoint，不建立 raw 解壓樹。
4. 原 installer 寫 D 新物件及 v3 incremental-shared 清冊。清冊直接引用物件，
   不依賴 donor manifest 日後仍存在。
5. 從 D 串流核對完整邏輯原值，固定 readback 身分和物件 generation。
6. 只將本流程建立的歷史保留 pin 原子交接給同一來源的 successor，留存原 pin。
   其他研究／服務／救援 pin 不修改。保留來源版本 SHA 與物理編碼 lineage。
7. 舊編碼交回既有退休 owner，重查引用、pin、程序與 FD，再依原 journal 回收。
   E 暫存沿原清理 owner 回收，不能只憑新 manifest 存在刪除。

當前清冊、比較、共用內容、D 安裝、串流驗值、pin 交接、回收各階段分開顯示。
ETA 必須以本輪實測進度估算；尚未排到或外部查找未知時顯示原因，不能顯示零分鐘。

lab203 回覆僅提供固定查找的來源證據，不等於 NAS 還原 ACK。原每分鐘 attribution
owner 自動核對 request、producer／receiver／repository pairing、完整物件集合與
manifest SHA。來源未查明保留 E 原物件及搜尋游標；具備有效來源時產生可接手工作，
不能把 unresolved 回覆當作已完成遷移或刪除授權。原來源備份暫停要求維持有效。

驗收需包括所有選定版本原值重建、現行 head 不變、共用 CAS 身分、舊獨有資料、
中斷續跑、錯誤 readback 不移 pin、其他研究 pin 仍阻擋回收、實際淨空間與網站讀回。
規劃本身不宣稱遷移成功，以下為實際完成的固定範圍。

## 本機驗收結果

2026-11-14 23:37 前，三份選定歷史版已完成共用封裝、D 串流原值核對、
歷史 pin 交接、E 暫存清理及原回收器的舊編碼回收。現行 moving head 未改成
這三個歷史編碼。原 publication、prepared、install、readback、cleanup 與
retirement 收據另存於
`artifacts/data_quality/storage_recipe_shared_20261114/native-acceptance.json`
及同目錄 `receipts/`，不是 NAS ACK。

| 原始來源 SHA 前綴 | 邏輯檔案 | 共用既有內容 | 新增獨有檔案 | 新增獨有原值 bytes | 新封包與完整清冊 bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| `5efe233e` | 15,643 | 15,638 | 5 | 1,374 | 1,413,212 |
| `1c6c6949` | 16,574 | 16,570 | 4 | 1,108 | 1,497,093 |
| `153e9f7f` | 16,578 | 16,574 | 4 | 1,108 | 1,497,463 |

48,795 個邏輯檔案共含 16,587 份不同內容；本次完整清冊核對未發現同一內容
對應多份 storage 的情況。所有版本的 portable source fingerprint、路徑及
原值保留。現行配方另有獨立讀取清點：16,758 個檔案均為不同內容；這項觀測
不將未選取、已依舊政策退休的普通增量版本宣稱成可恢復。

三份歷史的額外壓縮負載由 3,788,308,645 bytes 降為 4,407,768 bytes
（約 3.53 GiB → 4.20 MiB）。這是共用現行基礎物件後的**額外負載**，
不是所有配方資料只剩 4.20 MiB。按原回收 journal 的實際配置量扣除新增物件，
本次選定物件淨釋放 D 3,783,901,184 bytes，約 3.52 GiB；不以整碟 `df`
差額歸功給本流程，其他服務仍持續寫入。小型 manifest／控制收據另計。

第一份實跑暴露 DrvFs ZIP 小讀取成本；後續改為原生循序載入壓縮包，再於 E
或有界記憶體內驗值，並按 ZIP payload offset 解碼。後兩份全原值串流核對
實測為 90.108 秒及 72.761 秒。這是各自 readback 階段，不能和第一份完整
排隊／比較／封裝／安裝流程直接宣稱固定倍數加速。驗值計數統一使用邏輯
原值 bytes，避免物件完成事件把分母切換為壓縮 bytes，造成進度倒退。

lab203 的固定回覆 `0bc637e4b70e1a7572cdb0d5bcca7823895bd218e4204067891cb00a4a30d84d`
已由原 owner 自動核對；276 個物件仍全部 unresolved，未附原始 manifest。
面板改為「回覆已收到、來源仍未查明」，保留 E 的 55,502,402,312 bytes。
新回覆仍由原每分鐘 timer 核對，不需要手動重跑本機配方作業；外部查找尚無
可驗證完成時間。這份診斷不授權刪除未知物件，也不等於 NAS 驗收。

相關回歸驗收共 853 個不同案例通過；包含版本原值、舊獨有內容、跨路徑 alias、
readback 失敗保留 pin、donor 選定中斷及獨立研究 pin 仍阻擋退休。
實際 CPU 2D Chromium 的 107 項檢查通過，無 provider API 呼叫。
原 observer 在既有盤點結束後交接，新 gateway／worker／placement reader 的
版本與保留證據已核對；公開 bundle 有 1,693 個 readonly source 檔案通過身分核對，
不將 mount 驗證當作所有 module 都已執行。公開 API 讀回三份共用歷史均 completed、
舊編碼均 retired，operations clock 由 `2026-11-14T15:57:17Z` 推進至
`2026-11-14T16:00:16Z`；原 60 秒更新及後續回覆核對排程維持啟用。
詳見同一 evidence 目錄的 `semantic-acceptance.json`、`runtime-acceptance.json`、
`public-acceptance.json` 與 `browser-final/browser_acceptance.json`。
