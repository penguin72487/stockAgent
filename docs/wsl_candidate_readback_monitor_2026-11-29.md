# 2026-11-29：五份候選獨立讀回、清冊與開盤驗收

只處理五份有明確 `blocked_not_applied` 收據的模擬候選。正式帳本、原始資料及可還原的 580887 版未改、未刪；未對券商下單。本日觀測不是 11/30 的實盤時段驗收。

## 回收先看能否還原

- 原封存工作用固定來源 inode、申請收據 SHA、檔數與位元組核對五份候選。C 回收前須從該份候選自己的 D 固定版本重建每個檔案並核對 SHA，不以 D 已發布、其他候選的報告、同長度檔案或正式帳本備份代替；既有程序引用、發布鎖、保留 pin 與 journalled unlink 護欄照常。未完成的候選也只核對它實際擁有的檔案，不補造缺少的檔案。
- [唯讀比對](../artifacts/operations/wsl-candidate-followthrough-20261129.9E6zQ0/candidate-donor-overlap.json) 證實五份都有與正式 D 備份不同長度的檔案。同長度部分尚不能算相同；每份 `signals.jsonl` 的開頭約 164.12 GB 是 sparse holes，不能把邏輯長度當實體占用或壓縮後的空間。既有封存器仍須在 E 保守預留暫存空間；此輪沒有以資料覆寫、降低保留值或刪除其他候選騰空間。
- [18:49 原生空間讀回](../artifacts/operations/wsl-candidate-followthrough-20261129.9E6zQ0/host-and-wsl-space.json)：C 上 WSL 餘 51.26 GB（1.664%，離 5% 約 102.81 GB）；Windows C 餘 180.12 GB，D 餘 39.95 GB。兩個容量不是同一層；本次沒有回收候選或縮小 VHDX，故可歸因的釋放量兩層都是 0 B。自動整理讓 D 可用空間變動，不等於五份已封存。
- 18:54 前兩份來源索引已完成；原封存器回報 E 在安全水位以上只剩約 1.6 GB，無法預留這兩份封存器所要求的暫存上界。這個上界不是實際的壓縮檔大小。續跑會保留已完成索引，先測容量、再作較貴的來源重驗；正式候選獨立 D 讀回仍為 0/5。

## 清冊和原生觀測器

到 18:29 的原生紀錄中有 42 輪觀測器 socket 逾時、保留舊版。新版將事件讀取停在請求當時的佇列邊界，之後入列留到下一輪；中途斷線不會使觀測世代失效。快照讀取端記錄等回覆與鎖定 DB 交易的延遲，逾時不標記為新鮮。

[原生連測](../artifacts/operations/wsl-candidate-followthrough-20261129.9E6zQ0/monitor-live-cadence.json) 在採用相容讀取端後，23/23 輪有新一輪來源讀回且日期清冊 ACK，兩次觸發相隔 29.125～31.141 秒、發布 26.682～34.225 秒；沒有新增日期欄位全讀。這段使用原 PID、不是新事件讀取端的部署證明。切換期間曾發生舊 actor 世代被新版讀取端拒絕，已補精確的相容世代；保留期間未計入這 23 輪。未重啟原生觀測器，不能據此宣稱長尾已根除。

## 交易來源、Discord 與 11/30

- Factorized 的 `current` 對應 11/30 已驗成品：461 個交易日、14,726 欄、全成員完整性檢查通過。這不是八模式原生模型已常駐的證據。
- 11/27 的 TPEx 官方收盤在週末有實際新版，衍生驗收仍綁舊版本。新版用來源 ACK 補排遲到修訂，且寫入前先檢查同一檔案系統的安全容量。[正式路徑隔離重測](../artifacts/operations/wsl-candidate-followthrough-20261129.9E6zQ0/completed-close-capacity-gate.json) 回報 `capacity_deferred`：C WSL 小於 64 GiB，未呼叫衍生下載或建置。Discord Gateway 有心跳；維護八模式仍未通過，原生暖機 `pending`。
- [週日公網開盤路徑抽測](../artifacts/operations/wsl-candidate-followthrough-20261129.9E6zQ0/public-sunday-opening-path.json) 讀到八個模式框、11 個 200、3 個 304，未觀測到 503 或實際開盤版本切換。[全歷史試跑](../artifacts/operations/wsl-candidate-followthrough-20261129.9E6zQ0/public-sunday-browser.json) 訊號明細逾時，不以首頁成功代替。
- 11/30 原排程 08:29、08:59 在同一個真實瀏覽器分別等待 08:30、09:00；08:58:30 開盤瀏覽器和 09:20 對帳也保留。新增以已觸及的核心 HTTP 路徑計數；發生 503 後重試成功也不會抵銷。真實驗收留存八模式來源、版本、DOM、每段耗時及原生暖機讀回，並與一秒目標分開判定。

[合併回歸](../artifacts/operations/wsl-candidate-followthrough-20261129.9E6zQ0/combined-focused-tests.log) 241 項通過，並另外重測最後修正的檔案。
