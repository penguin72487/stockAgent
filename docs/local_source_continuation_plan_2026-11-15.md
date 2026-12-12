# 本機舊封裝、接續證據與未知物件續辦

範圍是 Penguin 本機 C／E／D。使用原固定 276 物件查詢及 29 個既有保全結果，
核對仍在 E 的 247 個未確認原件；本輪不啟動 lab203 備份或遠端查找。
使用原排程、publication／retirement owner 與保護標記，未確認物件保持原狀。

1. 固定本輪原 retirement queue、來源查詢、原完成交易與現行 head 的身分，
   區分真正缺資料、已由另一個原 owner 完成的工作與過時的排程 metadata。
2. 缺接續錨點先查本機 sealed preparation、install、完整退休 journal、普通
   增量退休紀錄及控制庫 manifest。只有精確身分與完成交易吻合才沿既有證據接續。
   若錨點已退休但剩餘舊 inventory 尚在，評估以現行固定 inventory 重建逐成員
   SHA／長度／portable metadata 覆蓋證據；不同值、獨有路徑與所有研究 pin 保留。
   不把較新時間、相同檔名或單純不存在當作取代證明。
3. 未知物件的本機搜尋擴充到已封閉的公開／私有／ordinary 退休交易。精確
   object SHA、原相對路徑、長度及 transaction/version 身分都須吻合；ZIP 內的
   名稱與前綴只作候選，不據此推定來源。未命中與格式不明分開紀錄。
4. 確認的物件沿原 staged-attribution owner 按來源資料集封裝，逐原件串流 SHA
   讀回並建立可見的保留 pin，然後 journalled E unlink；不解出整套 raw tree。
   未確認、歧義、資料不足或仍有程序引用者保留，不阻塞其他已確認工作。
5. 網頁沿既有分鐘投影顯示本機搜尋範圍、確認／保全／回收數、缺少的精確證據、
   下次檢查與階段 ETA。本機查完未命中不代表全域不可恢復；無實際速率／剩餘
   工作量的階段保持待估，遠端工作不加入本輪完成條件。

每項修改先做針對來源／退休／中斷續跑的語義測試，再由原安全交接採用，
最後核對實際 owner 收據及公開頁面。保持未確認原件、舊失敗、pin 及回收證據。

## 本輪已完成與仍保留的範圍

2026-11-15 約 12:08（台北）核對結果：

| 階段 | 實際證據 | 後續時間 |
| --- | --- | --- |
| 本機退休交易搜尋 | 初次擴充讀取 4,930 份 journal／plan，共 3,207,355,375 bytes；約 23.05 秒，未新增 247 物件的精確命中 | 此次搜尋已完成，不代表來源已找到 |
| 既有交易的分鐘重查 | 維護 2,407 份可辨識的原 manifest 退休 journal；最近全數命中未變動 generation 的 metadata cache，payload／plan 重讀為 0 bytes，約 1.9 秒，0 錯誤 | 原 timer 每分鐘檢查；新／變動 journal 重新驗證 |
| 本機固定 manifest 搜尋 | 已核對本機冷庫與既有封閉傳輸中的 1,603 份 manifest；本輪 `local_only` 不讀取 peer 回覆 | 每分鐘更新狀態，完整本機 manifest 搜尋每 10 分鐘 |
| 缺接續錨點 | 原 owner 已實際完成 6 筆獨立的現行固定內容覆蓋比對；不是恢復原本遺失的 manifest | 已有收據；後續其他固定版本照原佇列輪轉 |
| 新聞舊原件 | `news-fulltext-local` 原件仍有有效研究／服務 pin；不再因缺新錨點一直失敗，保留原件及 pin | 每小時重查，其他資料集不等待它；沒有可承諾的最終刪除時間 |
| E 原件來源確認 | 固定 276 物件中，先前已保全並回收 29 個；仍有 **247 個／55,357,416,101 bytes（51.56 GiB）** 未確認 | 來源未確認，最終完成 ETA 待估；原件保持在 E |

剩餘 247 個分為 122 個 blob、115 個 ZIP pack、10 個 gzip inventory。
本機搜尋未命中不是全域不存在的證明。沒有新增確認的來源就沒有新增原件
刪除；先前 29 個的回收量沒有在本輪重複計功。6 筆接續修復此次也未找到新的
可移除未保護歷史版本，不能把比對完成寫成新增釋放容量。

### 原 owner 的修復與效率邊界

- 精確覆蓋快取與日常僅比較 path/type 的保留政策使用不同 contract。比對每個
  成員的 SHA、長度及全部 portable metadata，忽略實體 storage 編碼；不同值、
  權限、符號連結、空目錄與獨有路徑都保留。現行 heads、研究／服務／救援 pins、
  跨來源依賴與 FD／mmap 檢查沿原 owner，不因補接續證據而移除。
- 原直接回收尚未完成時，只有原件本身出現在完整提交的 exact-history manifest
  cursor 才能標記 `old_release_removed`。中斷後以同一封閉交易接續，單純檔名消失
  或已有另一個新封裝都不算成功。原件仍保護時排入有界重查，保留理由及修復證據。
- 已確認的 opaque ZIP／gzip inventory 也能按來源分組保全。ZIP 內名稱只作提示，
  不推定原始內部路徑；保全後的有界 inventory 可由固定 pin 讀取，無須重新生出
  已回收的 E 名稱。未確認的原件不進此路徑。
- 大 plan 初次使用 8 MiB 順序讀取作候選搜尋，精確命中才解析及驗證完整綁定；
  快取綁定原 journal／sidecar generation、目標集合和程式 SHA。這省掉每分鐘約
  3.2 GB 的重複 metadata 讀取，不宣稱金融 payload 已驗收或達到整台硬體極限。

### 網頁、排程與採用驗收

原 staged-attribution timer 保持每分鐘執行。網站同時顯示本機查找、247 個待確認
物件／容量、已保全量、實際搜尋時計、下次完整掃描、阻塞原因及無法估計的最終
時間；不把下次檢查時間當作完成時間，也不把 2,407 份 journal 查完當作物件已確認。
沒有新增刪除或原件仍保護時，階段名稱只寫「本輪核對完成」，不標為回收完成。

原 worker 與 reader 已通過同一實際版本身分核對；公開 gateway 使用原固定 code
release 加入明列的儲存修復來源，並已驗證實際程序 mount。原觀測器則等待原 C
盤點自然結束後才換版，原 census 未被中斷；自動交接已提交並觀察到新 PID。
公開 API 兩次讀回相隔三分鐘，來源查找時計實際前進 182 秒，待確認數及容量維持
一致；瀏覽器在儲存頁顯示本機範圍、247 個及 2,407 份交易搜尋，沒有 JavaScript 錯誤。

本輪不啟動 lab203 備份、不送遠端控制包、不要求遠端 ACK；保留既有來源複寫暫停。
NAS／完整歷史還原、受 pin 保護的原件退休及未知物件最終確認都沒有宣稱完成。

### 測試與可檢查產物

原值／權限／空目錄差異、pending 原件中斷接續、pins／process 拒絕、不同來源查找
範圍的快取隔離、blob／ZIP／inventory 保全、原件回收後的 reader 及監控投影等
相關測試共 **938 passed（19.33 秒）**；JavaScript syntax 與變更空白檢查通過。
較早測試失敗保留在原 log，修正後的最終證據在 `final-regression-v2`，不覆寫舊失敗。

產物位於 `artifacts/data_quality/local_source_continuation_20261115/`：

- `remaining_local_unknown_objects.csv`：247 個精確 SHA／長度／原相對路徑及保留動作。
- `journal-candidates.json`、`closed-local-evidence-status.json`：初次搜尋與固定 generation 快取範圍。
- `actual-anchor-repairs.json`：6 筆實際接續修復的固定原件及狀態。
- `final-regression-v2.xml`／`.log`：938 項最終測試。
- `public-adoption.json`、`public-mounted-source.json`：明列固定來源及實際程序 mount。
- `public-label-correction-adoption.json`：零回收／仍保護時的階段名稱修正；不重新計功。
- `minute-readback.json`、`storage-browser-readback.json`、`storage-dashboard.png`：公開讀回與畫面。
- `monitor-adoption-schedule.json`、`monitor-eventual-adoption.json`：原盤點保留及空檔自動換版。
