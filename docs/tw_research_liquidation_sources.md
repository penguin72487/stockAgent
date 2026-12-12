# 私人總體頁：免費可核對的臺指期權代沖銷

圖上是一件經裁判或評議確認的事件，可有多個審級、部位、價格與商品；不是全市場逐筆。交易日、
決定日及我們的查核日分開。來源未揭露逐筆價就留白；履約價、停損價、下單價、建倉均價、
保證金差額及未平倉量都不是強平成交價。同一事件的不同商品各列一列，事件只計一次。

| 來源 | 變動依據 | 不足時怎麼辦 |
| --- | --- | --- |
| [金融消費評議書](https://ods.foi.org.tw/) | 官方版次；商品名、代沖銷用語及期貨商三路取聯集，命中上限按決定日拆段 | 同一版次不重抓；沒有逐檔版本時，新版須條件重驗，僅內容雜湊變動重新判讀。搜尋結果消失不等於撤回 |
| [裁判每日異動](https://opendata.judicial.gov.tw/api/Newses/42/file) | 臺北時間 00:00–06:00，依具日期的七天前清單與 JID 檢查新增、更正、移除 | 逾時、未回應與具日期的空清單不同。記錄最後清單日、逐筆待辦；不以舊月檔復活撤回件 |
| [司法院歷史月檔](https://opendata.judicial.gov.tw/DevelopmentGuide) | 官方月份與更新版次、刪除表、正規化內容雜湊 | 需要司法院資料開放平臺自己的會員；目錄可讀不等於可以下載。先核對刪除表，再有限量串流處理月檔；未知格式不計完成 |

來源寫入程式為 `scripts/refresh_tw_liquidation_index.py`。單一寫入鎖保護 SQLite；
全份裁判、當事人識別資料、帳戶與權杖不發布。投影及狀態以原子替換發行；前端讀取不呼叫來源。
`configs/tw_liquidation_reviews.json` 以事件鍵連結多份文書，將人工核實的事實綁到正規化全文 SHA-256。
已識別的不爭執成交格式可以自動新增或重驗。摘要、單方主張、命中關鍵字、跨案關聯不明等
仍是待核，不增加圖上的強平口數。被更正而無法重新證實或被撤回的證據不再按舊內容顯示。

安裝：從專案根目錄 `source scripts/runtime_env.sh`，用 `run_fintech_python scripts/install_tw_liquidation_index.py`
註冊每日 00:20（Asia/Taipei）來源檢查。手動驗收可以只啟動 `stockagent-tw-liquidation-index.service`；
查看 `artifacts/data_quality/tw_liquidation_index/status.json`、`published.json` 及私人總體頁進行三方核對。
司法院會員欄位 `JUDICIAL_OPEN_DATA_USER`、`JUDICIAL_OPEN_DATA_PASSWORD` 只放本機 `.env`。
同一組被明確拒絕的帳密不重試，替換後才重驗。無需券商連線、交易引擎或帳本權限。
