# 2026-11-30 當沖搶先看：八個策略的發布與驗收

時間均為台北時間。八個模式登錄在同一份開盤清冊，但「行情已就緒」、「模型算出目標」及「模擬成交」是三件事。原始觀測保留，不回填為較早的發布。

| 時段 | 正式驗收 |
| --- | --- |
| 08:30 盤前 | 公網觀測到 0/8 個當日盤前版本。可看上一交易日（11/27）收盤參考，不算 11/30 盤前成功。 |
| 09:00 現股 | 四份正式發布：Projection L1 09:00:01.871780、Unit MGDA 200 萬 09:00:02.342916、Factorized 09:00:02.767410、Unit MGDA 1,000 萬 09:00:03.359387。此欄是發布時間，不是成交或瀏覽器顯示時間。 |
| 另四個模式 | 11/27 留下的未對帳持倉：1 億 440 筆、多基底 9 筆、多基底 22 有 1 筆、V8 有 6 筆。保留原帳本、原訊號及既有委託阻擋，未把試算目標送給執行器。 |

正式證據：[08:30 同頁觀測](../artifacts/operations/tw_signal_phase_observer/2026-11-30/preopen-002900921500Z.json)、[開盤執行與逐模式計時](../artifacts/live/tw_day_trade_simulation/opening_audits/2026-11-30/latest.json)、[11/27 原始正式指標核對](../artifacts/operations/tw-opening-acceptance-20261130.vfSAtOLX/blocked-official-heads-before-research.json)。

## 盤前來源為何遲到

1. 官方 TPEx 季資料的原始 Arrow schema 含一個空字串欄名。Polars 內部自動命名使欄位投影與原始 schema 不一致。修正轉換邊界，保留原始順序及名稱，並核對真實來源指紋。
2. 上游有效清冊已從 159 增至 161；舊觀測器及舊版啟動驗收仍認定 159。監控、發布及消費者現核對同一清冊的確切成員與逐項觀測，不以總數碰巧相符當成功。
3. 原下載器於 08:35:56 完成 161 項。嚴格盤前驗收首次通過是 **09:00:25.142**，晚於 08:30；重試成功不能修飾當時的缺漏。[實際欄位驗證](../artifacts/operations/tw-opening-acceptance-20261130.vfSAtOLX/unnamed-official-real-source.json)、[原生觀測器清冊核對](../artifacts/operations/tw-opening-acceptance-20261130.vfSAtOLX/official-monitor-verified.json)、[首次通過的固定驗收紀錄](../artifacts/data_refresh/tw_public/0830/runs/20261130T084149392505.json)。

## 盤中試算的邊界

僅對上述四個尚有前一交易日未對帳持倉的模式運行。原生模型工作者使用各自原設定、fold、checkpoint 和可追溯的現股開盤輸入；缺價保留其替代來源或缺值標記。計算在資料取得之後，面板列出兩個實際時鐘。價格涵蓋數是個別模型的輸入股票集合，不是整個可交易市場的分母。

每份完整輸入、模型權重、程式與模型版本先寫入獨立的私有觀測紀錄。公網只讀取已驗證的公開欄位，逐檔僅發布代號及非零目標權重。試算不寫正式訊號指標、不送模擬或真實委託、不補作成交。單一 GPU 擁有者保留正式訊號優先；當時畫面獨列「盤中試算、不可執行」，後續改為同一策略卡顯示執行狀態。新版本不需要整頁重刷。

第一個完整的公網畫面於 09:43:13 核對。它顯示以下四個各自完成的版本，並非在某個共同時間硬湊四份。所有 2,191 筆公開權重均與私有模型輸出逐檔核對，瀏覽器另外核了畫面前 100 筆的模式、排序及顯示精度。當時另有四個正式訊號模式，兩者沒有相加成「8/8 正式發布」。

| 試算模式 | 畫面所見版本的實際計算時間 | 非零目標 |
| --- | ---: | ---: |
| 1 億 | 09:43:00 | 2,046 |
| Multi-Basis | 09:43:02 | 13 |
| 多基底 22 | 09:39:05 | 5 |
| V8 | 09:42:57 | 127 |

證據：[四模式逐檔與原始正式指標核對](../artifacts/operations/tw-opening-acceptance-20261130.vfSAtOLX/actual-four-research-proven.json)、[公網同一分頁與 DOM 讀回](../artifacts/operations/tw-opening-acceptance-20261130.vfSAtOLX/public-four-research-browser-verified.json)。

## 實測排程瓶頸

09:36:56 有真正的官方來源寫鎖，當時不可讀取新世代。另一次 09:39:56～09:40:05 的非阻塞取樣顯示，資料已能讀取，工作卻仍在等 GPU。固定每分鐘試鎖一次、或四個模式依序各等三秒，都可能整輪錯過空檔。修正是讓缺版模式先排、每模式最多一個在途工作、共用同一 GPU 優先佇列、在取得 GPU 後重新確認行情；只有真正的來源寫鎖會退避重試。不用新行情連線，也不放寬來源驗收、交易規則或正式訊號優先序。[原生等待取樣](../artifacts/operations/tw-opening-acceptance-20261130.vfSAtOLX/sampled-native-research-turn.json)、[來源重試與排程測試](../artifacts/operations/tw-opening-acceptance-20261130.vfSAtOLX/source-retry-regression.log)。

最終模型工作者 09:46:07 受控採用新程式，八模式原生暖機通過。以最終程式實際產生的四份私有紀錄逐檔對帳；四個原正式訊號指標、原交易日與未平筆數均未改變。完整公網頁面同一個分頁於 **09:47:55、09:48:59** 先後顯示兩個不同的版本組合，四張卡和每版前 100 筆均與各自 API 相符。搶先看 32 次 HTTP 200、21 次 304、0 次 503，通知與更新串流亦未出現 503。此驗證不代表四個模式每一版都同時重算、全市場已收齊、或達成一秒端到端目標。[部署](../artifacts/operations/tw-opening-acceptance-20261130.vfSAtOLX/source-retry-adoption.json)、[最終四模式原始輸出比對](../artifacts/operations/tw-opening-acceptance-20261130.vfSAtOLX/actual-four-final-generation.json)、[整頁實測](../artifacts/operations/tw-opening-acceptance-20261130.vfSAtOLX/public-four-research-browser-latest.json)。

另外，本次整頁觀測的訊號明細、歷史曲線、最近事件分別出現 9、4、3 次 503；不是上述搶先看 API。原生 gateway 另有當日訊號投影讀取失敗，以及曲線／事件讀取時帳本版本變動的紀錄。保留未知，未把錯誤替換成零筆、零損益或假成功。[獨立伺服器錯誤摘要](../artifacts/operations/tw-opening-acceptance-20261130.vfSAtOLX/public-adjacent-api-errors.json)。

## 11:00 後續修復：八策略同列、讀取與盤前驗收

- 「今日最新」訊號明細只讀取已確認的當日策略決策。四個策略停在上個交易日，不再迫使其他四個重掃全日歷史；單選受阻模式時，不以過去的訊號填入今日。曲線從引擎已確認的清單和兩份行情記錄建立，不以無關的委託／部位版本判定失敗。最近事件在短暫換版時能明標保留上一份同範圍、已確認的結果。[部署](../artifacts/operations/tw-readback-preopen-20261130.73wzbZyn/public-adoption.json)、[公網正常更新](../artifacts/operations/tw-readback-preopen-20261130.73wzbZyn/public-browser-deployed.json)。
- 「完整修訂」使用同一帳本索引，驗證既有分區的 SHA 和新索引的完整前綴後，只解析新增原始段。原生隔離測試保留 2,213,871 筆、追加後核對 2,252,469 筆；此次讀 146,290,665 bytes，而非重新解析逾 8 GB，建置 11.1 秒。真正無有效舊分區時仍須重建；改寫或不一致不給假結果。[增量逐筆範圍證明](../artifacts/operations/tw-readback-preopen-20261130.73wzbZyn/qualified-incremental.json)、[正式部署](../artifacts/operations/tw-readback-preopen-20261130.73wzbZyn/incremental-adoption.json)。
- 公網 Chromium 11:38–11:39 只導覽一次，讀回的 `app.js` 查詢版號與內容雜湊相符。最新訊號 68 筆、完整修訂實讀 13,121 筆中的首頁 100 筆、最近事件 150 筆，分鐘曲線在同頁從 159 點前進到 160 點。訊號、曲線、最近事件分別有 2、3、1 次 HTTP 200，無 503；完整修訂單日約 19 秒，只把此檔案查詢的等待期限與歷史查詢對齊，今日最新仍保留 15 秒期限。這不是冷索引每次都能立刻完成的保證。[公網帶版號讀回](../artifacts/operations/tw-readback-preopen-20261130.73wzbZyn/public-browser-final.json)。
- 統一為八個正式策略。畫面區分「已發布」、「已計算目標、尚未送模擬委託」及成交，不另外開一組研究模式。這次沒有修改正式帳本、重啟交易引擎、送出委託或切換真實交易。11/30 原生 Shioaji 模擬優先試跑的日期設定不符（設定 11/23），不能把今天每筆模擬紀錄當成券商成交；舊倉阻擋和報告證據保留。[環境讀回](../artifacts/operations/tw-readback-preopen-20261130.73wzbZyn/simulation-boundary-readback.json)。
- 先前來源清冊修正仍在運行（161 項）。這次把既有驗收的首次排程前移至 07:25；沿用提前通過的結果仍會鎖住並核對同一版本、當日資格、清冊和時間，不再反覆開過去日期的稽核檔。不回填 11/30 08:30 的 0/8。12/01 台北 08:29 的原生瀏覽器觀測已排程，08:30 起檢查八策略的獨立發布與同頁顯示；尚未取得當日實測。[排程讀回](../artifacts/operations/tw-readback-preopen-20261130.73wzbZyn/timer-adoption.json)、[盤前回歸測試](../artifacts/operations/tw-readback-preopen-20261130.73wzbZyn/preopen-acceptance-final.log)。
