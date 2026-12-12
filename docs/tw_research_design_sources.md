# 私人研究頁：參考介面與取捨（2026-11-26）

這些網站是呈現方式的參考，不是 StockAgent 的資料鏡像。個股從「有沒有選、為何選」進入，然後看公司或 ETF、行情、籌碼、衍生品，最後可查原檔。市場頁先看真正的股票漲跌家數，再依問題切換主題。使用者不必從 500 多個來源名稱猜起，也不必一次載入全部資料。

| 問題 | 採用的圖或明細 | 不做的推論 |
|---|---|---|
| 全市場都在漲，或只有少數大股？ | 上市、上櫃分列漲平跌；原生全市場與同日公司樣本分開，顯示可比數／總數；產業 × 日期熱圖 | 非零模擬權重不當作市場廣度；不能比較的股票不算平盤 |
| 哪些類股領先？ | 同一窗口的指數報酬熱圖，按水平比較，點選類股查看原指數 | 缺一端不計報酬，不混現金股利；不同日期不能算相對強弱 |
| 是哪些人、哪個合約？ | 法人同日淨額、分點正負條、集保級距、按契約月的未平倉；Delta 按商品、到期、履約價與買賣權對照 | 張、股、口、金額與百分比分開；不可推估未收錄的 Gamma 等希臘字母 |
| 兩檔 ETF 到底有多像？ | 同日兩份持股明細、可識別交集、逐檔最小 NAV 權重；缺口分列 | 不以申贖清單、股票發行股數占比或跨日持股代替 NAV 權重；部分覆蓋不外推到 100% |
| 這筆訊號靠哪些資料？ | 原始版本、分數與基準對照；積分梯度看逐特徵正負、絕對占比與時間熱圖；分組 SHAP 看瀑布，分組替換逐組對照 | 曝險不是因果；不可把單組替換差相加。無原輸入、未重現或無合格基線，各有自己的狀態 |
| 觀測多久、空在哪？ | 同一份資料表、明確欄位的全量掃描；同維度按原日期／月份／季度畫極值帶，類別顯示精確分布或明確下界 | 分頁是傳輸，不是資料期間。多維度不混畫；無資料的格不插值。大表可暫停、換版需重新核對 |
| 發生什麼事？ | 行事曆、事件與新聞分日排序，標明來源與取得日。個股資料可回到原始欄位 | 取得日不是公告日；不搬運會員研究或新聞全文。台股盤後搶先看只留最新，不等於期交所夜盤 |

## 參考範圍

- 綜合研究與每日工作流：[ToAlpha](https://toalpha.tw/)、[股市智投](https://www.stockintelli.com/)、[SteadyGo](https://steadygo.navitide.app/dashboard)、[Tide](https://tide-tw.app/)、[ETF 神隊友](https://etfshenteam.com/)、[FinLab 今日台股](https://finlab.finance/stocks/today)、[FinMind 分析](https://finmindtrade.com/analysis/#/dashboards/new-info)。
- 異常、廣度、選股、分點、ETF 穿透：[Quants](https://quants.tw/)、[台股雷達](https://twseradar.org/)、[台股研究室](https://buytwstock.com/guide/)、[股票貓頭鷹](https://stockowl.tw/)、[ETF Cross](https://etfcross.com/)、[ETF 資訊網](https://www.etfinfo.tw/)、[ETF 持股透視](https://etf-xray.twetf.workers.dev/)。
- 市場比較：[股島數據](https://www.twstockisland.com/features)、[Figure](https://figure.tw/dashboard/)、[LearnInvest](https://learninvest.co/)、[產業價值鏈 IVC](https://ivc.com.tw/)、[臺股儀表板](https://www.twse.com.tw/dashboard/zh/index.html)、[台灣股市財務數據追蹤](https://www.fulicash.com/index.html)、[非凡熱力圖](https://news.ustv.com.tw/heatmap)。
- 歷史、估值、籌碼與事件：[Goodinfo](https://goodinfo.tw/tw/)、[財報狗](https://statementdog.com/analysis)、[股狗網](https://www.stockdog.com.tw/stockdog/index.php?m=home)、[CMoney](https://www.cmoney.tw/)、[WantGoo](https://www.wantgoo.com/stock)、[Fugle](https://www.fugle.tw/)、[XQ](https://www.xq.com.tw/)、[股市爆料同學會](https://www.cmoney.tw/follow/download/)、[股感](https://www.stockfeel.com.tw/)、[財經 M 平方](https://www.macromicro.me/macro/tw)、[TradingView 篩選器](https://tw.tradingview.com/screener/)、[TEJ](https://www.tej.com.tw/)、[MoneyDJ](https://www.moneydj.com/)、[HiStock](https://histock.tw/)。神乎科技僅找到[公司登記識別](https://findbiz.nat.gov.tw/fts/company/16447772)，不對未核實的產品功能作結論。
- 原始口徑：[TWSE OpenAPI](https://openapi.twse.com.tw/)、[TPEx OpenAPI](https://www.tpex.org.tw/openapi/)、[券商買賣日報](https://bsr.twse.com.tw/bshtm/)、[公開資訊觀測站](https://mops.twse.com.tw/)、[集保分散表](https://www.tdcc.com.tw/portal/zh/smWeb/qryStock)、[期交所](https://www.taifex.com.tw/cht/3/pcRatio)、[ETF e添富](https://www.twse.com.tw/zh/ETFortune/)、[臺灣指數公司](https://www.taiwanindex.com.tw/)。

以一般訪客造訪 44 個指定入口，另對照 Yahoo 股市與鉅亨。部分入口需要 JavaScript、拒絕或等待逾時；僅比較可核對的官方介紹、文件或公開畫面，沒有登入、規避存取控制或將第三方內容混入帳本。

## 部署樣本與限制（2026-11-26 02:16 台北）

- 在家中 HTTPS 入口實際抽驗 24 個主題／來源選擇、3 個代表標的、10 個總經序列；9 個市場主題、6 個個股主題都能讀到真實觀測。目錄 511 個來源族群，**不是**逐欄逐日完整率。公網瀏覽器 6 個研究路徑均拒絕；一般成員也不能以 API 或 HEAD 讀取。市場與個股於 320、390、768、1366、1920 CSS px 沒有整頁橫捲。
- 一張 2330 本機價格表全範圍 2007-04-23～2026-10-14，共 4,788 列；112 個時間桶可展開原值。財政部全區間 280 筆發布日可核對回原列表／PDF。多來源新聞驗收涵蓋 6,278,162 個文章列；約 241 萬個僅標題列只有中繼日期。來源最早日期不是最早實際取得日。
- 11/25 現股有 830 個發布版本連結，分布於六模式；逐版查原始輸入收據為 0／830，不能從索引製造原始張量。200 萬與 Projection L1 沒有當日開盤發布索引。本人入口的盤後參考八模式各回一版；原始輸入已取得，但抽驗時七個仍待相容的更早基準、Factorized 仍待運算。真實 11/26 開盤以獨立時段稽核為準。
- FinLab 的 32,179 張表：同一成員版本、三頁相同結果，未篩選的頁面投影中位數 6,905.63 → 0.09 ms，搜尋 `price` 2,878.82 → 4.19 ms。這不是整頁時間。正式 LAN 冷讀案例：市場廣度 6.29 s、ETF 進頁並完成比較 5.63 s、目錄選表 3.02 s、選欄至 4,788 列全期圖 1.50 s。

部署主機留存同批[瀏覽器與身分驗收](../artifacts/operations/tw-research-workbench-20261126.tijRxDIm/corpus/native.json)、[主題逐項抽驗](../artifacts/operations/tw-research-workbench-20261126.tijRxDIm/final-topic-matrix.json)、[全模式發布索引](../artifacts/operations/tw-research-workbench-20261126.tijRxDIm/lan-version-matrix.json)及[相同輸入的目錄測速](../artifacts/operations/tw-research-workbench-20261126.tijRxDIm/finlab-page-benchmark.json)。

02:20 的[最後靜態資產驗收](../artifacts/operations/tw-research-workbench-20261126.tijRxDIm/polish/native.json)確認篇數、正常持股權重、未平倉量改用由零開始的單向量尺，正負金流和貢獻仍用雙向量尺；此步未重啟網站服務。
