# 台股研究平台、資料權限與本機覆蓋

查核日為 2026-11-26，時間採台北時間。下表涵蓋點名的 44 個網站或產品入口，另列原文用來比較的 Yahoo 股市、鉅亨網。以「個人、非商業、本機及私有研究訓練」評估。費用均依引用的官方頁面，NT$ 表示新台幣。「批次未證實」表示查到的方案頁沒有說明可把站方內容大批存成資料庫。官方提供 API、檔案匯出或開放授權時，表內另外註明。公開資料如附姓名，也只在研究所需的範圍使用，公開面板顯示收據與統計。

查特定網站可直接使用 [46 站可篩選清單](../artifacts/operations/tw_research_platform_coverage_20261126/platform-access.csv)。查某個官方欄位屬於哪個下載器，使用 [交易所端點及來源對照表](../artifacts/operations/tw_research_platform_coverage_20261126/official-route-coverage.csv)。

## 已下載與仍缺的資料

| 研究問題 | 本機實證 | 對研究的意義 |
| --- | --- | --- |
| ETF 持股與交叉曝險 | FinMind Sponsor 的主動 ETF 每日持股有 395,780 筆，2025-05-05 至 2026-11-25。持股異動 41,192 筆，2025-05-13 至 2026-11-25。FinLab 另有 PCF、籃子日、淨值日及擷取時間等具權限的資料，PCF 系列本機收據自 2026-09 起。 | 可用同日實際持股權重算兩檔基金的重疊、單一公司的穿透曝險。全體被動式 ETF 的逐日實際持股及下市基金完整舊權重仍缺逐基金證明。PCF 描述一個申贖基數的股票籃子，重建實際持股須另有基金資產及權重證據。 [TWSE 名詞與實物申贖](https://www.twse.com.tw/zh/products/securities/etf/overview/introduction.html) |
| ETF 定期定額人氣 | 本次新收證交所月報，2020-10 至 2026-10 共 73 個月、2,720 筆股票及 ETF 排名。2020-09 實查無資料。初期每類列 10 名，部分後期列 20 名。 | 數值為交易戶數。榜外是未知，不可填零。戶數與實際申購金額要分欄。保留原始報表及首次下載時間。 [證交所月報](https://www.twse.com.tw/zh/products/broker/month-rank.html) |
| 分點與集中度 | FinMind 股票分點逐價位的完成分區合計 2,479,672,408 筆，2021-06-30 至 2026-11-25。權證分點 126,445,765 筆，2023-06-21 至 2026-11-25。FinLab 的分點日買賣量另有 113,166,592 筆，2018-01-02 至 2026-11-24。興櫃分點有 23,164,585 筆，同一期間，另含買賣成本欄。 | 2018 年起可用日買賣量研究集中度。FinLab 普通股票表缺交易價欄，無法從中重建 2021-06-30 以前每個成交價位的買賣量。興櫃成本也要保留原語義。本次逐一讀取兩表 4,161 個分區的日期，原收據的整數行號不能當年份。 [FinLab 欄位與實際日期](../artifacts/operations/tw_research_platform_coverage_20261126/finlab-broker-subject-dates.json) · [FinMind 分點欄位](https://finmind.github.io/tutor/TaiwanMarket/Chip/) |
| 持股級距、產業與輪動 | FinMind 持股分級 25,344,786 筆，2010-01-29 至 2026-11-20。產業鏈表有 7,005 筆。產業鏈資金流有 4,159,619 筆，1992-01-04 至 2026-11-25。 | 後者歷史長度不能代表前者的關係也有同等長的歷史。歷年供應商／客戶關係、各年有效分類與更名應另有時間證據。熱力圖、等權／市值加權廣度、突破排行可由本機價量、股本及當時成員重算。 |
| 公司、財報與內部人 | 本機有 TWSE、TPEx、FinMind、FinLab 財報與公告，MOPS 本機匯入進度含 71 個季度包及 151,969,985 筆 XBRL facts。匯入收據將來源真實性及首次申報時點標為尚未認證。另新收興櫃與公開發行公司申報、公發董監持股、治理、供應鏈管理等官表。 | 完整財報值、當時發布版、券商當時的預估與預估後續修訂是四種資料。若要付費，優先比較修訂前值、時間戳與下市公司覆蓋。供應鏈管理揭露和具名訂單不是同一欄。 |
| 期貨、選擇權、保證金 | FinMind 選擇權每日行情完成分區有 35,195,274 筆，2001-12-24 至 2026-11-25。11/25 的 TAIFEX OpenAPI 135 個 GET，127 個本機逐項驗證，8 個交原行情及成交下載器。已修復 7 個觀測日的 501 份收據。 | 可用該交易所的實體契約、交易時段、日未平倉、法人與大額部位研究。舊日期的資料商 Tick、交易所近 30 個交易日免費逐筆、商品包的舊完整原始資料，各自有不同起點與條件。 [期交所資訊 FAQ](https://www.taifex.com.tw/cht/9/tradersQAIS) |
| 市場信用、宏觀與新聞 | 有融資融券、借貸擔保品餘額、維持率、央行與主計總處資料。FinMind 借貸款項擔保品餘額從 2006-10-02 到 2026-11-25，5,558,950 筆。2026-10-16 的新聞資料集共有 6,278,162 篇，3,864,379 篇有內文，2,413,783 篇只有標題。 | 違約申報金額已找到官方歷史匯出，詳見下節。個股擔保品張數和整體不限用途融通金額的單位不同。新聞全文、作者貼文及付費專欄按各自的資料權利處理。 [新聞資料集與計數單位](../data_news/README.md) |

FinMind 數字取自各自下載器的完成分區，不重複加總 Sponsor 與 Complement。以每個資料鍵、每個執行者最後一個成功分區逐項驗 SHA 與列數，另查日曆、權證主檔與 5 秒資料原生收據。官方 MCP 逐鍵清單中 54 個標為 Free 或 Free(w/ data_id) 的鍵均找到可讀資料。各鍵最早、最新與筆數可查 CSV。官網價目表把 Free 方案列作 46 種，列舉範圍及粒度和 MCP 的具名鍵不同，兩個分母獨立呈現。個別序列可能落後，單一成功分區也不能證明每個標的、日期均完整。 [逐鍵實測](../artifacts/operations/tw_research_platform_coverage_20261126/finmind-local-coverage.csv) · [FinMind 資料字典](https://github.com/FinMind/FinMind-MCP/blob/master/knowledge/datasets.md) · [FinMind 方案](https://finmind.github.io/Pricing/)

## 哪些確實有在抓

| 範圍 | 逐項核對與實際結果 |
| --- | --- |
| 證交所與櫃買中心 OpenAPI | 對照兩份官方目錄的 **368 個 GET**（143＋225），128 個交給既有同網址下載器，13 個交給已持有相應原表或提供較長歷史的官方報表下載器，227 個新增為每日觀測。367 個端點對應的本機表有列，唯一空表是櫃買當次的「上櫃權證當日暫停／恢復交易資訊」。這是按端點對應的統計，同一份原表可以服務多個端點。 [逐端點清冊](../artifacts/operations/tw_research_platform_coverage_20261126/official-route-coverage.csv) |
| 這次新增下載 | **228 組**是 227 組每日觀測加上 1 組按月的歷史排行。首批於台北時間 11/26 01:14 完成，227 組非空，共 **636,126 列**。逐表讀回 Parquet，並比對原始回應雜湊。申報、治理、券商、債券及權證等當期端點從實際擷取日開始留存。整個台灣官方資料清冊 400 項中有 399 項能讀到資料列。 [首批逐表證據](../artifacts/operations/tw_research_platform_coverage_20261126/new-official-feeds.csv) · [台灣官方資料實體清冊](../artifacts/operations/tw_research_platform_coverage_20261126/tw-public-local-tables.json) |
| 追新排程 | 沿用台灣官方資料下載器，每日台北時間 **01:30** 執行。11/26 計時器已實際觸發，同日首批驗證通過後，這 228 組未再向來源請求。下一次表定 11/27 01:30。每批另留一份小型收據，日後可以還原哪一天收到空表。公開面板已讀回下載狀態、列數及排行首末月。本機已有資料，冷庫發布仍等既有訓練特徵的來源簽章重新核對。 [即時面板](https://penguin72487.ddnsgeek.com/data-monitor/) · [驗收時的面板回應](../artifacts/operations/tw_research_platform_coverage_20261126/public-monitor-readback.json) · [原下載收據](../artifacts/data_refresh/tw_public/research-platforms/latest/download_summary.json) · [冷庫發布收據](../artifacts/data_refresh/tw_public/cold_publish/latest.json) |
| 期交所修復 | 既有下載器寫入增量分區後仍去舊檔名查大小，導致下載成功仍記失敗。經原執行者從不可變回應、擷取時間及資料內容修復 **501 份**舊收據，額外 API 請求為零。11/25 的 127 個端點讀回 **113,044 列**，另 8 個依既有行情下載器分工。11 個更早日期仍有 **145** 個失敗觀測（135 次當時因儲存容量延後，10 次當期解碼失敗）。已補 CP950 解碼，保留缺少當年回應證據的日期。 [期交所逐日修復](../artifacts/operations/tw_research_platform_coverage_20261126/taifex-local-recovery.log) · [獨立讀回](../artifacts/operations/tw_research_platform_coverage_20261126/taifex-readback.json) |

ETF 持股重疊已用本機資料實算。2026-11-25，00980A 與 00981A 各揭露 49、51 檔四位數台股，交集 30 檔。逐檔取兩基金較小的已揭露權重再加總，得到 **51.70%**。以基金原始權重計算，現金、境外及衍生商品均未納入。公開資料另有 13,388 筆境內基金 ISIN 與月報入口觀測，能回到發行人核對每一檔產品。以 0050 為例，持股比重與申贖籃子各有自己的官方表。 [計算與輸入雜湊](../artifacts/operations/tw_research_platform_coverage_20261126/etf-overlap-example.json) · [基金月報入口資料集](https://data.gov.tw/dataset/21404) · [0050 實際持股](https://yuantaetfs.com/product/detail/0050/ratio) · [0050 申贖籃子](https://yuantaetfs.com/tradeInfo/pcf/0050)

投資人違約另外有歷史報表。證交所開放網頁一次查日期區間並匯出 CSV。實測 2019-02-01 至 2026-11-25 取回 **1,911 個市場申報日**，另表只列達當時揭露門檻的個股。報表的買賣合計和買賣相抵是兩個不同金額，儀表板呈現單位為萬元。櫃買同類報表也自 2019-02 提供，兩個市場須分開保留。這兩張報表查得免費官方匯出，未核實其常態批次建庫授權，未列入 368 個 OpenAPI。櫃買自己的定期定額排行則始於 2022-11，與證交所 73 期分開計算。 [證交所歷史匯出](https://www.twse.com.tw/zh/announcement/bfigtu.html) · [櫃買歷史匯出](https://www.tpex.org.tw/zh-tw/announce/market/default.html) · [櫃買定期定額](https://www.tpex.org.tw/zh-tw/mainboard/trading/rules/fixed-term/statistics.html) · [證交所網站條款](https://www.twse.com.tw/zh/terms/use.html)

## 使用者提供的七個入口

| 網站 | 免費功能 | 收費或限制 | 本機取得方式與採購判斷 |
| --- | --- | --- | --- |
| ToAlpha | 台股摘要、估值及 MOPS 查詢。MCP 用帳號登入或金鑰，個人互動研究免費。 | 官方標示每帳號每分鐘 120 次、每日 20,000 次，明訂不得批量匯出建庫或用於 AI 模型訓練，商業使用另洽。 | 保留既有單項互動查詢。財報模型資料直接取 MOPS／FinMind。不為訓練採購互動額度。 [MCP 文件與用途](https://toalpha.tw/mcp-docs) |
| StockIntelli 股市智投 | Free 有資券、借券、外資持股、基礎 AI 助理。 | Plus 加深條件掃描、法人、財報、多股比較、回測。Pro 再加策略雷達、組合警報、批次評分與即時報價。批次輸出原始評分及其訓練權未證實。 | 技術面、籌碼先用本機重算。只把有歷史版次及匯出權的獨有分數列為評估對象。 [權益比較](https://www.stockintelli.com/pricing/compare) · [方案](https://www.stockintelli.com/pricing) |
| SteadyGo 穩穩投 | 開發者曾列台美股量化訊號、掃描與 Open Beta。 | 公開頁與實際 Dashboard 的可讀內容不足以確認現行付費層、可匯出的訊號日期及訓練授權。Navitide Business 是另一產品。 | 訊號可當互動研究參照。查無能核對的歷史信號檔，付費價值未成立。 [產品頁](https://www.navitide.app/personal) · [指定入口](https://steadygo.navitide.app/dashboard) |
| Tide 台股資金潮汐 | 法人資金泡泡、板塊回放、基本排行、個股法人合計、有限提醒。 | Pro 月繳 NT$199 或年繳 NT$1,990，含完整排行、法人分項、同買同賣、均價及近 30 交易日個股回看等。條款限制大量自動抓取。 | 用官方三大法人、分類與交易日重算。需要站方獨有的板塊映射才值得談資料授權。 [定價](https://pay.tide-tw.app/pricing) · [條款](https://pay.tide-tw.app/legal) |
| 主動 ETF 神隊友 | 公開的主動 ETF 持股查詢、個股被哪些 ETF 持有等入口。 | 部分內容需 Google 登入或有效訂閱，細項依站上公告。條款歡迎個人研究並限制未經同意的大量或高頻擷取。 | 用已下載的 FinMind 實際持股算交集、增減、產業權重。 [功能](https://etfshenteam.com/) · [條款](https://etfshenteam.com/terms/) |
| FinLab 今日台股／資料庫 | 公開盤後概覽與免費 SDK 資料。一般免費台股歷史最後交易日為 2023-12-29，另有整表開放項。 | VIP NT$888／月，官網列 5,000 MB／日。AI 與 AI MAX 的額外權益主要是研究工具。可轉債及部分細表依鍵控管。商用另有方案。 | 本機最近帳號觀測為 VIP。11/25 清冊標 free 的 838 個台灣鍵均有本機收據。可轉債、PCF 及獨有歷史優先，基礎日線用官表接續。 [方案與例外](https://finlab.finance/pricing) · [SDK 下載文件](https://studio.finlab.finance/docs/details/get_data) · [本機逐鍵清冊](../artifacts/operations/finlab_free_transition_2026-11-25/catalog.csv) |
| FinMind 儀表板／API | 免費儀表板及歷史 API。未登入每小時 300 次、免費會員 600 次。部分免費資料須指定標的。 | Backer NT$699／月、1,600 次／時。Sponsor NT$999、6,000 次／時。Sponsor Pro NT$3,330、20,000 次／時，另有整日檔。各方案均限制原始資料轉售、鏡像 API。即時與分點有額外授權條件。 | 本機正式額度收據是 **Sponsor Pro，20,000 次／時**。分點逐價位、選擇權和主動 ETF 歷史已實際入庫，這是現有訂閱中與研究需求最吻合的一項。 [官方方案](https://finmind.github.io/Pricing/) · [授權](https://finmind.github.io/Disclaimer/) |

## 七個新興研究平台

| 網站 | 免費功能 | 收費或限制 | 本機取得方式與採購判斷 |
| --- | --- | --- | --- |
| Quants.tw | 官方 FAQ 表示目前全部免費。摘要可直接看，註冊可看法人、內部人、分析及提醒。 | 條款禁止大量程式抓取。FAQ 更正過舊「分點」指標，其來源是 TWSE T86 外資。 | 以 T86 作外資、以 FinMind 原分點作券商。不能將舊訊號標成券商觀測。 [FAQ](https://quants.tw/faq) · [條款](https://quants.tw/terms) |
| 台股雷達 TWSE Radar | 市場廣度、估值、策略頁與電子報可瀏覽，提供免費帳號及個人空間。 | 未核實獨立付費資料產品。匯出個人交易日誌與授權全站行情、策略歷史用途不同。 | 廣度、突破、處置事件研究使用本機歷史宇宙、日線與公告。 [官方平台](https://twseradar.org/) |
| 台股研究室 | 估值、財報、選股與回測可免費使用。每日個股研究的結論和首段公開，免費會員在發布日台北時間中午可讀全文。 | 推薦機制可解鎖提早閱讀。站方條款限制程式擷取、批次複製及重製，分享圖卡另有具名使用條件。 | 自算估值與成本回測，保存模型假設及公式版本。 [手冊](https://buytwstock.com/guide/) · [會員公告](https://buytwstock.com/articles/member-research-referral/) · [條款](https://buytwstock.com/terms/) |
| StockOwl 股票貓頭鷹 | 免費登入有近期分點反查、六類找股工具、個股、配息、自選與收盤通知。 | Pro 涵蓋分點勝率與交易風格、較完整回測參數、盤中／事件提醒。未查得對外提供全量分點原檔的方案。 | 已有分點主檔與逐價位資料，優先自行建模。 [官方功能與 FAQ](https://stockowl.tw/) |
| ETF Cross | 基本交叉持股、ETF 與產業權重比較及部分歷史異動可瀏覽。 | 站方說明會員訂閱解鎖進階工具。未核實所有功能的一致售價或全量資料授權。 | 以基金代號、持股日、標的、原單位及首次可見時間產生相同類型分析。 [平台及會員公告](https://etfcross.com/) |
| ETF 資訊網 | ETF 價格、配息、持股、投組比較，部分分析有 **7 天 CSV**。 | Pro 開放 30／90／180 天完整 CSV、部分歷史排行與去廣告。條款限制影響服務的大量或高頻自動擷取，商業再利用另有條件。 | 7 天匯出適合作人工樣本校驗。長歷史取原來源。 [免費／Pro 對照](https://www.etfinfo.tw/pro) · [條款](https://www.etfinfo.tw/terms) |
| ETF 持股透視 | 免付費輸入 ETF 和金額，計算穿透持股、金額與重疊。 | 未見付費資料 API。關於頁說明來源及商品涵蓋限制。 | 以本機持股表和使用者投組重算。槓反、期貨型、海外或現金部位須按實際資產建模。 [方法與範圍](https://etf-xray.twetf.workers.dev/about) |

## 七個市場儀表板

| 網站 | 免費功能 | 收費或限制 | 本機取得方式與採購判斷 |
| --- | --- | --- | --- |
| 股島數據 | 概念分類、個股法人、型態掃描與工具，官網表示免費註冊可用大部分功能。 | 進階分析需訂閱。付費價格、概念成員全年份及批次輸出權未核實。 | 價量型態可重算。概念股名單要保留加入／移除日，現行名單不足以回填歷史。 [功能與訂閱說明](https://www.twstockisland.com/features) |
| Figure 財經儀表板 | 市場溫度、利率、高股息 ETF 與金融試算工具，官網列免費。 | 未查得指標全歷史下載產品。 | 原始利率與價量用央行、FRED 原序列，另記自訂合成公式。 [儀表板](https://figure.tw/dashboard/) |
| LearnInvest | Free 有基本市場內容、圖表和部分工具。 | 個人 Pro 條款列 NT$450／月或 NT$4,500／年，可見更多研究工具。網站訂閱沒有給出所有圖表的批次建庫權。 | 市值加權、等權、跨市場輪動與公開 13F／COT 優先採原資料。 [首頁](https://learninvest.co/) · [方案條款](https://learninvest.co/terms) |
| 產業價值鏈資訊平台 IVC | 櫃買官方產業鏈圖可公開看。另有同名 IVC Intelligence 商業網域的研究預覽。 | 兩個入口的產品與來源不同。民間預覽頁聲明個別公司關係尚無經核實的對外發布。完整商業關係史與大量下載範圍未證實。 | 本機有 FinMind 產業鏈及流量。保留可信出處、關係方向、有效日、揭露日，才適合作多年供應鏈研究。 [櫃買平台](https://ic.tpex.org.tw/) · [同名預覽](https://ivc.com.tw/) |
| 證交所臺股儀表板 | 市場信用、借券、融通和違約概況。違約頁顯示最近申報日和五日趨勢，另有 2019-02-01 起的區間報表與 CSV。 | 免費公開匯出，常態機器下載與訓練須看個別資料授權。 | 融資與借券已有。違約金額、維持率及不限用途借貸須分別核對分母、申報時點與市場範圍。 [違約頁](https://www.twse.com.tw/dashboard/zh/credit/default.html) · [歷史報表](https://www.twse.com.tw/zh/announcement/bfigtu.html) · [融通頁](https://www.twse.com.tw/dashboard/zh/credit/general.html) |
| 台灣股市財務數據追蹤系統 Fulicash | 公開頁列市場、資產配置、現金流、交易匯入與投組績效。 | 收費方案、第三方大量資料服務未證實。個人資產與交易紀錄由各使用者提供。 | 自己的帳務資料在既有帳本。市場統計由官表取得。 [官網](https://www.fulicash.com/index.html) |
| 非凡股票熱力圖 | 可切換成交量、成交額、市值與報酬期間。 | 未見該圖的歷史數據 API。熱圖本身說明排除部分交易機制。 | 採交易所原始收盤及相同交易範圍重算，量先對齊股／張。 [熱圖與口徑](https://news.ustv.com.tw/heatmap) |

## 十五個成熟工具

| 網站 | 免費功能 | 收費或限制 | 本機取得方式與採購判斷 |
| --- | --- | --- | --- |
| Goodinfo! | 可瀏覽股利、財報、估值與籌碼表。 | 未核實公開的全站批次商業資料方案。本次從研究主機取首頁回 403。 | 原值用 MOPS、交易所與 FinMind。第三方表格只作人工查核。 [官網](https://goodinfo.tw/tw/) |
| 財報狗 StatementDog | 公開個股資訊、部分財報圖示和文章。 | 個股方案 NT$599／月，產業方案 NT$799／月。後者重點為產業、題材與產品組合。批次訓練另核權。 | 基本財報比率優先自算。帶來源及日期的產品組合與歷史同業分類才具額外採購價值。 [方案比較](https://statementdog.com/pricing) |
| 股狗網 StockDog | 免費會員有基本籌碼及行情功能。 | 付費含進階分點、權證、興櫃、可轉債與進階選股。官網列年方案 NT$8,500。 | 先比既有兩套分點來源及年份。若補得更早、同粒度且可匯出再評估。 [付費方案](https://www.stockdog.com.tw/stockdog/index.php?m=pctable) |
| CMoney 理財寶 | 免費安裝籌碼 K 線並使用基礎功能。 | 專業版開放較完整與不限次數的功能、籌碼日報與秘密券商等。不同老師、模組分開計價。 | 本機已有原分點，站方的「主力」分類屬模型定義。單純補日資料不必多訂。 [產品比較](https://www.cmoney.tw/app/landing_page/chipk/?page=indexContent&subpage=0) |
| WantGoo 玩股網 | 基本行情、部分籌碼、有限的時間窗。 | 進階會員提供較長分點期間、篩選與期貨未平倉歷史。批次另依站方條款。 | 可由 FinMind、TAIFEX 重建基礎指標。 [進階會員](https://www.wantgoo.com/event/advanced) · [條款](https://www.wantgoo.com/terms-and-policies) |
| Fugle 富果 | 註冊及 API key 可用台股基本日內與歷史行情，基本 WebSocket 有 5 個訂閱名額，歷史行情每分鐘 60 次。 | 進階行情、股務、盤後籌碼及期權依方案。開發者方案列 NT$1,499／月。各通道有各自限額。 | 已有台股價量和券商管線，適合作獨立校驗。期權、逐檔深度或即時延遲需在帳號可用時段實測才值得升級。 [官方 API 權益](https://developer.fugle.tw/pricing/) |
| XQ 全球贏家 | 免費版有看盤、圖表與基本功能，因電腦／App 而異。 | App 台股進階模組 NT$300／月、籌碼模組 NT$500／月。桌面和其他行情模組另列。 | 研究軟體授權與 API／歷史檔授權應分別報價。目前自有因子、回測與執行工具已可用。 [App 比較](https://webxq5.xq.com.tw/xqappmodule.aspx) · [個人版模組](https://webxq5.xq.com.tw/module.aspx) |
| 股市爆料同學會 | 公開貼文、討論、免費直播或活動。 | 可訂閱作者專欄，價格依作者。會員觀看權及貼文作者權利各自適用。 | 原生貼文、刪文與當時情緒都可能獨有。現有新聞文章不能代表完整論壇。只考慮有研究樣本和歷史使用權的資料產品。 [作者專欄機制](https://www.cmoney.tw/forum/partnership) |
| StockFeel 股感 | 公開產業、ETF 文章，可免費加入會員。 | 會員條款限制授權介面以外的取用及未經允許重製。未核實全量文章訓練產品。 | 原始公司公告或既有可用新聞優先，編輯文章另看授權。 [會員功能](https://www.stockfeel.com.tw/campaign/member-marketing) · [條款](https://www.stockfeel.com.tw/member/?view=servicepolicy) |
| 財經 M 平方 MacroMicro | 部分公開圖表與總經觀察。 | 個人訂閱、企業與 API 各有權益。獨家編製指標的下載／API 需洽 Custom。 | 央行、主計、FRED 等原發布序列先入庫。詢價限於獨有且有可用歷史版本的綜合指標。 [官方方案](https://www.macromicro.me/pro?openExternalBrowser=1) |
| TradingView 台股篩選器 | 基本篩選器與公開圖表。 | 進階圖表、警報、部分匯出按方案。部分交易所即時行情另計。官方條款限制行情的非展示、自動化使用。 | 原生交易所資料自行做截面篩選。圖表訂閱不列為模型行情採購方案。 [訂閱](https://tw.tradingview.com/pricing/) · [資料政策](https://www.tradingview.com/policies/) |
| TEJ | TRAIL 試用 API 只開指定表，每日 500 呼叫、50,000 筆，單頁最多 10,000，同查詢分頁最多 50,000。 | 正式資料庫、專有欄位、匯出及訓練需依合約。本機試用清冊 28 表，帳號回報試用到 2027-01-04。Smart Wizard 和試用 API 各按已驗欄位分工。 | 高優先詢價項目是可重現發布時點的原版財報、公司事件沿革、過去成員與退市覆蓋。先抽樣驗日期再決定。 [API 文件](https://api.tej.com.tw/documents.html) · [特殊事件資料庫](https://www.tej.com.tw/tejdoc/db-document/tw/wmktevt.html) |
| MoneyDJ 理財網 | 公開新聞、基金頁及部分產業研究。 | 內容、加值服務與資料授權分開，條款限制未經同意的自動下載，另有 AI 使用規範。 | 官網公開可閱讀的編輯內容不作訓練庫補值。基金主檔和淨值由投信與官方開放資料取得。 [網站條款](https://www.moneydj.com/z/ABMoneydj/aboutTermsService.djhtm) |
| HiStock 嗨投資 | 基本個股、公開法人及部分期選圖表。 | 嗨會員有月票／年票與進階服務，其他課程、作者產品分開計價。未核實歷史 API 或批次匯出權。 | 法人期選部位和 Put/Call 先取 TAIFEX。 [嗨會員](https://histock.tw/mall/product.aspx?id=4&pd=120) · [商城](https://histock.tw/mall) |
| 神乎科技 | 可查產品與 App 資訊。未核實免費行情 API。 | 神乎官方對所列看盤產品載明付費、個人帳號及金融資訊使用限制。不同產品價格需另查。 | 即時看盤需求才評估，歷史資料訓練優先既有行情。 [官方產品條款](https://www.fonestock.com.tw/fs_register/declare/twcharttrade.html) · [開發者 App](https://play.google.com/store/apps/details?id=com.fonestock.android.q98app) |

## 八個官方來源

| 入口 | 免費且能實際取得 | 授權與收費邊界 | 本機處理 |
| --- | --- | --- | --- |
| TWSE OpenAPI | 官方列 143 個 GET，開放介接。本次補入 ETF、公開發行公司、治理、權證、證券商等。 | OpenAPI 文件連至政府資料開放授權第 1 版，使用時應標示來源。網站其他服務與 eShop 商品依各自條款。 | 能對應既有同表就沿原下載器。定期定額採有歷史月份的官方報表。 [Swagger](https://openapi.twse.com.tw/) · [授權](https://data.gov.tw/license) |
| TPEx OpenAPI | 官方列 225 個 GET，涵蓋上櫃、興櫃、基金、債券、權證及指數等。 | 官方文件明示可介接並連至櫃買網站條款。個別開放資料的 OGL 聲明應依該資源，相關付費產品需另購。 | 新增公司治理／薪酬等指數及成員、價格分布、興櫃事件等。不同交易範圍保留原欄位。 [Swagger](https://www.tpex.org.tw/openapi/) · [條款](https://www.tpex.org.tw/web/inc/gtsm_disclaimer.php?l=zh-tw) |
| 證交所券商買賣日報 | 可用官方查詢介面查個股。 | 全市場統一檔、歷史及權證別有 eShop 產品。櫃買相應查詢也列有散布限制。 | 現有 FinMind 分點明細已覆蓋大段歷史。先向官方詢價目前缺的早期年份、價格檔及券商沿革。 [官方查詢](https://bsr.twse.com.tw/bshtm/) · [整批商品](https://eshop.twse.com.tw/zh/product/detail/34e615c34c4e4ca3b23fc732bd736f94) |
| 公開資訊觀測站 MOPS | 可查公告、申報、內部人、XBRL。指定開放資料與正式下載介面可取得資料。 | 網站條款限制未經同意的自動化方式。公司申報附件、季報彙整和轉供資料各自核實。 | 以 TWSE／TPEx 開放表、合規取得的季度檔與 FinMind 財報為主。初次申報時間、重編及附註加值單獨保留。 [MOPS](https://mops.twse.com.tw/) · [TWSE 使用條款](https://www.twse.com.tw/zh/terms/use.html) |
| TDCC 股權分散表 | 有全市場開放資料及個股查詢，資料粒度為證券、週、持股級距。 | 官方表示歷史檔自 2008 年 7 月建置，查詢保存窗口一年。建置日不能當成免費可下載的全歷史起點。 | 週資料走原下載器，較舊的 FinMind 完成分區自 2010-01-29。 [官方查詢說明](https://s.tdcc.com.tw/portal/zh/smWeb/qryStock) · [開放資料](https://data.gov.tw/dataset/11452) |
| 臺灣期貨交易所 TAIFEX | OpenAPI、日行情、部位、結算、Put/Call 及近 30 個交易日逐筆。 | 更早逐筆與其他交易歷史產品可向 E-Data Shop 申請。價格依產品及期間。 | 最新 OpenAPI 批次與轉交原下載器的端點均有清冊。更早完整深度委託資料優先詢價交易所。 [OpenAPI](https://openapi.taifex.com.tw/) · [歷史申請](https://www.taifex.com.tw/cht/3/hisAppForm) |
| 證交所 e添富 | 官方 ETF 篩選、規模、成交、配息與排行，產品頁設 CSV 匯出。另有政府開放的基金主檔與投信基金每日淨值。 | 各發行人完整持股、證交所行情、指數權重分屬不同資料。網站匯出功能未證實提供逐年所有持股歷史或全站鏡像權。 | 保存基金主檔與各幣別／級別淨值，並已補定期定額戶數排行。 [e添富匯出](https://www.twse.com.tw/zh/ETFortune/products) · [主檔](https://data.gov.tw/dataset/157399) · [淨值](https://data.gov.tw/dataset/11109) |
| 臺灣指數公司 TIP | 官網可看指數方法、指數值與成員調整公告。 | 成分、權重、企業活動調整與指數授權可在 TIP 專區依商品申購，涉及第三方共同編製者需核對權利。 | 先用免費交易所當日成員與報酬指數追新。需要多年每日正式權重與異動生效日的因子回測，再買精確指數。 [指數服務](https://taiwanindex.com.tw/promotion_and_service) · [官方商品](https://eshop.twse.com.tw/zh/category/main/3) |

## 原文另提到的兩個財經入口

| 網站 | 免費功能 | 收費與資料限制 | 本機處理 |
| --- | --- | --- | --- |
| Yahoo 奇摩股市 | 公開報價、個股與新聞頁。 | VIP 增加個股健診、行事曆通知等。報價及合作媒體文章有各自來源及條款。 | 台股收盤採 TWSE／TPEx，Yahoo 以既有來源補缺。新聞依每篇授權與來源處理。 [VIP](https://tw.stock.yahoo.com/subscription/) · [股市 App 條款](https://tw.help.yahoo.com/kb/SLN28775.html) |
| 鉅亨網 Anue | 公開新聞、行情與部分專欄。 | 網站及 App 訂閱另有付費內容。閱讀、轉載權及全文訓練授權需分別核對。 | 已有新聞索引與具來源的文本。不以付費專欄或跨媒體轉載推定全站可鏡像。 [鉅亨網](https://news.cnyes.com/) · [網站訂閱條款](https://stage.cnyes.com/cnyes_about/cnyes_sos05w.html) |

## 研究授權怎麼判讀

證交所定期定額戶數是政府開放資料第 143267 號，按月更新，適用政府資料開放授權第 1 版，使用時註明來源。當月同一投資人的不同帳戶可以分別計入，因此不能把排行戶數直接解讀為獨立人數。櫃買、投信與資料商應回到每一產品的授權。免費閱讀、會員可匯出、允許保存作私有模型訓練，是三個可以分別核對的權利。 [定期定額資料與定義](https://data.gov.tw/dataset/143267) · [政府資料開放授權](https://data.gov.tw/license)

FinMind Sponsor Pro 有付費帳號可用的商業整合範圍。即時與券商分點另有傳輸限制，各方案也限制原始資料鏡像或轉售。FinLab 以 SDK 取得所訂方案中的資料，原始資料再供應與商業使用須看個別合約。ToAlpha 的個人 MCP 條款更明列，未取得書面授權時，批量建庫、訓練與微調 AI 均受限制。 [FinMind 商業使用問答](https://finmind.github.io/CommercialUse/) · [FinLab 服務條款](https://studio.finlab.finance/terms) · [ToAlpha 使用條款](https://toalpha.tw/terms)

## 付費資料的優先順序

1. **早期分點逐價位與歷史代號對照**。若只做每日分點流向，先用已有的 2018-01-02 起日買賣量，詢價可聚焦 2014–2017。若研究需求是逐價位成交，問能否補 2021-06-30 前的同粒度資料。報價要列股票、權證、場別、零股／鉅額、最小交易單位、退市標的及私有模型訓練權。
2. **歷史時點的指數成分與基金實際持股**。要有公告日、生效日、權重、現金／期貨部位、重編紀錄與下市基金。以 TIP 及發行人為主。用一檔調整過成員的基金抽查調整前後再購買。
3. **首次發布與逐次修訂的財報、券商預估／共識**。抽驗數家公司的原始公布時間、當時可見值及後來修正值。若供應商只能交付現修值，優先用現有官表、FinLab、FinMind，保留版本差異。
4. **期權歷史委託深度**。僅在策略需要估算排隊、流動性或滑價時評估。日 OHLC、未平倉和 Put/Call 已有免費或既有帳號來源。

多個平台的主力分數、溫度、ETF 交集、均線突破及回測都是衍生資料。是否值得付費，取決於能否新增研究所缺的原始觀測、可驗證的更早期間或可用的原始版本，以及合約是否允許所需的保存、私有跨主機訓練和模型使用。單買 UI 會員，對已在本機的原始行情與財報沒有新增覆蓋。

若要將 FinLab 降回免費，11/25 帶台灣市場標籤的 885 個 VIP 鍵裡，880 個已有本機收據、2 個為來源全空、3 個以分區系列的示例鍵登錄。目前替代來源核對只證實 7 鍵的重疊區段相符、4 鍵的覆蓋或時段不同、874 鍵尚無已驗證的對應。當中包括可自行衍生的因子，採購應依策略真正讀取的欄位及降級後的追新需求評估。已存的舊資料和日後仍可取得的新增資料是兩項不同權益。 [逐鍵替代狀況](../artifacts/operations/finlab_free_transition_2026-11-25/catalog.csv) · [FinLab 方案](https://finlab.finance/pricing)
