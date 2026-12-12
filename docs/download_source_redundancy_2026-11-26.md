# 下載資料主來源、補缺與校驗

本次查核從 2026-11-25 晚間到 11-26 凌晨。清點了 **34 個本機 `data_*` 名稱、54 個冷庫登錄項、2,782 個監控註冊項**。監控有 793 個啟用資料端點及 1,805 個別名。另保留 FinLab 官方目錄的 3,150 個資料鍵清冊。註冊項、實體檔名、資料鍵各有自己的分母。OpenBB FRED 長表已可查詢，成品末日為 2026-07-18。監控已顯示快照過期與原本的歷史覆蓋，公開端點的時效矛盾計數已回到 0。

- [下載來源逐項清冊](../artifacts/operations/cross_source_download_inventory_2026-11-25/registered-downloads.csv)
- [本機目錄與冷庫登錄](../artifacts/operations/cross_source_download_inventory_2026-11-25/local-data-roots.csv)
- [FinLab 資料鍵與既有替代欄位](../artifacts/operations/finlab_free_transition_2026-11-25/catalog.csv)

## 已驗證的重疊

| 範圍 | 實測 | 保留與採用 |
| --- | --- | --- |
| Frankfurter 專用目錄與舊外匯目錄 | 870 個同名貨幣對。817 組的舊歷史日期及全部六個數值欄由主來源覆蓋，包含成交量原本為空。53 組 Yahoo 行情有價位差異，另有 5 組只在舊目錄。 | 已發布單一 DuckDB 查詢視圖，817 組重疊直接讀 Frankfurter，保留 58 組第二來源系列。一共 928 組系列。日更腳本預設統一寫入 Frankfurter 專用根。 |
| TWSE／TPEx、FinMind 台股未還原日價 | 查 2014、2020、2024、2026 四個交易日。有效同鍵收盤價全部相等。11/25 同標的日鍵 2,414 組，收盤價可比較 2,366 組，全部相等。 | 收盤價優先取交易所，FinMind 保留較早及範圍外的原值。 |
| TWSE／TPEx、FinMind 台股日成交量 | 11/25 共 969 組不同，其中 TPEx 942 組 FinMind 較高，TWSE 27 組 FinMind 較低。2014、2020、2024 抽核日的成交量差異集中在 TPEx。11/25 另有 54,750 個 FinMind 鍵不在本次官表範圍。 | 保留各交易機制的統計欄與市場範圍。FinMind 官方對其日成交量有鉅額交易的口徑說明。 [FinMind 技術面文件](https://finmind.github.io/tutor/TaiwanMarket/Technical/)、[TPEx 交易制度](https://www.tpex.org.tw/zh-tw/mainboard/trading/rules/system.html) |
| OpenBB FRED 與本機 FRED 首次發布 | 比對 11 個系列、33,836 個同系列同觀測日值，2,649 個數值不同。差異包含 DTWEXBGS、NFCI、WALCL 等。 | 一般查詢採現修值，回測依首次發布或當時所知版本，保留發布時鐘。 [FRED 即時期間定義](https://fred.stlouisfed.org/docs/api/fred/realtime_period.html) |
| OpenBB／Yahoo 的 AAPL 日線 | OpenBB 本機樣本的底層服務為 yfinance，6,674 個重疊交易日的未還原收盤價全部相等。 | 未還原收盤優先讀 Yahoo 原有資料。公司行動欄位仍依個別定義核對。 [樣本收據](../artifacts/operations/cross_source_download_inventory_2026-11-25/us-aapl-sample.json) |
| FinMind Complement 和 Sponsor | 現場 Complement 狀態把台股價量、還原、法人等已接管工作委派給 Sponsor。法人寬表由既有長表生成。 | 同帳號同端點由 Sponsor 優先全市場取一次。Complement 保存原有獨有期間，並在原委派失效時接續。 |
| TEJ API 與 Smart Wizard | 原分工已啟用，`TRAIL/TAPRCD` 有 33 個已核對欄位映射，對不明範圍保留 Wizard 接續。 | API 優先在實際已覆蓋的表號、欄位、期間，其他歷史仍由 Wizard 排隊。 |

台股核對沿用原 FinMind 來源稽核，修復增量 Parquet 轉換後舊稽核拿整檔 SHA 核對封存清單的問題。現在直接核對官方來源識別、實際所有 Parquet 成員和 FinMind 收據，保留市場別、精確等值與不同口徑。每次稽核只留下摘要與少量差異證據。

[台股逐日收據](../artifacts/operations/cross_source_download_inventory_2026-11-25/) · [FRED 核對](../artifacts/operations/cross_source_download_inventory_2026-11-25/fred-current-vs-first-release.json) · [外匯逐貨幣對核對](../artifacts/operations/cross_source_download_inventory_2026-11-25/fx-pairs.csv)

## 主、次來源

合併以 **同標的生命週期、場館、觀測時間、交易時段／涵蓋範圍、粒度、欄位、價格調整、幣別、單位、資料版本** 為共同鍵。主資料缺失時可採經驗證的補值，並記下該格的來源及可用時間。閉市、無交易、上游空值保留原意。若同鍵不同值，採用指定主來源，保留待調查的差異證明。

| 資料族群 | 主來源 | 次來源與校驗條件 |
| --- | --- | --- |
| 台股日線與市場官方資訊 | TWSE／TPEx 依市場及交易機制，還原價另維持同一還原政策 | FinMind 補早期歷史、興櫃／權證以及明確缺鍵。FinLab、TEJ、Yahoo 核對有效收盤價或已證明同口徑的欄位。 |
| 台股一分鐘與逐筆 | 永豐具契約的原生盤中行情，保留實際報價／成交時鐘 | FinMind、FinLab 補具體股票日缺口。逐筆保留明細，分鐘依完整覆蓋可衍生。盤後、整股、零股分開判定。 |
| 法人、當沖、融資、借券、分點、估值 | TWSE／TPEx 原公布，FinMind 接已核對原站欠缺的區間 | FinLab 與 TEJ 按法人分類、分點鍵、股數及公布時鐘校驗。估值另核對 EPS 與股利計算口徑。 |
| 財報、公告、月營收、公司行動與集保 | MOPS 財報／公告、TWSE／TPEx 公司行動、TDCC 集保 | FinMind 補缺值，FinLab、TEJ 補已核對的欄位或歷史版本。維持單季／累計、合併／個體、修訂時點。 |
| 可轉債 | TPEx 公告原文；FinMind 追已驗證的日成交長歷史 | FinLab 等價成交價格可按日期與債券碼核對。發行、轉換及議價各自保存。 |
| 台灣期貨、選擇權 | TAIFEX 官方結算、全鏈日行情、規則；永豐原生分鐘及即時 | FinMind、FinLab、TEJ 依實體合約補缺。日／夜盤、到期、履約價、成交價與結算價各用對應欄。 |
| Binance、OKX、Bybit | 各場館的原生 1 分鐘與合約特徵 | 同場館封存補 REST 缺口，新日線由完整分鐘聚合。Binance Data Vision 工作範圍是 Spot 和到期合約，USD-M 永續由既有永續下載器接手。 [Binance 封存格式](https://github.com/binance/binance-public-data/) |
| 鏈上、加密合成價格、ETF | 區塊原始事件及版本化公式、SEC 原申報及發行商持倉 | Dune、Coin Metrics、DefiLlama 只在相同合約、指標公式、日界或發行商口徑時交叉看。綜合價格與單一場館成交是各自獨立的量。 |
| 外匯 | Frankfurter 專用根保留具名央行定盤。Yahoo／券商保留其市場 OHLC。 | 同央行、方向、定盤時間可校驗。多央行 v2 保留來源身分。 |
| 全球股價、公告、財報 | Yahoo 專用根保留已核實的 Yahoo 行情，SEC 原申報保留公告時鐘 | OpenBB 先看實際底層 provider。相同 Yahoo 查詢可用本機已驗結果。同標的的額外 VWAP、股息、拆股、不同價格調整保留。 |
| 全球與台灣總體、地政、氣象、災害 | 原發布機構的系列、地域、網格、事件及版本 | OpenBB、FRED、資料入口及模型派生用來填獨有範圍或核對可比數值。觀測頻率、季調、單位、歷史修訂要一致。 |
| 新聞 | 原媒體 URL／文章 ID、版本與可見時間 | FinLab／FinMind 提供索引與股票關聯。有相同原文時只讀同一文章內容，保留各來源指向及發布證據。 |
| 其他已保存的專有欄位與主檔 | 各自可驗證的原發布來源 | 無等價證據的資料按原語義追新。FinLab 付費期間仍沿現有原服務補獨有鍵。 |

## 追新與回收順序

1. 主來源的即時資料與當日已發布的固定增量先跑。每個帳號按實際固定窗口保留配額。
2. 主來源缺日期、欄位或標的時，先找本機同鍵收據，再由原下載器讓已驗證的次來源補欠缺部分。唯一欄位與歷史版本保留。
3. 可從已保存的原生資料重算的日 K、寬表或投影，使用原 builder 或查詢視圖，減少第二次下載。不同場館仍按各自來源更新。
4. 先校驗本機既有資料。需要額外 API 時，用保留完增量及缺口後的配額，取有意義的有限樣本和發布邊界。新校驗樣本全鍵、全欄一致時，只留核對收據、雜湊與計數；差異或獨有觀測保留相應證據。

2026-11-26 00:26（台北）在 Yahoo 原寫入鎖下完成 E 工作碟回收。**817 個已被增量索引取代的舊整檔釋放 209,379,328 bytes（199.68 MiB）**。回收前從 D 的固定 `yahoo-market` 版本逐檔復原 **207,667,016 bytes**，每檔與 E 的原始位元組和 SHA-256 一致。回收後以原外匯入口重新開啟 875 個系列，其中 817 組的歷史 **5,409,858 筆**透過增量索引讀回。D 的原始快照有固定 pin，保留舊格式的復原路徑。這次釋放的是 E 中的舊實體整檔。舊配置仍使用的固定增量成員和冷庫原檔保有各自的歷史版本。

- [E 回收收據](../artifacts/operations/cross_source_download_inventory_2026-11-25/fx-baseline-retirement.json)
- [D 原檔核對與回收計畫](../artifacts/operations/cross_source_download_inventory_2026-11-25/fx-baseline-retirement-plan.json)
- [回收後的原入口與主視圖讀回](../artifacts/operations/cross_source_download_inventory_2026-11-25/fx-post-retirement-readback.json)

外匯查詢視圖位於 [canonical-fx.duckdb](../artifacts/operations/cross_source_download_inventory_2026-11-25/canonical-fx.duckdb)，資料表名為 `canonical_fx`。以 `pair, source_scope, date` 查詢，舊 Yahoo 市場行情及 ECB 定盤同時存在時會保留各自的 `source_scope`。本次視圖固定原 Parquet 成員的讀取路徑。Frankfurter 專用根由既有排程追新，重跑 [稽核入口](../scripts/audit_download_source_redundancy.py) 的 `--compare-fx` 可生成後續查詢版本。

2026-11-25 台股日收盤合併視圖實讀 **57,164 筆**，其中 **2,414 筆**由交易所原表擁有、**54,750 筆**僅在 FinMind。交易所鍵中有 2,366 筆有效收盤價，FinMind 獨有鍵中有 15,593 筆。交易所存在該鍵時，採其未還原收盤價並保留官方空值。只有交易所缺鍵時才採 FinMind。有效收盤價的重疊在當日全相符。969 筆成交量差異仍列於雙來源核對。官方成交量以股計並獨立保存，FinMind 欄位保留其原來的鉅額交易範圍。合併發布的是可查詢視圖，來源行情及訓練配置各自維持自己的版本。

- [11/25 台股日收盤合併視圖](../artifacts/operations/cross_source_download_inventory_2026-11-25/canonical-tw-close-2026-11-25.duckdb)
- [11/25 台股來源核對與視圖收據](../artifacts/operations/cross_source_download_inventory_2026-11-25/tw-2026-11-25-merged.json)

回收後全外匯 OHLCV 稽核找到 57 組 Yahoo 原生行情共 13,772 筆高低價異常。57 組都有既有來源重查收據，舊資料中仍有異常。ECB 定盤只用於同口徑的定盤資料。外匯行情需有對應相同時段與價格定義的來源證據才能修補。 [回收後外匯稽核](../artifacts/operations/cross_source_download_inventory_2026-11-25/fx-ohlcv-after/latest_summary.json)、[ECB 匯率方法](https://data.ecb.europa.eu/methodology/exchange-rates)
