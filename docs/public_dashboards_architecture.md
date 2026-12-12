# 公開面板架構與正確性契約

這份文件是公開面板的維護入口。目標不是描述每一行程式，而是讓人與 AI 在修改前能先回答四個問題：資料真值在哪裡、公開層可以做什麼、快取何時失效、什麼證據才算上線成功。

## 系統邊界

```text
本機資料／receipt／模擬帳本
        │
        ▼
stockagent.live.* snapshot builders
        │  僅投影 allowlist 欄位
        ▼
scripts/serve_public_dashboards.py
  ├─ 同源唯讀 API
  ├─ single-flight + stale-while-refresh
  ├─ ETag + gzip + 有界 LRU 回應快取
  └─ 安全標頭與靜態資源
        │
        ▼
services/public_dashboards/dashboard-core.js
  ├─ 同源 fetch／timeout／JSON 根型別驗證
  ├─ latest-request-wins 競態控制
  ├─ 共用格式化、導覽與更新排程
  └─ 跳過未變更文字／HTML DOM 寫入
        │
        ▼
所有已註冊公開頁面（隔日沖重用當沖 renderer）
```

公開閘道是唯讀檢視層，不是交易控制面。它不得送單、修改帳本、啟動訓練、觸發下載或將反事實回放改稱即時成交。面板部署只能重啟 `stockagent-public-dashboards.service`；不得為了更新 UI 重啟當沖模擬或交易引擎。

## 頁面與資料責任

| 頁面 | 主要 API | 真值責任 |
|---|---|---|
| `/` | `/api/overview` | 各面板的低成本可用性摘要 |
| `/taifex/` | `/taifex/api/status`, `/taifex/api/history` | TAIFEX 策略狀態與歷史投影 |
| `/tw-day-trade/` | `/tw-day-trade/api/*` | 當沖狀態、分鐘曲線、訊號、持倉、事件與公開資料進度 |
| [本人：個股研究／總體觀察](tw_personal_research.md)（`/tw-day-trade/stock/`、`/tw-day-trade/market/`） | `stock-research`、`stock-signal-versions`、`stock-score-attribution`、官方價量與檔案、`market-research`、`research-features`、`research-library` | 逐股逐版歸因、個股與總體原值。先驗證本人入口再讀快取；21FPenguin 受信 LAN 與本人 VPN 可讀，公網和一般成員不可讀。 |
| `/tw-overnight/` | `/tw-overnight/api/*` | 隔日沖獨立帳本；共用畫面但保留集合競價事件時間粒度 |
| `/shioaji/` | `/shioaji/api/status` | 永豐資料流程、配額、流量與儲存量 |
| `/finlab/` | `/finlab/api/status` | FinLab 帳號流量與研究來源下載 |
| `/finmind/` | `/finmind/api/status` | FinMind 共用帳號來源回補、新聞、本站請求流量及原始資料容量；九類歷史依明確順序，US 分鐘最後 |
| `/news/` | `/news/api/status` | 新聞全文 owner 的唯讀心跳投影；已知網址、實存正文、獨立媒體限流／退避與條件估時；不提供正文 |
| `/tej/` | `/tej/api/status` | TEJ 桌面／API 工作、完整欄位清冊、查驗範圍與條件估時 |
| `/openbb/` | `/openbb/api/status`, `/openbb/api/history` | OpenBB 封存與歷史進度 |
| `/data-monitor/` | `/data-monitor/api/summary`, `/data-monitor/api/details`, `/data-monitor/api/features`（完整相容回應：`status`） | 全資料來源的 receipt、覆蓋、freshness 與實存 Parquet 逐欄位清冊 |
| `/training/`、`/training/history/`、`/training/experiment/` | `/training/api/live`、`/training/api/live-loss`、`/training/api/status`、`/training/api/history`、`/training/api/final-folds`、`/training/api/experiment` | 跨市場即時訓練、期貨研究排程、資料版本、逐折 Loss、末折完整測試期報酬與最大回撤、回測及產物位置 |
| `/traffic/` | `/traffic/api/status`, `/traffic/api/history` | 匿名請求延遲、分階段耗時、吞吐、錯誤率、快取容量及 90 天趨勢 |

末折比較合併歷史目錄與期貨明細，依實驗身分去重。雙軸讀取整個末折測試區間的累積報酬、CAGR、Sharpe、Sortino、Calmar 與最大回撤幅度。商品篩選採交易模式與商品家族，舊資料保留來源所能支持的分類。缺少所選指標時，圖面另顯示缺值的組數。版本隨兩份已發布索引更新，畫面每 15 秒做一次條件讀取並保留選取。原計畫有最後折號時以該折完成為準，舊檔缺計畫時使用留存的最後完成折。

新增欄位時，應先在資料建置層定義語意，再加入公開 allowlist，最後才渲染。前端不得從名稱猜測單位、時區、成交狀態或資料完整性。

### 網站檢視權限（2026-10-20）

身分驗證由既有入口負責，網站授權與資料投影由唯讀 reader 負責：

| 入口／已驗證身分 | 可見頁面 | 報價投影 |
|---|---|---|
| Cloudflare 公開入口 | 總覽、台股當沖、隔日沖 | 原 `public_quote_display.json` 政策 |
| 私有入口上已登記的 visitor／special VPN 身分；visitor 代表一般 VPN 成員 | 全部已註冊面板，含新聞及相關唯讀 API | 原 `public_quote_display.json` 政策，沒有本人原始報價權限 |
| 實體本人 LAN、角色為 owner 的既有 WireGuard 金鑰 | 全部已註冊面板 | 原始觀測與帳本價格的私人檢視 |

公開網址不會因訪客自行提供 `X-WireGuard-Role`、轉送標頭、query 或瀏覽器儲存值而升權。
Caddy 以真實 socket 來源及路由器既有金鑰／位址角色對應，選擇公開、本人或成員 loopback
reader。正式 launcher 的 listener 分別為 `127.0.0.1:8770`（公開）、`127.0.0.1:8771`（本人）、
`127.0.0.1:8772`（成員）；
它們在同一程序內共用匿名流量觀測器，但保有獨立的回應 cache、single-flight 與靜態投影。
本人與成員 listener 都拒絕非 loopback 綁定，並且不新增公網／VPN 連接埠轉送。
頁面能力與 `private_prices` 分開；成員全站可讀，不授予路由器管理或 SSH 權限。
路由器上的 lab203 串流／同步例外、vastai1T 同步例外、SQL 公網服務及裝置隔離由各自既有規則維持。

`dashboard_access.py` 在頁面、API、靜態資源 dispatch 之前執行授權。公開首頁 HTML
在傳輸前移除私人卡片，公開 overview 只讀兩個台股策略摘要，不讀取或傳回供應商配額、
來源清冊與流量摘要。所有導覽依伺服器注入的 audience metadata 呈現；metadata 只控制
畫面，不是後端授權依據。`/api/access` 可唯讀確認當前 reader 的能力。

本人價格以 sanitizer 的明確 `private_prices` 參數決定，不能由資料 payload 的旗標開啟；
不以官方日價替換原始分鐘／估值／帳本值、不補缺值、不改動模擬／反事實標籤或交易資料。
密鑰、帳號與內部識別的現有 redaction、GET／HEAD 唯讀邊界仍保留。私人檢視不是對
公開行情轉載授權的判斷，公開政策配置與來源證據保持原樣。

JSON／HTML 的 ETag 綁定 audience；本人與成員回應為 `private, no-store`，公開動態回應
為 `no-store`。不同 listener 的 cache 不可交換，也不能讓本人 validator 驗證公開回應。
共用 JavaScript URL 必須更新版本，避免舊的 immutable 導覽保留私人頁面入口。

權限／偽造身分／價格／快取驗收：`test/test_dashboard_access.py`；原 gateway、公開報價、
共用導覽與明細 renderer 的回歸仍須保留。部署只更新唯讀面板與平滑載入 Caddy，
不得重新啟動交易、報價、Discord、WireGuard 或路由器。

## 不可破壞的正確性契約

- 缺資料必須顯示為缺口、等待、過期或部分完成；不得插值或用其他價格冒充。
- 當沖歷史回放與即時模擬是不同資料域。回放必須保留反事實標籤，不能宣稱是券商成交。
- 當沖 `/api/status` 為低成本摘要，`position_rows_included=false` 時其中的 `positions: []` 代表未載入，不代表當日沒有持倉。完整「持倉與生命週期」僅以受日期／模式／狀態篩選的 `/api/positions` 分頁為準；刷新摘要不得覆蓋已顯示的明細或將未載入標示成零筆。
- 當沖與隔日沖共用的訊號、持倉、事件分頁，只有日期範圍、offset／returned／total／has_more 和請求版本驗證通過後才可取代畫面資料；同篩選的更新失敗保留上一份並標示失敗，切換篩選時不得把舊範圍偽裝成新結果。分鐘曲線與台股官方來源監控遵守同一「保留最後成功資料並揭露更新失敗」原則。
- 每分鐘曲線的絕對權益持續從初始資金累積；使用者選定期間只把顯示報酬率的第一個可見點設為 0%，不重置絕對資金。
- 0050、2330 與 TXFR1 是 Buy-and-Hold 基準；跨日報酬以同一實體部位相對前一收盤計算。TXFR1 換月價差只調整外部現金，不製造投資報酬或槓桿。
- API 時間一律附時區或明確標示 UTC；瀏覽器顯示轉為 `Asia/Taipei`。
- 所有公開 API 回應根節點必須是 JSON object。錯誤回應不得被當成正常資料繼續渲染。

### 價格發布與交易報告

原始行情轉載與使用者的交易報告是不同的發布角色。`public_quote_display.json`
的來源授權只適用指定 dataset／grain／price role；已取得 API 存取權或價格數值
不構成行情公開轉載證據。官方開放日資料另列來源、行情日期和實際取得時間，
不得以日開收價替代帳本的分鐘價、VWAP 或當時 bid／ask。

使用者選擇公開的當沖／隔日沖模擬交易報告，由唯讀 endpoint 的可信 record context
和 `owner_paper_transaction_report_v1` 開關共同決定。只公開已有股數、原始價格及
有效交易紀錄時間的進出場；訊號執行價須對應同標的／模式／日期的持倉，成交事件
不得用委託價格冒充。nested 行情不繼承交易報告權限，缺成交、缺時鐘或未來紀錄
不補造。交易報告標為「模擬帳本成交・非券商成交」，這個使用者選擇不是行情
轉載授權，也不是法律豁免認定。發布層不得改動持倉、費用、股數或損益。

重測入口與查證範圍見 [價格發布分類修正](public_price_reports_2026-10-13.md)。

### 個股下鑽與總體特徵（2026-11-25）

- 當沖表格的股票代號連結帶交易日、階段、模式與既有公開訊號鍵，帳本回放與開盤頭各自保留原身分。只有發布指標或正式帳本指出該版本，才可關聯原 `execution_weights.json`；查不到指定版本時標示，不用新版本替代。舊「模式特徵摘要」是全市場加權輸入統計，不是個股歸因。
- 把「模型原權重 → 交易約束後目標 → 已提交／回放」與「開盤輸入來源」分開。相鄰版本只改開盤跳空欄位時的**全橫斷面權重差**，仍是既有對照，不當作完整逐股分數歸因。另有逐版分數歸因：原模型輸入、遮罩、完整可用 score 向量逐位通過才讀入較早歷史基準。積分梯度重算原版分數，各群組貢獻瀑布與具名日期熱圖可對帳；分組替換的差值不相加；分組 SHAP 使用同一份可追溯歷史基準、明標完整排列或取樣。詳細定位與公開規則見 [即時逐版分數歸因](agents/explainability.md#即時逐版分數歸因)。
- 個股訊號與官方價量是兩個獨立查詢，後者只按標的和日期共用讀取結果，不阻擋理由，也不因同股換訊號版而重畫。價量與名稱沿用官方日行情授權及來源收據；一次讀取同一批封存成員，以可驗證的日期界線篩解碼，不跳過窗外成員的完整性。總體頁的加權指數、美元兌臺幣使用官方 [11755](https://data.gov.tw/dataset/11755) 與 [7232](https://data.gov.tw/dataset/7232)；央行整包 CSV 以**原始觀測日**而非下載日期去重。多空比較按「模式＋標的」去重，只用同日已發布的非零目標，不是市場漲跌家數或建議。
- 本人 loopback reader 才能讀既有 `tw_public_stock_daily` 有效日衍生表；個股欄位與 `__MARKET__` 共用欄位分離。分類／單一特徵歷史按需讀取，保留 Null 與來源尺度；不提供任選檔案、原始授權庫或任意搜尋公開報價。其他原始來源的實存欄位與權限仍以既有全資料面板為準。公開／成員 reader 不能以身份標頭或 URL 查數值；要求的完整 DB 不等於全部能公網轉載。
- 靜態資產先變更時，新增連結要等已載入新版的 gateway 發出 `stockagent-stock-research=v1` 能力，避免舊正式 gateway 曝露 404。部署 gateway 與記錄歸因證據的 signal producer 各自驗收；網站上線不需重啟交易引擎。

本機驗收採 2026-11-24 資料：2330 有兩個模式非零目標及 62 筆官方日行情，個股衍生表有 109 欄、市場共用表有 51 欄。320／390／768／1366／1920 px 實測可由當沖表進指定版本；刻意延遲行情回應時，模型卡仍先顯示。2330 相同日期的官方日行情，冷讀樣本從 16.87 秒降至 1.93 秒；這是來源投影時間，不是公網或開盤出訊號的端到端計時。正式版本未切換，舊訊號的全特徵歸因也未回補。

#### 研究頁的閱讀順序與資料邊界

| 區域 | 網頁回答什麼 | 資料和失敗語意 |
| --- | --- | --- |
| 八模式訊號／逐股排名 | 此模式在指定階段選了這檔嗎？哪些輸入推高或拉低分數？ | 有目標、該階段已發布但無目標、無該階段證據分開。通過原版重現才提供完整 IG 軸；搜尋、切換方向和翻頁不改名次。缺原版不以整體投組特徵或事後行情替代。 |
| 個股事實與官方價量 | 這是什麼標的？公司／基金有什麼特性？ | 證交所及櫃買中心的基本檔、估值、月營收及按產業模板的列報 EPS；ETF 另用基金原表。正式開高低收、股數、成交金額與筆數各照原單位，缺值不補零。 |
| 總體觀察 | 市場價格、金融條件與實體經濟各更新到何時？ | 指數、匯率；隔夜拆款、外匯存底、日平均 M1B／M2 年增、CPI、失業率、進出口及差額、季調實質 GDP 年增。依原生日期／月份／季度獨立呈現，不把下載日充作觀察日，也不把模型方向家數當市場廣度。 |
| 本人資料目錄 | 這檔有哪些實際值？庫中還有哪些資料表？ | 個股及共用衍生表可跨類搜尋、選看歷史；另可按市場、來源、欄名分頁瀏覽全庫登錄索引。後者是現行 schema 清冊，不保證某日某檔有值。未授權的行情或私有輸入不因原始資產存在就轉為公開。 |

11/25 實測的衍生表分母：個股 109 欄（基本 9、價量 11、財務估值 21、籌碼 14、融資券借券 17、事件 20、規則 17）；共用 51 欄（市場 4、匯率利率貨幣 16、景氣貿易 15、期權 16）。這是**資料表欄數**，不是每個模型的特徵數。本人全庫清冊於同日 16:22 有 236 個登錄資料集／89,982 個逐表欄位紀錄，狀態 partial；未登錄／不可讀資料並未納入。個股資料的截至日、報表期間與擷取時鐘分列。

11/25 16:50 公網已切換至原生 reader `20261125T082021Z-61c489b5cb3f`。從真實訊號連結進入 2330 的多基底 22 盤後版號核對相符；public 開盤查詢則只有六個模式有發布證據。公網與本人入口的瀏覽器分別驗證了上市、ETF、上櫃、十條總經與兩條每日行情，以及 320／390／768／1366／1920 px。主頁點入另測 2560 px。公網受限 API 實回 403，本人入口可查 EPS 歷史和全庫欄位。今日 15:40 稽核的 830 個開盤修訂均缺原版輸入；以上不是今日逐股排名或下次真開盤的證明。[可重跑的瀏覽器驗收](../scripts/verify_tw_research_explorer.py)。

同日 17:10 的 reader `20261125T090819Z-e24bb8cd7fc0` 只為個股基本檔啟用單標的 Parquet 原生預篩。其他消費者保留原 Arrow 路徑；完整成員證據、符號、日期及欄位沒有縮減。以先前正式版的完整程式依賴和相同截止時鐘跑 30 個新程序，配對的完整 JSON 一致；2330／6488／0050 首查中位數分別從 2.12／5.20／1.39 秒降至 0.71／0.82／0.90 秒，不含程序／模組啟動及網路，不是公網一秒承諾。新 reader 另做七組全 payload oracle、原生測試和公網逐檔讀回。交易引擎與正式帳本未由此次部署變更。

## 性能與更新契約

### 訓練監看

`stockagent-training-live.timer` 每 10 秒查本機及已登錄 SSH 節點的 StockAgent `train.py` 程序。
以程序啟動時間和同一次跑程的 `progress.json` 綁定折數、回合、工作量與最後回報，依啟動樹
合併分散式 worker。多個獨立跑程使用同一產物路徑時，暫緩歸屬進度。頁面按市場分組並提供節點
篩選，標示節點中斷、上次觀測及進度逾時。瀏覽器只讀 `/training/api/live` 的欄位投影。新增
節點使用收集器的 `--remote`，網頁會從快照讀取節點名單。

未完成折的 Loss 從同一次跑程的 `epoch_curve.jsonl` 讀取完整的回合紀錄，曲線檔案未變更時
重用已投影的版本。清冊與曲線分開傳回，僅在開啟實驗明細時向瀏覽器提供曲線，測試 Loss 按
實際回報回合繪製。即時工作和歷史紀錄用相對產物目錄與訓練清冊的啟動時間關聯同一次跑程，
由 `/training/api/experiment` 回傳共同的折數清單及所選折明細。即時端需核對進度與清冊的啟動
時間。已觀測的程序連結可解析到這組實驗，程序離開後保留各折最近一次觀測的 Loss，等到回測
通過完成折驗收後由同一網址讀取成品。同目錄重新開始的版本各自顯示。歷史與排程原有網址仍可
定位，新增的排程實驗依已發布清冊核對折數。

`stockagent-training-monitor.timer` 每分鐘以既有驗證連線讀取期貨研究排程的 `progress.json`、
最後一筆完整回合紀錄，以及 SHA 核對過的排程順序，原子更新本機快照。閘道唯讀取用這份
快照，瀏覽器以相同頻率更新。最後成功擷取時間和每組訓練最後回報時間分開呈現。採集失敗
時保留前次資料並顯示中斷，採集暫停時標示快照逾時。頁面及 API 使用原有 LAN／VPN
授權。每組的明細由實驗 ID 與折數定位，網站只讀本機投影。收集器以逐折來源身分重用已完成
紀錄，再從 `epoch_curve.jsonl` 投影訓練與驗證 Loss。回測只接受已完成折的帳務序列，沿用排程
固定的連續轉倉比較程式，檢查決策日、帳務日、資料與執行指紋。首年和完整測試區間各用同一段
策略與基準報酬計算指標。大台一口依原始保證金補款，補款不算獲利。產物位置僅本人入口提供，
由來源清冊投影相對路徑，實驗明細不提供任意檔案存取。
梯度與帳戶回饋對照沿用主佇列後面的順序。收集器核對主清冊和對照組的發佈時間、
完整順序與基準綁定，兩份清冊屬於同次更新才一起顯示。

`stockagent-training-history.timer` 對本機、Vast 和 D 封存的 `markets`／`ablations` 建立
完成折索引。使用完成憑證、訓練清冊與原回測產物交叉驗證。當前進度由即時工作提供，歷史清冊及
各折圖表只列完成折。用資料指紋分組並保留各實驗各折的資料。Loss 從來源的訓練、驗證、
測試欄位投影，保留測試取樣範圍與缺值。優先讀每日報酬小表，從回報序列重建 `log10` 淨值、
逐折首年對數報酬、超額、Sharpe、Sortino 和最大回撤。讀 D 時核對所選原件雜湊，沿用既有
不可變清冊。網站依折載入數值投影。高頻長序列為顯示保留分段高低點與區間端點，指標用原始
全序列計算。以 100,000 回合、三條 Loss、8,192 個回測繪圖點及中繼資料估算單折 JSON 大小，
向上取到 16 MiB 的正常容量級距，讀取上限為其兩倍（32 MiB）。舊整包投影使用有界的離線遷移，
封存和演算法產物由各自的原 owner 管理。

回測比較可沿曲線選日期，點選固定日期。單日請求綁定實驗 ID、已完成折、帳務日及圖表版本。
期貨策略使用同一折的原始開盤／結算口數及權益帳本，商品碼、到期別及標的證券代號來自該日
經雜湊核對的輸入資料。中文簡稱依期交所商品及證券代號清冊補上，僅供顯示。大台基準以原帳本
顯示一口部位、交易與結算成本及外部補款，損益依交易盈虧扣成本。
單日投資組合另按月儲存並按需讀取。只有淨值序列的舊折顯示可核對的單日報酬和淨值變動。

### 最新完整訊號與提交中的唯讀重試（2026-11-05）

當沖頁的訊號預設採 `revision_scope=latest`，即所選範圍內每個交易日、每個模式
**最新已提交的完整決策**，不是最近 N 筆修訂，也不刪除 append-only 原件。
`revision_scope=all` 仍保留完整修訂入口；API 未指定此參數時保留原本 `all`
語意。隔日沖不因此改變原執行或訊號契約。篩選、快取鍵與回應驗證都納入 scope。

當日快速路徑須同時找到每個已選模式的精確 committed `signal_id`，以及等於其
`target_symbol_count` 的唯一股票集合。缺身分、計數、來源穩定性或讀到尾端上限
時，退回完整 canonical 投影，不可將有界 tail 標為完整。先選最新決策與每檔最後
紀錄，再套零目標、股票及狀態篩選，避免舊的非零目標復活。初始預熱應與實際
最新範圍、隱藏零目標及訊號 scope 一致，不先建一份未被畫面使用的全修訂回應。

完整來源投影以有界完整行批次解碼，仍檢查每行大小、跨 span、結尾及來源 generation。
此路徑有真實冷建置成本；不能用最新決策較小的工作量宣稱完整歷史重建也同樣快。

讀取撞上 projection rename 至最終 commit marker 的短窗口時，共用紙上明細 reader
最多用 750 ms、每次最多 20 ms 的等待重新檢查 compact commit fence，再執行原有
一次有界重試。不取得 writer lock、不更改財務 bytes、不快取未提交結果；持續變動、
損毀或預算耗盡仍回報不可用，由前端保留最後成功資料並揭露重試。這是提交一致性
等待，不是全站 rate limit 或併發上限。

日期篩選要同時保留「實際交易日集合」與「使用者起訖日」：1/1 與 1/2 可能選到
同一批交易日，但分頁回應的 `start_date` 不同。訊號及事件的完整回應快取鍵須包含
正規化起訖日；下層不可變資料投影及不含日期標籤的彙總仍可按相同交易日集合重用。
持倉頁本來即按每次請求重建範圍包裝，分鐘歷史快取也已包含起訖日，不新增重複機制。

同 owner、session、財務／歷史／報價完整 token 與 content revision 完全相同，僅
state revision 較舊的快取摘要，不得覆蓋前端已驗證的較新 snapshot；但仍須使用
保留的較新 snapshot 完成新篩選的明細及曲線載入。跨 owner、日期、content 或
完整 token 不一致仍拒絕並排程有界恢復，不能在清空範圍後直接返回而留下空畫面。

共用表格補強同時為動態 scroll region 增加鍵盤焦點、region 角色及 caption 名稱；
保留既有明確的 ARIA 名稱。平板頁內導覽可換行，訊號版本控制項沿用深色表單與
40 px 桌面／44 px 觸控尺寸。實測與未完成的部署門檻見
[200 萬候選及七模式恢復紀錄](tw_day_trade_unit_mgda_2m_candidate_2026-11-04.md)。

### 共用響應式與跨裝置契約

瀏覽器排版依 CSS pixel 與可用 viewport，不依面板的物理像素名稱猜裝置。HiDPI／2K
螢幕由 `devicePixelRatio` 提高銳利度，但相同 CSS viewport 應維持相同資訊層級。
`dashboard-responsive.css` 是各頁共用的響應式層；抓取頁之後只加
`dashboard-acquisition.css` 的共用資訊層級補強。頁面專屬 CSS 只保留品牌、
圖表與領域元件差異，不得各自複製全站導覽、觸控目標或表格窄版規則。

抓取相關頁透過 `body[data-acquisition-page]` 選擇 `dashboard-acquisition.js`
的宣告式欄位映射：狀態／工作、進度、配額、估時或吞吐四張摘要在前，完整清冊、
分階段預估、曲線、容量與口徑使用原生 `details` 在後。只移動既有 DOM，不複製
DTO 計算或新增 fetch／輪詢；少量已渲染欄位的變更合併到一個 rAF，同步原始值與
未知進度。警示仍在前，原 ID、事件處理、搜尋、分頁與開啟狀態保留。
舊深連結與程式化跳轉使用 `StockAgentAcquisition.reveal()` 展開祖先，開啟區塊使用
真實 section 高度，避免 `content-visibility` 的預估高度把目標移出 viewport。
全資料的明細與特徵仍接近 viewport 才載入；閉合節點的零尺寸不能當成可見。
provider 子頁共用同一版型，配額未知不冒充零；交易策略頁不套抓取摘要。
本次規劃、機制差異與驗收見 [抓取面板資訊層級](acquisition_pages_hierarchy_2026-10-03.md)。

- `dashboard-core.js` 建立同一套可收合全站導覽，手機預設關閉，Escape 與選取連結會收合；
  導覽與表單在觸控 viewport 至少保留 40px，主要控制至少 44px。
- 320–700px 使用雙欄（極窄時單欄）導覽與可換行的頁內跳轉，不以整頁水平捲動藏內容。
- 資料表在 1,100px 以下以實際 `th` 文字自動補上 `td[data-label]`，重排為保留全部欄位的
  標籤卡片；動態新增的列由一個共用 observer 補強。已有領域卡片版面的資料監控與
  TAIFEX 策略表排除重複轉換。
- 1,280×720／1,366×768 筆電不得出現文件、導覽或資料表水平溢位；1,920×1,080、
  2,560×1,440 與 2,560×1,080 使用較寬但有上限的內容區，避免內容只擠在中央小欄或
  無限制拉長行寬。
- 手機圖表可在明確標示的局部區域水平檢視，以保住分鐘刻度與曲線可讀性；不得讓整份文件
  水平捲動，也不得用隱藏欄位、截斷資料或 10px 以下文字假裝適配。
- 當沖／隔日沖的訊號仍屬首屏關鍵資料；完整委託成交事件只有接近事件區時才讀取。
  未啟用前須顯示載入說明，使用者捲動後才可視為事件 API 驗收完成。

完整重測入口：

```bash
node scripts/audit_public_dashboards_responsive.mjs 9229 \
  https://penguin72487.ddnsgeek.com \
  artifacts/benchmarks/dashboards/responsive-retest
```

固定矩陣涵蓋 320／390 手機直向、手機橫向、768／1024 平板、720p／標準／HiDPI
筆電、1080p、2K 與 ultrawide。每個 profile 必須跑完已註冊頁面，檢查文件／導覽／筆電表格
溢位、裁切與重疊操作元件、console／API 錯誤、代表性互動、延後明細及實際截圖。

### 2026-09-12／13 可重測的請求與快取邊界

- `createFetch` 回傳的是收到標頭的 Response；timeout 與上游取消訊號會保留到本文讀完。
  呼叫者必須使用 `readJsonResponse`／`readTextResponse`，不需要的本文使用 `cancelResponse`。
  同源檢查包含字串、URL 與 Request，並拒絕 HTTP redirect，避免跳出唯讀同源邊界。
- 每頁 `StockAgentDashboard.performanceSnapshot()` 留存最近 128 筆請求的標頭、本文、
  JSON parse 與總時間；只記 pathname，不記 query、payload 或使用者身分，不回傳伺服器。
- 所有頁面的 `performanceHistorySnapshot()` 另保存頁面載入、click/change/input 與 API
  到第二次 `requestAnimationFrame` 的瀏覽器觀測。它只寫同源 `localStorage`：全域最多 256 筆、
  每個 page/action/kind/path 序列最多 32 筆，且不保存輸入值、query、IP、User-Agent、Cookie
  或帳號。`/traffic/` 可按頁面／類型查看 latest、p50、p95、max、成功率及中位數主要耗時，
  也可複製 JSON 或只清除此瀏覽器的紀錄；伺服器不接收這些瀏覽器資料。
- 使用者事件的 `durationMs` 從事件 listener 收到到兩次 rAF，`inputDelayMs` 是事件 timestamp
  到 listener 的佇列時間；API 的 `durationMs` 包含取得本文與 JSON parse，`paintMs` 才延伸到
  兩次 rAF。兩次 rAF 只是繪製機會，不是螢幕像素已完成，也不是交易執行延遲。
- `Server-Timing` 的 `app` 是回應標頭前的應用耗時，`cache_wait` 是同步 cache-key 等待，
  `build` 是最外層同步 JSON 建置，`cache` 是固定結果名稱。背景刷新不冒充本次建置；
  各欄可能包含／重疊，不能全部相加。每個 keep-alive 請求都重設，不混入上一筆。
- 公開閘道另將每筆完成請求拆成互斥的 `cache_wait`、`build`、`write` 與 `other`；總和近似從
  handler 開始到 body 寫完的 wall time。每個階段與 allowlist 路由都保存 count、sum、max 及
  固定 histogram，因此 `/traffic/api/history?range=1h|24h|7d|30d|90d` 可比較 p50／p95／p99。
  分位數不是可加總量；找總延遲來源先比較各階段平均，再回到該路由的冷／熱實測。
- 持久監測只在 request path 更新有界記憶體計數；背景 writer 每分鐘將匿名聚合 append 到
  `/var/lib/stockagent-public-dashboards/performance/YYYY-MM-DD.jsonl` 並 fsync。systemd
  `StateDirectory` 以 0700 建立目錄、檔案為 0600；不保存 query、IP、User-Agent、Cookie、帳號、
  payload 或輸入內容。佇列丟棄及寫入錯誤必須顯示為 degraded，不能用記憶體成功冒充持久化成功。
- 程序內只保留兩天分鐘列與 90 天小時 rollup；7／30／90 天查詢不反覆展開十萬個 Python row。
  第一個不足一小時的邊界從對應日 JSONL 精確讀取，其餘合併 hour rollup。歷史 API 另有 55 秒
  single-flight response cache，避免無應用層 rate limit 時被相同長區間查詢拖垮。
- 每個存活分鐘都有 heartbeat aggregate；服務停止期間沒有 row。UI 以 coverage 顯示實際觀測分鐘，
  trend 遇未觀測 bucket 中斷折線，不得把缺口補成零流量或零延遲。服務正常重啟會先 flush 當前分鐘，
  新程序以不同 process key 接續；同分鐘各程序區段可加總，coverage 仍只算一分鐘。
- 瀏覽器頁面載入、互動、API、JSON、DOM／Canvas 與繪製機會仍只存在該瀏覽器的有界 localStorage，
  可在流量頁查看或手動複製 JSON。公開閘道維持 GET／HEAD-only，不為集中 RUM 新增寫入端點；因此
  90 天全站歷史是伺服器與路由真實樣本，不冒充所有訪客裝置的像素呈現時間。
- 本地 receipt 的熱快取以 dev/inode/size/mtime_ns/ctime_ns 檢查，不反覆讀取整份檔案。
  變動時才計算 digest；讀取前後核對 descriptor 與 pathname，避免原子替換競態。
  這是本機 Linux 檔案變動偵測，不是冷庫完整性證明，也不承諾任意遠端檔案系統語意。
- 完整分鐘曲線在同一份投影內共用時間轉換，沿用已排序順序；不刪分鐘、不改報酬或品質旗標。
- 當沖完成交易日的 09:01 與 09:02–13:29 必須逐模式驗證最新 append-only mark 的
  分鐘價格來源；270 個時間戳齊全不代表估值有效。盤中 Shioaji 斷線留下的 stale mark
  保持明示，不得標成即時可成交報價。盤後由分鐘曲線 timer 使用本地已驗證 K 線優先、
  缺口才查歷史來源；僅在來源完整、原始 fills 雜湊不變且 13:30 已接受端點保留時，
  將 09:01 改為完成分鐘 Close 的反事實估值。當日新建部位若缺少 09:01 bar，
  維持 waiting/failed；跨日舊部位可沿用先前已觀測成交價，但必須標為 stale。
  不以開盤價、未來價格或插值冒充。
- `benchmark_history.json` 保留 canonical 相容來源；其重建器同步發布
  `benchmark_history_projection/v1/{head.json,delta.jsonl,shards/...}`。日分片不可變且以內容 hash
  定址，head 原子切換，delta 只追加實際改變的 session。dashboard 必須逐 shard 驗證 schema、日期、
  筆數、路徑與 SHA-256；companion 缺漏或不符時回退 canonical JSON，不得把快取當真值。
- all-history final projection 失效時，`history-session-projection-v3` 以策略/live ledger session span
  digest、benchmark session digest、origin、product 與 schema 組合 fingerprint。未變日直接合併；少量
  變更只重建該日，超過安全界線則完整重建。任何快路徑輸出都須和 full-source control 點數及 hash
  相同。
- gateway 的 history 回應快取已保存序列化本文與 gzip 表示，因此公開 history 建置不得再把
  同一份大型 decoded Python object 留在 builder cache。直接使用 builder 的私有服務仍可選擇
  程序內物件快取；兩層責任不能同時保留同一份完整歷史。
- 瀏覽器收到 `minute_columns_v1` 後只保留解碼後的列資料；LRU 不得同時強引用欄式本文與列式副本。
  這是記憶體去重，不是刪除分鐘，點數與品質旗標必須保持一致。
- 全資料監控首屏只取得摘要及實體群組；逐來源明細在來源清冊接近 viewport
  時才讀取。摘要／明細仍來自同一份公開 snapshot，延後傳輸不能省略資料或改變完整度判定。
- `features` 是另一份由同一輪背景 snapshot 產生的唯讀欄位清冊，接近欄位區塊才載入，
  依市場、供應商、實體資料集分組，臺灣資料在前、加密貨幣最後；瀏覽器只逐頁建立欄位 DOM。
  每個實體資料集 × 欄位獨立列出名稱、型別、含欄位檔案數與實際非空值筆數。
  `non_null_count` 只在該資料集所有檔案已核實，且每個含欄位檔案的 Parquet row-group
  `null_count` 皆完整時顯示；否則只顯示已驗證下界。多型別顯示 schema drift。
  此處的 `dataset_first`／`dataset_last` 是整表時間界限，不是欄位首末有效值，
  更不是 point-in-time 發布或訓練可用時間。非 Parquet 原始格式仍由來源清冊顯示未核實，
  不可冒稱逐欄位已清點。台股公開資料訓練特徵、TWSE／TPEx 個股特徵、永豐個股補充
  特徵、期貨 v4 模型特徵與 Binance／OKX／Bybit 日資料特徵為獨立衍生家族，
  不加進原始群組筆數；舊版根目錄行情特徵獨立標示，避免冒稱與 1 分 K 去重。
  背景清冊在來源 footer 與分類定義未變時重用欄位快照，不每 30 秒重算所有欄位。
- 資料監控的 `record_stats` 是另一個證據域：最早／最新取實體 Parquet 時間欄位的
  row-group footer min/max，總筆數取所有選定實體檔案的 footer `num_rows`；不得把
  `start_date` 下載目標、`end_date` 回執日期或本次 `rows_this_run` 冒充實存首末筆／總筆數。
  30 秒背景 snapshot 每次最多重新讀取 4096 個新增或變動 footer，依檔案大小與 mtime
  快取未變檔；HTTP 只讀已完成的本機清冊。掃描未完成或 Parquet 損毀時總筆數保持
  未知；若列數可核實但檔案缺時間欄位／footer 統計，僅時間界限未知，不抹掉已核實列數。
  面板列出選定檔案、核實檔案及異常數；憑證閘門與來源根本不提供的粒度標不適用。
  台股官方資料逐資料集、台股研究分鐘資料按
  `trade_date` 唯一檔、台股微結構按交易日、三家交易所 1 分 K 與 Coin Metrics 按標的檔、
  Frankfurter 外匯按幣對檔、Yahoo 按台股／海外股票／加密／外匯分類。Shioaji 原始重疊
  回補 chunks 不加總。TAIFEX 日資料、期權全鏈、逐筆、OpenBB 端點封存、Dune、SEC／ETF、
  FRED、CFTC、Pepperstone 與免費公開觀測主表另有明確實體家族；衍生視圖各自顯示但不加進母群組。
  未涵蓋的原始分片、非 Parquet 及其他未建立無重疊主表契約的來源，必須顯示未核實，
  不能由批次回執列數填補。來源列與母群組是同一份實體資料，不能重複相加。
  有明確時區的實存時間轉為 UTC 比較；無時區欄位保留來源牆上時間（可能為臺灣本地時間），
  `snapshot_ts_ns` 明確以 Unix 奈秒解為 UTC。跨不同時間欄位的群組只比較日界限。
  實存時間不等於官方發布時刻或模型可用時間；不能把未附時區的欄位強制轉成瀏覽器時區。
  Binance／OKX／Bybit 的 1 分 K 若實存最新列落後於摘要的要求截止日或六小時新鮮度窗，
  群組與 1 分 K 產品列不可宣告已到最新；`requested_data_through` 保留原摘要供比對，
  `data_through` 改呈實存尾端，不覆蓋更強的 blocked／degraded 狀態。
- 全資料明細第一次只建立筆電 25 列／手機 10 列，其餘列仍可用「載入更多」取得；穩定排序鍵只在新
  details revision 計算一次，先依市場（臺灣優先、加密最後）與供應商，分類內依作業狀態排序；
  篩選不重排全部資料。欄位清冊第一次建立桌面 80 列／手機 25 列，其餘逐頁載入。details 回應不含 `groups` 時不得清掉已由
  summary 顯示的群組。
- TAIFEX 歷史服務將七個合法 range 的完整 display projection 原子保存於本機 cache；程序
  冷啟動可先回傳最後一份已通過 schema、range、mark-limit 及欄位白名單的快照，再以背景
  工作刷新。來源時間仍使用快照原值，不把 disk restore 冒充新資料；記憶體只保留最近三個
  range。公開閘道對大型 history 必須先固定欄位投影，再對異常巢狀值做敏感欄位清洗，不能
  先遞迴掃描即將丟棄的欄位。
- 一秒時鐘及週期刷新使用共用 visibility-aware scheduler；隱藏分頁不得持續做純呈現更新。
- 筆電驗收同時檢查文件與內部表格溢出，不能只看 document 寬度。事件表重用 compact-table，
  以換行保留六欄，不以隱藏／截斷或縮成不可讀字體換取窄版。

重測入口：`scripts/benchmark_dashboard_latency.py`（32 條路由、原始樣本、p50/p95/p99、
first/new-session/warm-reuse、吞吐、JSON 正確性、隔離 SSE、可選原始 history profiler），
以及 `scripts/audit_public_dashboards_browser.mjs`（已註冊頁面、Resource Timing、long tasks、
更新按鈕、無重載、截圖、API／版面錯誤）。測速工具遇錯仍留 receipt，HTTP／瀏覽器驗收失敗
回傳非零。HTTP timeout 是 connect/read inactivity timeout，不是單次完整下載的硬期限。

當沖端對端操作、顯示與資料覆蓋的獨立驗收見[當沖面板功能清冊](tw_day_trade_dashboard_acceptance.md)。

history profiler 的兩個 source 邊界不得混稱：

```bash
# final cache 失效，但允許驗證過的 immutable session projections
run_fintech_python scripts/benchmark_dashboard_latency.py \
  --profile-history artifacts/live/tw_day_trade_simulation \
  --profile-history-source-rebuild

# 同時 bypass session projections，保留真正完整 canonical scan control
run_fintech_python scripts/benchmark_dashboard_latency.py \
  --profile-history artifacts/live/tw_day_trade_simulation \
  --profile-history-source-rebuild \
  --profile-history-full-source-rebuild
```

數值、證據限制與可直接重跑的命令見
[`WEB_PROJECT_REVIEW_2026-09-12.md`](WEB_PROJECT_REVIEW_2026-09-12.md)。

### 2026-09-09 即時通知與關鍵畫面

- 2026-10-28 起，當沖頁依使用者要求改為進頁即讀取、其後每分鐘讀取最新可取得版本；
  隱藏分頁暫停，回到已超過一分鐘的分頁立即讀取，手動更新與篩選不受此限制。
  訊號、持倉及最近紀錄顯示各自版本與來源時間；讀取失敗保留前次成功內容並標示失敗，
  不把模擬成交稱為券商成交。這只改顯示節奏，不更動當沖引擎與帳本。隔日沖前端仍透過
  同源 `api/updates` SSE 接收唯讀 revision。
  公開服務僅監看既有 receipt：Linux inotify 察覺原子替換後喚醒所有讀者，
  不呼叫交易引擎、不送單、不下載，也不重啟其他服務。
- 本次 2026-10-28 驗收：當沖公網瀏覽器首載各請求一次訊號、已確認持倉、最近事件與
  status；以瀏覽器虛擬時鐘前進一分鐘後各增加一次，手動更新各再增加一次，沒有當沖
  SSE／revision 輪詢。中止兩個讀取請求可見失敗提示且保留前次訊號與持倉。另測手機
  首屏及隔日沖 SSE；79 項相關 Node 測試、13 項 Python 靜態／閘道測試通過。
  測試時網站健康仍為 degraded，這項驗收不等於開盤或成交成功。
- 全服務最多 64 條更新連線、一個檔案 watcher；每 topic 僅保存最新 generation，
  不累積逐客戶事件佇列。慢客戶寫入逾時 5 秒；15 秒心跳，隱藏分頁關閉串流。
  缺 inotify 時改用 250 ms 檔案檢查；串流失敗時前端每秒輪詢，正常時每 15 秒對帳。
- 隔日沖的通知不是資料本身。引擎 revision 改變，以及該 revision 的公開 status 快取完成，
  都會通知。前端以「已套用 status」而非「已收到通知」判斷進度，避免
  stale-while-rebuild 回傳舊畫面後就吞掉新版。來源缺口與等待狀態仍原樣顯示。
- history/signals/positions/events 快取鍵含內容 revision；前端分鐘快取也包含
  已套用 revision。當沖每次分鐘讀取都核對最新 revision，不因舊 TTL 隱藏已取得的新版本；
  隔日沖仍以通知與對帳更新。
- 當沖盤中共用 `api/notifications` 短訊息串流，但搶先看、模擬執行、分鐘估值分開對帳。
  新訊號獨立更新搶先看；分鐘點或基準寫入經帳本提交確認後，瀏覽器才重讀當日範圍的
  分鐘曲線及已確認權益／損益，不等整份 status、不抓全年歷史、也不重刷頁面。
  舊版本或短暫讀取失敗保留上一版；失去通知仍可用原每分鐘補查。已封存日期不跟著
  盤中通知跳動，沒有新行情或分鐘估值時不造點，也不把估值更新當成成交。
- 分鐘圖的策略分母取自啟用模式清冊，0 點的模式也必須出現在圖例；不以實際有線的
  模式取代分母。跟隨最新交易日但所選策略未有當日估值時，可自動讀前一個有資料的
  日期作明標的視覺參考；不改日期篩選、當日損益、歷史基準或段內起始 0% 的口徑。
  `observed_paper_cash_waiting_execution_v1` 是帳本證實前次結算且仍為現金時的當下
  估值（分鐘品質 bit 8），不算執行、成交、來源補缺或回放驗收。重啟從當下分鐘續跑，
  不把重啟後的現金回填成未觀測分鐘。
- 訊號請求先送出，分鐘歷史隨即獨立載入；兩者不互相 await。次要明細等主畫面
  後才載入。日期改變時過期 status 回應不得覆寫新篩選。
- 分鐘欄位只解碼一次；未變更曲線不重建 SVG，共用時間座標每分鐘只計算一次。
  保留全部既有分鐘點、缺口與品質旗標，不以下採樣、插值或偽造價格換速度。

測量腳本、冷熱快取限制及正式 HTTPS 驗收見
[`WEB_LATENCY_2026-09-09.md`](WEB_LATENCY_2026-09-09.md)。

資料是一分鐘更新一次的頁面，不應靠整頁 reload。背景更新取得 JSON 後，只更新變動區塊：

1. `dashboard-core.js` 的 `setText` 與 `setTrustedHtml` 會跳過內容相同的 DOM 寫入。
2. `createLatestRequest` 保證範圍或日期快速切換時只有最新回應可以提交；舊請求會被取消，不能覆蓋新狀態。
3. 首屏狀態與重型歷史／明細分開載入，重型曲線不能阻塞首屏。
4. 前端短期快取以完整查詢鍵區分日期與範圍，且必須有明確筆數上限。
5. 後端同一 cache key 只允許一個建置者；其他請求共用結果。過期但仍在 grace 期間的結果可立即回傳並在背景刷新。
6. JSON 回應快取同時受 `MAX_CACHE_ENTRIES` 與 `MAX_CACHE_BYTES` 約束。容量計算含原始與 gzip body；淘汰採最近最少使用順序。
   單筆超過容量的回應可傳給當前請求，但不常駐快取。正在建置／等待的 key lock
   與快取 entry 分開管理；淘汰不能替換等待者正在使用的鎖，失敗查詢也不能永久累積鎖。
7. 帶版本 query 的靜態資源可長期 immutable cache。任何 JS/CSS 行為變更都必須同步提高 HTML 中的版本號。

展開與收合由共用 `StockAgentDashboard.disclosures` 管理。原生 `details` 用既有
的穩定 ID、`data-disclosure-key` 或 `bind(details, key, defaultOpen)`；清冊依其
商品／供應商／節點識別，不使用標題、頁面日期篩選、陣列索引或當次資料版號作為分類鍵。
偏好寫入本機瀏覽器，不儲存快照或憑證，也不送出任何請求。首次載入維持各面板原預設；
動態重畫只在新節點套用。點定位連結使用 `reveal` 暫時開啟，不改偏好；重載帶有定位
標記的頁面仍尊重已儲存的收合選擇。當沖與隔日沖以
路由分隔；不同網域、瀏覽器設定檔或裝置不共用偏好。瀏覽器封鎖持久儲存時，當前頁仍
可正常展開／收合。折疊不取消資料存在或授權檢查。

快取只改善重複投影與傳輸，不能改變資料真值。快取鍵必須包含所有會影響輸出的日期、範圍、篩選、分頁與來源 revision。

當沖曲線預設前端選用 `resolution=1m&encoding=v2`，以一份共同 minute axis、每序列 indexes 與平行
數值／品質欄傳輸全部分鐘；`minute_columns_v1` 僅保留相容。不得把長區間的抽樣點稱為完整分鐘。
日期區間、期間歸零基準與完整點數須一起驗證；
大範圍極值計算不得使用 `Math.min(...points)` 等有參數數量上限的做法。
已回補的 `benchmark_history.json` 同分鐘優先於舊 `benchmark_marks.jsonl`，
即時帳本只能補尚未回補的分鐘，避免歷史 Close 與 Bid/Ask 因讀檔順序混接。

### 09:00 當沖延遲契約

`artifacts/live/tw_day_trade_simulation/opening_signal_latency.jsonl` 是每日開盤訊號的
小型 append-only 測速帳本。每個排程嘗試都須留下成功或失敗終態；成功列分別記錄排程喚醒、
漏失盤前補備、即時狀態準備、模型鎖等待、行情請求、推論輸入、模型推論、格式化與原子發布。
共享報價程序另記 request queue、provider、snapshot serialization 與 client round trip。

- 跨程序的 09:00、行情到達與 signal-ready 使用帶時區牆鐘；單一程序內的階段耗時使用
  monotonic clock。
- `PriceSnapshot.exchange_timestamps_ms` 是市場牆鐘，`timestamps_ms` 才是本機 callback
  收到資料的因果時間；兩者不得互換。行情覆蓋時間不是交易所 RTT 或券商回報時間。
- 目標 `1,000 ms` 同時呈現「第一個訊號」與「全部啟用模式」；不得因少跑模式就宣稱達標。
  `source_ready_from_open_ms` 與 `source_ready_to_signal_ms` 分開，避免把資料商尚未送達的時間
  誤判成模型運算。
- 當沖開盤路徑必須 `ensure_previous_signal=false` 且
  `previous_signal_backfill_limit=0`。當日帳戶從空倉開始，遞迴補生前幾日訊號不改變今日目標，
  只會增加延遲；測速列會保存這個守門結果。
- 公開頁仍為唯讀，不接受瀏覽器回寫測速。前端顯示本次 API 請求時間；伺服器每日趨勢以
  immutable signal-ready/published 與模擬帳本時間為準，不把某位訪客何時打開頁面混入策略 SLA。

重啟後，狀態 API 在完整帳本索引尚未就緒時只讀目前 state 與最新連續交易日尾段；
`STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR` 的完整日期、行數及 benchmark-history 索引在背景建立。
索引未完成時 `record_counts_ready=false` 且累積筆數為 `null`，不得顯示成零或同步掃描數 GiB
帳本來阻塞即時頁面。

## 台股策略身分與明細元件

`modes[].market` 是不可變的帳戶／帳本關聯鍵，`modes[].label` 才是目前部署策略的顯示名稱。
舊帳戶鍵包含 `gelu` 不代表還在執行 GELU：模型身分仍須用 selector、checkpoint
fingerprint 和 replay promotion receipt 驗證。不得為了改畫面名稱重命名帳本、
訂閱、signal key 或曲線 series ID，也不得在 JavaScript 寫策略別名對照表。

| 元件 | 責任 |
|---|---|
| `dashboard-core.js` | 同源請求、取消、排程、安全跳脫、避免重複 DOM 更新 |
| `tw-day-trade/app.js` | 篩選與請求狀態、最新請求優先、圖表與元件組裝 |
| `presentation.js` | 從 API 模式名稱解析顯示名稱、成交規則字典、期貨三態語意 |
| `detail-components.js` | 訊號／持倉／成交列、期貨徽章、共用分頁及錯誤／載入狀態 |
| `tw_stock_futures_catalog.py` | 完整官方名單驗證、快取索引、證券代號精確關聯 |

所有模式卡、篩選、曲線標籤、明細、feature 與稽核區必須共用名稱解析；
缺少名稱顯示「策略名稱未提供」，不得把舊 machine ID 當策略名稱。
改動名稱須納入 render revision；不需要重新載入整頁或重啟交易引擎。

「所有訊號」的期貨標記採用[期交所標的名單](https://www.taifex.com.tw/cht/2/stockLists)，
依 `證券代號` 與明確的「是否為股票期貨標的」欄位關聯，不能把選擇權、商品名稱相似
或歷史產品曾存在推論成現在有股票期貨。顯示「有期貨／無期貨（名單未列）／期貨未確認」、
官方商品代碼及名單取得日期。這是**最新名單註記，不是歷史訊號日期的資格或下單保證**，
不進入模型特徵、交易遮罩或回測成交判斷。

既有 `stockagent-taifex-futures-daily.timer` 在正式 daily panel 建置完成後，
透過 `download_taifex_contract_codes.py --stock-futures-only` 更新此名單；
名單更新失敗可見於維護狀態，但不會阻止正式 panel 建置。只更新輕量名單可執行：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/download_taifex_contract_codes.py --stock-futures-only
```

來源保存於 catalog-resolved `data_tw_futures/taifex_stock_futures_catalog.json`，
HTML 原文按 SHA256 保存在同層 `stock_futures_catalog_sources/`。
下載器須驗證 schema、唯一代碼、官方總計與異常縮減，再原子發布。
網站只讀本地、核對 rows hash；缺檔、hash 不符、未完成、時間超前或超過三天均顯示未確認，
不把失敗當成「無期貨」。只豐富當前分頁，不逐股票連線外部 API；名單版本／過期狀態
是訊號快取鍵的一部分。更新後至多等待公開 API 快取週期，不需重啟服務。

元件行為測試：`node --test test/test_tw_day_trade_components.mjs`；
名單／分頁／公開 DTO 測試：`run_fintech_python -m pytest test/test_tw_stock_futures_catalog.py`。

## 安全契約

- 瀏覽器請求限制為同源 HTTP(S)，不接受任意外部 URL。
- 公開資料使用明確欄位投影；禁止公開帳密、token、cookie、內網位置、任意檔案路徑或環境變數。
  既有 status 投影另以遞迴 credential-key guard 防止巢狀 API key／帳戶識別外洩，
  同時保留非秘密的 `revision_token`。這是額外防護，不代表任意自由文字可安全公開；
  新 DTO 欄位仍須逐一審查。
- 來源字串進 HTML 前必須經 `Dashboard.escapeHtml`。`setTrustedHtml` 只負責避免相同 markup 重寫，不是 sanitizer。
- 使用文字 DOM API 建立表格時優先指定 `textContent`；不要把來源字串直接串入 `innerHTML`。
- 公開服務保留 systemd 的 localhost 網路限制、唯讀檔案系統、隱藏 secrets、空 capabilities 與 `NoNewPrivileges`。
- 非 GET/HEAD 方法必須拒絕，未知路由與無效 query 必須 fail closed。
  不接受參數的 API 不可靜默忽略 query。GET/HEAD 不支援 request body／chunked input；
  拒絕本文後必須關閉連線，不得將尚未消費的本文解析成下一個 keep-alive request。
- gzip 必須遵守 `Accept-Encoding` 權重及 `q=0`，無可接受表示時回覆 406。
  identity/gzip 各有符合實際 bytes 的強 ETag；gzip mtime 固定以維持同內容可重現。
  兩種表示與 304 均攜帶 `Vary: Accept-Encoding`；GET/HEAD conditional request
  支援 weak comparison、ETag list 與 `*`。304 不傳輸本文，也不附錯誤的零長度表示。
  規範依據：[RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html#section-8.8.3.3)。

### IPv4／IPv6 公網與自動重綁（2026-10-13）

Windows Caddy 以 `tcp4/0.0.0.0`、`tcp6/[::]` 同時監聽，不綁動態 IP；
admin／WSL backend 仍僅 localhost。DDNS 的 A／AAAA 更新與 IPv6 轉送由路由器
既有 owner 負責，不新增 Windows Dynu updater。路由器以 host MAC 找目前的 IPv6，
保留 firewall-start 的延後重套與兩分鐘 reconciliation。

Windows 防火牆比對實際 Caddy listener 的 executable image；Scoop `current`
junction 不是 WFP 的實際執行檔路徑。一次管理員安裝後，獨立 SYSTEM task 在
開機及每分鐘檢查，只有不一致才原地修正專用 TCP 80／443 rule。沒有 listener、
路徑超出已核准的 Caddy install root、多個 executable owner 或 ActiveStore
readback 不符都保留失敗／等待收據，不刪舊 rule、不重啟交易服務。
SYSTEM 入口置於 ACL 保護的 ProgramData，非管理員僅可讀；不得從 AppData／WSL
執行日常 privileged task。既有 limited Caddy／WSL supervisor 保持不變。

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "\\wsl.localhost\Ubuntu-26.04\root\stockAgent\scripts\request_windows_public_caddy_firewall.ps1" -InstallMaintenance
```

維護收據：`C:\ProgramData\StockAgentPublicFirewallMaintenance\logs\firewall-maintenance.json`。
`success` 只證明該次防火牆 readback，不替代外部 HTTPS 驗收。可重測工具沿用
`scripts/audit_public_ipv6.py`；`--provider globalping` 同時要求三地各自的 IPv4／IPv6、
新 measurement、目前 DNS、HTTP 200 及有效 TLS。provider／DNS 失敗列為未驗證，
不能因同主機 WSL IPv6 curl 失敗就宣稱 WAN 中斷。每次工具使用六個外部 probe，
須遵守 provider 配額；沒有另設高頻 Internet polling。

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/audit_public_ipv6.py penguin72487.ddnsgeek.com \
  --provider globalping --url-path /tw-day-trade/ --timeout-seconds 55 \
  --output artifacts/benchmarks/dashboards/public-dual-stack-https.json
```

本輪證據在 `artifacts/benchmarks/dashboards/dual-stack-recovery-20261013/`。
自然 Windows 冷開機、強制 WAN 換前綴與所有客戶端的可達性須另外驗證；
ISP／電力／客戶端 DNS 問題不能被本機自癒機制保證消失。

## 抓取頁的請求與呈現邊界（2026-10-03）

完整先行方案、逐頁清冊與本次證據見
[抓取網頁全鏈工程檢查](acquisition_pages_engineering_2026-10-03.md)。
既有 gateway、背景公開快照、領域 renderer 與來源進度分母保持同一條責任鏈。

- 首頁逐一隔離獨立摘要讀取；失敗來源回未知值和固定來源標籤，不回 exception
  message，也不把失敗補成 0。五個 peer 共用 8 秒等待預算；這不是全部本機
  builder 的總工時保證。正常 cache TTL 與來源 API 限額不變。
- 分頁只有當 request、目前篩選、offset／limit、筆數／has-more、安全旗標與
  快照身分相符時才能提交。相同範圍失敗保留最近成功觀測；換範圍立即清楚
  區隔，不能混用舊頁或曲線。清冊選項消失時保留所選 scope 並註明，不能
  默默切回全部。
- `dashboard-core.js` 的 `observeVisibility` 和 `createDeferredRenderer` 共用
  展開、捲動、視野及前背景事件，收合時只保留最新參數。摘要照原節奏更新；
  大型表格／曲線在可見時處理，重新展開仍可取得最新資料。observer 不是
  provider 抓取排程，不得藉此更改下載、配額或資料發布規則。
- TEJ features、OpenBB history、全資料 details／feature page、網站 history
  的明細查詢依視圖需求啟動；沒有 IntersectionObserver 時也保留相同行為。
  流量頁首屏第四個指標改為最近一分鐘本站錯誤率；所選期間歷史錯誤率仍在
  歷史區，避免為了顯示摘要而讀取隱藏的歷史曲線。
- provider 的 `waiting_publication` 與全資料、合法 query、文字／顏色一致。
  FinMind 帳號用量的時間依 provider 觀測，不偷用本站請求紀錄的時間；TEJ
  沒有可供該配額格顯示的 HTTP quota，不多讀一份無用途的 status。
- 抓取頁共用快速導覽維持正常文流，不沿用舊來源頁的 sticky 規則；否則
  捲到明細時可能遮住原生折疊標題。響應式驗收必須先展開並捲到可見位置
  才等待按需資料，不得以隱藏表格沒有預先建立當作故障；未知頁名必須拒絕，
  不能悄悄縮小驗收範圍。

架構／請求回歸：

```bash
node --test test/test_dashboard_core.mjs test/test_acquisition_requests.mjs \
  test/test_tej_dashboard_requests.mjs test/js/data_monitor_feature_refresh.test.cjs
source scripts/runtime_env.sh
run_fintech_python -m scripts.verify_acquisition_dashboards \
  --base-url http://127.0.0.1:8770 --provider-examples --all-providers --engineering \
  --output-dir artifacts/operations/acquisition-ui-acceptance
```

這些是公開 UI、API、安全與工作量驗收；不代表 156 個來源標籤的底層歷史資料
全部抓齊，也不代表交易或訓練就緒。

## FinMind 估時與實際排程（2026-10-07，快照契約 13）

FinMind 的每分鐘背景快照、公開欄位投影與 renderer 必須共同支援
`scenario_projection_contract=1`。整體缺少某個情境的樣本，不可隱藏其他有效情境；
未知或過期快照仍不提供可靠倒數。既有九類歷史順序與追新插隊規則不變。
明確支援的能力契約，不應因生產者增加快照版本號而遭前後端的數字上限拒絕；
未知能力仍拒絕。公開 status cache key 包含最新原子快照的 inode／mtime／size，
新一代預估立即失效舊快取；瀏覽器只讀本機快照，不為顯示而呼叫 provider。

- 實際工作、下一筆候選取自近期 worker 狀態，與 ETA 的條件試算分開。
  超過三分鐘的工作取樣不繼續宣稱正在下載。零待發的歷史階段顯示
  「目前候選已查驗」，不是全歷史／未來追新完成。
- Free 的 `provider_empty`、`observed_empty`、`partial`、`failed` 都是未解重試，
  沿用收據的到期時間。獨立 Free worker 不作為 Complement 歷史的前置閘門；
  重試發出仍計入共用配額一次，未知發布／成功時間不補成現在。
- 分點本機彙總歸屬原始分點階段，既有在途／本機尾端仍需完成收據。
  本階段有量測工時但前置條件未知時，可以顯示本階段工時，不能顯示累計完成日。
- 大型檔案含本機彙總的服務成本，不可套用到每一個小型追新請求。
  追新優先使用近期已接受 JSON 請求的自有服務成本；樣本不足時標記代理或未知。
  滾動一小時流量是實際發出量，不是不同工作類型的共同容量上限。
  並行大型檔案使用相同配置至少兩批已接受的完整牆鐘耗時，含下載、驗證、
  必要本機彙總與持久化；不得把單一檔案工時乘 worker 數冒充容量。
  兩類工作均不突破同一帳號配額。
  追新模型請求、既有重試欠帳與歷史候選分開列出，欠帳不得重複計入分母。
- 僅獨立重試的條件試算重用同一串行容量投影；有其他前置重試時仍重算。
  全域工時不可誤用最後一階段的本階段工時。重試耗盡紀錄與 25 GiB 容量保護保留。

驗收以 `scripts.verify_finmind_scheduler_dashboard` 檢查三種寬度、實際可用情境的
數字／台北完成日期、已查驗標籤、九類進度及零瀏覽器 provider 呼叫；
只有 API 200、列數正確或 spinner 不算估時驗收。
當次證據：[FinMind 面板修復驗收](../artifacts/data_quality/finmind_web_schedule_eta_2026-10-06/acceptance.json)。
最新版／並行吞吐驗收與量測邊界見
[FinMind 並行管線報告](finmind_parallel_throughput_2026-10-07.md)。

## 新聞全文進度頁（2026-10-08）

`/news/` 沿用 FinMind CSS、共用導覽和 `dashboard-acquisition.js` 的摘要／原生
折疊資訊層級；首頁與各面板導覽都有入口。`/news/api/status` 只讀 canonical
`data_news_fulltext/status.json`、來源設定及審查清冊，投影 `schema_version=1` 的 allowlist DTO。
不開 SQLite writer、不掃正文／Parquet、不呼叫新聞、FinLab 或 FinMind API；
正文、HTML、金鑰、授權文件、文章 URL、私人路徑與自由格式錯誤不公開。

- 全域分子是實存正文唯一網址，分母是已清點唯一網址。股票關聯 metadata 列、
  正文版本及 complete 狀態分開；這不是全網／所有歷史完整率。全來源清冊不截成
  Top K，前端每頁 24 個，保留搜尋、分類、排序及最後一頁。
- 訓練資料集品質另依私有 `artifacts/data_quality/news_corpus_quality/latest.json`
  指向的原始稽核與獨立讀回投影：必須核對報告雜湊、來源快照、來源／受理
  分組和現行資料集 manifest；只公開版本筆數及受理狀態，不公開正文、文章身分
  或檔案路徑。已受理和私有待受理分開，版本數不能減到網址佇列或當成已修復。
  manifest 換版、證據缺失／損毀／超過讀取上限，或更新失敗時顯示未知；零個
  命中也不代表其餘全文已通過審查。相關檔案變動會使新聞快取世代失效；僅發布
  本機證據指標，不觸碰新聞佇列、資料集或發布者。
- CMNews 標籤網址被列為標題的稽核使用另一個證據指標，和全文版本數各自
  核對、失效與顯示；兩者共用一次 manifest 讀取，若兩次投影之間切版，
  同一回應的兩類結果均退回未知。標籤網址只是稽核時的路徑與當時來源 head
  觀測，不證明來源頁內容，也不能加進全文或下載佇列進度。被參照的證據檔
  暫時缺失後重新出現，也須使新聞快取失效。
- 來源審查後續問題只投影 `open`、`none_recorded` 或 `unknown` 和來源鍵數；
  別名可能重複，未知或未列問題不等於來源已完成。不公開問題文字，不將狀態當作
  抓取授權。清冊無法驗證時關閉該篩選並回到全部，原下載佇列不受影響。
- 原始 UTF-8 正文大小、owner HTTP 回應 bytes 與壓縮磁碟容量不同；總下載量未知。
  流量是目前 owner 累計，不冒充 FinMind 的滾動一小時數字。
  client 配置間隔／並行與實測請求間隔分開，未確認的官方總配額、餘額及重置時間
  都不捏造。
- 條件估時只以當前 owner 全經過時間（含等待／失敗）和耐久保存版本外推已知可
  回補網址。獨立來源工時取最長，不相加；無有效速率、冷卻、磁碟等待、排空、
  設定交接、停止、數量不一致或過期時不給有效 ETA。未知／被拒絕來源仍在，
  `all_sources_eta_seconds=null`，不提供全網歷史完成承諾。
- owner 的 `cycle_complete`／`waiting_next_due` 是正常續批／等待，不能誤報停止。
  `draining`、`waiting_disk` 與終止的 CLI 狀態另列。快照年齡上限 180 秒；
  前端每 15 秒唯讀刷新，隱藏頁停止輪詢，失敗保留數量與篩選、暫停 ETA 並有限退避。
- API 為 `no-store`，伺服器 15 秒內共用已清理回應，來源快照／設定世代變更立即失效。
  news cache 命名空間只留一個世代，避免每 15 秒累積數百個媒體清冊；
  其他頁快取不受影響。API 沒有 stale grace，過期估時不可藉舊快取續用。

相關測試為 `test/test_news_dashboard.py` 及 `test/test_news_corpus_quality_dashboard.py`，包括來源數量、秘密不外洩、owner 各階段、
冷卻／過期／無效數字、全清冊／cache 世代，以及真實 Chromium 手機控制、
更新失敗恢復和零 publisher 請求。部署後另跑：

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/verify_news_dashboard.py \
  --output-dir artifacts/data_quality/news_dashboard_20261008/public-v1
```

這個入口明確使用 `cpu-2d`，驗證桌機／平板／390 和 320 CSS-pixel 手機的實際值、
原生控制、全部分頁、HTTP 唯讀邊界及截圖；不宣稱 GPU/WebGL 或全文品質／
所有歷史完整性已驗收。當次部署與剩餘界限記於
[新聞管線紀錄](finmind_news_schedule_eta_2026-09-29.md)。

## 修改與驗收清單

每次修改至少完成以下檢查：

1. `git status --short`，確認沒有覆蓋無關的既有修改。
2. 對所有前端 JS 執行 `node --check`。
3. 執行公開閘道、對應資料建置器與頁面 shell 測試。
4. 驗證同一冷 cache key 的併發請求只建置一次、回應快取不超過筆數／bytes 上限，範圍切換只有最新請求可提交。
5. 以 GET 驗證本次影響的已註冊頁面與公開 API；檢查 status、Content-Type、gzip、ETag、CSP 及敏感欄位掃描。全站驗收仍須跑完全部註冊頁面與 API。
6. 重啟前記錄交易引擎 PID／restart count，只重啟公開面板服務；部署後證明交易引擎 PID 未變。
7. 分別量測冷請求、熱快取、本機閘道及公網端到端時間。網路／TLS 與應用建置時間要分開報告，不能用熱快取數字冒充冷路徑。
8. 檢查本次啟動後 journal 無 traceback、fatal、watchdog 或持續重試。

沒有瀏覽器渲染工具時，只能宣稱靜態 shell 與 API 驗收通過；不得宣稱已完成像素或互動視覺驗收。
