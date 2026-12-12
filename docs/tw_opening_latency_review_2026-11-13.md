# 2026-11-13 開盤延遲：訊號搶修、受控復原與網站驗收

任務 `opening-latency-recent-20261112`。工程驗收、行情來源、訊號發布、模擬成交、
公網顯示分開計時；不換模型、不手動改寫原帳本、不送券商委託。
使用者另授權完成舊委託對帳、恢復原研究契約並驗證後，做一次盤中受控復原；
復原後由原引擎正常記錄紙上委託與成交，不回寫成開盤成交。

**最新狀態：第二次受控復原、七模式紙上結算與公開頁面驗收已通過。**
23:30 已完成兩輪全部原始前綴及完整 mode／native namespace／Discord ACK 核對；
原始 169 個中斷行僅認列 22 個唯一結算，825 → 803；恢復後原生引擎另依原規則
完成 803 個唯一紙上結算，七模式未平倉均 0，來源、費用與狀態核對一致。
23:38～23:41 持續 180 秒同一 invocation、無 watchdog／fatal、exact ACK 通過；
筆電／手機與 75 秒分鐘更新實際公網驗收通過，無重載、無 API 錯誤或水平溢出。
**這不是券商成交、開盤一秒 SLO、完整歷史或 Windows 冷開機驗收。**
Discord 盤後 artifact 維護仍 degraded；時鐘連續穩定樣本仍有獨立驗收門檻。
早先失敗與全部原始行保留，不能把本次成功改寫成前一輪也成功。

## 最近開盤基準與瓶頸

原生 `opening_audits/<日期>/latest.json` 的首次／全部模式發布秒數：

| 日期 | 模式數 | 首個發布 | 全部發布 |
| --- | ---: | ---: | ---: |
| 11/05 | 6 | 8.053 | 24.950 |
| 11/06 | 6 | 11.128 | 19.484 |
| 11/09 | 6 | 4.334 | 10.841 |
| 11/10 | 6 | 3.279 | 13.644 |
| 11/11 | 7 | 8.386 | 36.629 |
| 11/12 | 7 | 6.197 | 10.508 |

11/12 輸入約 +1.953 秒 ready，但 Factorized 模式 dispatch 排隊 2,866.439 ms、
MGDA 排隊 6,201.013 ms。Factorized 推論 925.177 ms；面板 fingerprint 與記憶體
快取檢查各約 0.5 秒。這些是內部工作，不能全部歸因外部行情。相關 spans 有巢狀
或平行關係，不能直接相加。首次發布也不代表全目標成交或瀏覽器已顯示。

11/12 MIS 有 974 個工作記錄、912 個失敗／降級工作，但舊資料存在 consumer
重複記錄且缺少 physical identity，不能宣稱為 974 個 HTTP 請求或據此計真實錯誤率。
保留的 HTTP 錯誤包含 502；沒有證據可推定交易所內部的全部 500／504 根因。

## 完整改善順序

1. **盤前不變量**：官方當日清冊、資格、漲跌停、最近真實成交參考、模型與輸入
   預先準備；檢查同一程序的 resident warmup、source generation 與 final arm。
   無首筆的已知參考值只作模型輸入，不能冒充首筆成交或市價成交證據。
2. **啟動與網路**：原 canonical 多源 fan-in 同時啟動，不等待單一失敗來源；
   共享 in-flight 與已接受結果。soft retry 從實際 client HTTP 開始算，保留原請求
   接收、限制未證實來源的分裂放大，遵守真正 Retry-After，不增加券商登入。
3. **推論與序列化**：優先完成各模式首次發布，避免修訂插隊；逐一核對完整輸入
   重驗、cache generation、模型鎖與格式化。維持模型／特徵／費率語意，不以刪標的、
   跳過驗證或任意平行 Torch 改變結果。先量測再選擇平行化。
4. **持久化與執行**：durable 訊號、註冊、首次成交、全部目標完成分開計時。
   既有 112 筆 retained order 的 terminal 證據仍阻擋引擎版提升，不能清空它們
   來加速部署；200 萬 checkpoint/fold/cost 不一致是另一個實際配置問題。
5. **網站**：依使用者要求維持每分鐘呈現最新版本；API／傳輸／DOM 用獨立觀察
   驗證，訊號搶先看不是已成交。不能以 localhost／熱快取代替公網驗收。
6. **真實開盤**：沿用 08:55 日常被動稽核與 08:58:30 瀏覽器觀察器，記錄 1～100%
   完成度及每來源的 queue／連線與 headers／body／解析；不在 09:00 加第二個全市場
   壓測器。一秒是待驗收目標，不是供應商已保證的 SLA。

## 本輪實作與盤前證據

- 08:14 Discord-only 原生採用 `20261112T152325Z-fc990c2a1cd3` MIS 修正版；
  Gateway 與引擎 ACK 驗收通過，引擎 InvocationID 保持不變。這不等於模型暖機通過。
- 08:17 有界真實 MIS prewarm 246.216 ms；單批 10 檔完整呼叫 30.818 ms，
  拆兩批並行 439.163 ms。三個 quote HTTP 均 200，但只有 9/10 可用，00662
  回缺價占位資料。這是盤前 transport／最近價格測試，不能當真正開盤價覆蓋率；
  一輪結果不支持盲目加併發。初版測試驅動欄位名稱錯誤另存，沒有冒充來源錯誤。
- 修正原生 `audit_tw_opening_latency` 的投影遺漏：保留經驗證的 source call ID、
  channel digest、client HTTP 開始時鐘、失敗階段及封閉 enum 的 HTTP facts，
  不複製 URL、cookie、原始 headers、例外文字或請求 channel。
- 以 source call ID／request index／role 去重實體 client 呼叫，cached refusal
  不算新請求；HTTP 200 的 body/schema 失敗仍算失敗。舊資料缺 ID、未開始請求、
  同身分衝突都保留未知，不能變成零延遲成功。client.get 入口不是封包到達交易所。
- 相關回歸 `mis-audit-regression-20261113-20261113T002712-83580132`：
  **468 passed / 14.17s**；不是全庫全測試通過。
- 08:30 查到盤前未開始的日曆根因：正式 frozen reader 取全檔最新 as-of，
  新追加 2027 假日表讓它誤認 2026 沒有有效列。工作樹已按 requested year 修正。
  本輪只提取 `_verified_tw_exchange_schedule_cached`，保留同年最新更正、
  不完整快照與非法日期的 fail-closed 檢查，另行固定來源及測試 capsule 驗證。

## 證據位置與未完成邊界

私有操作證據：
`artifacts/operations/opening-latency-recent-20261112/session-20261113/`。
原始每日稽核：`artifacts/live/tw_day_trade_simulation/opening_audits/`。

### 08:42 讀回

- 日曆候選 `20261113T003133Z-0103e4747d7e` 只取上述一個函式，AST 核對其餘
  來源未變，固定測試 capsule **109 passed / 5.51s**；七市場實際日曆讀回均通過。
  `calendar-qualified-discord-adopt-20261113T003248-760a0838` 成功，原生
  `accepted_code_admission_only`，引擎 ACK revision 410325、lag 0。
- 新 Discord run `1537047-1794530006921213073`，08:35:02 前七模式盤前 prepare
  都為 ready，面板截至 11/12 收盤；最慢 prepare 約 90.336 秒已在盤前完成。
  這不是 startup warmup flag／final arm／09:00 成交驗收，三者仍分開。
- 原 owner 的 transport probes：MIS **221.384 ms**、FinMind **1053.531 ms**
  complete；Shioaji shared **2010.832 ms / TimeoutError**，Fugle 兩路 HTTPError。
  有成功來源不能抹除其他來源失敗；開盤前晚段會由既有 owner 再做一次預熱。
- 當日官方清冊 trading_count **2,318**，Factorized checkpoint 軸與它交集 **2,301**。
  全市場分母不是模型交集，更不能沿用昨天 2,319。官方 fingerprint
  `3f0ccf9d8452c40d9364863d0dd17d87c64535a2b8e096e5cadc39d6a433c57a`。
- 私有 data: 控制頁正常 30 幀／500.6 ms，普通 click 通過；不是正式網站驗收。
  公網研究網站 11/12 signals API 有界讀取 HTTP 200、約 1019.418 ms，沒有冒充
  今天訊號。昨天 native browser 84 次 503 的原始失敗保留，今天仍需獨立觀察。
- 現行日誌 observer、08:58:30 browser、08:59:30～50 原 owner 單次連線預熱
  皆保留，不新增 09:00 第二個全市場 collector。只預熱 transport、不提前寫開盤價。
- 執行器仍原 source pin：六模式日曆 fail-closed，200 萬仍 research checkpoint /
  fold / cost contract differs。112 筆 retained order 仍是引擎提升 gate；沒有解除、
  丟棄或偽造 terminal 證據，這次採用不能當成交引擎已恢復。
- 最新時間同步原生收據 08:42:03 ready / stable；只能代表當時檢查，實際開盤
  仍由 browser wall / monotonic anchors 分別確認，不能保證 UTC／交易所誤差為零。

截至本段撰寫，11/13 尚未開盤；不能宣稱今日 09:00 已通過或七模式一秒完成。
接續須核對 final arm、真實取價、各訊號與完整目標成交／公網的獨立證據。

## 09:00 正式開盤實測

來源為原生 `2026-11-13/latest.json`、當日 acquisition append-only 日誌及
`session-20261113/postopen-readback.json`，不是手動新增全市場 collector。
後者 durable run `actual-opening-mis-readback-2026-20261113T010552-742c77dd`
成功，保留 prefix 大小與獨立觀察時鐘，沒有覆寫原生 first assessments。

| 邊界 | 開盤後毫秒 |
| --- | ---: |
| MIS 工作開始 | 672.308 |
| FinMind 工作開始 | 672.823 |
| Factorized 輸入 ready | 1,193.133 |
| FinMind 首筆被接受的真正開盤價 | 2,107.436 |
| 首個模式正式發布 | 5,785.268 |
| MIS 首筆被接受的真正開盤價 | 12,552.731 |
| 七模式全部正式發布 | 18,423.905 |

工作開始不是 HTTP 封包到達。模型輸入 ready 依新價優先／缺價用有來源的最近
成交參考政策，**不是已取得 100% 真正開盤價**，更不是可成交價格。
第一個發布比昨天 6,197.339 ms 早，但全部發布比昨天 10,507.568 ms 慢；
交易日／來源條件不同，不能把它包裝為同條件 A/B 或宣稱全段已加速。

官方 2,318 檔合併來源：

| 截止 | 真正開盤價 | 曾觀察到無首筆 | 未解析 |
| --- | ---: | ---: | ---: |
| +1 秒 | 0 | 0 | 2,318 |
| +5 秒 | 14 | 0 | 2,304 |
| +11 秒 | 156 | 0 | 2,162 |
| +30 秒 | 862 | 186 | 1,270 |

「曾觀察到」不是目前仍新鮮的無首筆證明；最後成交參考、無首筆 TTL 與真正
首筆各有自己的欄位，不能把未知視為零成交。這輪來源 prefix 中真正開盤價
50% 在 +319,616.787 ms 才觀察到，90%／100% 尚無證據。

### MIS 分層證據

- 08:59:30 原 owner 單次預熱：MIS 183.495 ms、FinMind 470.967 ms 成功，
  Shioaji shared 1507.212 ms TimeoutError。沒有額外 SDK login／券商委託。
- MIS 首輪 6 個實際 client invocation 全部失敗。第一筆在 41.552 ms 發生
  `RemoteDisconnected`；其餘為 `ReadTimeout`，約 4.26～4.73 秒。
  它們都沒有 HTTP response，**不是收到 HTTP 500／504**。
- 首輪停送未驗證的其餘 2,158 channels，原在途請求保留；同一 source owner
  後續 649.038 ms 單符號探針收到 HTTP 200，沒有因 MIS 失敗取消 FinMind。
- 開盤 phase 的 source jobs 合併讀回：**99 個去重 client calls、75 成功、24 失敗**；
  23 個失敗在 connect/TLS/headers 前，另 1 個明確 HTTP 502。phase 依工作開始
  分類，不冒充同一觀察時間所有 provider 的全市場請求數。
- 那筆 502 為 20 channels、request target 342 bytes、無 redirect、HTML response、
  約 11.960 ms 回 headers；沒有可辨識 Server family，也沒有設定環境 HTTP proxy。
  不能由這些事實推定交易所內部根因，更不能全部歸因 URI 太長。
- 去重 client elapsed（含失敗）p50 **1867.969 ms**、p95 **4364.815 ms**；
  worker queue p95 **11.053 ms**、session prepare p95 **0.325 ms**。
  有 headers 的 76 筆 p95 **3832.921 ms**；JSON decode p95 **0.447 ms**。
  分母不同已明列，不用成功樣本掩蓋 timeout，也不能用合計 spans 算總延遲。
- FinMind +1.210 秒的原始完整 payload 有 2,846 個 other-session rows、51 個
  no-positive-volume rows；這包含官方軸外資料，不能直接將 2,846 當當日缺價檔數。
  +2.151 秒再請求仍有 2,832 個 other-session rows，說明快回應不等於新開盤資料。

### 仍可改的內部障礙及後續順序

1. **執行器日曆與共用永豐通道**：Discord reader 已修正，但引擎仍舊 pin，
   session authorization 被同一個跨年問題阻擋，這不是外部 API 限制。
   先核對 112 retained orders terminal 證據及 200 萬 research ABI，通過原 gate
   後才能提升；不能為恢復連線抹掉訂單／帳本／版本檢查。
2. **首輪快速斷線後的恢復**：一個約 42 ms 的斷線會收窄 dispatch window，
   其餘已啟動約 4.7 秒逾時的請求仍佔 slot。下一個候選應驗證同 owner 的
   有界 fresh-connection rescue，逐次記新 invocation，保留原在途與贏家；
   只對無 response 的冪等行情 GET，不能繞過 403／429／Retry-After。
   本輪尚未部署這個新候選，不宣稱已消除首輪斷線。
3. **GPU／模式串行**：Factorized／MGDA／200 萬的正式推論分別為
   **2939.318／4250.313／4316.221 ms**。1 億輸入 +1561.440 ms ready，
   卻另等 **16060.801 ms** 才 dispatch。這是當前全部發布 18.42 秒的主要內部
   關鍵路徑，不是全部在等價格；模型 mutex 的短等待不代表模式沒有排隊。
   後續須拆開 host packet／H2D／GPU forward／同步，驗證完整輸入重用與
   模型鎖外的分模式格式化／durable publication。保持原模型、精度與訊號語意。
4. **持久化**：Factorized artifact publish **674.611 ms**，其餘約 60～122 ms；
   可驗證分模式流水化與不變來源引用，不能移除 durable commit 或把未提交
   訊號當作已交執行器。上述優化未以任意平行 Torch 冒充已驗證實作。
5. **公網與來源限制**：瀏覽器原生 observer 已啟動；09:09 的部分紀錄仍僅看到
   11/12 financial state，未觀察到今日匹配的 paint。今天 engine blocked，
   沒有完整目標成交證據，不能宣稱端到端成功或把舊曲線當成今日顯示。
   外部來源發布／無首筆成交／帳號權限仍須與上述可改障礙分開。

最終新增 observer 回歸：
`mis-audit-adopted-observer-final-20261113T004846-41223b94` **474 passed / 10.80s**；
其後補上失敗請求 elapsed 分布的 focused **137 passed**。沒有宣稱全庫通過。
本輪未改帳本、未重啟引擎、未新增 broker login、未送券商委託；
一秒、11 秒及完整成交／公網驗收均尚未達標，原始失敗與待辦保留。

### 原生公網觀察結束（09:13:33）

`artifacts/operations/tw_opening_browser/2026-11-13/20261113T005830271262Z.json`
及其 `.start.json`／`.updates.jsonl`／`.launch.json` 均已完成保留。launcher
`failed / returncode=1`，不以成功啟動或 HTTP 200 宣稱通過：

- 此次 API errors **0**，沒有昨天的 84 筆 503；這是不同交易日觀察，非同條件 A/B。
- 舊資料初始 signal/chart ready **1294.900 ms**，viewport overflow **0**。
- 有 84 個可匹配當前 backend identity 的畫面樣本，但都是 11/12 session；
  append-only stream 中匹配 11/13 的 browserRecord **0**。
- `sseMessages=0`、matched notices **0**、matched revision updates **0**；
  此條件使 probe 退出 1。不能反推成網路 SSE 一定故障，也不能把舊畫面的
  identity observed 當作今天訊號已上網站。需接續核對 publication → preview /
  financial projection → event revision 的串接，並先處理既有執行器阻擋。

因此本輪的已完成範圍為 MIS 既有修正版受控採用、訊號端跨年日曆修復、
七模式盤前／late-final-arm 恢復、可去重分層測速與真實 09:00 觀察；
不是全系統／模擬成交／今日公網顯示已完全恢復。

## 09:23～09:26 優先搶修今日「搶先看」

依使用者最新要求，先修 producer-owned 訊號顯示，不改帳本、不將模型目標記成成交。
公網 `/tw-day-trade/api/published-signals` 原先 HTTP 200 卻 `session_date=null`、
七模式皆 calendar_unverified；同時工作樹 reader 能讀出今天七模式約 2,322 筆。
根因仍是公網 frozen base `20261112T150042Z-da48cf3d8244` 的跨年日曆讀取端，
不是訊號未產生。其 calendar 原始 SHA 與已驗收的 Discord 修正基底完全一致。

- 只從公網基底疊入 `_verified_tw_exchange_schedule_cached`，AST 核對其他函式／
  模組內容未變；沒有提升整個 dirty workspace。新增 next-year calendar →
  published targets 的整合回歸，驗證仍不讀寫 paper ledger。
- 固定 source／test capsule：**52 個 Python 測試通過**；共用 published-signals
  前端 **10 個 Node 測試通過**。
- 09:23:04 公網唯讀服務採用 `20261113T012218Z-4df895d2a225`，native Python
  1770242、1663 個來源檔的唯讀 namespace 驗證通過。Discord／引擎 InvocationID
  前後相同；沒有重啟交易 owner，沒有 operator ledger write／broker order。
- 獨立公網 API 讀回 session_date=2026-11-13、七模式 published、約 2,323 筆。
  筆數隨最新版非零目標改變，不把首次讀回筆數當常數。
- 真實公網瀏覽器（1366×900、CPU 2D profile）通過：七模式與日期正確、100 筆
  可見、普通「載入更多」點擊增至 200；63 秒後自動從 2,322 更新至 2,321 筆，
  展開 200 筆仍保留，performance.timeOrigin 不變，沒有整頁 reload，無橫向溢出。
  已檢視實際截圖，不以 API 通過代替畫面確認。首次預覽約 4422.087 ms；
  是本輪實測，不宣稱一秒或全網站所有功能驗收。

成功的 durable runs：
`urgent-published-preview-repair--20261113T012209-37982e07`、
`urgent-published-preview-browser-20261113T012452-4328af9b`。
私有證據位於同任務 `session-20261113/published-preview-repair.json`、
`published-preview-browser.json`、`published-preview-panel.png`。

此節取代前節「今日搶先看尚未恢復」的當時狀態，不修改原失敗證據。
**今天的搶先看與逐分鐘更新已恢復；執行器版本／retained orders、今日模擬成交及
分鐘曲線仍是獨立未完成範圍，沒有因恢復訊號畫面而宣稱正常。**

## 10:31 授權盤中受控復原

此節取代前面引擎「尚未部署／blocked」的即時狀態，不抹除開盤失敗紀錄。

### 200 萬研究契約根因與復原

- Checkpoint 沒有壞掉，也沒有重新訓練。11/12 15:40 的歷史報表推論把輸出寫進
  原研究 fold，覆寫兩份 admission sidecar，遺失原本 7% 研究成本契約。
- 從既有已確認的冷歸檔固定版本只取回原始兩份 JSON，合計 **3,116 bytes**，
  保留受污染版本與收據；checkpoint／config SHA 未變。恢復後原 research admission
  完整通過，沒有降低費率、替換模型或把研究帳面調整說成券商成交。
- 已新增共享的隔離報表輸出：複製模型至 service-owned content-bound report root，
  不再覆寫研究產物，完整同 checkpoint 報表才可供讀取。舊 frozen 維護 worker
  會先回 `isolated_formal_history_owner_required`，不再破壞原 fold。
- 隔離程式與相關測試通過，但新 Discord report owner／支援研究費率的 trainer
  **尚未整體部署及完成全年真實維護驗收**；不能據此宣稱盤後 maintenance 已正常。

### 一次盤中復原的證據

- 112 筆 retained orders 逐筆保留；接受先前已核准的官方收盤價模擬補登，要求
  terminal quantity／signal／immutable operation 證據一致，不製造收盤撮合時鐘。
- 復原時 **7 模式全平、無有效待處理委託**；新增明確 `--active-session-recovery`
  例外仍保留開盤保護、來源／模型／財務 guards。新引擎在 control lease 內先暫停
  處理，完成原 inventory 與財務 journal prefix 驗收、Gateway ACK 後才放行。
- **10:31:26** 成功接受新引擎版本 `20261113T020834Z-26870785b4e8`。
  原始 inventory exact restoration=true；operator ledger writes=0、broker orders=0。
  ACK／code／inventory 驗收不是 GPU resident readiness 證明。
- 原生七個模型 spec、calendar＋reload handshake 測試通過，測試與失敗候選皆留存。
- 11:41 的獨立 durable commit 讀回：7 模式 session_date 都是 **2026-11-13**，
  configuration_errors={}、readiness_error 皆空、ledger divergence_count=0。
  各模式未平紙上部位依序為 **661／2／14／2／12／5／21**，共 **717** 筆。
  這是有時點的持倉數，不是已完成所有最新目標；MGDA 等仍有待價及部分未成交。
- 當沖與 Discord 的 InvocationID 保持
  `ec63800ff2784d2cb1acd12879f02619`／`720259a737ff4f399432d2220f877b9e`，
  復原後 NRestarts 都是 0。後續網站修改沒有再重啟正在持倉的引擎。
- 恢復後從實際觀測時鐘處理紙上交易，**沒有補造成 09:00 成交**。

主要私有證據：`research-metadata-recovery/receipt.json`、
`engine-recovery-qualification.json`、`emergency-engine-apply.json`、
`recovered-service-status.json`，均在上述 `session-20261113/`。

## 10:36 起網站共用讀取與安全修復

1. **FinLab 503**：唯讀 dashboard 經過 downloader 入口匯入未部署的容量檢查，
   造成 ModuleNotFoundError。把原工作時窗 policy 放到既有輕量 policy 模組共用，
   唯讀監控不再載入 SDK／collector。原生及 owner 瀏覽器讀回正常，沒有新下載或登入。
2. **CSP**：每個 HTML response 產生獨立 nonce，Windows Caddy 改為只在 upstream
   沒有 CSP 時套用嚴格 fallback。Caddy validate／reload 和公網 header/script nonce
   核對通過，沒有使用 unsafe-inline 或開放 inline attributes。
   依據 [Cloudflare JSD 官方說明](https://developers.cloudflare.com/cloudflare-challenges/challenge-types/javascript-detections/)
   與 [Caddy header 官方語法](https://caddyserver.com/docs/caddyfile/directives/header)。
   Cloudflare 嘗試受禁的 picture-in-picture 另記外部 policy diagnostic；不放寬該權限。
3. **持續追加與訊號 503**：先 FD-pin 同一已確認的 state/status，把最新決策所需的
   bounded journal read-set 複製後再解析；只在 signal ID 與完整 symbol count 均吻合時
   接受。重寫／截斷／inode 更換／未接受 copy／額外未捕捉讀取仍拒絕。
   不是把整個 legacy 134 GB 當成已證明 append-only，也不改歷史／財務全讀取規則。
4. **事件短尾讀取**：新增 canonical immutable range reader，沿 head 只核對請求範圍
   所需的 ancestry 和 chunks；default 完整讀取不變，也不當作整份歷史／retirement proof。
   原生六輪相同 150 rows 的舊路徑 **3.3～6.3 秒**，範圍路徑首輪 **158.952 ms**、
   後續 **55.066～74.641 ms**。這是 backend 路徑實測，不是開盤到瀏覽器全程。
5. **瀏覽器反證**：原生短測成功後，四尺寸公網重測仍抓到模式切換 timeout／偶發 503，
   沒有把 HTTP 200 或短測當整站通過。找出選單只按 selected mode 配 tail budget，
   卻忽略其他模型後續追加 grid，會退回昂貴歷史掃描；已補 whole-enabled-cohort budget
   與直接重現大於 8 MiB 後綴的回歸。另發現 16×20 ms 小於實際 fsync/ACK 窗口，
   改成同樣 bounded attempts 的漸進等待；first success 不增加延遲、仍不讀 unacked rows。

工程測試：相關 gateway/dashboard subset **276 passed**；journal/recovery/captured subset
**158 passed**；新增單模式 window 後相關 subset **221 passed**；ACK/window focused
subset **64 passed**。這些集合重疊，不能相加成唯一測試數，也不是全 repository 通過。
新 window/ACK 的原生七模式與公網互動仍須取得獨立驗收，不以工作樹測試冒充已部署。

未完成邊界：今天真實開盤全部發布仍約 **18.424 秒**，一秒目標沒有達成；
全年歷史 filter 的 legacy 索引成本、缺少分鐘及部分歷史來源、最新目標未完全成交、
Discord 全年維護與下一交易日真實端到端驗收，不能藉此次服務恢復消除。

## 12:27 網站最新採用：已驗證讀取重用與曲線快照

最新公網版本為 **`20261113T042354Z-4e1370cce80f`**，保留前述修復，僅改網站
讀取端。引擎／Discord InvocationID 仍未改變，沒有券商下單或人工改寫財務 journal。

- 前幾輪候選即使原生短測成功，實際部署讀回仍碰到 503；已自動退回既有公網版，
  保留 `public-mode-window-repair-v4.json`、`public-current-views-repair-v6.json`
  等失敗證據。不能把 `qualified` 說成 `adopted`。
- 共享 canonical reader 最多保留 **兩份、每份不超過 256 MiB** 的已驗證訊號讀取片段。
  它們來自先前已確認的 commit，FD 保留原 inode，必須同 root／engine run、
  原 revision 不晚於目前 commit、來源 inode 和已確認長度相容，且實際使用的
  來源位元組逐字一致才可重用。這些 FD 會計入 storage process-reference gates；
  不是另一份持久帳本，也不能拿來證明整份 legacy journal 為 append-only。
- cache 裡沒有新決策時，必須重新取得完整訊號；signal ID 與 declared symbol count
  仍逐筆驗證。新 owner、重寫、截斷、換檔、未實際接受的 copy、額外未捕捉讀取
  都不能藉 cache 通過。即使 HTTP response cache 命中，原檔已有未確認追加時，
  仍要求驗證保留片段，不能因 cache hit 跳過證據。
- 今日持倉／最新訊號／單日分鐘曲線可吸收有界 writer burst；完整歷史維持原兩次
  嘗試。十秒是是否繼續重試的 deadline，不是整個 build 的硬 SLA；單次成功 build
  仍可能更久，不能宣稱所有 API 都十秒內。
- 分鐘曲線使用同一個 FD-pinned、durably acknowledged state/status snapshot，
  只驗證實際讀到的 marks／benchmark marks 與 owner／roster。無關持倉更新尚未完成
  新 ACK，不會推翻先前已確認且未變的曲線；真正的 marks、owner、roster 或
  pinned state 重寫仍拒絕。預設 strict/export guard 保留不變。
- 最新固定來源驗收：**82 個 focused Python 測試＋7 個既有 strict history 測試通過**。
  工作樹相關 projection/snapshot/captured subset **164 passed**；前端 **69 passed**。
  集合重疊，不相加、不宣稱全庫測試通過。

### 原生真實資料測速（非開盤、非公網 SLA）

| 路徑 | 本輪實測 |
| --- | ---: |
| 七模式訊號，第一輪首個查詢 | 2,863.194 ms |
| 第一輪其餘模式 | 667.166～1,711.046 ms |
| 七模式持倉 | 116.109～778.269 ms |
| 第二輪訊號，含來源片段驗證 | 1,294.029～2,715.685 ms |
| 當日分鐘曲線首次 | 4,923.245 ms |

沒有把第二輪當成冷啟動，也沒有宣稱每次都命中相同 cache；期間真實來源持續更新。
實際 public service 啟動後，第一個全模式訊號 HTTP 200 仍需 **21,241.507 ms**，
200 萬持倉 **1,800.217 ms**、當日曲線 **4,377.702 ms**。因此冷讀成本仍是剩餘瓶頸，
不能以成功啟用重用機制或少數低於一秒的樣本，冒充全程一秒已達成。

12:28 的獨立 durable commit：七模式都已登記今天訊號、都有未平紙上部位，
部位數 **723／2／23／3／13／5／22**，共 **791** 筆；configuration_errors={}、
ledger divergence_count=0。MGDA 等仍有最新目標未完全成交，這不是「全部成交」。
復原後引擎與 Discord 的 NRestarts 仍為 0。此段時點證據見
`public-verified-readset-repair-v7.json`、`recovered-service-status.json`。

公網跨裝置與跨分鐘最終結果另列於後續驗收；先前 failed browser receipts 保留，
不以最後能看見內容抵銷先前的 HTTP 503。

## 12:41 後最終共用網站版本與回歸

最新公網 pin 為 **`20261113T043730Z-d1b770f954e7`**，取代上一節版本。

- 四尺寸實測在各模式切換、200 萬持倉與跨分鐘更新已能完成之後，仍抓到最近紀錄
  與曲線的偶發 503，故 `latest-site-browser-v3`／`v4` 仍保留為 failed，未改判通過。
- 最近事件 API 原 0.5 秒 TTL 與瀏覽器 60 秒週期不符，改為按 engine run／roster／
  日期／價格權限隔離的已驗證分鐘快照（55 秒 fresh、最多額外 60 秒 bounded grace）。
  快取保留原 `as_of`、revision，**不把舊資料重打現在時間**；owner、roster 或權限
  改變會換 key，build 期間 owner／policy 改變仍拒絕。這是最近 150 筆的展示，
  不是完整帳本、行情更新或模擬成交的確認。
- 曲線 fingerprint 原用 `signature[5:]`，來源清單加上 durable ACK 後，索引 5
  實際是盤前狀態，導致無關 prepare 更新也觸發曲線重建／拒絕。當沖與隔日沖均
  改用具名 `_paper_history_signature`：marks、benchmark marks、benchmark history、
  immutable benchmark projection head，以及隔日沖自身歷史檔。owner／roster 另納入
  revision。回歸確認來源清單重新排序、盤前診斷更新不改曲線 revision，真正 marks
  或 benchmark 更新仍會改變它，沒有把變更全部忽略。
- 最新 frozen capsule **87 passed**、具名 history scope **2 passed**、原 strict
  history guard **7 passed**；原生完整模式／持倉／曲線與重用讀取均成功。
- 實際新服務啟動後 HTTP 200：全模式訊號首次 **14,304.914 ms**、200 萬持倉
  **1,417.203 ms**、分鐘曲線 **3,834.078 ms**、最近紀錄 **3,906.713 ms**。
  與前次冷讀有不同負載及 source generation，不是同條件 A/B，也不能宣稱開盤一秒。
- 最後整合回歸 `final-dashboard-safety-regressio-20261113T044008-f44a6053`：
  **481 passed、4 skipped / 136.92s**。4 個 skip 是原規則明確不適用的
  `append_missing=True && postclose=False` 回放組合，沒有為了通過而鬆綁盤中寫入。
  Node 四個當沖共用元件套件 **69 passed**；不是全 repository 全測試。

採用收據：`public-event-cadence-and-history-repair-v8.json`。當沖／Discord 的受保護
InvocationID 仍與 10:31 復原後一致，沒有再重啟交易 owner。所有部署只從已固定
基底選取經核對的函式／模組，不把其他工作中的 dirty source 一併提升。

## 12:46～12:57 獨立公網與可見區域驗收

`latest-site-browser-v6/receipt.json`：**四種尺寸全部通過**，每組獨立頁面／context，
實際 HTTPS 公網網址，不是 localhost，也沒有放寬 API／第一方 JS 錯誤條件。

| 裝置 | CSS viewport／DPR | 明細初次 ready |
| --- | --- | ---: |
| 筆電 | 1366×768／1 | 8,535.629 ms |
| 手機 | 390×844／1 | 6,085.003 ms |
| 平板 | 820×1180／1 | 4,564.837 ms |
| 高 DPI 筆電 | 1280×720／2 | 4,393.929 ms |

- 今日日期、七個已發布模式、非零訊號及對應持倉均核對；筆電七模式逐一普通切換。
  本輪筆電切換 **1,590.793～3,476.610 ms**。**這些公網結果仍不是一秒。**
- 四組 HTTP failures=[]、第一方 JS errors=[]，無 document 水平溢出。
  Cloudflare 嘗試使用被拒的 picture-in-picture 有獨立來源標記，未放寬 Permissions-Policy。
- 跨分鐘 source revision 已改變，訊號／持倉保持同一選擇範圍並更新；
  `performance.timeOrigin` 不變、navigation count=1，沒有整頁 reload。
- 搶先看與財務明細是獨立請求；驗收器已改為分別等到各自完成，不能從其中一個
  ready 推定另一個也已完成。`v5` 高 DPI 的 null 讀取失敗保留，是驗收器等待條件
  不完整，沒有因此修改產品資料或放寬 HTTP 錯誤判定。
- `visible-detail-regions-v2/receipt.json` 再用筆電／手機實際捲到下方、檢查 DOM
  並拍圖：200 萬模式 **24 筆訊號、5 筆持倉**、進場／TP／SL／已實現與未實現
  損益可見，沒有橫向溢出。實際點選訊號後顯示既有「不公開私有原始訓練特徵」
  契約說明；這不是 summary 載入失敗，沒有把受限原始特徵開放公開。
- 已親自核對筆電／手機持倉截圖及曲線。12:56 的獨立 API：七策略和 0050／2330
  共 9 條曲線，每條 **146 個唯一且連續分鐘**，索引完整相同，區間為 **10:31～12:56**。
  沒有用時間集合相同冒充沒有重複列，也沒有把延用估值當成新成交或鮮活行情。
- 12:56:58 原生 engine／Discord 同一 run、同一 revision 的穩定 ACK 配對通過，
  lag=0、9 次有界觀察／413.701 ms。最新 controller／code pins 與受保護 owner 沒變。
- 最終 Node durable run `final-web-node-regression-20261113T045429-3ba00620`：
  **69 passed、0 failed**。

這一節只確認所列網站功能與本次受控復原，不推定所有來源、所有歷史期間或未來開盤正常。
私有證據：`latest-site-browser-v6/`、`visible-detail-regions-v2/`、
`final-ack-and-curve-readback.json`、`recovered-service-status.json`。

### 尚未完成，維持真實告警

1. 09:00 原失敗時序不變，09:01～10:30 的缺口沒有冒充補成實盤／券商成交；
   如需完整當日回放，須在來源核對後建立獨立候選，而非覆寫現有盤中帳本。
2. 最新目標仍有待價／部分未成交；持倉與曲線含延用估值。台指期基準當日尚未
   出現在這份分鐘曲線，股票基準也不能因有曲線便宣稱有最新可成交報價。
   公網 health 仍為 degraded，不改成全綠。
3. 舊歷史來源／分鐘缺口與全年 legacy 索引成本仍需後續處理。Discord Gateway
   運行及 ACK 正常，不等於隔離報表 owner／原研究成本 trainer 的盤後維護已完整部署。
4. 完整全模式冷讀、來源與寫入端增量索引、原生暖機及下一交易日真實開盤端到端
   驗收仍未完成；一次允許「全平狀態」復原不授權再重啟目前有持倉的引擎。
   不宣稱所有瓶頸已解決，不保證下次開盤或全流程一秒內。

## 13:10 續修：最近開盤、MIS 恢復與下一交易日驗收

本節接續使用者要求重新分析及實作，不重跑已完成的帳本復原。13:15 原生
Discord／引擎 InvocationID 仍是前輪驗收的相同 owner，且引擎有持倉；本次不再
重啟交易服務、不變更帳本、不新增 Shioaji 登入、不送券商訂單。

### 先分解因果與驗收邊界

`09:00 排程 → 來源 request start → headers/body → 驗證/合併 → 模型輸入 →
模式 dispatch → forward → 格式化 → durable publication → 引擎 ACK/逐筆成交
→ 網站輪詢/傳輸 → 前景身份核對` 是依賴圖，不是把平行／巢狀 spans 相加。

| 類別 | 今天的證據 | 對策與不能省略的驗收 |
| --- | --- | --- |
| 可解障礙：失效連線恢復 | 首輪一個約 42ms peer close，其他原請求約 4.3～4.7s；失敗後會收窄派送 | 僅對無 HTTP 回應的 `RemoteDisconnected` 救援一次新連線；保留原在途、失敗與實際 client identity；驗證拒絕/配額/Retry-After 不被繞過 |
| 可解障礙：內部準備與模式排隊 | 輸入約 +1.2～1.7s ready；1 億模式在 ready 後等 16.061s | 以當前凍結模型做全模式輸入/forward 對照，區分既有但未生效的方法；不直接刪除 model owner 或並行改寫共享 CUDA/cache 狀態 |
| 可解障礙：診斷及持久化範圍 | Factorized/MGDA/200 萬 forward 為 2.939/4.250/4.316s，發布 60～675ms | 優先驗證不被訊號消費的診斷配置、完整輸入重用及 GPU/CPU phase ownership；保留訊號、分模式 parent fence、fsync 與完整輸出 oracle |
| 可解障礙：觀測契約過時 | 頁面每分鐘輪詢，但既有 browser probe 仍要求 SSE message | 驗證真實 poll 或 SSE 的前景身份；排程觀察必須對應當天及完整公開模式清單，不能以昨日曲線或空 SSE 冒充今天成功 |
| 外部限制及尚未證明的原因 | 首個真正 FinMind 開盤價 +2.107s、MIS +12.553s；實際有 timeout/502，未取得交易所內部 trace | 保留跨來源合併、已知最近成交參考及未知狀態；不宣稱本機可保證供應商先發布，亦不將無回應改記為 HTTP 500/504 |
| 獨立產品政策 | 使用者選擇網站每分鐘顯示最近版本 | 公網總延遲須包含 0～一個輪詢週期的等待；後端一秒目標與每分鐘畫面更新分開列，不擅自更改頻率或把輪詢等待排除後宣稱端到端一秒 |

### 實作與測試順序

1. 修正 canonical MIS transport 的有界 fresh-connection rescue。只在既有 soft retry
   路徑啟用，每次 source call 最多一次；不同實際 HTTP invocation 有獨立 index/role。
   舊失敗仍保留，原 peers 繼續接收，重試也失敗則原 source circuit/backoff 仍有效。
2. 用明示故障注入的完整官方軸做平衡 A/B：比較健康路徑及快速斷線/慢 peers，記錄
   1/10/25/50/75/90/95/99/100% 時間與完整收回時間。它是離線測試，不是 MIS 開盤
   真實網路或完成成交證據；若只改善首筆／部分覆蓋，完整時間沒有改善也照實保留。
3. 修正日常公網 observer：不依賴 SSE 訊息數；繼續核對前景 mode identity、日期、
   engine generation/revision 及逐模式首次觀察。缺任何模式不得宣稱全部已顯示。
4. 收盤後才做有界原生 MIS 實網測試與全模式 inference 對照，採隔離來源收據／
   `write=False` 或臨時輸出，不在 13:20～13:30 沖銷關鍵路徑新增全市場壓測。
5. 候選由原生相容 source release 衍生，只帶入選定函式／工具，驗證確切 namespace；
   交易部署仍須原 owner、財務、資料與平倉 gates，工作樹修改不等於已部署。
6. 下一交易日沿既有 08:55 audit／08:58:30 browser owner 被動觀察真正 09:00，
   不另加第二套開盤 collector；外部第一筆、100% 新開盤、模型參考完成、正式發布、
   全目標成交、公網觀察各自給結果。週末／休市與來源未知不會被改成零延遲成功。

### 本輪實作與實測結果（13:55 讀回）

最近七個交易日的原始日常稽核已獨立讀回並雜湊保留於
`session-20261113/opening-followup-1320-v3/final-readback.json`；11/13 七模式首次／全部
正式發布仍為 **5,785.268／18,423.905ms**。11/05～11/10 是六模式，後三日是七模式，
不能用未調整的日間變化當同條件 A/B。原始 1 秒及 11 秒失敗紀錄沒有被改寫。

**MIS transport 候選。** 沿原 `fetch_tw_mis_last_prices`／fan-in，增加一次有界新連線
救援；原請求仍收回、失敗仍記錄、HTTP 拒絕／Retry-After 不被繞過。救援的派送
優先於尚未發出的新批次，避免快速連續斷線搶先觸發 circuit。audit 同時辨識
`connection_retry` 的實際 client 身分，避免漏算或把 consumer 重複記成新 HTTP。

相容凍結候選 `20261113T052804Z-dd7fb6b33f7e`：**329 Python passed**；瀏覽器觀察
工具 **18 Node passed**。完整 **2,318 檔**、三組平衡前後次序的離線故障對照：

| 故障情境覆蓋 | 舊 owner 中位 ms | 候選中位 ms |
| --- | ---: | ---: |
| 首筆／1% | 1,025.570 | 46.997 |
| 25% | 1,071.238 | 199.917 |
| 50% | 1,113.782 | 353.345 |
| 75% | 1,155.364 | 510.754 |
| 100% | 1,527.829 | 1,030.533 |
| 收回全部原在途請求 | 1,533.930 | 1,522.442 |

財務價格欄位／交易所時鐘逐位相同；真正接收時鐘是當輪實測，不強制假相同。
健康對照完整工作約 **178.352／177.609ms**，沒有把小幅噪音宣稱顯著加速。
故障情境的回應延遲是明示注入，**不是實際 MIS 09:00 網路、真實成交或公開畫面 SLA**。
完整收回原在途並未達一秒。完整資料留在 `mis-disconnect-full-scope-comparison.json`。

**盤後真實網路。** 13:37 的候選依原 scheduled probe owner／鎖，只跑一輪，不登入
永豐、不發委託；13:40 原排程另有獨立樣本。兩輪均為 **2,292／2,318 真正開盤價，
26 未知**，不是完整成功。13:37 entry→durable readback **1,935.745ms**；13:40
fan-in 所有 admitted source jobs 收回 **1,244.491ms**，兩個不同邊界不當直接 A/B。

- MIS 單符號預熱分別約 **1,181.544／939ms** 後失敗，無 HTTP status，沒有新增
  全市場 burst；成功的 FinMind 不因此被取消。Fugle TSE／OTC 均明確 **403**。
- 13:37 FinMind 接受 2,292 檔，26 檔為 `other_session_rows`；沒有當日首筆證據，
  **不能把它們改成零量、停牌或下市**。逐檔清單保留於原 round receipt。
- 13:45 四次單符號 curl ABBA 診斷（HTTP/1.1 與 HTTP/2 設定）均為 exit **52**：
  TCP 與 TLS 已完成、headers 前空回覆。沒有實際 HTTP version/status，不能宣稱
  成功協商 HTTP/2，也不能歸因為 80-channel URI 太長、JSON 解析或已證明 WAF。
  該診斷不進入正式取價／模型／帳本；四次後停止，原始 body SHA／時鐘完整保留。

真實網路證據為 `artifacts/operations/tw_quote_phase_benchmarks/2026-11-13/` 的
`postclose_133704647734*`、`postclose_134001683466*`，及本輪
`opening-followup-1320-v3/mis-protocol-diagnostics/receipt.json`。

### 新發現的關鍵路徑：13:20 起 watchdog 循環

13:15 尚是同一個原生引擎；13:21:28 首次出現 90 秒 watchdog，13:55 原生
`NRestarts=16`。**本輪操作方重啟次數為 0**。兩次獨立 `py-spy --nonblocking`
定位於 `_submit_closing_auction_limits → _order → append_paper_journal →
JournalSnapshot → _read_node`：單筆委託重走全部 immutable lineage 並逐筆 fsync，
主迴圈工作曾達 **81,283.651ms**。這是內部寫入成本，不是 MIS／GPU／來源發布延遲。
重啟後未完成的收盤工作又重做，連帶令 shared Shioaji 通道反覆離線與重建。

採用既有 canonical `_batched_order_intents`，只把每模式的 **order-only intents**
在原 append owner 整批寫入；不延後 fill 的恢復邊界、不改價格、數量、TP/SL、
順序或原始時鐘。另帶入入口既有的 fatal thread-stack 診斷。最小相容候選
`20261113T055230Z-78ebb403fc4b` **236 passed / 1 deselected**：單一排除案例依賴
較新 workspace 的 capacity-dispatch API，不在此 engine base，原因寫在收據，
不是宣稱全庫通過。其他測試 import closure 一併凍結，沒有為了通過而部署不相關模組。

從當前穩定 generation 擷取 **七模式、825 筆剩餘委託** 到獨立副本，以原 writer
做 ABBA 完整工作（委託／事件、financial state、commit、fsync、ACK、獨立 readback）：

| 邊界／中位值 | 逐筆 | 每模式批次 |
| --- | ---: | ---: |
| 委託意圖寫入 | 15,875.207ms | 453.170ms |
| 寫入＋完整 state/commit/ACK | 16,239.073ms | 1,101.545ms |
| 含獨立完整讀回 | 16,713.340ms | 1,492.979ms |
| fsync 呼叫數／每次 | 840 | 22 |

全部委託／事件 bytes 與完整 financial publication 相同，原資料不變、沒有 fills 或
券商訂單。**約 11.2 倍是這個隔離完整流程，不是原生開盤到成交／公網加速倍數**；
測試副本沒有複製全部原生 managed lineage，不冒充已驗收 production watchdog。
詳細證據：`session-20261113/append-parent-candidate-v6/full-current-residual-batch-comparison.json`。

同輪另試驗 writer-only verified parent：512-node、64-row 工作雖由約 39,008
node reads 降為 192，完整中位 **13,451.036 → 14,954.018ms** 並未改善。
已移除本輪該未驗收程式及對應新測試，保留凍結候選／收據供後續研究；**沒有啟用、
沒有以節點少 200 倍冒充完整加速**。原本歷史讀者與 strict append／recovery 保持不變。

### 公網與部署邊界

更新後的日常 browser observer 接受真實 poll 或 SSE 身份，排程時還要求當日與
完整模式清單，不再以 `sseMessages>0` 當通過條件。13:50 的 75 秒公網觀察確實看見
今天 **7/7 前景 mode identities**，但 `/api/live-events` 有 **8 次 503**，整體仍
**failed**；沒有把缺 SSE 取消檢查後，連真正 API 錯誤也一起隱藏。此次沒有觀測到
匹配的 poll revision change，不能宣稱自動更新端到端驗收完成。

持倉下的既有引擎正在失敗重啟，新的受控復原授權已另行詢問；在取得授權並通過
當前財務／未完成提交驗證前，不繞過 nonflat gate、不強搶鎖、不重寫帳本、不把
復原後的結果回填成 09:00 成交。MIS 與 engine 候選均 **qualified_not_adopted**；
Discord Gateway 原 owner 仍運行，不能因此宣稱交易引擎／網站所有 API 正常。

官方日曆的目前證據確認 **2026-11-16 為交易日**；既有 browser timer 下次為
**11/16 08:58:30**，audit 仍依原 08:55/09:00 等排程。工具修改不需重啟交易 owner，
但下次真正 09:00 的來源／七模式／成交／公網結果仍待當日驗收。其餘模型內部
serial compute、GPU/CPU ownership、盤前完整輸入重用尚未消除；本輪沒有在收盤
故障循環時額外啟動大型 GPU 壓測，亦不宣稱已達一秒或只剩 API 限制。

13:59:17 最後補充讀回：舊引擎 `active/running`、`NRestarts=18`，仍非恢復成功；
此數值是 systemd 自動重啟，不是本輪操作方部署。需要取得已詢問的受控復原授權，
再核對當前狀態／未完成提交，不能以候選測試或隔離測速代替原生復原。

## 20:00 持倉保留的故障復原：授權與驗收計畫

使用者已明確允許「驗證後受控復原，保留全部模擬持倉與紀錄」。這不是
策略切換、回放套用或沖銷授權。19:58～20:00 重讀為七模式 **825** 個未平部位；
舊引擎自動 watchdog 重啟累計 **184**，20:13 已達 **190**。其他 Discord／公網／
期貨服務不在操作方重啟範圍。不能沿用 13:59 的 restart 數字作當前狀態。

最小批次候選以上述 `20261113T055230Z-78ebb403fc4b` 為相容基底，僅增加
明確的持倉保留 startup handshake，以及既有 canonical reload／restart audit 的
受控故障復原入口；未選取的工作樹變更不部署。

驗收順序：

1. 精確 frozen code 與測試 closure，保留既有 flat reload 的拒絕條件；新入口只
   允許明確指定的盤後 engine-only 復原，拒絕開盤保護時段、未提交／divergent state。
2. 短暫暫停原 service 的執行，只接受 state、Discord ACK、所有 journal generations
   一致的 durable boundary。失敗就恢復原 owner，不停止、不強搶任何鎖。
3. 匯出完整小型 state，保留原始時鐘；正常停止原 engine 後，在候選隔離 namespace
   完整恢復核對，涵蓋 pending reduction orders、費用、原部位與所有 mode 欄位。
4. 六份追加帳本完整前綴 SHA 驗證，不以 UI-only／熱快取證明取代。
   新 owner 在同一 canonical OS control lease 下先 publish 真實 startup commit／ACK，
   不執行交易 loop；原始帳本 prefix、完整 mode values、protected owner 與 namespace
   再次通過後才釋放 hold。若 post-start 驗收失敗，釋放 hold 前停止新 engine。
5. 恢復後觀察跨越原 90 秒 watchdog 邊界，重新驗證 shared quote、Discord ACK 與
   網站讀回。帳本中原本缺少收盤證據等資料問題不會因程式復原被改寫為正常。

上述為計畫與新增邊界，**尚不能據此宣稱部署／原生復原成功**。詳細資格與執行收據
保留在 `session-20261113/preserving-recovery-candidate/` 及同層復原收據；下次真正
09:00 開盤仍需由原排程獨立驗收。

### 復原入口實測與 systemd 259 相容性

初版凍結驗收攔下既有基底的相容性缺口：flat-order proof 直接 import 不存在的
`promoted_completed_replay_orders_proof`。修正只讓「可選的新回放驗證」在缺席時不
額外放行；原完整 settlement／event proof 不變，也不部署整份新版 promotion 模組。
v2 為 635 passed，另獨立 7 個 cutover／故障注入測試通過。v3 加入 ACK observer
每次至多 10 秒的 API 約束後為 **643 passed / 1 deselected**；該排除仍是前述
新 workspace capacity-dispatch interface，不是全庫測試通過宣稱。

20:31 的 v3 已實際取得 **revision 425690** 的一致提交邊界，完整 state 匯出與
原 code namespace 均驗證；但本機 systemd **259.9** 拒絕對 freezer-frozen unit
執行 stop，回報 `Cannot perform operation on frozen unit`。控制器 finally 已
thaw 原 owner。**這次 stop job 被拒絕、有效停止／部署皆為零**；不是候選已上線，
也沒有手動修補帳本。

一次性原生實驗驗證：在含 TERM cleanup 的 supervisor／子程序與 Restart=always
條件下，對明確 test cgroup 發 SIGSTOP、確認程序進入 T，再走 ordinary systemctl
stop 可正常結束且不重啟。正式入口因此改為同一 service 的 group SIGSTOP，
獨立證明 native journal writer 已停止且未 catch／ignore／block SIGTERM，才核對
commit boundary；一般 stop 沿用 manager TERM/CONT，失敗檢查則 SIGCONT 恢復原 owner。
沒有使用 SIGKILL、沒有強搶 lock、沒有把新程式送入舊 Python 程序。

原生實驗收據：`preserving-recovery-candidate-v3/disposable-sigstop-normal-stop-proof.json`。
systemd 的 [kill/stop 管理規範](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html)
與 [frozen job 錯誤的原始程式](https://github.com/systemd/systemd/blob/main/src/shared/bus-wait-for-jobs.c)
只作機制參考；本機可用性以這次原生實驗和後續正式復原收據為準。

### 21:06 保留驗收通過，但原生執行／網站驗收失敗

執行器 `20261113T123558Z-2d02cc5ef9fd` 的凍結回歸為 **647 passed / 1 deselected**；
僅維護控制器的 `20261113T124559Z-0353cf450bec` 另有 **41 passed / 371 deselected**
針對性測試，沒有將該控制器差異部署進執行器。完整 129GiB 訊號與其他五份
原始 journal 前綴在停止前、startup hold 後各讀驗一次；21:06:52 的獨立 native
namespace／完整 mode values／Gateway exact ACK 核對通過：七模式 **825** 個未平
部位、**86** 個保留委託、原 P&L／時鐘一致。此時才釋放控制 lease 進正常 loop。
來源、GPU residency、成交或網站 SLO 不在這個保留驗收宣稱內。

原生唯讀測速顯示 `orders.jsonl` 有 **27,101** 層 lineage，單次完整 index build
**7,621.363ms**。首輪只批次化 `_submit_exit_limits`／`_submit_closing_auction_limits`，
沒有涵蓋後面的 `_settle_unlimited_close`。21:08 的真正 SIGABRT stack 已確認停在：

`process_quotes → _settle_closing_auction → _settle_unlimited_close → _order → append_paper_journal → JournalSnapshot/_read_node`。

**這是有價格的 paper close settlement 寫入路徑，不是單純缺價等待，也不是 MIS
HTTP 錯誤。** `_book_position_close` 已在記憶體運算後逐筆 `_order/_fill`，整個模式
未完成便被 watchdog 中斷，留下未被 state/ACK 接納的 rows；原生重新啟動又處理
同一筆。直接把這段包進 order-only batching 會改變財務恢復邊界，因此沒有這樣做。

180 秒 invocation-bound observer **failed**，與原生 watchdog／fatal traceback
相符。75 秒真實公網 browser 雖觀測到 **7/7** mode identities、訊號與持倉各100列、
沒有水平溢出，仍有 `/api/live-events` 與 `/api/status` **503**，因此整體 **failed**。
不以頁面能開或資料保留驗收通過冒充穩定性完成。

21:14:59 以同一 canonical control lease 暫停唯一 writer、保留當前 state 與所有
raw generation 後正常停止引擎；亦暫停 `stockagent-tw-day-trade-unattended-guardian.timer`
避免重新啟動這條不安全的分支。**timer 仍 enabled，但本輪 inactive；沒有宣稱
冷開機已安全。** Discord Gateway／公網 gateway／期貨 BidAsk owners 沒有被此
止血操作停止。原始持倉與 realized P&L 與切換前仍相同，沒有刪除任何 ledger rows。

原前綴之後實際新增：**3,816** orders（3,730個13:25意圖、86個paper close）、
**86** fills、**5** events。fills 中 **19** 個 order_id 重複，共83列，另3列非重複；
這些是「未完成提交待核對」，不能當成86筆獨立有效成交。範圍讀取以 canonical
`open_paper_journal_range` 驗證新追加區段；這不是新的完整歷史證明，原始 rows 全保留。

新增了獨立重啟 audit 的 `--require-committed`：除了比較恢復後的 mode dict，還要
核對 canonical journals／projections 與持久 commit marker；未知追加結果直接拒絕，
不因兩份 state 相同就接受。控制器也要求該 proof。這是下一版 admission guard，
**尚未再次部署／執行；收盤 financial transaction 本身仍未修完。**

下一步計畫（不是已完成）：沿用現有 writer／book-close 數學，設計分模式的
order＋fill 財務批次提交與可重入 WAL，保留 before/after、原 source／clock／費率及
精確 journal parent。完整寫入才認列；部分或矛盾結果隔離。對新增86列建立可追溯的
未完成提交對帳候選，不刪原行、不重複計價、不補造不存在的成交。測試要涵蓋
等待價／有效價混合、746個真實規模部位、managed 27k lineage，以及每個 fsync／
state／ACK 中斷點；不能再只測 order-intent 分支。第二次程式復原已非同步詢問授權。

本段證據均在 `session-20261113/preserving-recovery-candidate-v6/`：
`native-recovery.json`、`post-release-180s.json`、`post-recovery-browser.json`、
`post-release-safety-containment.json`、`post-release-appended-row-audit.json`。

21:32 最後讀回仍為 engine inactive／guardian timer inactive。獨立 admission guard
候選 `20261113T132628Z-55c4851af8ac` **46 passed / 371 deselected**（只驗控制器與
audit 邊界，不是 settlement 修正）；在其精確 namespace 對目前保留的真實 source
執行唯讀檢查，正確拒絕：`unacknowledged paper journal/checkpoint outcome; explicit
financial reconciliation required`。收據為 `preserving-recovery-candidate-v7/contained-source-negative-audit.json`。
沒有用修改 state／清除錯誤／刪除重複行來讓驗收通過。此 guard 未部署；目前來源
及 active pin 仍不可宣稱可安全冷開機，不能在結算修正與對帳前直接重啟當沖。

### 第二輪：模式級財務 WAL、原始重複行對帳與相依啟動止血

使用者已授權驗證後再次受控復原，並另選擇「核實來源後，每個唯一結算只認列一次」。
這不是重新沖銷或增加成交的授權。原有 22 個唯一結算均通過當日官方收盤報告與
其保留 SHA 版本交叉核對；價格、數量、費用與 canonical `_book_position_close`
逐欄一致。不同記錄時間的原始行不刪除，原時鐘不改寫。

22:09:51 原引擎又被其他服務相依關係啟動；公網 gateway 的 `Wants=` 包含當沖
引擎。僅停止 guardian timer 不足以阻擋所有入口。22:22:32 已再次正常停止 writer，
財務持倉仍 825 筆；原始 settlement fills 已增至 **169 列、仍為同樣 22 個唯一委託**。
新增暫時的 `/run/systemd/system/stockagent-tw-day-trade-simulation.service.d/zzzz-controlled-recovery-inhibit.conf`
條件，阻止舊版本被間接拉起；受控入口只有在 pin／完整前綴與還原驗收完成後才移除。
之後一次真實 gateway restart 已確認該引擎仍 inactive。這是維護期止血，非永久
停用排程；runtime drop-in 也不是跨重開機保證。

`paper_mode_financial_decision_v1` 沿用原始結算數學與 immutable mode objects：

1. 在私有 mode 副本計算，保留所有價格來源、成交假設、股數、費用與原始時鐘。
2. 持久記錄完整 before／after、精確 journal parent 與待追加行，才提交投影。
3. 每模式每 journal 僅追加一次，最後發布 state／status／positions／ACK。
4. 原生 owner 重啟只補完同一份決定；異常 parent、未知尾端或不符 checkpoint
   一律拒絕。只讀建構器不補寫成交；真實進度後才回報 watchdog。
5. 財務交易完成後的測速寫到既有 `latency.jsonl`，遙測錯誤不得把已提交結算
   變回可重試成交。原歷史 replay 的外層 deferred commit 保持原 owner。

引擎候選 `20261113T144028Z-506e37faeec7`：**726 passed / 4 deselected**。
排除項包括原本不同 capacity ABI 的一項基準測試，以及由獨立 public namespace
驗收的三個讀取案例，不是全庫測試通過。另修正工具保留 canonical symlink 路徑：
操作候選 `20261113T144904Z-b096fb0b077f` **46 passed / 3 deselected**，引擎財務
程式與前述 726 項候選相同，差異僅對帳工具路徑處理。

22:53 的受控認列已完成：**825 → 803** 未平部位；realized P&L 恢復
**NT$2,905.2993**，與 22 筆保留結算淨損益總和一致。orders／fills 原始 bytes
與 generation 未變，沒有新增委託或成交；其餘六模式全部欄位未變。before／after
使用小型 immutable mode objects 與獨立完整 checkpoint 保留，不複製 130GB signals。
對帳發布不是引擎存活心跳，收據明示 `native_runtime_resumed=false`。

public 專用候選 `20261113T144847Z-c7de2e580496` **90 passed**，已受控載入；
只對核准的 `order_id + recorded_at` 重複行做金融投影去重，未知新行仍顯示供追查，
不對一般 partial fills 全域去重，也不公開私有 order／position ID。原始 raw readers
不變。static HTTP 200／native source namespace 只證明程式載入與可連，不等於
引擎或資料／瀏覽器已通過。此時仍待真實 managed 規模測速與第二次原生復原驗收。

本節證據位於同一 session：`retained-terminal-plan-v2.json`、
`retained-terminal-recognition.json`、`retained-terminal-recognition-run.json`、
`second-containment-2222.json`、`second-native-recovery-plan.json`、
`terminal-recognition-public-adoption.json` 與 `preserving-recovery-candidate-v9/qualification.json`。

### 23:30～23:58 第二次原生執行、來源／費用與網頁驗收

`second-native-recovery.json` 在 **23:30:00** 通過 startup hold 的完整驗收，
**23:30:02** 才釋放正常 loop。原生 Python **2830935**，service invocation
`80ba6e54d3f847edb9aac12c744db591`；來源 pin 為前述 V9，沒有將工作樹未驗證
修改自動帶進執行器。這次包括兩輪 138,904,331,187-byte signals 與其他五份
journal 的完整前綴核對，不是只驗 metadata、熱快取或縮減分鐘數。

既有 22 筆的對帳新增 order／fill 均 0；之後原生引擎正常執行 **803 個唯一
paper close**，每個都能配對一份實際原生 settlement order，恰好覆蓋剩餘803個
cohort。與前面已認列22個合計，本次825個殘留部位均已處理，沒有重複計費或
重複損益。原始 raw 169 行仍在，不改歷史訊號與實際發布時鐘。
`fill_at=13:30` 是既有明示的全量紙上結算假設；實際 `recorded_at` 留在23點，
不是23點取得了可於13:30成交的券商證據。

`second-recovery-financial-audit.json` 獨立核對：**803/803** 當日官方收盤與保留
digest、原始 signed shares、配對 order 方向、逐欄 canonical 費用與帳戶累積值。
原 fill ABI 沒有 side，稽核依「原始 signed inventory＋精確配對 order」建立唯讀
方向投影，不修改 raw 行，也不移除 source auditor 的 short-side gate。
200萬模式 **0.07** 研究成本設定保留；5個空單收盤均未達漲停，官方收盤與上限
來源各自核對後研究附加成本均為0，並非刪掉成本規則或把缺失容量當0。

實際原生 **inline** 持久化的模式交易耗時，保存於既有 `latency.jsonl`，並依
`financial_commits/<id>.json` 綁定本次 engine_run_id：

| 模式 | native close rows | 完整模式交易 ms |
| --- | ---: | ---: |
| 1億 | 724 | 8,062.44 |
| Factorized | 2 | 6,870.10 |
| Multi-Basis | 33 | 7,701.80 |
| 多基底22 | 3 | 5,894.42 |
| Unit MGDA | 13 | 6,229.08 |
| V8 | 23 | 4,685.53 |
| Unit MGDA 200萬 | 5 | 5,815.34 |

這些量測涵蓋各 mode 的計算／before checkpoint／WAL／journal／after checkpoint，
不是完整開盤、整個服務 loop 或公網顯示時間。私有真實 managed lineage 基準
724個部位為31,279.29ms，另235.88ms committed readback與2,169.12ms還原；
其 clone setup為132,573.97ms且使用 `immutable_mode_snapshots=True`，原生則為
inline。兩組條件不同，不計算跨組加速倍數，也不宣稱下次冷啟動仍是8秒。

原生 hold 放行後持續運行，再於23:38～23:41做 **180.103秒**嚴格連續觀察，
每筆 exact ACK／ledger integrity／原 Discord run_id／owner identity 都通過，
沒有 fatal stack 或新的 watchdog。共用永豐 broker 以既有同一 PID回應2330、0050
**2/2** 盤後快照，約 **110.55ms**；額外SDK登入0、券商單0。這不是9:00新報價驗收。

真實公網筆電1366×768、手機390×844：訊號、200萬5筆完整生命週期、特徵隱私
告知與非空曲線都經過操作、截圖及目視檢查，無水平溢出。另觀察75秒自動更新：
七模式初始訊號／持倉各100列，最後仍100列；navigation=1、timeOrigin不變，
無app錯誤、無失敗API，並觀測到60秒後成功更新。這不等同所有歷史日期270點完整。

最後 guardian **原生 PID1 namespace** 的唯讀預檢顯示：calendar／七模式範圍、
post-close flat／accounting、runtime ACK及public endpoints均通過。普通 terminal
namespace 曾因已搬走的training staging path失敗，原生owner檢查並無該問題，
因此未為這個錯誤環境改寫日曆邏輯。時鐘正恢復連續穩定樣本，門檻未放寬；
Discord盤後維護另有兩模式degraded（isolated formal-history owner），不是Gateway中斷。
guardian timer在上述復原／對帳／瀏覽器驗收後恢復，不重啟Discord或期貨服務。

後續仍需：真正下一交易日開盤SLO；其餘成交路徑的交易邊界與單次完整journal
lineage成本；完整歷史／全修訂查詢的冷讀取；盤後artifact與時鐘門檻。
維護控制器被強制終止時的持久化放行鎖也應另做故障注入，不以本次正常放行
冒充該失敗情境已驗收。未重開Windows／WSL，不宣稱任何情況皆能自動恢復。

後續維護工具另補 `explicit_retained_terminal_paper_reconciliation_v2`：apply在writer
lease內從相同來源與原時鐘重新推導完整計畫，拒絕被修改的P&L／部位／去重mask／
clock；凍結工具候選18 passed / 3 deselected，未作第三次native部署。
另1個凍結跨交易日案例確認認列scope仍保留。

新增證據：`second-native-recovery-180s.json`、`second-recovery-financial-audit.json`、
`second-recovery-native-financial-metrics.json`、`second-recovery-shared-quote.json`、
`second-recovery-visible-details/receipt.json`、`second-recovery-browser-minute/receipt.json`、
`second-recovery-guardian-resumed.json`、`second-recovery-guardian-native-precheck/latest.json`。

11/14 **00:05** 最終獨立讀回（`second-recovery-final-readback.json`）：七模式未平部位
均為0、ledger divergence為空、Discord exact ACK revision lag為0；引擎、Discord、
public gateway與期貨BidAsk均active且各自NRestarts為0，guardian timer已恢復，
臨時recovery inhibit已移除。這只完成本次受控復原。最近一份guardian驗收仍為
`failed`：`schedule clock is not verified`；Discord兩模式盤後artifact仍`degraded`。
不能據此宣稱下一交易日開盤已就緒或所有服務驗收皆通過。

## 2026-11-14 開盤取價再驗證計畫

本輪保留原 `opening-latency-recent-20261112` 任務；新證據目錄為
`artifacts/operations/opening-latency-recent-20261112/session-20261114-open-prices/`。
不修改模型、價格／成交定義或模擬帳本，不建立新的永豐登入。

依因果順序驗收，而非只看單一 HTTP 時間：

1. 盤前完成官方交易分母、可追溯前成交參考、完整模型輸入與來源連線準備；
   9:00 後只處理新增事實。前收參考不能冒充真正開盤價或可成交 bid/ask。
2. 原多源 owner 同時啟動並保留成功與在途結果。MIS 的斷線、HTTP 拒絕、
   回應內容無當日成交，分開記錄；有界重連不得繞過 Retry-After。
3. 分開量測 input ready、ready→dispatch、model lock、推論、格式化與持久發布。
   串行 GPU 對安全的必要性與 CPU／I/O 不必要等待須分別驗證，不盲目增加執行緒。
4. 候選只疊加到已部署、已驗證的 frozen 版本；檢查完整價格／來源時鐘一致性、
   故障情境與健康對照，再透過原受控流程部署獨立 Discord owner。
5. 休市網路測試使用完整 2,318 檔的原始清冊，只寫獨立測速目錄；明確區分
   「全請求成功」「真正開盤價」「零量／缺少首筆」「未知」。比較 MIS 併發時，
   可明確選擇診斷來源，避免反覆請求已知無權限的來源或混入其他來源干擾。
6. 下一交易日沿用原排程與原 collector，逐段觀察 1～100% 覆蓋、七模式發布、
   模擬成交與公網當日版本；不增設開盤全市場競爭 collector。

目前已證實的障礙是內部 ready→dispatch 排隊、重複輸入檢驗及未部署的 MIS
斷線救援；外部限制包含真實首筆成交時間、來源發布節奏、服務端回應與權限。
網站仍遵循使用者「每分鐘顯示最近版本」，因此最差近 60 秒的 poll 等待與
一秒內畫面目標不同，不能把離線模型或 HTTP 成功當成已滿足整段一秒。

### 本輪結果：近期真實開盤與隔離測速分開

原始日常收據獨立讀回後，09:00→正式發布如下；11/10 與後三日模式數不同，
不是同條件 A/B。這是訊號持久發布，並非全部目標已成交。

| 日期 | 模式數 | 第一模式 ms | 全模式 ms |
| --- | ---: | ---: | ---: |
| 11/10 | 6 | 3,278.623 | 13,644.317 |
| 11/11 | 7 | 8,385.519 | 36,629.181 |
| 11/12 | 7 | 6,197.339 | 10,507.568 |
| 11/13 | 7 | 5,785.268 | 18,423.905 |

11/13 來源派送約 +672ms，FinMind 首個有效開盤約 +2,107ms，MIS 約 +12,553ms。
但 input-ready 與真正開盤價完整是兩件事：可追溯舊成交參考讓模式在約 +1.2～1.7 秒
已能準備輸入，最後模式仍多等 **16,060.801ms** 才派工。Factorized／兩個 MGDA 的
推論階段當日分別約 2,939／4,250／4,316ms；因此不能把延遲全部歸責 API。
原實際開盤首六次 MIS client 主要是無 HTTP 回應的斷線或 read timeout，不是六個
500/504；服務端內部原因沒有可驗證的 server-side 證據。

本輪相容 frozen 候選以實際 Gateway V4 為基底，只疊加已檢閱函式及測速工具。
**516 個聚焦測試通過**後，由原控制器部署
`20261114T085328Z-6eca0aeef168`，17:05 原生新 run
`2216859-1794647109122987957` 通過 source／Gateway／exact ACK：

- 一次有界 fresh-connection 救援只針對 pre-response `RemoteDisconnected`，
  原在途仍接收；403/429、Retry-After、timeout、schema failure 不被當成可繞過的拒絕。
- ready 模式不再因 consumer yield 而讓較晚完成的輸入插到前面。
- 排隊超過 50ms 的 provisional 輸入，在 model admission 從 canonical cache-only
  邊界更新已接受事實，不額外打 provider、不把參考價改成成交。
- 原交易引擎、隔日沖、期貨、public 及 tunnel 六個 owner 身分不變。
  orders／fills／events 三個原 prefix 的大小與 SHA 全部一致；本輪未改帳本。

完整 2,318 檔、三組平衡次序的離線故障注入對照，首筆中位
**1,030.542→45.790ms**、100% 覆蓋 **1,533.973→1,037.364ms**；
收回所有在途 **1,540.070→1,519.585ms**，健康完整工作約
184.109／186.272ms，沒有顯著改善。財務價格與交易所時鐘逐位相同。
上述不是實際開盤網路或成交 SLA；完整原資料在 `mis-disconnect-full-scope-comparison.json`。

### 休市 MIS 真網路：不挑最快樣本、不冒充開盤

16:47 單輪完整原清冊：MIS **29/29 請求成功、0 HTTP failure**，含預熱與 sweep
2,620.451ms，至 private durable readback 2,681.804ms。FinMind 對應 readback
1,251.857ms；其約十秒的更新說明見
[官方文件](https://finmind.github.io/en/tutor/TaiwanMarket/RealTime/)，
不能解讀為每檔在 09:00+10 秒必定有首筆。共享永豐 owner 因休市未另登入或發請求；
Fugle 兩路是 403，後續 MIS 專項不再帶它們重試。

新 `--after-hours-providers official_mis` 只選診斷工作，不改正式 provider membership。
固定完整清冊的 4/8/8/4 ABBA：

| 輪次／worker | MIS→private readback ms | 實際請求／失敗 | 真正開盤數 |
| --- | ---: | ---: | ---: |
| 1／4 | 2,793.886 | 33／0 | 2,292 |
| 2／8 | 569.596 | 29／0 | 2,292 |
| 3／8 | 1,711.297 | 31／0 | 2,292 |
| 4／4 | 1,779.423 | 11／8 | 235 |

最後一輪有七筆無回應斷線及一筆實際 502，circuit 已停止新派送。服務端限流、
負載或中間設備只是可能原因，不能從這些 client 資料斷言。第一輪另含首次連線，
兩個 8-worker 樣本也不一致，故**正式 worker 維持 4**，不以最快 570ms 宣稱
全市場開盤一秒保證或把失敗樣本排除。沒有為此增加全域網站 rate limit。

### 缺價的真正原因：00662 分割停牌，不是無首筆

原 26 檔沒有有效開盤的結果，25 檔有 MIS 歷史零成交量證據，`00662` 沒有回應資料。
進一步比對本機官方日價，00662 最後一日為 11/10，並取得
[TWSE 官方基金公告](https://www.twse.com.tw/zh/ETFortune/announcement?company=A00010&date=20260910&fund=00662&seq=1&type=all)：
11/11～11/16 停止交易、11/17 恢復。真正缺陷是 generic halt／財務停止／股票減資
來源未涵蓋這類 ETF 分割，而非依報價未知就應永久刪除一檔。

原盤前清冊 owner 已加入 `tw_official_dated_fund_suspensions_v1`：設定只是已審閱
的公告位置與預期期間；仍須取得真實官方本文，獨立核對證券代號及停止／恢復標籤。
原文、大小、SHA、真實觀察時鐘與 manifest 一起納入現有 registry fingerprint。
只設 `[stop, resume)` 的 `halted`，保留 listing／模型完整軸，不是 delisting 或成交。
新的公告設定會使不含它的同日快取失效；解析失敗保留舊 head 與成功來源，繼續按原
收集器重試，不發布縮小的部分清冊。恢復日自動停止套用，不產生永久黑名單。

這是有明確公告證據的補充，不宣稱已自動發現未來所有 ETF 分割或取消公告。
今年以前資料、11/13 原始分母／失敗、任何歷史清冊與帳本均未改寫；
11/16 的新正式清冊仍須由當日原 owner 完整驗收。公告的獨立真網路驗證為
`fund-source-proof/result.json`。分割恢復時仍須原價格／參考檔驗收，不能拿分割前
收盤價假裝恢復後可成交行情。

最終 source／MIS／fan-in／排程／browser-audit 跨模組 frozen 驗收 **625 passed**，
producer 版本 `20261114T093405Z-a67dc5e0b57f`，設定 SHA 在測前／測後一致。
原 Gateway 與 engine frozen reader 對新清冊 envelope 的合成停牌案例均能讀取，
並保留 halted／計數；這是相容性測試，不是回填當年的真實清冊。
原 timer 的 workspace one-shot source path 將在下一次合格盤前執行使用新 producer，
沒有為此再次重啟 Gateway、engine 或建立第二個清冊 owner。

整組第一輪保留了 **624 passed／1 failed**：舊 fan-in 測試先睡 10ms，再假設一個
可能已自然結束的 request 一定要因 close 拋錯；CPU 排程延後使這個測試假設不成立。
改為在真實 `Condition.wait` 持鎖時發 event，讓 `close()` 只能在 wait 釋鎖後取得它，
直接驗證 pending consumer 被喚醒。沒有增加正式 request timeout 或修改 close 語義，
失敗收據仍保留於 `fund-registry-qualification-final.json`。

### 七模式剩餘成本與下一交易日驗收

`seven-mode-config-reuse.json` 是原模型／CUDA／完整格式化與持久發布的隔離比較，
禁止網路、Discord 發送、production signal／ledger 寫入。原 source writer 忙碌的
第一次觀測已保留失敗；第二次取得 canonical shared read lease 後才開始計時。
盤前七模式首次準備約 156.678 秒，最慢 Factorized 86.914 秒，均在測速開盤前完成。

現有已部署的 validated-config cache 兩輪全模式發布 **4,805.859／3,394.159ms**，
完整 rich artifacts **7,015.497／4,963.040ms**；模型 wall spans 合計約
1,366.659／925.628ms，格式化合計 1,074.187／807.746ms。
舊 full-parse 對照中位 7,153.469ms、現有 cache 中位 4,100.009ms，
**是驗證既有 cache 的效果，不是本輪新增加速**；第一筆屬 full-parse，不能冒充
新候選已驗收冷啟動，巢狀與重疊階段亦不可直接相加。

因此下一步優先驗證穩定 read epoch／完整盤前輸入重用，減少重複 member scan；
再拆開 GPU owner 的必要序列化與 CPU 格式化／durable writer 的不必要串行，
以全七模式前後次序平衡、完整財務與時鐘 oracle 驗證，而非改精度、少做模式、
省略驗證或把 publication 等同 fills。現有暖態內部流程仍高於一秒。

公網 65 秒回歸無 JS／API 錯誤，七個前景 mode identities 全部看到；首次訊號與曲線
ready 約 3,367.700ms，也不是一秒開盤畫面。原 browser timer 下次 11/16 08:58:30，
audit 保留 08:55 清冊凍結、09:00:11／31、09:01 與 09:16 join，並記錄完整原生來源
完成度／模式發布／真正 full-target 模擬成交及公開觀察。沒有新增 09:00 全市場 collector。

17:05 部署只通過 code admission＋Gateway ACK；週末原生 warmup 正確保持 pending，
不是 GPU resident-ready。下次真正開盤仍 **pending**；不保證外部首筆／網站每分鐘
更新可在一秒內完成，也不以本輪休市或離線結果覆蓋原本的失敗。

最終獨立讀回另發現 public owner 在 **17:36:59** 更換，超出本次 17:05 Discord
控制器的部署期間；未覆蓋或回退它，也未把「當時保護 owner 一致」誤寫成全程不變。
已針對新 public PID **2456165** 再跑完整 65 秒瀏覽器觀察：**7/7 identities、0 JS／API
errors、0 水平 overflow**，首次訊號與曲線 ready **3,190.200ms**。原 Gateway run、
交易引擎及其餘保護 owner 仍一致。`final-scoped-readback.json` 明列這個後續 owner
變動、兩次 browser 收據與原生 warmup pending，不將其隱藏成部署成功的一部分。

## 2026-11-14 排程時鐘與兩模式 Discord 盤後維護

本輪範圍是時鐘驗收、1 億／Multi-Basis 盤後報表及下一交易日觀測，不切換模型、
不修改模擬帳本、不送券商委託。下列收據皆在
`artifacts/operations/opening-latency-recent-20261112/session-20261114/`。

### 時鐘：分開主機取時、核心調時與連續穩定性

已核對當沖與 Wazuh-Security 的共同 kernel boot ID。依使用者永久授權，只停止並
停用 Wazuh-Security 的 `systemd-timesyncd`（含開機自啟）；原設定與恢復命令保存在
`wazuh-clock-authority.json`。安全服務實際採 Docker 部署；另以
`wazuh-security-readback.json` 核對 manager、indexer、dashboard、enrollment 四個
原容器仍運行，不能以不存在的同名 systemd units 作為安全服務證明。

Windows interop socket 存在不代表啟動成功：原本 6 秒的 sampler 子期限，確實被
約 8 秒的 Windows 行程啟動拖過，造成假性握手失敗。fallback 改為有界啟動期限與
數值 PID 新舊排序；更重要的是，主路徑改為直接讀取本機 Hyper-V PHC：

- 從 sysfs 精確識別 `clock_name=hyperv`；以 root-owned character device、major/minor、
  開啟前／fd／開啟後 identity 驗證，唯讀且不跟隨 symlink，不假設一定是 ptp0。
- 主機讀值兩側都以 wall／monotonic 夾測，保留至少 1ms 不確定度；排程搶占記為
  uncertainty，真正 wall-clock step 則拒絕。存在卻失效的 PHC 不偷偷改用 fallback。
- PHC 是 Windows／Hyper-V 主機時鐘，不是另行證明已對交易所 UTC 校準。
  偏差與 uncertainty 門檻仍為 500ms，連續五個良好樣本仍是恢復條件。

`clock-paired-benchmark.json` 同主機、相同三樣本例程且未調時：Windows fallback
8,573.690ms（其中啟動 8,026.931ms）；PHC 103.062／217.553／100.561ms，未啟動
Windows 行程。這不含 Python 冷啟動與收據 fsync，不是開盤到成交的 SLO。

只安裝 time-sync service／timer 的新 `--time-sync-only` 入口已原生部署，不重啟交易
owner。timer 增加開機與週末觀察，避免星期五失敗後直到星期一才能累積穩定樣本。
02:08 曾通過，但後續 02:20／02:25／02:45 又觀測到超過 500ppm 的核心速率；
因此沒有將停用 Wazuh 調時直接寫成所有來源已根除。後續另取得
[Microsoft mini_init 原始碼](https://github.com/microsoft/WSL/blob/master/src/linux/init/main.cpp)：
平台原本就會啟動 root namespace 的 chronyd，以 PHC 同步主機。一般 distro 的
`ps` 看不到它，不能由 PID 180 的存在推論是多餘服務；它的實際配置尚未讀回，
也未擅自停止。依 [Ubuntu WSL 說明](https://ubuntu.com/wsl/docs/stable/explanation/time-sync/)
停用重複 distro 調時，與保留平台的主機同步，是不同操作。

核心 tick／freq 是控制器的「修正指令」，不能直接等同已觀測到的相對主機漂移。
`continuous-host-clock-offset.json` 在 30.646 秒中記錄 121 個真實樣本，tick 10007，
PHC／wall offset 範圍 -1.908～5.472ms；單看控制量會把這類追蹤判成失步。
故新增版本化 `wsl_host_tracking_stability_guard_v2`，不是刪除時鐘門檻：

- 高於 500ppm 的核心控制量，仍須先有獨立、同 boot 的 Hyper-V PHC 追蹤證明。
- 區間限 30～600 秒；以 `(|offset₂-offset₁| + uncertainty₁ + uncertainty₂) / Δt`
  計算漂移上界，必須 ≤500ppm。太短、太舊、倒退、跨 boot 或損壞資料不能放行。
- 只在上述更強證據成立後，消除本次暫定的「控制量待追蹤」條件；其他來源、
  偏差、uncertainty 錯誤全部保留。名目控制量正常但實測漂移異常，同樣拒絕。
- 保留 v1 已失敗樣本與恢復計數；仍需五次良好觀測，source 再失敗也重新累積。

所有原始失敗／歸因收據保留，未改寫成成功；這個修正改進的是判準與證據，
不是宣稱 root namespace 的每一個調時 syscall 均已歸屬或將來不會漂移。

最終 clock／retry／isolation／opening-audit 迴歸 **299 passed**，另針對原生檢查
撞點使用較舊的原始端點重新計算，不重用成功狀態或改寫時鐘。最終來源 SHA
`795cd7f0250c7ccd3a470dfc57dd7f9bbfec7dd0faf7af21c797c1a1783250f4`，
03:19:12～03:21:03 五次原生觀測全部 ready／verified；漂移上界 **8.53～57.19ppm**，
最大 `|offset| + uncertainty` **1.220ms**，三次實際涵蓋撞點分支，調時次數 **0**。
timer 已恢復 active。證據為 `host-tracking-v2-final-qualification.json`、
`native-host-tracking-v2-final-stability.json`；原生唯讀 guardian 隨後已無時鐘失敗。
03:18 的 `wazuh-security-final-readback.json` 再次確認 timesyncd inactive／disabled，
四個原安全容器仍是 11/11 的原始啟動時間，沒有為本次修正重啟它們。

### Discord：修復真正的報表依賴，不改交易或研究契約

已依序重現並修正三層阻塞：

1. 舊 frozen Gateway 不認識 isolated formal-history owner，必須部署相容的 canonical
   owner，不能讓維護工具回寫原始研究 fold。
2. 已驗收來源前進到 11/13，但週末重試只找 11/13 job，漏掉實際失敗的兩個
   11/12 job。改為恢復最新既有且未完成的 job，保留原 key、failure、backoff、
   owner locks，不新增週末假工作，也不復活被較新 ready job 取代的舊失敗。
3. 真正恢復後，兩個 legacy neural 模式被 `inference-year` 的 physical-only 舊條件
   拒絕。改為限定 fresh-split、TW day-trade、neural inference，而不要求啟用
   unlimited-margin conversion。未為了繞錯誤改模型、成本或資金規則。

今年限定推論仍須載入原本完成的 validation。原隔離目錄只複製 model／checkpoint／
metrics，缺少 canonical completed-fold reader 要求的其餘檔案。修正後先核對全部
source hashes 與既有 partial seed，再獨立原子複製完整必要檔案，原始 completion
最後複製；它只證明原本日期，不能冒充本次 11/13 報表完成。兩個原始 fold 合計
87,898,677 bytes 的必要檔案已逐檔留 hash（`original-research-folds-before.json`）。

候選 V3 維護相容測試 363 passed／4 deselected；實際 Gateway namespace 搭配
SHA-pinned workspace worker 155 passed。V4 再納入兩行 year guard 與完整 seed，
frozen qualification **96 passed**；包含 physical 與 legacy 模式真實 CPU 推論的
逐欄 NPZ parity、原 checkpoint hash、保留 validation 及產圖檢查。另共用時鐘、
retry、isolation、opening-audit 迴歸 **284 passed**，不是全庫測試。

V4 `20261113T182301Z-b9ee7cffafde` 於 **02:45:06** 完成原生受控部署：Gateway／
app-command sync／exact ACK lag=0／read-only code namespace／財務 journals 原始
前綴均通過；當沖 engine run ID `9a1599c837bc4339999938d90acc001c` 未改，未重啟
引擎、期貨或公網服務。GPU strict 初始化另已通過，但這份 code-admission 收據
明確不宣稱七模式原生暖機已 ready。

兩個已證明是本機 year guard 的失敗，只透過 canonical status guard／full-worker
lock，核對原 job generation 後提早它們的 retry deadline；狀態仍保持 failed，
不修改 attempt、error 或 last_failure。準備／讀回證據為 `qualified-code-retry.json`；
其餘 provider／source backoff 未改。cache owner 工作時正常 defer，不強搶鎖。

原服務本輪已真正完成：1 億 **03:10:25** ready，隨後 Multi-Basis ready，maintenance
以 `complete / failures=0 / attempted=9 / cache_attempted=7` 正常退出。原先 11/12
job key 與 last_failure 保留，不新增或倒填 11/13 的假工作。獨立在實際 Gateway
namespace 讀回 `native-formal-history-independent-readback.json`，兩模式均通過：

- 新報表 checkpoint／configuration identity、canonical completed workflow 與所有
  required files；test 及 deployment NPZ 各 **208** 個唯一、遞增日期，
  **2026-01-02～2026-11-13**，選定金融陣列均 finite。
- 保留的 2025 validation、best validation loss 與原始 metrics hash 相同，未重算
  舊年份報酬；24 個原始研究必要檔案逐檔 hash 未變。未修改交易帳本。
- 這是工程／報表驗收，不是券商成交證據，也不是模型績效合格的投資結論。

不能把年度輸出範圍冒充整條來源鏈已增量化：兩模式所需輸入仍分別讀取
2014／2012 起的歷史上下文。兩次真實 source-panel 冷建置為 **721.440／689.508秒**；
原設定的 workers、上下文與現金權益 coverage 不同，不計算跨組加速倍數。
後者對 2012 horizon 的精確現金權益不足仍採原 canonical 避讓 fallback，未改成
來源完整。完整來源／正規化輸入重用仍有成本，這不是開盤訊號路徑一秒驗收。

### 下一交易日驗收：已安排，不冒充尚未發生的開盤

`next-session-observation-plan.json` 依官方行事曆確認七模式下一排定交易日為
**2026-11-16**。原生 timers 已啟用：08:55 固定當日 roster、08:58:30 開始十五分鐘
實際公網 foreground 觀測、09:00:11／09:00:31／09:01 記錄當時不可事後改寫的
期限結果；新增 09:16 的完整 join，不必等到 10:31 才關聯瀏覽器證據。

驗收串聯 provider 合併覆蓋率、訊號版本、durable 模擬提交、全目標完成及公網
實際顯示 identity；1／5／10／11／20／30 秒分別保留，不以熱快取、HTTP 200 或
最新版本回填先前期限。休市手動執行如實為 `not_applicable_closed`。
本輪另做 65 秒真實公網瀏覽器讀回，七模式的可見訊號 identity 均有證據、app
errors 為空；初始 ready 11,707ms，沒有因此宣稱一秒端到端或所有歷史曲線完成。

### 最後原生暖機、持續觀察與公網重測

兩個背景工作退出後，沿用既有部署流程，只更新有期限的
`STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL`；逐 byte 核對其餘 env 內容與排程清單不變，
沒有顯示憑證或更換模型。原生 V4 Gateway 重連後 **56.0秒、7/7模式**暖機成功，
包括 Factorized、兩個 Unit MGDA 與200萬模式，`model_cache_resident_ready=true`。
**03:36:45** 的 `discord-native-warmup-reload.json` 已是完整 `accepted`，不再只是
code-admission：原生來源掛載、七模式 GPU 暖機、Gateway 指令同步與 exact ACK
lag=0 全部通過。當沖 engine run ID、期貨與 public owners 未變，未重啟引擎。

之後 **180.424秒**連續原生觀察，無失聯、無新 watchdog／fatal、兩個 run ID
不變、每次 ACK lag=0、時鐘均 ready。`final-runtime-observation.json` 保留全部樣本，
不是只看 systemctl active。限時暖機窗口於03:42:58結束；04:04的獨立讀回顯示
GPU快取已依盤外政策釋放，`model_cache_resident_ready=false`。原生 eviction owner
同時重設可重試暖機旗標，正常盤前窗口會重新暖機，不以舊 ready 收據假稱熱駐留。

最後一次公網檢查最初在 `mode_viewport_observation` 失敗；該失敗完整保存在
`final-public-browser.json`，沒有覆寫。當時 status API 已成功、沒有 app 例外，但
觀測器只持有第一次取得的 DOM node，兩個 rAF 間重繪／layout shift 便直接失敗。
修正**驗收器**為有界地重新取得真實可見節點；輕量 rearm 若替換節點，亦只認列
新節點與其後的雙 rAF，不改網站 CSS、不偽造 SSE、不把等待算成首次 paint。
新子契約為 `foreground_reacquired_mode_card_observation_v2`；永久不可見、缺 key、
斷線與 scope 錯誤仍失敗。**21 個 Node＋56 個 Python 測試通過**，涵蓋節點替換、
layout shift、不可見與資料載入失敗。中間真實重測實際需要2次揭示嘗試／890ms，
故保留等待時間，不將它改寫為0。

最終相同已測來源的65秒重測 `final-public-browser-v2.json` 通過：七模式 foreground
identity均有證據，訊號／持倉各100列、app errors為空、失敗API為0、水平溢出為0。
初始 ready **5,521.5ms**，不是一秒；快取與網路條件未控制，不能拿不同輪次相除
宣稱網頁加速。網站既有的歷史缺價、暫定回放及模擬成交告警仍顯示，不因驗收器
或更新頻率修正而消失。這不是全歷史、所有裝置或券商成交完整性驗收。

`windows-host-time-authority-readback.json` 03:52唯讀確認 Windows NTP 為 Stratum 4、
Sync、無 leap warning，最近成功同步約14.6秒前；它報告 Phase Offset -68.7ms、
Root Dispersion 101.6ms。前述 **1.220ms 僅是 WSL 相對主機**的觀測界線，不能當成
交易所UTC精度或跨主機一毫秒保證；本輪未 resync／step Windows 時鐘。

最後原生唯讀 guardian 已無 failures，也不再有時鐘或 Discord 盤後維護告警；
整體仍 `degraded`，只剩另一工作範圍的 `stockagent-openbb-archive.service` 警告。
原始研究24檔 hash與交易帳本均保留；events／orders／fills大小與部署時已驗證
的完整前綴相同。86筆舊進場metadata及原始剩餘數量亦保留，未為通過檢查刪除。
未實際重開Windows／WSL；未宣稱11/16來源、開盤成交、公網端到端一秒已驗收。

## 2026-11-15 七模式效能續修與部署

延續同一任務 `opening-latency-recent-20261112`，週日進行工程與盤後連線驗收。
**已部署本輪驗證過的訊號端修正，但完整端到端一秒目標仍未達成，不能結案為達標。**
證據根目錄：`artifacts/operations/opening-latency-recent-20261112/session-20261115/`。
保留所有慢樣本、失敗工具收據與原始來源時鐘；不送券商訂單，不改正式成交帳本。

### 依因果鏈分解的方案與實作範圍

| 階段 | 判斷與本輪處置 | 尚未完成 |
| --- | --- | --- |
| 盤前輸入 | 採用已存在於工作樹的精確修正：第一次觀察某設定的 completed-source identity 不再驅逐其他模式快取；已知來源改版仍完整失效。 | 全輸入 capsule 還須綁定不可變 generation、checkpoint、完整有序軸、規則與 ABI；不能用 TTL 略過來源檢查。 |
| 模式等待 | 維持既有 ready-first／同優先級 FIFO、首次訊號優先於修訂，以及單一 GPU owner。 | 尚未拆成 GPU forward 與 CPU 投影／持久化的重疊管線；GPU aux 必須先完整物化，不能提早釋放模型鎖。 |
| 格式化 | 純量有限值判斷與同向分類移除 NumPy scalar dispatch；decision rows 重用同輪 action，批次轉成 Python 輸出欄；Markdown 保留相同位元值與文字跳脫。 | 權重投影與完整報告仍有成本；沒有刪欄位、縮小股票數或取消報告。 |
| 持久化 | 保留檔案及目錄 fsync、完整欄位和 commit／ACK 邊界；目前實際引擎另跑 37 個持久化測試。 | 整鏈私有測速目前仍使用 Gateway 附帶的舊模擬器，不等於實際原生引擎；需遷移為獨立原生版本的私有執行探針。 |
| MIS | 對收到的 502，與既有 peer-close 恢復共用一次 fresh GET 預算；不重播成功批次，不取消其他接收，不繞過 Retry-After／403／429。新增來源 ID 可去重的 gateway-retry 記錄及封閉的原因 enum。 | 無法承諾外部來源不斷線或永不 502；開盤負載仍需真實觀察。 |
| 網站 | 重新跑公網 Chromium 65 秒觀察；七模式卡片、明細讀回、JS／API 錯誤、水平溢出分開驗證。 | 冷訊號明細仍慢，並未以畫面正常或 HTTP 200 冒充低延遲。 |

真正限制包括首筆成交尚未發生、供應商發布時間／權限與網路；昨收／最近真實成交
只能依既有標示作模型參考，不是成交或執行價。內部重驗、排隊、投影與全歷史冷讀
仍是可解的障礙，不能宣稱「只剩 API 限制」。

### 測速方法修正

- 私有時間截面固定在 11/13 **09:00:30**，使用原生 acquisition journal；清冊綁定原
  fingerprint，該清冊原觀察時間為 08:55:03，沒有借用週日的 head。
- horizon 之外的晚間／盤中錯誤不再污染早期截面；截面內仍嚴格拒絕無效時鐘。
  全天原始 trace 仍有兩筆 `full_market_receive_after_validation`，並未抹除或改成正常。
- 該截面是 **862 真開盤、177 fresh 無首筆、1,279 unknown／2,318**，不是全市場
  可成交報價齊備。缺價參考與執行來源覆蓋率分開記錄。
- 未加 profiler 的程式身分檢查 50 次中位數 **1.888 ms**；剖析器曾把它放大到約
  0.95 秒累計。本輪沒有因剖析器誤差弱化版本檢查，也沒有導入 notification-only 驗證。

### 完整七模式與分項結果

`seven-mode-format-abba.json`：同程序 ABBA、同樣的完整來源截面及七模式完整輸出
digest；禁止網路與正式寫入，首輪只用盤前 panel 暖機，不用開盤訊號偷暖機。
測試程序在盤前準備期間對齊原生的 CPU／I/O 相對優先級與 thread nice，沒有加配額。

| 樣本 | 全部訊號 durable pointer | 七模式推論累計 | 七模式格式化累計 |
| --- | ---: | ---: | ---: |
| 參考 A，盤前準備後首次 | 4,292.61 ms | 942.93 ms | 790.97 ms |
| 候選 B，重複樣本 | 3,144.77 ms | 944.99 ms | 708.54 ms |
| 候選 B，重複樣本 | 3,284.29 ms | 1,000.81 ms | 665.80 ms |
| 參考 A，重複樣本 | 5,310.24 ms | 1,940.27 ms | 1,022.42 ms |

四輪七模式完整 weights／decisions／rebalance／model explanation digest 相同。
候選中位數 **3,214.53 ms**，參考 **4,801.42 ms**；A 的末輪推論也明顯變慢，
所以這不是可完全歸因格式化的 33% 因果加速證明，更不是一秒 SLO。
獨立 ABBA 全欄位純量投影為 **46.98 → 12.33 ms／2,318 列**，包含缺價、無限值、
signed zero 等完整輸出相等；這個約 3.81 倍只屬該元件。

先前獨立程序整鏈樣本也全部保留：A 發布 **4.263／3.321 秒**，B **4.940／6.309 秒**，
沒有挑選快樣本宣稱改善。其單一私有 ledger worker 還逐模式執行完整 oracle，
探針完成約 **11.24～15.17 秒**；包含額外驗證工作，而且七模式皆非全目標成交。
**這些不能當作目前實際原生引擎的全成交延遲。** 正式交易日需要由原生稽核把
來源、publication、first fill、full target、公開 identity／可見顯示真正串起來。

### MIS／FinMind 的週日真連線

`sunday-source-transport.json`，使用既有 4 個 MIS worker，不增加永豐登入：

- MIS 兩輪各 **29／29 請求成功、0 失敗**；source 本身 **1,423.77／669.84 ms**。
- MIS＋FinMind 合併含私有落盤／讀回：**1,787.05／738.06 ms**。
- 2,292 有歷史正開盤、25 歷史零量、1 未分類；保留 00662 原始缺列及原清冊。
  這不是新交易日 fresh 無首筆證據，不能變成 2,318 檔可成交或開盤一秒達標。
- 502 故障測試確認單次救援可恢復；重複 502 不會形成無界重試，真正
  Retry-After 仍抑制新增請求，失敗不會被變成零量或有效價格。

### 部署、環境視圖與原生驗收

- 原生 Discord 採用 `20261114T165251Z-6d254a574ec7`，Python **1638247**，
  run `1638247-1794675778520801131`。原引擎 Python **2830935** 未重啟。
- 固定 source／test capsule：**710 + 29 + 37 = 776 passed**；29 的範圍另有 112 個
  unrelated／待提升 ABI 測試未選取，不宣稱全庫測試通過。相關金融輸出 oracle 相同。
- 使用原生既有的有界休市暖機窗口，不讀取開盤價、不發布交易；**七模式 7／7 ready，
  42.328 秒**。這是冷準備驗收，不是開盤時的推論耗時。窗口到期後 GPU 可正常釋放；
  receipt 的 ready 不等於下一交易日持續 resident。
- 受控 controller 為 `accepted_code_admission_only`、ACK lag **0**；events／orders／fills
  完整前綴 hash 與大小保持相同；不送券商單、不改成交、不刪 86 筆舊委託 metadata。
- 部署 wrapper 曾因 `.env` 原子還原後仍讀到舊 file-bind inode 而非零退出，失敗收據
  保留，沒有重做交易服務重啟。另修正 canonical operator 的暖機鍵視圖處理：只允許
  該鍵差異，驗證其餘 bytes／憑證完全相同，先在來源 namespace 準備 RO detached
  mount，再在原生 namespace atomic reveal。隔離 unit／kernel fixture **9 passed**；
  Discord 與引擎完整 source／live-input namespace 均重新核對，PID 均未改。
  Linux 行為依 [open_tree](https://man7.org/linux/man-pages/man2/open_tree.2.html) 與
  [move_mount BENEATH](https://man7.org/linux/man-pages/man2/move_mount.2.html) 定義驗證；
  正常 mount-over-unlinked 與 foreign-namespace FD clone 的失敗亦保留。
- 01:08:51 唯讀 guardian 是休市 **ready、failures=[]、warnings=[]**；盤後維護已完成。
  這不代表 11/16 資格、來源完成度或開盤 SLO 已驗收。

### 公網驗收與明確剩餘工作

部署前／後各用新 Chromium 觀察 65 秒，均見七模式、無 JS／API 錯誤、無水平溢出；
後一次明細最終各讀回 100 筆訊號與持倉。觀察用 readiness 點 **8.088 秒**不代表
完整明細就緒；冷訊號頁請求 **9.186 秒**，冷持倉約 **2.412 秒**，分鐘曲線約
**2.236 秒**。網路與 DOM 的不同邊界不能隨意相加，更沒有公網一秒成功證據。

下一步依優先級：

1. 完整 source-fenced 盤前輸入 capsule，保持所有已接受 generation／ordered axes／ABI；
   不把 cache 命中或已下載等同來源已完整。
2. GPU forward 完成並移出所有必要 aux 後，讓 CPU 投影／durable publish 與下一模式
   重疊；保留單 GPU owner、逐模式順序及版本提交護欄。
3. 私有全鏈探針改成真正獨立的原生引擎 release，完整 oracle 留在計時外且仍執行；
   缺價／未完全成交依原始結果報告，不補造流動性。
4. 冷訊號明細的 bounded latest-session read model 與公網傳輸，另外固定 source／assets／
   readset 版本測量後才受控提升，不能順手發布其他 dirty 工作。
5. 11/16 沿用原生清冊、盤前 gate、08:58:30 browser 與 opening-audit timers；
   稽核 1～100% 完成度、七模式首次／逐版發布、成交與可見顯示，仍等待真開盤驗收。

### 01:50 最終目前 owner 讀回

部署窗口之後，公網入口由另一工作改為 PID **1792665**、release
`20261114T172248Z-a8a55f14512c`；本任務沒有回退它，也沒有將它的改動算成自己的部署。
對這個目前 owner 另跑 65 秒新瀏覽器：七模式可見、訊號／持倉各 100 筆讀回、
0 JS／API 錯誤、0 水平溢出。觀察 readiness **2,248.50 ms**、訊號頁請求
**4,621.90 ms**。這是新瀏覽器、來源／伺服器快取未受控，不是冷來源加速證明；
網站明細仍是未解瓶頸。

`final-current-owner-readback.json` 另外核對公網前後相同 invocation 與完整 source
namespace；Discord **1638247**、引擎 **2830935** 未再更換，二者 `.env` 均指向
manager 同一 inode，fresh ACK lag 0、盤後維護 ready、休市 guardian 無 failures／warnings。
本輪共 **785 個 scoped tests passed**（776 主修正＋9 暖機 env 視圖）；不是全庫通過。
七模式暖機的成功歷史仍保留；有界暖機窗口到期後 resident 為 false 是正常休市釋放，
不能把舊 warm receipt 當成 11/16 開盤準備已完成。

### 11/15 12:00 續修：盤前 capsule、GPU／CPU 邊界與獨立引擎探針

本節接續上述五項工作，不改寫前面的失敗或慢速樣本。證據根目錄為
[`session-20261115-pipeline`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-pipeline/)。
**一秒目標尚未達成；下列私有軟體測速不是 09:00 公網全目標成交證明。**

#### 因果鏈與已實作範圍

1. `PreparedLiveInputCapsule` 保存已通過 canonical panel／checkpoint 契約的盤前輸入 attachment。
   重用時重新檢查 config、checkpoint generation、cache epoch、完整 ordered symbols／features／dates、
   OS source generation、BASE cache key 與 Factorized members；任何不同都走原本重建／等待路徑。
   prefetch 將同一 attachment 交給推論，避免再建 panel／對齊。既有 dense／Factorized 輸入快取仍有
   自己的驗收；這不是把上游 source 完整性、下載成功或行情可成交性改成 `true`。
2. `generate_live_signal` 保持同步介面，排程器才選用一次性的 `LiveSignalProjection`。
   唯一 GPU owner 完成 forward、scores、weights 與**全部消費端必要 aux 的 D2H**後，才交給 CPU。
   CPU 投影與 durable publish 可和下一模式 GPU 重疊；同模式 publication lease 直到成功／失敗才釋放，
   因此同模式後續修訂不會超車。source shared lease 僅在完成輸入準備、取得推論 owner 後進入，
   不讓排隊中的 GPU 請求或未完成的來源 producer 持有它。
3. CPU 投影採單一 FIFO worker，**不是新增服務 rate limit 或 GPU owner**。
   七個 CPU 投影執行緒的實測反而因 GIL／格式化競爭變慢，該樣本保留、不採用。
   逐模式 watchdog 僅接受自己的進度，不讓下一模式的 GPU 心跳掩蓋前一模式 CPU 卡住。
4. V8 的診斷 token／candle aux 原來也被搬回 CPU，但 live signal 並未讀取那些 tensor。
   改沿用既有 `_COMPLETED_SIGNAL_AUX_KEYS` 消費 ABI，只搬必要值；原始 aux 欄名仍完整保留於
   explanation metadata，沒有刪解釋、訊號列、TP／SL 或報表。前後完整 oracle 相同。
   這次 V8 該段從 **1,195.067 ms** 降至 **2.416 ms**；model forward 本身未換精度或演算法。
5. 新增 `probe_native_opening_paper_worker.py`，以**獨立、實際原生引擎 release namespace**執行私有帳本。
   不再以 Discord release 裡的舊模擬器冒充引擎。使用 private Unix socket，不登入 SDK、不接正式帳本。
   CPUWeight／IOWeight／nice 僅讓私有 probe 與 native 相當，沒有加 CPU／記憶體／I/O ceilings。
6. 完整契約、state、逐模式所有欄位與 journal 順序 oracle 留在計時外，**仍實際執行**；最終樣本
   oracle 另耗 **3,261.55 ms**。跨模式的自然交錯不同會使全檔 journal SHA 不同；原 SHA 仍保留，
   不刪欄位、不重排同模式紀錄來掩蓋差異。完整 state 與逐模式完整有序串流核對相同。

#### 私有全鏈測速：保留所有實驗，不選最快值冒充 SLA

最終成對樣本為同一 11/13 開盤後 30 秒的既存來源切片、七模式、固定 source／tests、
相同完整 **19,260** 訊號列；不是盤後網路資料冒充即時開盤。
來源切片只有 862 筆真正開盤價、177 筆 fresh no-first-print、1,279 筆 unknown／2,318；
unknown／暫用歷史參考仍維持原來源標籤，不補造流動性。

| 軟體邊界（ms） | reference | 候選 |
| --- | ---: | ---: |
| 七模式全部 durable 訊號發布 | 4,950.38 | 3,476.70 |
| 七模式私有引擎登記探針全部返回 | 7,674.91 | 5,644.59 |
| 全部 rich artifacts 完成 | 9,738.72 | 7,296.96 |

候選第一模式發布 **1,585.72 ms**；七模式 prefetch 全部採納。這是一組成對樣本，
不是 p95／長期吞吐保證，也不是全目標成交。探針的一張 fixture 仍保留未成交／部分成交，
不能把 `all_entry_probes_ms` 稱為「所有市價成交完成」。

完整逐模式時鐘與分項留在
[`candidate-pipeline.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-pipeline/trial-required-aux-only/candidate-pipeline.json)，
比對摘要為
[`paired-native-summary.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-pipeline/trial-required-aux-only/paired-native-summary.json)。
該樣本投影／格式化每模式約 62～192 ms，publish 約 56～115 ms；首個 MGDA 推論約 557 ms。
各 span 有巢狀與重疊，不能逐欄相加成整體 wall time。

未採用的實驗也保留：

- 初始七 CPU worker：reference 發布約 3.90 秒、候選約 9.40 秒，拒絕採用。
- 單 CPU＋共享 source generation：reference 約 5.11 秒、候選約 7.38 秒；正確但發布未加速。
- 同原生相對排程＋08:58:30 完整預備、仍搬全部 aux：reference 約 4.80 秒、候選約 5.00 秒，
  私有登記則約 8.64→7.24 秒；由此找到上述 V8 無用 D2H。
- 最終 `trial-required-aux-only` 才採必要 aux，得到表中 4.95→3.48 秒；不同輪次不拼接成虛構最佳鏈。

#### 網站冷訊號：bounded read model 與 append 一致性

`_bounded_latest_signal_read_model` 僅物化指定交易日／模式的**完整最新決策**，不是全歷史、
不是刪除零值訊號來縮小 oracle。固定來源 generation、決策 ID／完整 counts、row body SHA 與讀取契約。
完整狀態摘要維持原帳本範圍；明細 overlay 只計算當頁確實會用到的 identities，省去每頁重算約 1.9 萬筆 overlay。
native JSON 批解碼保留 strict fallback／NaN 等原語意。

**read model 命中不是 append 證明**：命中時重新登錄原始 complete-decision tail 的消費位元組範圍、
數量與 SHA，沿用 canonical committed-tail capture／accept。capture 後若只追加，允許回傳一致舊版；
若改寫已消費 bytes、換檔或截斷，拒絕。損毀／舊契約 cache 走原 strict reader，沒有放寬版本護欄來消除 503。

固定 source／assets／readset 的最終 fresh-process 成對測量：

- 真正來源重建 read model：**2,231.59 ms**。
- 獨立新 process、已存在來源驗證物化檔：**750.42／788.77 ms**。
- 同輪前版新 process 讀回 **790.16 ms**；前版該輪重建 **3,204.59 ms**。
- 所有完整 API payload hash、訊號來源 generation 相同；**沒有清 OS page cache**，0.75 秒不是冷來源重建。

最終 public release 的新 Chromium 實際觀察 65 秒：七模式、訊號／持倉各 100 筆、
0 JS／API errors、0 水平溢出；訊號請求 **1,391.10 ms**，持倉 **1,067.60 ms**。
`signalAndChartReadyMs=3,518.70` 是觀察 readiness，不是完整明細 DOM 就緒；
七筆 initial revision paint 也不是新增 SSE 修訂延遲，休市未出現可配對的新訊號通知。
因此沒有公網一秒全鏈驗收。證據：
[`public-paired-summary.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-pipeline/public-trial-pinned-readset/public-paired-summary.json)、
[`public-browser-pinned-readset.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-pipeline/public-browser-pinned-readset.json)。

#### MIS／FinMind：真連線成功不等於下次開盤零失敗

11/15 11:48 以既有兩個來源 owner 平行做兩輪真連線；不新登入永豐、不取得新券商連線、不下單。
MIS 仍用原本 4 workers／29 個分批請求：

| 邊界（ms） | 第一輪 | 第二輪 |
| --- | ---: | ---: |
| MIS 全來源返回 | 3,085.307 | 703.208 |
| MIS 失敗請求／29 | 0 | 0 |
| FinMind 請求到驗證完整 response | 1,595.077 | 397.806 |
| 合併觀察＋私有寫入讀回總長 | 3,554.381 | 762.981 |

這些都是週日讀回 11/13 的歷史 response。最終可分類 2,317／2,318，其中 2,292 筆正開盤價、
25 筆歷史零量、1 筆仍未分類；**不是 100% 新鮮開盤價**。原清冊的 00662 停牌證據缺口未被重寫成成功。
兩輪沒有重現 502，因此不能宣稱修掉 MIS server 的 502。原有 peer-close／502 一次新連線救援、
來源並行／遲到回應與失敗證據保留路徑，連同故障注入納入本輪 462 個相關測試；本輪沒有另建下載器。
來源實際發布與外部網路為限制，客端重建、排隊、無用 copy／格式化、持久化與讀取重算仍是可解障礙，
目前還不能說「只剩 API 限制」。

#### 驗證、受控部署與沒有被提升的 dirty 工作

- 主 Discord source／scheduler／source guard／timing 驗證 **23＋462＋10＝495 passed**；另 131 非本輪案例 deselected。
- **實際原生引擎 release** 的持久化／交易時序回歸 **37 passed**；沒有以 Discord source 代替。
- 最終 public read-model／append-readset 回歸 **163 passed**。
- controller 的 stable atomic-file reader **5 passed**；損毀 JSON／checksum 不重試，只有觀測到檔案 generation
  確實更換時有界重讀，仍須通過原 ACK／帳務護欄。
- 主版後單一函式 cleanup child 再跑 **216 passed**，其中多數是上述重疊回歸，不另當成 216 個獨立案例加總。
  invalid kwargs 保留 traceback 的負向測試確認 source lease 仍會立即釋放。
- 初次部署撞上引擎原子換檔，原 controller 安全拒絕、未重啟；失敗收據保留。
  將最新版廣域 controller tests 套在舊 native controller 時也曾因 `READ_MODEL_MEMBERS` 不存在而 collection 失敗；
  不是全 controller suite 通過。之後僅以相容的 5 個 focused tests 與逐函式 AST 範圍驗證限定修正。

最終在 **11/15 11:58** 獨立讀回：

| owner | native Python PID | frozen release |
| --- | ---: | --- |
| Discord | 2,404,432 | `20261115T034832Z-fe0e56479d0a` |
| public | 2,355,631 | `20261115T033100Z-c0a9e9332df2` |
| 引擎（未重啟） | 2,830,935 | `20261113T144028Z-506e37faeec7` |

Discord 主效能版 `0d6e22e969d3` 已通過全鏈測量，最終 child 只改 `_cpu_projection_boundary`
在 invalid args 例外路徑的 source lease 清理，其餘函式 AST 相同；不是另一次未量測的演算法替換。
public 只提升選定 backend module，其餘 frozen files、assets 與當前程式碼隔離；沒有順手發布其他 dirty 工作。
兩個控制流程只做 code admission，**不等於 native CUDA warm readiness**。

namespace／完整 files、實際 service invocation、manager 與 engine／Discord `.env` inode 視圖相同、
fresh ACK lag 0 均核對通過；Gateway connected、core ready、七模式盤後 artifact maintenance ready。
原 events／orders／fills 約 1.22 GB 前綴 SHA 再度完整讀回一致；沒有 operator 帳本寫入、補造成交或券商下單，
原 86 筆舊委託 metadata 保留。證據：
[`final-owner-readback.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-pipeline/final-owner-readback.json)。

guardian 非修復讀回無 failures，但仍有隔離在 opening path 之外的 OpenBB archive／registered-data-backfill
兩項 best-effort maintenance warning，整體 `degraded`；沒有把它們改成正常，也沒有動另一工作的 owner。
目前休市 native startup warmup **pending、markets=[]**，這不是七模式暖機驗收。

#### 11/16 原生端到端驗收與仍待完成

原生 timers 未改、未另加 collector：清冊 **07:30**、preopen gate 自 **08:50** 起多次檢查、
browser **08:58:30**；opening-audit 保留 08:55、09:00:11、09:00:31、09:01、09:16 等原 deadline。
仍須以實際 accepted source／模型／assets／readset，核對 1～100% 完成度、七模式首次與逐版發布、
paper registration、真實可追溯的模擬成交，以及公網可見版本；缺價與未完全成交不能當成功。

最新唯讀稽核重新保留 11/13 原始結果：首發布 **5,785.268 ms**、七模式全發布 **18,423.905 ms**、
648 筆 revision events，execution SLO 仍 `incomplete`，且有一筆 malformed attempt 保留。
新版本不能回寫這些歷史結果，故也不能用新私有 3.48 秒代替前次真開盤的 18.42 秒。

後續優先項目仍是：source-fenced capsule 的真盤前命中／失效證據、MGDA 與其餘七模式累積運算、
CPU 格式化／持久化的剩餘串行段、公網實際傳輸與每版 DOM 驗證。沒有略過 oracle、checkpoint、
source gate、費率、帳本或報表來湊一秒；**11/16 真開盤驗收尚未發生**。

### 11/15 下午續修：私有序列化、名稱重用、原生暖機與公網完整路徑

本輪證據根目錄：
[`session-20261115-residual`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-residual/)。
**尚未達成七模式一秒端到端，也沒有證明已到硬體／演算法極限。**
此次部署只有下列限定來源；模型精度、checkpoint、費率、流動性、成交與帳本時鐘不變。

#### 已實作與限定提升範圍

- 私有訊號 JSON 新增 `compact_plain_bytes`，有限且精確 builtin 值使用既有原生 encoder；
  浮點 roundtrip bits、負零、任意大小整數、Unicode、欄位順序及舊版非有限值／例外策略有專門驗證。
  不拿它改公網 wire bytes 或 canonical ledger hash。訊號仍保留檔案 fsync、原子替換與目錄 fsync。
- 當沖 live forward 使用既有 metadata-only diagnostics ABI，未消費診斷欄位保留原 key 且為 `None`；
  不是少算模型、換推論精度或少做 oracle。七個 config 的 **14 次完整 forward oracle** 通過：
  必要 tensor bytes 完全一致，完整 aux 欄位清冊核對。
- 股票名稱表按 dev／inode／size／mtime／ctime 重用解碼，命中仍檢查當前 generation，回傳 detached copy；
  同長度改寫、換檔、讀取競態、前導零代碼、重複名稱及缺檔恢復均有測試。這不是交易清冊或行情完整性的證明。
- 公網完整請求 profiling 找到歷史持倉目錄重複掃描。**只有**從同一份 captured state 證實所有選取模式
  與查詢交易日相同、查詢 latest 決策且不讀正式隔夜歷史時，才不掃未消費的 archive。
  歷史／carry／混合交易日／未知模式保留完整路徑；實際消費的 archive、journal bytes 與 FD／owner 護欄不變。
  純 cache-invalidation inventory 不再被誤登記成已消費的來源。

後端限定修正分別從**當時實際 owner** 衍生。公網基底於其他工作 14:14 更新為 `968c9e54abbd`，
本輪保留該版本其餘全部檔案，不回退早上的 `d7a7b790a79a`，也不提升整份 dirty worktree。
公網只改 `PublicDashboardServer.cached_paper_json` 與 `_position_history_source_signature`；assets 未改。

#### 七模式完整流程重新量測：改善與慢樣本都保留

固定 11/13 開盤 acquisition 的第 30 秒參考、11/12 feature date、完整 19,260 個模型輸入列；
跨比較 owner 保持 canonical shared source lease，等官方 writer 自行完成，不搶鎖。
私有成交探針由**獨立、實際原生引擎 `506e37faeec7` 衍生的 release** 執行；完整 oracle 在計時外仍執行。
兩個 owner 各兩輪的完整訊號契約、完整原生 state 與每模式 ordered journal streams 一致。
模式之間依平行準備完成時間可能有不同順序，各模式自己的版本順序與單 GPU owner 不變。

| 同一來源工作流，ms | reference 初輪 | 新版初輪 | reference 穩態 | 新版穩態 |
| --- | ---: | ---: | ---: | ---: |
| 七模式全訊號發布 | 3,007.125 | 3,266.255 | 2,757.525 | 2,985.293 |
| 原生模擬登記／執行探針完成 | 5,807.044 | 5,235.560 | 5,908.524 | 4,974.743 |
| 完整 rich artifacts 完成 | 7,300.847 | 6,849.285 | 7,228.801 | 6,274.745 |

此輪登記與完整報表關鍵路徑縮短，但**訊號發布沒有穩定加速**；不能只挑較早核心候選的
4,053.851 → 3,479.276 ms 單對結果。樣本數小、主機仍有其他正常工作及平行準備／CPU 工作，
不是 p95 SLA 或各單一修改的獨立因果估計。缺價、可成交量與未完全成交依原結果報告，
不是全部目標股數已成交。證據：
[`paired-namecache-workflow/paired-summary.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-residual/paired-namecache-workflow/paired-summary.json)。

#### 不採用的兩項實測方案

1. **GPU head graph**：私有測試解決 CPU→CUDA scalar capture 障礙，必要輸出逐 tensor bytes 與 aux 清冊通過；
   初次 head replay 約 3～10 ms，但七模式準備後 reserved 約 17.01 GB，Factorized／MGDA／200 萬
   重播出現 **6,608.875／1,875.172／1,858.231 ms** 長尾，完整發布約 15.25 秒。
   這是目前實作的顯存／執行障礙，不能宣稱硬體物理限制；沒有把全域 Tensor monkeypatch 或 graph 放入正式版。
2. **既有分模式不可變 snapshot**：以實際 native engine、完整財務 state、還原與 post-fsync ACK 做私有配對。
   重用輪 inline 中位 151.591 ms、mode-object 157.103 ms，CPU 雖下降但沒有穩定牆鐘收益，因此不遷移帳本。
   原引擎仍有 **86 筆舊待處理委託 metadata**，不刪除、不補造成交、不藉效能工作略過部署護欄。

#### 公網：固定 source generation／assets 的完整請求與真 HTTP

完整 gateway ABBA（每 owner 初次＋四個命中）保留全部 20 個 sanitized payload，內容完全相同；
消費來源 projection／journal generations 與 assets 相同。每次請求仍驗證當下真實 post-fsync ACK，
ACK commit ID 可能輪替，原始 ACK 記錄保留，不把它們說成同一張收據。
既有集合欄位插入順序可使原 wire SHA／gzip bytes 不同；原 bytes/hash 保留，沒有改公網 encoder。

| 完整 gateway 讀取 | reference | 新版 |
| --- | ---: | ---: |
| 八個命中樣本中位 ms | 215.833 | 76.626 |
| 保留的最大 ms | 1,253.440 | 90.992 |
| fresh process 初次 ms（含既有磁碟 read model） | 3,922.454／1,979.423 | 2,385.898／2,494.590 |

命中中位下降約 **64.5%**，但初次沒有穩定改善，不能用熱讀掩蓋冷成本。
部署後真 HTTP（各路五個樣本，未與 private backend 相加）如下：

| 路由 | origin 初次／樣本中位 ms | HTTPS 初次／樣本中位 ms |
| --- | ---: | ---: |
| 搶先看 | 51.596／1.345 | 1,276.761／247.435 |
| 最新日訊號明細 100 筆 | 508.651／43.591 | 998.342／269.818 |
| status | 392.183／3.366 | 468.916／188.039 |

有效路由樣本均無 HTTP 錯誤，壓縮後明細約 61 KB；這仍包含不同時間的網路波動，非一秒開盤驗收。
早一輪 harness 誤用了未支援的 `status?view=compact`，六個 400 完整保留；修正的是測試路由，不是隱藏服務錯誤。

瀏覽器另以 **與原生 timer 當前程式相同、獨立凍結的 probe** 跑 65 秒：七模式都有 foreground identity、
errors=[]、overflow=0，真有一分鐘輪詢紀錄；新連線首次畫面約 1.65 秒。沒有在休市期間捏造新訊號／成交。
最早一次 frozen 舊 probe 雖有 paint 證據，因要求 SSE message 而失敗；網站已採分鐘輪詢，該失敗收據保留，
沒有重寫 exit code。後續 native probe 的 43 Python＋21 Node 測試通過，並獨立重測通過。

**仍待選定的可見顯示契約**：目前刻意保留使用者先前的一分鐘畫面 cadence，發布至顯示可能多等 0～60 秒；
這是可解障礙，不是 API 限制。要達一秒「網站可見」，須把新訊號／模擬成交通知與分鐘行情更新拆開。
已詢問是否採混合更新；此次沒有擅自把全部價格改成高頻更新，也沒有把初次 foreground paint 當成逐版延遲。

#### 原生部署、暖機與安全恢復

14:51～14:52 最終獨立讀回：

| owner | native Python PID | frozen release |
| --- | ---: | --- |
| Discord | 4,007,043 | `20261115T055413Z-a7fd12df59f6` |
| public | 3,959,869 | `20261115T062619Z-fd36b9be2b17` |
| 引擎（未重啟） | 2,830,935 | `20261113T144028Z-506e37faeec7` |

Discord 先通過 code／Gateway／ACK admission，再在**新 run** 完成原生 GPU 暖機：
**7/7 ready，24.1 秒**，全部 panel date `2026-11-13 13:30:00`，七個 checkpoint fingerprints 逐項保留。
不是拿私有 benchmark、舊收據或 disk-cache hit 冒充 native 暖機。
僅使用既有有界 deployment-warm window，期限 **14:55:29**；manager 原始 env bytes 已恢復，
engine／Discord read-only env inode 視圖重新核對一致，沒有輸出／複製憑證。
有界窗口後正常 off-hours eviction 仍可能發生；這不是 11/16 盤前常駐保證。

暖機 operator 的舊版 helper 相容問題保留了兩次失敗：第一次 import failure 未改環境；第二次在
寫完單一非秘密 warm key 後，組裝 public-owner 證據失敗，未重啟 Discord。
依原 engine env bytes／SHA、逐 byte 核對其餘設定相同後恢復原檔，再修復 inode 視圖；
重試前先持久記錄 compensation 資料、預先取得 protected owners，恢復步驟亦可重入。
最後才成功受控部署與暖機，沒有略過 guard。

最終 Gateway／core ready、fresh ACK lag 0、盤後 maintenance ready，原生引擎 invocation 未變、open signed positions=0、
舊 pending=86。events／orders／fills **1,224,219,201 bytes** 前綴重新完整 SHA 讀回一致。
相關證據：[`final-owner-readback.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-residual/final-owner-readback.json)。

原生 guardian `--no-repair` 最終 failures=[]；整體仍 `degraded`，因 OpenBB archive／registered-data-backfill
兩個 best-effort warning，隔離於當沖 opening path，未動其 owner。
一次舊 frozen diagnostic 的 Windows interop 失敗曾產生失敗時鐘收據，不能拿它判定 native 時鐘故障；
已以原生 canonical checker（不 repair）重驗：Hyper-V PHC、約 62.94 秒同 boot 區間、
host-relative drift upper bound **34.17 ppm < 500 ppm**、五個 good samples、stable；未放寬門檻或調整核心時鐘。

#### 測試與 11/16 尚待驗收的邊界

- 相關限定版本：233／462／138 Python tests、名稱重用 186 tests、公網最終 **886 passed, 1 deselected**。
  多組包含重疊回歸，不加總冒充獨立全庫測試。另有 14 完整 forward oracles、暖機 helper 9 tests、browser 43 Python＋21 Node。
- 原先公網候選的「未消費 archive 被誤登記為消費依賴」有真回歸，已修正並重跑；不是直接 deselect。
  仍排除的 1 個是未改動 assets 的既有 `app.js?v=<12 hex>` HTML 斷言，當前另項工作使用手動 suffix；
  原失敗保留，沒有順手改其他工作 assets，也沒有宣稱全庫通過。
- 私有 probe 曾撞上 socket `bind()` 已建路徑、`listen()` 未就緒的競態；正常關閉自有私有 worker，
  harness 改成以有界真正 identity reply 判定就緒。舊比較器對空 journal 的錯誤與早期 ABI 範圍不合失敗也保留。
- 本輪改動的相關 source／tests `ruff check` 與 `git diff --check` 通過，未 commit、未 reset／清除 dirty work。

原生 timers 保留：**11/16 07:30 清冊、08:50 起 preopen gates、08:58:30 browser（15 分鐘）、
09:00:11／09:00:31／09:01／09:16 等 audit**。瀏覽器 probe 仍會拒絕 missing／stale／hidden identity，
保留 1～100% 來源完成度、各模式首次／逐版發布、原生登記／真實模擬成交與公網可見證據；未完全成交不轉成成功。
**尚待：完整盤前 capsule 的真開盤重用／失效驗收、訊號發布與 MGDA 累積運算的穩定改善、持久化剩餘關鍵路徑、
上述顯示契約選擇，以及 11/16 真實開盤。不能宣稱只剩外部 API 延遲。**

### 11/15 晚間續修：終止委託對帳與混合更新正式提升

使用者已明確選擇：86 筆舊委託建立對帳候選、驗證後套用；新訊號與模擬成交即時，行情／權益維持分鐘更新。
本輪依既有策略／原生服務驗收流程處理，沒有改模型、成交規則、金融 ABI 或來源完整性判準。
證據集中於 [`session-20261115-realtime-reconciliation`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-realtime-reconciliation/)。

#### 86 筆不是未處理工作，不需清除或重寫帳本

原始取消事件、收盤結算、已消費訊號、零持倉與五項零 pending counters 逐項核對後：

| 模式 | 保留終止委託數 |
| --- | ---: |
| 1 億 | 59 |
| Multi-Basis | 4 |
| Unit MGDA | 6 |
| Unit MGDA 200 萬 | 7 |
| V8 | 10 |
| 合計 | 86 |

其中 78 筆是 `cancelled_exit_priority`，8 筆是零差額 `inventory_target_retained`。
共同根因是休市時引擎改標 `waiting_trading_day`，既有「已完成前一交易日」證明只接受其他展示標籤。
修正共用 `_previous_terminal_orders_proven` 的前日狀態清單；同日仍須 `session_flat_after_exit`，
所有原始結算、取消事件與股數、已消費訊號、零部位、零 pending counters 皆仍強制驗證。

以獨立凍結的 operator 執行完整證明：**nonflat=0、真正 pending=0、保留 terminal=86**。
`orders/fills/events` 共 **1,224,219,201 bytes** 在候選與獨立讀回間完整 SHA 一致；86 個原物件 hash 也一致。
因此套用的是正確的 admission 認列，不是刪除取消紀錄、補造成交或修改損益；沒有必要遷移沒有穩定性能收益的分模式帳本。
見 [`reconciliation-adopted.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-realtime-reconciliation/reconciliation-adopted.json)。

#### 即時訊號與成交不再等分鐘輪詢或舊事件快取

- 沿用唯一共用 watcher／SSE；新通知只有來源游標、session 與公開 server epoch，沒有價格、路徑、密鑰或成交宣稱。
- 訊號以 producer 的原子 pointer／catalog generation 失效；成交只認原生 post-fsync durable ACK 所涵蓋的金融 streams。
  raw append 不算提交，行情、marks、權益與 heartbeat 不觸發成交通知。通知仍只是 hint，各 DTO 保留完整來源／權限／一致性檢查。
- published-signals 與 live-snapshot cache keys 納入各自來源版本；另外修掉 recent-events 原本只按 owner／清冊保留 55 秒的瓶頸，
  改按 durable financial cursor 立即失效。保留原 `as_of`，不把 cache hit 寫成新的來源觀察。
- 新訊號／成交只重讀所需面板與最新交易日明細，不做整頁刷新或曲線／權益卡重畫。
  每頁共用一個通知連線，通知爆量合併為最後一版；舊 HTTP fallback 不得倒退較新 SSE 游標。
- 明細版本納入當日執行通知，既有有效讀取完成後補抓最新版，不以 `force` 反覆 abort。
  展開至 200 等筆數時，改驗證真正 request limit，避免原固定 100 的判準拒絕合法頁面。
  不改日期／篩選；超過 API 原 1,000 筆上限的已展開視窗不硬截斷，維持原分鐘／手動分頁 owner，獨立 live 面板仍更新。
- 來源暫不可核對時保留先前資料、日期與錯誤；不把模型目標當成已成交，不清空未知結果。

私有原生 HTTP ABBA 固定同一組實際 source generations，五個 API、全部 60 個完整 sanitized bodies 相同。
保留包含 gzip 與網路讀取的全部樣本；前兩次跨來源版本的比較沒有冒充同一 readset，也未挑最快樣本。
本輪改善的是排程／快取額外等待，**不宣稱 HTTP 內部計算整體加速**。
訊號明細 fresh-process 兩次仍 **1,572.36／1,409.71 ms**，不是磁碟 cache 清空，也不是已達一秒。

實際 HTTPS 使用正常 Chromium 驗證，沒有停用 Cloudflare 防護。
Generic Python UA 的 403／1010 與最初誤拿原始 HTML SHA 比較 audience-projected HTML 的測試錯誤均保留原因；
修正測試使用 canonical HTML projection，公網則由真正瀏覽器獨立讀回。
十個當沖 assets 的實際 served bytes 逐項核對；1366×768 筆電寬度無整頁水平溢出並留存畫面。
兩輪公網通知 HTTP／SSE 首幀分別約 **173.3／148.6 ms**、**525.9／322.9 ms**，原始兩輪皆保留；
這是首幀／HTTP 延遲，**不是新價到 DOM、逐版訊號到可見像素或七模式全成交延遲**。

最終另跑 65 秒公網 foreground browser，七模式身分可見且 errors=[]，通知 SSE 有資料；
這是休市已存在的身分觀察，不是七模式同時提交的新 readset 或 11/16 開盤驗收。
見 [`actual-public-browser.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-realtime-reconciliation/actual-public-browser.json)、
[`actual-https-browser-readback.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-realtime-reconciliation/actual-https-browser-readback.json)。

#### 限定部署與回歸邊界

public 僅提升本工作三個通知來源檔及後續單一 recent-event cache method；
保留同時進行的 storage-monitor 原生修改，未把其他 dirty 工作順手發布。
最終 public release **`20261115T104204Z-86327022ec1f`**，native Python **1,816,115**；
Discord **4,007,043**／`a7fd12df59f6`、engine **2,830,935**／`506e37faeec7` 皆未重啟。
前端先私有凍結驗證，再以內容 hash 提升；最後展開／競態修正版不需再次重啟服務。

最終限定 source＋assets：**995 Python、122 Node tests 通過**；終止委託 proof **38 passed、513 deselected**，
reviewed-inputs workflow **40 passed、97 deselected**，獨立原生 browser 工具 **43 Python＋21 Node** 通過。
這些套件存在重疊，不加總成獨立全庫測試。
初期 root 廣回歸另有 150 個未選入本次提升的 reload apply fixture 失敗；單例重現為 finite mocked monotonic ticks 的 `StopIteration`。
未藉此放寬正式時鐘、來源或重啟護欄，也未宣稱全庫通過。
舊 HTML 測試對既有命名版號／數字版號的過時斷言已修正，content-addressed key 仍必須符合實際 SHA，最終不再排除該測試。
`ruff check`、指定檔案 `git diff --check` 通過；新檔限定共用 source 與回歸測試，operation payload 留在 ignored artifacts，未 commit。

#### 19:01 當時仍未完成：盤後參考與開盤訊號必須保持不同身分

實際畫面仍有資料／執行告警，沒有改綠。七個 `latest_signal.json` 在 11/15 18:12～18:14 被原生盤後維護發布為
`price_source=panel_close`、`execution_preview_only=true`；價格資料日是 **11/13 13:30**，但計算與發布的真實時鐘是 **11/15**。
畫面選定交易日仍為 11/13，因此嚴格 opening reader 回報 `invalid signal time`，搶先看沒有將這些盤後參考冒充當日開盤訊號。
應另行分離盤後參考與按交易日的 opening publication read model；本輪不回寫 pointer／時間或擅自接成實盤訊號。
見 [`latest-publication-scope-diagnosis.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-realtime-reconciliation/latest-publication-scope-diagnosis.json)。

最後原生讀回 Gateway/core ready、fresh ACK lag=0、七模式盤後 maintenance ready／failed=0。
已有同 run 7/7 warm receipt，但它仍不是目前 GPU 常駐或明日 cache 有效的證明。
11/16 **07:30 清冊、08:50 preopen gates、08:58:30 browser、08:55 起 opening audits** 原生 timers 保留。
MGDA／七模式完整運算、冷明細、公網長尾、盤前 capsule 的真開盤重用與 1～100% completion 仍須原生端到端驗收；
**七模式一秒全鏈未達標，11/16 真開盤尚未發生，不能宣稱只剩外部 API 延遲或全部資料正常。**

## 2026-11-15 開盤盤後發布分流與搶先看恢復

本節接續前節的阻塞，證據根目錄：
[`session-20261115-publication-channels`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-publication-channels)。
本輪保留既有策略、模型、原始資料、訊號時鐘與財務帳本；沒有券商下單或補造成交。

### 根因與已部署修正

先前同一 `latest_signal.json` 同時代表「已接受的開盤／盤中修訂」與「盤後收盤另算參考」。
11/15 的盤後計算覆蓋 11/13 開盤指標，跨日期驗證正確拒絕後，搶先看便變成不可用。
修正不是把 11/15 的時間改成 11/13，而是分離兩種事實的發布通道：

- 原生 Discord 發布器按完整 opening contract 分流；開盤使用 `latest_signal.json`，盤後另用
  `latest_reference.json`。`execution_preview_only=true` 也出現在真正的紙上開盤目標，不能獨自作分類條件。
- 延後的完整報表仍完成，並以同一 channel／identity 更新，不能覆蓋更新的版本；新增短時間 OS publication lease，
  不將取價、GPU 推論或輸入準備包進這個鎖。Discord 命令可按真實 artifact 時鐘選最新計算，執行器仍只讀開盤通道。
- 獨立對帳工具 [`reconcile_tw_signal_publications.py`](../scripts/reconcile_tw_signal_publications.py) 從已接受原訊號、
  完整 target payload、processed IDs、原始發布與引擎接受時鐘建立候選；先備份七份舊指標，再驗證套用。
  新索引另有 `publication_reindexed_at`，沒有回寫或重算原始訊號。
- 七模式搶先看恢復 **2,328** 筆非零目標，保留原 11/13 13:17～13:18 的最新修訂時間，
  不是聲稱這些都是 09:00 首次訊號。獨立盤後區塊有 **2,042** 筆、七模式，分別呈現 11/13 資料日與真實計算日／時間。
- 盤前也不再把收盤參考拼入搶先看表格或筆數；前端拒收混入 opening modes 的 reference 身分。
  參考區塊預設收合、獨立分頁，隔日沖不顯示這個當沖專屬區塊。
- reader 快取綁定 pointer **及 summary／execution weights** 的確切 generation，破損或變更不能繼續使用舊快取冒充有效。
  新訊號與已落盤模擬成交繼續走即時通知；行情與權益維持每分鐘。

原帳本 events／orders／fills 合計 **1,224,219,201 bytes**，完整 SHA 前後相同；原引擎 Python **2,830,935** 未重啟。
見 [`reindex-applied.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-publication-channels/reindex-applied.json)
及 [`reindex-financial-preservation.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-publication-channels/reindex-financial-preservation.json)。
既有 86 筆終止委託仍保留，沒有刪掉紀錄或再認列成交。

### 可重測的效能改善與仍失敗的目標

Profile 顯示暖 reader 大部分 CPU 花在每次重讀 16 份市場設定及 8 份模型選擇 YAML。
共用 parser 現在依 dev／inode／size／mtime／ctime 重用解析結果，讀前後再次核對；選擇檔獨立失效，
每位呼叫者取得深複製，不能讓 `mode` 的消耗或外部修改污染快取。不快取整個跨檔 catalog、不跳過來源驗收。
這次只提升公開後端的這項重用，沒有順便將工作樹未驗收的模型輸入／數值修改送進 Discord 或引擎。

四個獨立程序按 A/B/B/A 讀取完整兩通道 DTO，各七輪，全部內容 SHA 一致：

| 測量邊界 | 原版 | 新版 |
| --- | --- | --- |
| 完整 reader 暖讀中位數 | 154.71 ms | **27.30 ms** |
| 全部暖讀樣本範圍 | 110.19～750.47 ms | **21.02～85.66 ms** |
| 兩次冷讀 | 2,246.38／1,490.44 ms | 2,262.67／2,103.75 ms |

暖讀中位約快 **5.67 倍**；冷啟動未改善，不能把後續 cache hit 當冷測速。
冷路徑仍有日曆 Arrow／pandas 匯入、原始收據核對及完整 execution payload 解析成本。
完整樣本見 [`reader-comparison-acceptance.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-publication-channels/reader-comparison-acceptance.json)。

七模式完整隔離流程使用同一 11/13 acquisition +30 秒資料與 11/12 feature date；原生引擎為獨立 immutable release，
完整 financial oracle 在計時外仍執行，全部 state 與逐模式 ordered journal streams 一致。新版兩輪：

- 全部模式 durable publication：**2,715.81／4,855.18 ms**。
- 全部模擬進場處理登記：**5,380.68／12,476.61 ms**，不是全部目標股數都已成交。
- 包括完整報表完成：**7,785.44／16,849.98 ms**。

原版兩輪發布 4,293.33／4,028.16 ms，進場處理 10,227.48／9,604.71 ms。新版波動大，不能據第一輪宣稱全鏈穩定加速。
完整輸入重用、MGDA／其餘模型累積運算、CPU 格式化排隊、持久化與主機競爭仍是本機可改善障礙；
外部首筆與可成交容量仍須獨立驗證，不能補造成交或把未知量改為零來達成一秒。
見 [`paired-full-workflow/acceptance.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-publication-channels/paired-full-workflow/acceptance.json)。

### 部署、暖機與公網

- Discord：`20261115T144141Z-f8f93aa33fa2`，Python **3,979,882**。
  新原生 run 於 22:54 完成 **7/7 暖機、29.251 秒**，資料日皆 11/13；第一次來源正被更新，原生重試後通過，未強搶來源鎖。
  臨時有界暖機設定已還原原 bytes；GPU 隨休市正常釋放，receipt 不代表目前 resident-ready 或明早可直接沿用。
- 公開後端：`20261115T151031Z-bd6e1b14a4d8`，Python **4,173,162**；僅疊上分流與 config parser 重用。
  同時存在的 storage progress／offline policy 維護版本按實際 native base 保留，未覆蓋、未整包發布 dirty workspace。
- 最後限定 source／assets：**1,006 Python + 124 Node**；Discord **307 + 11**、原生引擎相容性 **20**、指標修復 **7**。
  套件有重疊，不加總為全庫獨立測試。新資料監控 cache 測試先被誤帶入舊 source，失敗證據保留；
  最終使用原先相符的 native test baseline，只升版本次測試，沒有把不相符新功能測試刪成全庫通過。
- HTTPS 真瀏覽器驗證十個 asset hashes、七模式兩通道、獨立載入更多、無混用身分；
  390／768／1366／2560 viewport 均無整頁橫向溢出，已實際看過截圖。
  搶先看導航至 DOM 約 **3,652.84 ms**，通知 HTTP **288.80 ms**、SSE 首幀 **264.30 ms**。
- 65 秒完整瀏覽器觀察兩輪都看到七模式且沒有頁面錯誤，但初始 ready 分別 **48,285.90／4,376.90 ms**；
  兩個樣本都保留。第一輪外層 launcher 中斷碼 143，子 probe 原始完整收據為 exit 0；不把缺少外層收據視為全流程成功。
  第二輪由 agent workflow 監督，使用明早 observer 相同 `ProtectSystem`／PrivateTmp／CPUWeight／Nice 等服務限制，
  完整完成 exit 0，驗收見 [`native-browser-acceptance.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-publication-channels/native-browser-acceptance.json)。

公網仍呈現原有資料／執行警示，未改成「全部正常」。以上局部測量不能相加成真實開盤總延遲，亦未達成一秒全鏈。

### 11/16 真開盤驗收仍待發生

沿用原生 **07:30 清冊、08:50 preopen gate、08:58:30 browser、08:55 起 opening audit**，
沒有另開第二套行情 collector。晚間時鐘檢查 ready／host-relative stable，只是當次結果。
11/16 必須依實際當日清冊、來源完成度 1～100%、各模式首次／逐版發布、真實模擬登記及公網相同身分顯示來驗收；
缺價、未完全成交、未顯示與逾期都要保留原始結果。
**不能用休市 replay、暖機成功、HTTP 200 或 cache hit 宣稱 11/16 已通過。**

23:26 最後獨立讀回：三個原生 namespace 與指定 release／assets 一致，Discord Gateway/core ready、
ACK lag=0、盤後 maintenance ready／failed=0、七模式暖機收據同 run；七模式未平倉為 0，86 個已證明終止的原委託物件 SHA 未變，
財務檔完整 SHA 仍等於本輪操作前。時鐘最新檢查 ready，四項明早 timers 仍排定 11/16。
見 [`final-owner-and-book-readback.json`](../artifacts/operations/opening-latency-recent-20261112/session-20261115-publication-channels/final-owner-and-book-readback.json)。
這是本輪部署／讀回證明；不是所有歷史資料、完整成交或未來低延遲保證。

### 11/16 00:30 前的續測與局部部署

- 同一 11/13 09:00:30 來源截面、11/12 feature date、七模式、獨立原生私有引擎，
  以 A/B/B/A 比較 GPU 推論後的 CPU 投影「重疊」與「串行」，全部模式的模型目標及
  完整 state／逐模式 journal oracle 一致。四次樣本中位數：durable publication
  **3,896／4,076 ms**（重疊／串行），模擬登記完成 **9,890／7,110 ms**，
  含完整報表 **12,593／9,842 ms**。因此不能只用早發布約 180 ms 宣稱重疊
  改善取價到成交全鏈；也不能只用串行較快的私有進場處理冒充 11/16 開盤。
  現行 Discord 排程沒有在真開盤前依這四組高負載樣本冒險切換。
  [完整樣本](../artifacts/operations/opening-latency-recent-20261112/session-20261115-cold-calendar/overlap-results.json)。
- 私有 native engine 的七模式 cProfile 保留相同模型目標與帳本 state SHA；
  每模式約 2,700 多筆 `_prepare_entry_plan`、零目標在內的審計 JSON，
  `_append_jsonl_many` 與 13 次左右 fsync 是主要本地成本。
  實測串行某輪各模式自然登記 **500～954 ms**，七模式合計 **4,751 ms**；
  profiler 自身會放大耗時，不能拿剖析秒數作 SLO。
  不跳過零目標審計列，也不把未成交改成成交。
  初次剖析流程在整理收據時誤把全樣本 oracle 當成單模式欄位而退出；原始
  七模式 benchmark 已 exit 0，改用只讀 finalizer 從原收據完成核對，未重跑或改寫帳本。
  [剖析收據](../artifacts/operations/opening-latency-recent-20261112/session-20261115-cold-calendar/paper-profile-analysis.json)。
- 公開 reader 僅把已選定且仍核對收據的兩份日曆 Parquet 改為單檔讀取，
  不改交易日、資料完整性或成交判準。A/B/B/A 四個 fresh process 的完整
  opening+reference DTO SHA 相同（2,328／2,042 列）；兩次冷讀原版
  **1,204／786 ms**，候選 **813／533 ms**；暖讀中位 **14.69→12.74 ms**。
  限定版本與 asset 的測試 **259 passed、1 個不相容既有測試明示 deselected**；
  另有本輪私有測速工具 **22 passed**，不是全庫通過。
  [完整 A/B](../artifacts/operations/opening-latency-recent-20261112/session-20261115-cold-calendar/release-comparison.json)。
- 00:15 僅受控重啟公開後端至 `20261115T155457Z-3c06373b4804`；Discord／
  模擬引擎 Python PID 未變，財務 events／orders／fills SHA 前後相同、ACK lag=0。
  HTTPS 真 Chromium 讀回七模式、無 JS 錯誤，390／768／1366／2560 px
  均無整頁水平溢出。搶先看 DOM **1,897.72 ms**，該次公開 API
  **1,173.50 ms**；Server-Timing 顯示 app 733.29 ms、同鍵等待 308.80 ms。
  這仍高於一秒，不可與離線 A/B 相加冒充端到端。
  [部署收據](../artifacts/operations/opening-latency-recent-20261112/session-20261115-cold-calendar/deployment.json)、
  [瀏覽器讀回](../artifacts/operations/opening-latency-recent-20261112/session-20261115-cold-calendar/browser-after.json)。

11/16 09:00 尚未發生。原生 07:30 清冊、08:50 盤前 gate、08:58:30
browser、08:55／09:00:11／09:00:31／09:01／09:16 等 audit timer 仍排定；
它們會獨立留下來源完成度、首次與逐版發布、模擬登記及公網 paint 證據。
四項 timer 仍 enabled；現有 audit 實作的限定測試 **144 passed**。
00:30 時鐘只讀檢查 ready、host-relative stable，未調時，這不是 09:00 時鐘保證。
真開盤後須核對當日 receipt 才能判定是否達一秒、是否缺價或未完全成交。
