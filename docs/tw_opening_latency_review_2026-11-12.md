# 2026-11-12 開盤延遲：原始紀錄、方案與驗收

任務：`opening-latency-recent-20261112`。本輪只改善行情與訊號服務的工程路徑；
不更換模型、不改原帳本、不送券商委託。原始 SLO 收據與較晚修復分開保留。

## 最近原生開盤基準

來源為 `service_data/live/tw_day_trade_simulation/opening_audits/<日期>/` 原始
`scope.json`、`latest.json`、`coverage_summary.json`；清冊已在盤前凍結且日曆證據為交易日。
發布指不可變 execution pointer，不是成交或瀏覽器顯示。

| 日期 | 模式數 | 首個發布秒 | 全模式發布秒 |
| --- | ---: | ---: | ---: |
| 11/05 | 6 | 8.053 | 24.950 |
| 11/06 | 6 | 11.128 | 19.484 |
| 11/09 | 6 | 4.334 | 10.841 |
| 11/10 | 6 | 3.279 | 13.644 |
| 11/11 | 7 | 8.386 | 36.629 |
| 11/12 | 7 | 6.197 | 10.508 |

11/11 官方可交易清冊分母為 2,319，不是模型歷史軸 2,757。
1／5／11／30 秒的已驗證真正開盤價為 0／141／294／1,398；11 秒另有 25 檔
來源觀察到無首筆，並非其他 2,000 檔都可認定沒有成交。完整正價 100% 尚未觀察到。
聚合 source 百分比的某些來源只有 consumer delta，下界證據不能冒充來源全市場 SLA。

## 因果路徑與完整改善方案

1. **盤前**：官方清冊、資格、合法價格界線、最近真實成交參考、模型／正規化／
   輸入與 transport 由原 owner 預備。核對實際載入的 frozen code、同程序 resident
   warmup、final arm；pending 與舊 ready 收據不是目前可執行證明。
2. **09:00 喚醒與取價**：各來源平行、共同合併，不以慢來源形成 barrier。
   11/11 第一輪 provider 啟動約 1.30～1.39 秒；需保留 scheduler、root resolution、
   provider queue 與實際呼叫時鐘，逐段量測而不全部歸咎 API。
3. **獨立重試**：FinMind 前三次實際開始為 +1.368／5.991／8.966 秒，與設定的
   一秒機會不同。現有 bounded fetch 返回後，沒有獨立 timer 承接 retry；observer
   的落盤／下一輪排程拖延它。由同一 fan-in 增加只在開盤保護窗存活的喚醒器，
   沿用既有 in-flight、request-start cadence 與錯誤退避。不增加 SDK login。
4. **失敗隔離**：MIS 首輪 7.063 秒，只回 240／2,319 筆，含 connection/header
   failure，後續另有 HTTP 5xx；保留在途接收、既有半開探針與公平尾段重試。
   Shioaji 首輪 TimeoutError、已回 1,821 筆，已取得部分不可丟棄。Fugle 的 403
   是權限障礙，不用無限重送當作修好。所有失敗和部分覆蓋仍記入分母。
5. **模型關鍵路徑**：11/11 輸入約 +1.451 秒已備妥，但最後模式再等 32.482 秒。
   Factorized／MGDA／200 萬 MGDA 推論為 4.514／3.214／4.233 秒；MGDA 另有
   6.530 秒共用鎖等待。先量測實際 lock owner／等待及 CPU、GPU／暖機狀態，再
   移除不必要的排隊；不在尚未驗證全域 Torch/cache 安全前直接平行 forward。
   首次發布應先於已發布模式的後續修訂，但來源等待不得凍結健康模式。
6. **持久化及執行**：不可變訊號 durable commit 後才交執行器；模型參考價不等於
   可成交 bid/ask。保留 TP/SL 內側檢查、因果報價、整張、費率及逐版 FIFO。
   分開記第一次成交、全目標完成和 blocked 原因；零目標／回放不能通過成交 SLO。
7. **公網**：指標包含 API／DTO／傳輸／DOM，維持使用者指定的一分鐘一般更新。
   不能用熱 API 或訊號發布代替 paint。近期 browser 收據為 unverified，需保留
   下一交易日原生獨立觀察，不能宣稱一秒端到端已達標。
8. **測速可信性**：11/11 observer +16.406 秒才開始，11 秒 assessment 混入
   +20.895 秒發布；雖未誤判通過，內容違反標示的截止邊界。每個 deadline 必須先
   篩掉未到時的 publication，再核對 execution。保留原 first assessment、不覆寫。
   持續觀察器也不應每輪掃描所有舊年日誌；先驗證既有 reader 與原生 timer 接線。

## 限制與障礙

可解決障礙是內部 serial wait、重複計算、呼叫端綁定重試、來源故障的連帶阻塞、
錯誤的測速時鐘與缺少分段證據。外部來源尚未發布／尚無成交、網路延遲、訂閱權限
不是把 timeout 降低就能消除。FinMind 官方只說約 10 秒刷新，並沒有保證 +1 秒
完整全市場；一秒模型參考完成與一秒所有真實首筆／模擬成交必須分別驗收。

官方核對：
[FinMind 即時資料](https://finmind.github.io/tutor/TaiwanMarket/RealTime/)、
[Shioaji snapshots](https://sinotrade.github.io/tutor/market_data/snapshot/)。

## 實作與驗收狀態

### 已實作

- `OpeningPriceFanIn` 增加同 root／session 單一 bounded snapshot wake owner。
  短 fetch 返回、observer 寫檔或等其他來源時，FinMind 仍按既有 request-start
  cadence／共享退避獨立喚醒。不新增 HTTP owner／SDK login；較小請求不縮掉原清冊，
  較大請求替換子集合，日期／generation／09:00:11／關閉皆有停止邊界。
- 官方清冊存在缺價時先進共享記憶體，再啟動 providers；不先 fsync 一份空價格清冊。
  fan-in 返回及已接受來源輸入仍保留原 durable barrier；純清冊修正仍持久化。
- 同一模型互斥 owner 增加優先權及同級 FIFO：scheduled 首次訊號優先於 interactive、
  盤中修訂與背景暖機。既有 forward 不搶斷，沒有開並行 Torch 或增加資源上限。
  日誌記下排隊時持有人、持有多久、各優先級等待數，以區分真的算模型和等別的工作。
- deadline assessment 用原始 publication 逐個截止時刻重算，再交給原執行驗證器。
  舊 `first_assessment` 未覆寫；診斷內容不再把較晚訊號放進較早截止時刻。
- 延伸既有 `benchmark_tw_opening_retry_dispatch.py --snapshot-wakeup`，留下可重測的
  全 2,319 軸離線比較，不另建取價器或測速框架。

### 測量及語意驗證

證據根目錄：`artifacts/operations/opening-latency-recent-20261112/`。

- 工作目錄八個相關測試檔：**662 passed**，保留 `workspace-semantic-tests.xml`。
- 實際要部署的 read-only frozen namespace：**638 passed、24 deselected**。
  24 個是較新的歷史回放／paper ABI 測試；已在未變動的 Discord 基底單獨重現
  **24 failed**，沒有為使它們通過就把其他交易引擎版本塞入 Discord。
  完整結果為 `qualified-semantic-tests.json`、`unchanged-discord-abi-tests.json`。
  初版 namespace 診斷漏帶 helper 的失敗也保留，不冒充全 repository 通過。
- 合成比較明示每次來源 30 ms、測試 cadence 30 ms、caller-only observer 等待 200 ms；
  每邊兩次請求、2,319 個價格完全逐值相同。三輪 retry-start 中位數
  **256.681 → 73.870 ms**，完整來源落盤中位數 **609.780 → 248.017 ms**。
  其中一組落盤尾延遲為 609.780 → 673.751 ms，並非每輪都改善；不能宣稱 I/O
  已到極限。這是軟體喚醒比較，不是外部 API 更新速度或七模式端到端 SLO。
  可用既有指令重測：

```bash
source scripts/runtime_env.sh
run_fintech_python -B scripts/benchmark_tw_opening_retry_dispatch.py \
  --rounds 3 --snapshot-wakeup \
  --output artifacts/operations/REPLACE_WITH_NEW_RUN/offline-retry-benchmark.json
```

另以**已部署原碼為基底、只額外帶入測速 driver** 的 frozen namespace 重測，沒有再
部署該 probe release。`native-source-retry-benchmark.json` 三輪 retry 中位數為
**242.495 → 54.355 ms**、完整來源落盤 **337.960 → 189.954 ms**，相同請求數及
價格 SHA；其中一組落盤仍有 336.147 → 357.930 ms 的尾延遲退步。這是目前原生
原碼的離線比較，仍使用上述明示的合成來源等待，不是 API 或全流程實績。

### 已部署的範圍

07:39:59（台北時間）原受控 reload 流程接受 `accepted_code_admission_only`，只重啟
Discord，沒有重啟當沖執行器、TAIFEX、public gateway 或改帳本。
新原生 run 為 `528090-1794440383782637545`；七模式 engine ACK 完全相符、lag 0，
Gateway 已連線、command sync／deferred 已觀察到，沒有這次啟動的 watchdog／fatal。
events／orders／fills 的既有 17,003,020／666,037,974／460,387,746 bytes 前綴皆驗證不變。

凍結版本為 `20261111T233629Z-0badbc10df71`；只從既有 Discord 基底帶入本輪取價、
排程、測速與其唯讀診斷依賴。未自動部署工作目錄中另外的模擬委託 client 擴充或
其他資料／交易帳本變更。原生 namespace 的七模式 config 繼承均可讀，checkpoint
路徑與 parquet 根目錄均存在（未重做模型載入），證據為 `native-config-readback.json`。
部署收據為 `deployment.json`。

### 未完成，不可當成已通過

- 此次是 code／Gateway／ACK 驗收，**不是 GPU 暖機驗收**。新 run 的 resident warmup
  仍 `pending`；07:38 的盤前 final gate 為 `warming`，不能拿昨天 ready 取代。
  尚需原盤前 owner 的同 run final arm、08:30 來源驗收及 09:00 實測。
- 盤後維護保留 06:00 的 `unhandled_FileNotFoundError`／degraded（兩個 MGDA 模式）。
  新 Discord namespace 已獨立確認相關設定與 checkpoint 實際可讀，但這不等於
  該背景工作已重新成功；本輪未清除失敗收據或強制插隊重建。
- 模型 forward／格式化／持久發布仍有成本。11/11 Factorized 原始傳輸已有 22 個
  device packet hits，只傳 11,028 bytes 開盤 overlay；輸入重建 GPU stream 為
  152.358 ms，而完整 inference 4,513.728 ms。不能再把整段慢歸因為重傳 5.2 GB。
  panel fingerprint 約 301 ms wall、23 ms owner CPU，memory-cache 約 254 ms wall、
  22 ms owner CPU；還需真實負載下分離排程／I/O／GPU 等待，不把 wall 都稱為運算。
- 11/11 收盤前最後 unknown 是 **00662 富邦NASDAQ**；官方仍列為可交易，不可排除
  分母。Shioaji 是舊／盤前時間，FinMind 是其他 session，MIS 無可用來源觀察；另
  33 檔有新鮮無首筆證據。這些與「新價優先、最近真實成交參考只供模型」分開記錄，
  不把未知當成零成交或修改原始行情時間。
- 08:55 原生日誌 audit、08:58:30 公網 browser observer 的既有 timer 已確認啟用。
  下一次真實開盤的七模式發布／完整模擬目標／DOM 證據仍待取得；**尚未達成或證明
  七模式一秒，也沒有證明所有剩餘成本都只剩硬體或 API 限制**。

### 後續依序驗收與優化

1. 先取得同 run 的七模式暖機／final arm 與 08:30 source receipt，再核對 09:00
   實際 request-start、第一個來源、每 1% 覆蓋、首次／全模式發布、完整模擬目標與
   公網 paint。首版訊號與後續修訂分開，不拿回放、零目標或部分成交通過。
2. 用既有 `benchmark_opening_signal_pipeline.py` 的完整七模式／真實 shape／原碼
   輸入做 GPU 與 host span 分解；只 profile 尚未定位的區間。不刪股票、特徵、模型、
   驗證或輸出來壓時間；prepared packet／full-shape prefix 等已有路徑先核對是否生效。
3. 再拆模型 owner 與 CPU 格式化／durable publication。只有在 GPU 結果已完整凍結、
   所有共享 cache 已結束存取時才可放開鎖；每模式 publication 需 parent/revision
   fencing，避免較慢舊版晚寫覆蓋新版。通過完整權重、決策、費率／持倉及崩潰恢復
   oracle 後才能部署，不能直接把現有 `generate_live_signal` 並行化。
4. 若真正瓶頸仍是 forward，再評估不變歷史 prefix／causal K-V 重用的適用性與
   GPU 記憶體成本。必須先證明目前模型的 causal mask、跨股票互動及每層輸入能重用，
   再跑完整輸出等價；不把架構推測當成本輪已完成或已到極限的證明。

## 11/12 真實開盤後：第二輪方案（先固定，再實作）

同一原生 run `528090-1794440383782637545` 的實測已出現：七模式全發布為
10,507.568 ms，首個為 6,197.339 ms；不是模擬成交／公網完成。第一個 Shioaji
job 在 +459.704 ms 開始，FinMind 前三次 +470.235／1,538.287／2,608.273 ms，
證明上一輪的獨立喚醒已生效。1／5／11／30 秒真正開盤價為 22／128／561／1,397，
11 秒另有 7 檔來源無首筆證據。MIS 仍有 transport／5xx，Fugle 仍為 403。

### 本輪要移除的障礙與保留的限制

1. **初次訊號的排隊後取價**：初次 prefetch 排隊後仍可能使用較舊的已接收事實，
   首次發布後隨即需要重算；逐版修訂已用既有 cache-only refresh，初次訊號卻沒有。
   既有 provisional generator 本來就禁止網路，這不是省掉額外 API I/O。初次流程
   也沿用該共享 helper，只對同契約的 provisional 開盤輸入刷新；保留原始來源時鐘、
   完整 request key 檢查，strict／即時價格契約不改。增加排隊前 quote age 及刷新耗時。
2. **日期查詢**：明確選今天仍掃描所有日期資料夾的每個 JSON。改為日目錄 membership
   增量快取，父／子目錄完整 metadata generation 驗證；變更日才重新列檔，不刪日期。
3. **最新訊號投影**：現行完整 session Parquet 每有追加就再掃描全日、group/join
   所有舊修訂。沿用 canonical source lineage／spans 證明，對 append-only 延續僅
   讀取追加 row groups，加上前次 latest；若舊 signal ID 復活、來源重寫或 lineage
   不符就完整重建。必須與原 full oracle 的每列、原始 row index、順序、NULL 完全相同。
4. **觀察證據**：browser 在 08:58:30 已啟動，launch 收據卻到 09:13:43 結束才寫，
   09:01 audit 因此顯示 missing。啟動前另外原子保留 start receipt；running、failed、
   missing 分開，不以晚補 launch 取代原始開盤觀察。

### 不能隱藏的真實問題

公網 browser 最終失敗包含 `/api/signals`、`/api/positions`、`/api/live-events` 的
503。原生 gateway 日誌有 `DashboardSnapshotChanged`／`PaperReadChanged`；直接同版
signal builder 可讀 2,190 筆、第一頁 100 筆，但耗時 2,462.712 ms，其中日期選取
797.877 ms、來源投影 1,197.794 ms。外層一致性 guard 在持續寫入時容易失敗。
本輪先縮短上述實作成本，不移除一致性檢查、不改帳本、不把錯誤改成正常；若仍不足，
完整 commit-bound as-of journal/read-model 遷移仍是下一階段，而非延長 timeout。

### 驗收與部署界線

先跑 focused semantic、追加／重寫／舊 ID 復活／目錄增刪等故障測試，再跑完整輸出
oracle 與保留來源測速。盤中不重啟交易引擎、不改帳本；候選、測試通過、正式部署與
下一次真實開盤改善分開記錄。尚未執行的方案不列為已完成。

### 第二輪實測後的補充方案（先固定，再實作）

保留的 11/11 原帳本唯讀擷取 19,260 筆、重編碼 74,553,718 bytes；ABBA 六樣本
逐行／批次中位數為 1,454.186／1,421.198 ms，僅約 2.3%，不能視為已移除瓶頸。
接下來在既有 latest-day **窄欄位 DataFrame 路徑**使用 typed JSON 欄位投影，
不配置頁面原本就未使用的寬物件；保留完整 JSON 語法驗證、同樣來源 generation
與目標筆數。缺少必要欄位時回到原全欄相容路徑。逐筆／批次／窄欄必須以完整
輸出 oracle 比較，不能把刪除 API 原有欄位當成加速。

## 11/12 第二輪實作、重測與部署結果

### 原始開盤與瓶頸

原生收據另保留 SHA 至
`artifacts/operations/opening-latency-recent-20261112/today-opening-analysis.json`。
今天七模式全發布比昨天 36.629 秒降至 10.508 秒；這是不同日期的觀察比較，
不能把全部差異歸因單一補丁，更不是完整模擬成交或公網完成。

| 模式 | 輸入可用秒 | 可用後等待派送秒 | 推論毫秒 | 首次不可變發布秒 |
| --- | ---: | ---: | ---: | ---: |
| Factorized | 1.953 | 0.917 | 925.177 | 6.197 |
| Unit MGDA 1,000 萬 | 1.953 | 3.306 | 301.746 | 6.791 |
| Unit MGDA 200 萬 | 1.953 | 3.898 | 160.493 | 7.527 |
| V8 | 3.067 | 3.519 | 217.507 | 8.405 |
| Multi-Basis22 | 5.174 | 3.240 | 86.275 | 8.805 |
| Multi-Basis | 5.542 | 3.266 | 323.736 | 9.943 |
| 1 億 | 3.067 | 6.014 | 47.976 | 10.508 |

這些欄位有重疊／共享 prefetch 與排隊時鐘，不能直接全數相加。七個 forward
本次觀測總和約 2.063 秒，並非硬體理論下限；但足以否定「只再縮短網路 timeout
就會一秒完成」的假設。開盤 panel fingerprint 也仍有約 0.485～4.063 秒，
需要完整盤前輸入重用，不能在 09:00 一邊重驗全歷史一邊期待純 forward 延遲。

第一個 Shioaji job 為 +459.704 ms；FinMind 前三次啟動為 +470.235／1,538.287／
2,608.273 ms。FinMind 前三次尚無有效當日開盤價，不是呼叫端沒重試。MIS 首輪
只回 40／2,319 筆、耗時約 7.499 秒，含連線／header 故障；後續仍有 5xx。
Fugle TSE／OTC 的 403 應列為權限／方案待核對，不能當作成功或永久排除分母。

### 已做的第二輪修改

- 初次模型 admission 後重用 canonical cache-only refresh；新增 prefetch age 與
  本機刷新耗時。這是已接收輸入的新鮮度改善，不宣稱省下本來不存在的網路呼叫。
- 歷史最新訊號使用 v2 append-lineage 投影：只讀新增 rows＋前版 latest；原始
  row index、順序、NULL 與完整 oracle 一致。舊 ID 復活、同尺寸改寫、prefix
  修正、損壞 parent receipt 都回完整重建，沒有刪除原始修訂。
- 日目錄以完整 metadata generation 更新 membership，沒有移除日期／分鐘資料。
- 最新日保留原頁面 **全部 46 個欄位**的 typed JSON 投影，不配置其餘原本不進
  DataFrame 的寬物件；缺少必要欄位回原全欄相容路徑。未選欄位中的損壞 JSON
  仍要報錯。批次解碼未顯示穩定優勢，**預設不啟用**，保留為可重測比較臂。
- browser 啟動前原子保留 `.start.json`，區分 in-progress／failed／missing。
  原始收據不覆寫；08:58:30 已啟動但尚未結束，不再誤當沒有觀察器，也不算通過 SLO。

### 效能實測，不冒充開盤或冷啟動

原 11/11 回復帳本唯讀擷取 19,260 筆，重編碼完整真實欄位共 74,553,718 bytes；
沒有 provider 呼叫、帳本寫入或服務重啟。固定輸入 ABCCBA、每臂四樣本：

| 讀取臂 | 中位數 ms | 最大 ms |
| --- | ---: | ---: |
| 原逐筆全欄解碼 | 1,081.429 | 1,410.714 |
| 批次全欄解碼 | 1,102.269 | 1,334.882 |
| 保留全部頁面欄位的 typed 投影 | 889.617 | 1,022.576 |

typed 本機讀取中位數約少 17.7%；全部頁面欄位逐列／排序／NULL 與 SHA 一致。
這不是實際網站 17.7% 加速保證。日期 membership 同次量測 full glob 20.871 ms、
新路徑 cold 17.461 ms、重用中位數 4.362 ms；前輪 glob 145.335 ms 的較慢結果
也保留，OS cache／主機負載未控制，不能混用兩輪最快值當成同條件倍數。

可重跑命令（對正式活動帳本若遇到世代變動，會忠實記錄失敗，不能冒充固定輸入）：

```bash
source scripts/runtime_env.sh
run_fintech_python -B scripts/benchmark_dashboard_latency.py \
  --local-only --profile-latest-decisions <唯讀帳本目錄> --repeats 2 \
  --output <新的測速收據路徑.json>
```

證據：`latest-decisions-typed-read-abccba.json`、`latest-decisions-recovery-read-abba.json`。
第一次嘗試擷取活動帳本的 `latest-decisions-read-abba.json` 為
`DashboardSnapshotChanged`，保留這次失敗，沒有改成其他結果。

### 測試與受控部署

- 工作樹 focused：343 passed（含新輸入刷新、browser start、全部新讀取語意及估值測試）。
- 候選 frozen namespace：461 passed、2 deselected。排除一個依賴工作樹新增 benchmark
  的測試（工作樹已通過），及原 HTML 資產版號斷言；不代表整庫／全部瀏覽器通過。
- 較廣 public regression：330 passed、2 failed。失敗為 FinLab browser 暫時錯誤恢復，
  及 storage browser 的 `.storage-phase-table` 同時匹配兩個 table。這兩項未藉本輪
  開盤修正冒充正常，也未修改其他工作的 storage／FinLab 程式。
- 初次 frozen probe 缺少 `test/conftest.py` 而有 fixture errors；修正驗證 capsule 後
  重新完整執行上述 461 項，原失敗收據仍保留。
- 只將 `stockagent/live/tw_day_trade_dashboard.py` 覆蓋原 public 基底，其餘成員不變。
  公開服務已採用 `20261112T031716Z-f50458f432f5`，原生 PID `1502215` 與唯讀 namespace
  經獨立驗證；Discord 與交易引擎的 PID／InvocationID 前後相同。**不是資料就緒驗收。**
- 初次模型 cache-only refresh 尚未部署至 Discord；盤中未重啟交易引擎，未改原帳本。

### 明確未通過：網站資料一致讀取與一秒端到端

部署前 signals API 503／6,694.232 ms；部署後 signals 仍 503／8,078.875 ms、
positions 503／459.067 ms。不同請求世代／負載下，不能宣稱新的 API 反而加速。
guard 抽樣亦重現 200 ms 期間 commit 改變；數秒內 state revision 395903→395907、
content revision 332851→332854。讀者數秒、寫者亞秒至秒級更新，光縮短 JSON 解碼
不足以消除重試／503。外層 guard 沒有被移除，沒有返回混合帳本。

手動公網 browser 能辨識七個訊號身份，`published-signals`／`live-snapshot` 可 200，
但 status 首次逾時取消、明細仍載入，最終 probe 失敗；沒有 JS exception 不等於
所有功能可用。來源本身的 degraded／未知資料仍忠實保留。

證據：`second-pass-public-deployment.json`、`second-pass-public-before.json`、
`second-pass-public-after.json`、`second-pass-public-browser.json` 與其原始 start／launch。

### 剩餘工作次序與外部限制

1. **P0 固定提交版本讀取**：從既有 captured state/status 與 canonical journal owner
   擴展 commit-bound read model；同一回應只消費那個已驗證版本，持續追加不使整份
   已固定版本失效。保留來源改寫／截斷／owner／完整 row-count 檢查，不能只刪 guard。
   原始未管理 journals 的整體不可變遷移仍需交易 owner 的受控交接，盤中不偷改帳本。
2. **P0 全盤前輸入重用**：七模式 prepared input、來源依賴 fingerprint 與 checkpoint
   由同 run final-arm 預備；盤中只更新允許變化的開盤價格軸。新來源世代必須精確失效，
   不可用 TTL 假裝跨世代相容。需要同版本原生暖機和下一交易日驗收。
3. **P1 forward／格式化／持久化**：同輸入模式能否共用運算、減少 CPU/GPU 往返，
   要與原七模式數值和持久發布逐項比較；不可直接並行共享 Torch mutable state。
   首次訊號仍優先，後續修訂不能餓死未首次發布模式。
4. **P1 provider 本質限制**：2026-11-12 再核對
   [永豐官方 snapshot 說明](https://sinotrade.github.io/tutor/market_data/snapshot/)與
   [使用限制](https://sinotrade.github.io/tutor/limit/)，snapshot 不是持續即時 feed，
   不得反覆輪詢代替推播；每 request 最多 500 contracts、訂閱上限 200。
   既有 opening stream 優先、snapshot 補洞仍應量測實際 SDK batches，而不是把
   fan-in job 數當成 SDK 呼叫數或宣稱已違規。後續不能靠更密 polling 硬壓延遲；
   全市場真正即時價需要合規的全市場來源能力，無首筆仍不會憑空有首筆成交。
   [FinMind](https://finmind.github.io/tutor/TaiwanMarket/RealTime/)約十秒更新，無指定
   09:00 相位的一秒完整保證。昨收／最近成交參考仍只供有標記的模型輸入，不是成交。
5. **驗收**：現有 timer 下一次盤前 gate 為 11/13 08:50、browser 08:58:30；
   13:40 opening audit 仍有下一輪。排程存在不等於下一交易日成功。
   一秒／十一秒均須分開驗證全訊號、真正來源覆蓋、全目標模擬成交及公網可見。

## 11/12 第三輪：三項剩餘瓶頸的測試與改進方案（先固定，再實作）

1. **固定提交版讀取**：沿用現有 durable captured state/status helper，將固定的
   私有物件透過 request-local context 交給 signals／positions／events 原 builder。
   只允許原子替換後的新提交前進；原始 journal generation、未捕捉投影、輔助來源
   與 owner 都維持前後驗證。回應加入公開、不含帳密的 as-of commit 身份；legacy
   或不支援 layout 仍使用原 strict reader。測試連續提交時可讀、journal 截斷／
   同尺寸改寫／owner 改變仍拒絕、context 不跨執行緒污染，並核對完整原 DTO。
2. **盤前輸入與排隊**：先剖析目前 canonical fingerprint 的實際成本，區分已共享
   的來源掃描、manifest 驗證、Factorized attachment 與真正 forward。只重用有精確
   世代證明的輸入；不以 TTL、目錄 mtime 或取消驗證換取速度。優先消除重複準備，
   保持首次訊號優先與 Torch 序列 owner；原生採用必須另經 code／warmup 驗收。
3. **MIS／來源權限**：沿用現有 HTTP owner、已接受 partial results、在途接收與
   半開恢復。先用小量正式來源測出 DNS／TCP-TLS／header／body／schema 各段，
   將可修的連線／排程障礙與來源 5xx、401／403／429 分開；永久權限拒絕不每秒重送，
   其他來源照常工作。故障注入需覆蓋慢首包、5xx 後恢復、權限拒絕、部分成功與遲到
   回應。未購買／未授權的行情權限不能靠程式補造，不新增 SDK login 或下單。

依序先跑 focused semantic、固定輸入比較與 namespace 驗證；只部署通過對應驗收的
角色。盤中保持交易引擎／帳本，公開讀取可獨立受控更新。新的實測失敗必須保留。

第三輪開始後的補充量測：同一原生 source namespace、只跑 fingerprint、不建 panel／
不取價／不推論，七模式合計 249 ms；不能把開盤 4 秒全部視為必要 stat 成本。
下一個精確重用候選是本機 ext4 的 kernel directory-change watch：盤前完整列舉
legacy feature members 後，無事件才重用同一份完整世代 facts；任何 modify／attrib／
rename／overflow／目錄替換都重新掃描。非本機支援檔案系統、symlink member、manifest
layout 或 watcher 失敗維持原完整掃描，不使用 TTL／單看目錄 mtime。必須核對原 key
完全相同、冷／熱成本、跨執行緒／fork 與同尺寸保留 mtime 的改寫，才能採用。

第三輪現場補充：指定日期的持倉 DTO 只讀已捕捉 state 與逐日 JSON archives，
不讀原始六種 journals；預設日期探索才需要 journal 日期索引。將前者顯式宣告為
projection-only 讀取，未宣告的訊號／事件／預設日期查詢仍保留完整 journal fence。
增加實際持倉 builder 測試，若它開始讀 journal 便失敗；保留 archive read-set、
同 inode 改寫、owner 與已捕捉 state 身份驗證。這不是容許讀取未驗證的追加 prefix。

同一依賴分析也延伸到訊號、精簡 status 與最近事件：訊號只依賴 signals journal，
精簡 status 依賴 marks／benchmark_marks／events，最近事件只依賴 orders／fills／events。
逐項核對原 builder，將 raw journal 與各自 immutable head／enrollment 一起選入 fence；
預設與不支援的 layout 保留全範圍。測試未消費 journal 追加不誤拒、消費 journal
或其 head 改變仍拒絕。此方案不省略 canonical reader 的物件 hash／lineage 驗證。

## 第三輪實作與分層驗收結果

### 盤前重驗與排隊：已實作、已測，尚未切換 Discord

- `completed_inference_cache.py` 在受支援的本機 Linux filesystem 使用 kernel watch
  重用完整 legacy feature generation facts；不是 TTL 快取。來源改寫、同尺寸保留
  mtime、增刪、替換、watch loss／overflow、root generation、symlink、manifest、
  跨執行緒及 fork 均有重掃或原 canonical fallback。沒有省略 source contract。
- 同一原生來源、七個真實 config 的 **fingerprint-only**：原掃描 185.764／
  186.073 ms，watch 初建 56.937 ms，重用 35.631／43.067 ms；每個 key 完全相同。
  只觀察到一個實際可用 native watch；不把這個結果外推至所有來源、GPU 或一秒 SLO。
- 已就緒輸入依 producer 的 monotonic ready clock 排序，不再因 generator 先 yield
  長模型後，下一批 completed set 又回到 roster 順序，讓較早完成的 1 億模式插到最後。
  無有效時鐘保留原順序；首次訊號優先、Torch 單一 owner、不可搶斷 forward 均保留。
  **沒有宣稱已平行七個 forward，或完整盤前輸入重用已完成。**
- 相同模型 ABI／數值／訊號與交易規則均未變。原生 inference 候選
  `20261112T042622Z-abf4d5cd10e2`：**496 passed**，包括 source watch、ready-order、
  provider 重試及依賴 closure。工作樹既有的 quote query-slot helper 仍會帶入
  `downloader.common`／news；本次沒有把該未選修改塞入 Discord，也沒有用動態 import
  隱藏它。`Retry-After` parser 抽至既有 downloader 套件的輕量共用模組，common API
  保持 re-export，不讓 live provider 因一個 parser 匯入整條新聞下載鏈。
- 盤中 Discord／交易引擎 PID、InvocationID 均未換。上述取價、重驗及 FIFO 新候選
  **尚未部署與同版本 resident warmup 驗收**；既有原生成功不能代替新候選的證明。

證據：`third-pass-fingerprint-watch-benchmark.json`、
`third-pass-native-fingerprint-profile.json`、`third-pass-frozen-discord-qualified.json`。

### MIS／權限：修復錯誤隔離，未冒充上游恢復

- 將 **500～599** 一致歸類為 endpoint fault；保留在途與 partial 成功，停止持續
  送出未提交的全市場失敗掃描，沿用原半開探針與恢復。HTTP 401／402／403、429
  不走快速 transport probe 繞過退避。
- 解析實際錯誤回應的 `Retry-After`，下一次取 max(client backoff, server delay)；
  來源分為 permission_required／provider_quota／transport_or_upstream，其他來源
  繼續取得資料。錯誤紀錄只保留安全類別／時間，不含憑證或 response body。
- 兩檔小量正式 MIS 測試：**0／2，1,774.831 ms**；錯誤鏈為 ConnectionError／
  ProtocolError／RemoteDisconnected，發生在 connect／TLS／headers 階段。來源準備
  9.009 ms、worker queue 0.316 ms。這次不是 body read timeout，也沒有觀察到
  HTTP 5xx；不能從它推導 MIS 全站永久故障或只需把 timeout 調短。
- 全 5xx、Retry-After、半開不繞權限、健康來源不被連帶阻塞等故障測試已通過；
  相關 provider 組合先前為 **254 passed**，並納入上述 496 項 frozen 驗收。
  外部斷線、來源尚未發布及 Fugle 的實際 403 權限沒有因補丁而消失；未購買方案、
  未繞過存取限制、未新增 Shioaji login。原模型參考價與可成交價格仍分開。

證據：`third-pass-mis-live-diagnostic-v2.json`、`third-pass-provider-tests.xml`。

### 公開讀取：已部署 as-of durable view，保留真實錯誤

- 將 status 既有的 FD capture 提煉至 canonical service-sync helper；同一請求使用
  同一份已 durable ACK 的 state／status。新提交原子替換不必推翻那份有效的私有
  快照；回應明示 `paper_view.as_of_committed_version`、公開 owner hash 與 revision。
  舊 layout 維持 strict fallback，不開另一條帳本或取得 writer lock。
- 讀取期間保留兩個 descriptor，直到請求結束才關閉，避免已刪除 inode 被後續提交
  回收再利用的 ABA 誤判；不是將實際同 inode 原地改寫改為放行。owner 換代、
  實際讀取 journal／head 變更、截斷／重寫／消失仍拒絕。
- 公開明細改為實際依賴 fence。未消費的曲線／盤前診斷更新不再使持倉失效。
  逐日 archive 的完整 inventory 仍參與 response cache key；新建 DTO 再以本次
  消費的 JSON／catalog／inventory read-set 驗證，cache hit 保留 broad fence。
  缺檔變有檔、已讀 archive 改寫、index 新增來源都不能混用；驗證在 cache 發布前
  和 guard exit 皆執行，失敗 builder 不進 response cache。
- 最新單日持倉只索引該日 archive。較早／範圍查詢保留完整 deduplicating index，
  因為之後日期的 carry snapshot 可能覆蓋同一原 acquisition，不能單純刪掉其他日。
- 最終 frozen public 候選 `20261112T045547Z-4406e39790dc`：
  **138 項讀取／逐日投影測試、6 項 API fence 測試通過**。另在工作樹跑 shared
  journal／service ACK **64 passed**；不代表全 repository、來源或交易全部驗收。
- 12:57 台北時間公開服務採用上述版本，PID `1934473`、InvocationID
  `4088f8af2d624bf3bb96ea973e8bf84f`，active／running／唯讀 namespace 經獨立驗證。
  Discord `527904`／`948270261e0b41a389fe0317c377ddf3`、交易引擎 `2055707`／
  `f22945e179fe4c5c9008a881897b9b97` 未改；沒有券商委託或原帳本寫入。

證據：`third-pass-frozen-public-pinned.json`、`third-pass-frozen-public-pinned-api.json`、
`third-pass-journal-service-ack.xml`、`third-pass-public-pinned-deployment.json`。

### 保留的公網反例與尚未完成的工作

中間版本的第一次 readback 曾各得到 signals／positions 200、100 筆；連續抽樣卻
仍有兩次 positions 503，因此沒有拿首個成功宣稱完全修好。之後 projection-only／
依賴 scope 版本中，訊號與持倉各四次均成功；steady 中位數 **2,640.212／1,503.917
ms**，首次訊號仍為 **9,903.939 ms**。未控制 OS cache／來源版本與主機負載，這不是
因果 A/B 或冷啟動證明，也沒有到一秒。

中間 browser probe 雖已有訊號／持倉各 100 筆、沒有 JS exception 或水平 overflow，
status 仍有多次取消，最近事件也有一次超過 12 秒，故 **整頁驗收仍失敗**。原始
`third-pass-public-projection-browser.json`、`third-pass-public-projection-http.json` 均保留。
單獨 native 最近事件剖析為 **1,387.692 ms**：其中 immutable reader open／lineage
約 931 ms、3,408 次 node 讀取、1,041 次 chunk 讀取；尾端 1 MiB 並非零成本。
該數字不是公網冷讀；第一次在唯讀 namespace 寫收據失敗，已改由外部 owner 保存
`third-pass-native-live-event-profile-v2.json`，沒有解開原生唯讀保護。

剩餘障礙是 status admission revision 與較晚 capture 競速、immutable journal 的
長 lineage／小 chunk 冷讀，以及完整 prepared input／forward／持久發布成本。後續需
讓 status admission 直接綁定已捕捉提交、再以同一 read model 發布；canonical journal
做有 epoch／parent／hash 證明的增量 checkpoint／索引，不取消 chunk hash。新 Discord
候選仍須盤後原受控流程、同版本暖機與下一交易日真實開盤驗收；外部發布時點、網路
和帳號權限另外列為限制。**沒有證明七模式訊號＋完整模擬成交＋DOM 一秒完成，
也沒有把 degraded／未知行情或缺失成交證據改成正常。**

最後 browser 反例顯示最近事件被約六秒 client deadline 取消。先固定改善方案：
目前只解析最後 50 個物理行，卻一律讀滿尾端 1 MiB；改從 64 KiB 開始，完整物理行
不足 50 時倍增，仍以原 1 MiB 為單次最大視窗。每次讀取保留 descriptor／byte count／
尾端換行及 generation 驗證，仍用 canonical immutable reader；用 1 MiB 原視窗做
完整 rows oracle，覆蓋大行、跨 chunk、無尾端換行與不完整首行，不放大 timeout。

### 最後收據：不可把中途成功當成全面修好

- 最近事件已採用上述 adaptive 讀取，往前擴大時只補未讀 prefix，總 journal bytes
  不超過原單檔 1 MiB；大行／UTF-8／跨 chunk 的結果與原視窗 oracle 完全相同。
  最後 public frozen **141＋6 項通過**；版本為
  `20261112T050719Z-2eca7024378b`，公開 PID `1983242`、InvocationID
  `24744f834cdc4589b72f2117d04abff9`。Discord／交易引擎 owner 仍不變。
  `third-pass-final-public-tests.json`、`third-pass-final-public-deployment.json`。
- 原生 ABBA 效能比較碰到 `journal commit is not durably acknowledged`，
  `third-pass-native-events-adaptive-abba.json` 為 **無有效效能比較**，沒有算加速比。
- 12:57 pinned 版本的公網訊號／持倉各四次均 200：steady 中位數
  **2,590.253／2,504.041 ms**。其 browser status／curve／signals／positions 成功，
  各 100 筆、無 JS exception／overflow；live-events 被 client deadline 取消，
  **browser 整體仍失敗**。保留 `third-pass-public-pinned-http.json` 與 browser。
- 13:08 左右最後版本的下一批真實測試，**訊號 0／3、持倉 3／3、最近事件 1／3
  成功**。持倉首次 1,013.169 ms，後兩次中位數 788.087 ms；訊號仍有
  `journals_changed`／`consistency_changed`，事件亦有 commit admission 失敗。
  因此該批 API gate 未過；後續讀回與 browser 另存，不把它改成全部功能正常。
  `third-pass-final-public-http.json`、`third-pass-final-assessment.json`。
- Metadata inventory 確認 **signals.jsonl 為 134,227,017,403 bytes，尚未 managed**；
  orders／fills 已 managed，events／marks／benchmark_marks 仍不是。隨後約兩秒的
  12 個 metadata 觀察中 durable receipt 12／12 可讀、signal bytes 沒有成長；
  另一次完整 receipt／實檔 generation 比對無差異。因此不能說永遠缺 ACK 或持續
  寫入不停；剩餘問題是活躍更新時的穩定讀取窗，不能把平靜時成功當作並行穩定性。
  `third-pass-final-source-admission.json`、`third-pass-final-generation-differences.json`。

**本輪狀態：部分工程修復，尚未全面結案。** 關鍵下一步是由 canonical executor
在 commit／durable ACK 內發布 immutable 的逐模式最新 signal read model：直接從
當次已接受的完整訊號產生，不再讓最新日明細依賴 134 GB 原始日誌的安靜窗口。
未變動模式重用物件，新增 revision 追加／原子指標發布；保留原 journals、所有版本、
歷史查詢與完整 rows oracle。需測 crash-before-ACK、head／owner 換代、截斷／改寫、
逐版訊號與持倉 join、reader overlap，再由原 owner 受控採用。這不是盤中刪 guard、
只比較檔案大小、偷偷改帳本或把來源未知改成正常；原帳本本輪保持不變。

後續同一最後版本再讀回：訊號／持倉／最近事件各 **2／2 成功**；首次分別
3,171.926／1,999.019／1,121.975 ms，第二次 1,313.134／757.502／1,151.772 ms。
`third-pass-quiescent-public-http.json` 為小量後續抽樣，沒有控制 writer／OS cache，
不能拿它抵消前一批失敗或改寫為 SLA；它只證明網站並非永久離線，問題集中在
讀取／提交重疊的時間窗。原 failure assessment 保留，不改成全面通過。

最後版本的後續 browser：實際訊號／持倉各 **100 筆**、無 loading error／JS error／
API failure／水平 overflow；原 probe 仍 exit 1，因五秒 watch 內 **沒有 SSE message**，
未滿足其觀察條件。這是持續更新證據不足，不能說 SSE 壞掉，也不能說它通過。
原 returncode 保留，衍生界線見 `third-pass-delivery-browser-boundary.json`；畫面可讀
與早前並行更新 503 兩項事實並列。交付總結為 `third-pass-delivery-assessment.json`，
任務維持 active，沒有以短測成功當成下一交易日或一秒目標完成。
