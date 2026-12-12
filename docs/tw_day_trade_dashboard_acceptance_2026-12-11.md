# 12/11 當沖八模式：從發布到公網的驗收

台北時間，模擬帳戶。**服務可連、資料有發布、原帳本有成交、估值完整**是四件事。這次沒有改寫正式帳本、重啟盤中引擎、把回放當成即時訊號，或送券商訂單。

## 22:30 公網新版與當日完整稽核

**23:14 續查：空間、帳本與開盤尚未全數驗收。** [36 個私有回放暫存的精確路徑](../artifacts/operations/tw-wsl-opening-recovery-20261211.qxJpvkKd/space-final-paths.json)共 55,883,976,704 個實體配置位元組（52.05 GiB）。先從原下載與應用收據查到未套用的候選，逐檔核實六個原始金融輸出 SHA，排除獨有回復點、已套用、外部硬連結、正在引用的資料及仍為原作業最新嘗試的兩個候選。登錄於原私有離線封存服務，不另建 writer；每一份都需自身 D manifest/完整解碼原檔的檔數、bytes 和固定 pin，通過後才容許該份來源退役。候選清冊不是回收收據。D、E、WSL 客體、Windows backing 和正式帳本的容量條件互相獨立。

最新前像 `826024` 捕獲 184,708 個成員，但 D 寫入被容量護欄拒絕，不能套用。已有[原交易日 457 筆隔離試算](../artifacts/operations/tw-wsl-opening-recovery-20261211.qxJpvkKd/457-isolated-native-accounting-v2.json)，保留第 458 筆 2646 原部位、權利狀態與原成交；1 億模式未核報酬不發布。新容量預檢使用先前真正的封包需求，沒有把短暫變動的 D 可用量當成整次打包的容量預約。[最新還原及正式互換界線](../artifacts/operations/tw-wsl-opening-recovery-20261211.qxJpvkKd/ledger-current-financial-cutover.json)。

同來源世代不重跑開盤啟用程式、原寫鎖放行後重驗、裝置錯誤不冒充暖機等[修正版與分段測量](../artifacts/operations/tw-wsl-opening-recovery-20261211.qxJpvkKd/native-opening-handoff.json)已在隔離正式基底試過。正式切換仍未進行：現在 100 筆原委託內容相符，但當前無法以終態證據再證原先的 98 筆待辦及 2 筆保留分類，不移除委託湊數。[Discord 部署判定](../artifacts/operations/tw-wsl-opening-recovery-20261211.qxJpvkKd/opening-discord-deployment-disposition.json)。

公網[完整同頁檢查](../artifacts/operations/tw-wsl-opening-recovery-20261211.qxJpvkKd/public-summary.json)兩次都是 33/34；1 億未核曲線如實缺少 270 點。已修正真瀏覽器頁內錨點曾被誤認「重刷」；真正換文件仍拒絕。另有 [status 冷讀候選](../artifacts/operations/tw-wsl-opening-recovery-20261211.qxJpvkKd/status-cold-handoff.json)：同負載 HTTP 中位數 6.36 → 4.88 秒、最慢 13.94 → 6.02 秒，另一組最慢樣本退步；未稱已發布或一秒達標。12/14 四時點與獨立成交回報的[七個既有原生排程](../artifacts/operations/tw-wsl-opening-recovery-20261211.qxJpvkKd/phase-schedules-final.json)已核對；未來時點仍待真正驗收。

**部分通過，不能宣告開盤正常。** 22:29:42 受控切換僅更新兩個持倉讀取模組。Git 驗收參照 `refs/stockagent/deployments/public-dashboard` 為 `f28426126`；[正式閘道與公網收據](../artifacts/operations/tw-cold-latency-20261211.jGKUD5vc/v2/activation.json)、[同頁重新讀回](../artifacts/operations/tw-cold-latency-20261211.jGKUD5vc/phase-after-activation.json)可分別核對。匿名瀏覽器的 [34 項操作](../artifacts/operations/tw-cold-latency-20261211.jGKUD5vc/functions-after.json)是 33 通過、1 失敗；測試含 390、768、1366、2560 px。驗到同一文件與真實資料，沒有將盤後診斷叫作交易日開盤實測。正式引擎、Discord、成交與帳本均未因這次讀取升級而改動。

高負載時的瓶頸不是算損益：舊持倉請求重開行情來源、對整批虛設部位再做一次公開欄位處理，且跟歷史查詢共用等待鎖。新版重用仍有效的來源證明，只投影真的持倉、必要日期及合法公開的當日收盤；不再等待不相關的歷史投影。完整回應（含缺值與來源）在固定真實提交 `825970` 的新舊雜湊相同。

| 同條件測量 | 原版 | 新版 |
| --- | ---: | ---: |
| 六個獨立冷程序，各取兩個同步持倉請求中較慢一筆；六輪中位數 | 15.33 秒 | 7.19 秒 |
| 上述六輪最慢一筆 | 24.78 秒 | 13.63 秒 |
| 新瀏覽器與 150 項回歸同時執行，單次瀏覽器耗時（非單一 API） | 33.02 秒 | 18.22 秒 |
| 真實公網完整功能瀏覽時，同頁第一個回傳 200 的持倉請求（不宣稱程序冷啟） | 5.87 秒 | 2.13 秒 |

先前確有 30 秒逾時，本次舊版本並非每輪都超時。每輪相同兩核、兩個有界競爭程序、五個同步 HTTP 請求；未清 OS 快取。第一輪候選仍有一次 19.36 秒且慢於對照，因此沒有部署。[六輪的前半及固定提交核對](../artifacts/operations/tw-cold-latency-20261211.jGKUD5vc/v2/activation.json)、[獨立後半](../artifacts/operations/tw-cold-latency-20261211.jGKUD5vc/independent-repeat/comparison.json)與[原版完整瀏覽器](../artifacts/operations/tw-cold-latency-20261211.jGKUD5vc/browser-A/experiment.json)、[新版完整瀏覽器](../artifacts/operations/tw-cold-latency-20261211.jGKUD5vc/v2/browser-comparison.json)保留各自的慢樣本。不能據此宣稱實盤或全鏈一秒。

### 功能與呈現

| Category | Observed defects | Assessment |
| --- | --- | --- |
| 功能完整性 | 4 / 40 | 34 項功能僅 1 億曲線未備齊；另含五個當日時點，其中 08:30、08:45、09:00 原始發布未通過。第 40 項下個交易日尚未發生。 |
| 說明清晰度 | 0 / 4 | 開盤、收盤參考、盤中試算、原始持倉語意分開，未做使用者訪談。 |
| 視覺與互動 | 0 / 22 | 導覽、篩選、分頁、鍵盤、圖例和同頁更新可用，檢查四種寬度。 |

### 數字與來源

| Category | Observed defects | Assessment |
| --- | --- | --- |
| 來源可信度 | 1 / 11 | 2646 有 17.50 元官方收盤，但缺帳戶認購權處理紀錄。 |
| 數值完整與正確性 | 1 / 11 | 七策略與三基準各 270；1 億模式缺 270 而不發布，沒有補成零報酬。 |
| 圖內一致性 | 0 / 3 | 查範圍、基準及圖例；沒有驗遍每個歷史提示。 |
| 來源說明 | 0 / 2 | 當日公開來源與價格可辨，全年逐欄授權文字未全查。 |
| 跨層一致性 | 0 / 3 | 完整回應、Git 與實載版本、原生曲線與公網分別核對。 |
| 品質控制 | 0 / 4 | 缺行情、原交易日、留存參考及 2646 憑證不互相冒充。 |
| 結論依據 | 0 / 2 | 效能有獨立對照；當日原始訊號／進場只有 0/8。 |

上列分母是這次盤點的項目，各類別有重疊，不能加總成正確率；0 表示未觀察到缺陷，而非已驗盡。[完整對照清冊](../artifacts/operations/tw-cold-latency-20261211.jGKUD5vc/coverage.json)。

當日原始開盤登記與首筆模擬進場均為 0/8；收盤參考則是 8/8、2,535 筆。六模式 458 筆舊倉均與原日來源核價，但 12/09 的 D 槽還原是舊帳本，今天的兩份估值日誌與六模式帳面值已改變，不能拿舊版本覆寫；不能用分鐘線造永豐回報。22:33 WSL 的 5% 水位在計入任何暫存之前仍差約 45.62 GiB。V8 的 12/09、12/10 已是正式發布、各 270 點。[來源、舊倉、權益與三基準逐一核對](../artifacts/operations/tw-cold-latency-20261211.jGKUD5vc/source-audit.json)。

[原生服務與逐模式故障](../artifacts/operations/tw-cold-latency-20261211.jGKUD5vc/service-audit.json)：當天的來源不足、主機容量、舊倉及模式啟動失敗分開處理；[關務署 6053](https://data.gov.tw/dataset/6053) 的目錄可達不證明 CSV 已取得。常駐服務運行不代表八模式暖機或 Discord 盤後維護完成。08:30 的原工作在已確定失敗且進入開盤保護時段後，不再做兩次無效的 70 秒等待；仍保留原收據、鎖及下一次重試。

22:37 再核對，Windows C 的資料發布容量檢查已通過（104.57 GiB 可用，保留線 64 GiB）；它與 WSL 客體的帳本還原安全水位不是同一個限制。6053 是月資料；FinLab 原下載器在本機找到三個同名欄位，2014/01～2026/09 的 459 個值全部對得上，但沒有較新月份或可核實的發布時點，不能據此證明今天來源完整。[貿易署也說明美元換算與制度有別](https://publicinfo.trade.gov.tw/cuswebo/FSC3000F/FSC3000)，沒有用不同序列替換。Multi-Basis 22 不吃這三個特徵，其舊倉護欄另外保留。

[22:41 正式守護逐項讀回](../artifacts/operations/tw_day_trade_guardian/runs/20261211T224102600798.json)：八模式的當日正式歷史工作已完成，獨立訊號快取完成；新一輪正式歷史重驗有 200 萬 MGDA、Projection L1 兩項等待來源。這不是 Discord Gateway 中斷，也不能把歷史工作收據當作新進程暖機。12/11 開盤的 2,331 檔清單在第 1 秒未記錄到有效新開盤價，第 11 秒為 583 檔有效、1 檔已證實無首筆、1,747 檔仍未知；未知不是零成交。這些都是來源取得時鐘，不是成交或網頁顯示時鐘。

12/14 既有 08:00、08:30、08:45、09:00 原生計時器已核對，實際結果尚待交易日。另有 09:10:15 原生模擬成交回報見證、09:19 逐模式關聯。每個分頁核對自己的 Git、程式、資產、原始時鐘與可見版本；不同訊號、紙上補量、缺回報或缺前景可見樣本不能算永豐成交或補報毫秒數。[排程及負面對照](../artifacts/operations/tw-cold-latency-20261211.jGKUD5vc/phase-readiness.json)。

## 實測結果與阻塞

| 功能／服務 | 核對結果 |
| --- | --- |
| 換日、搶先看與開盤發布 | 08:00 八模式換日通過；08:30、08:45、09:00 都未觀測到本階段八模式發布。09:16 原生開盤稽核是 0/8；Factorized 與 Unit MGDA 1,000 萬各 50 次失敗。前日收盤參考仍可讀，不算今日訊號。 |
| 模擬執行、持倉 | 六模式共 458 筆前期未對帳持倉；不能由分鐘線推斷永豐回報。正式帳本套用仍須當下版本、可還原性與空間護欄。Discord 盤後維護此次為 8/8 通過，與開盤未發布分開。 |
| 來源觀測／08:30 驗收 | [關務署 6053](https://data.gov.tw/dataset/6053) 的資料目錄能讀，CSV 連線被重設。期權日資料、TWT84U、法人買賣超曾因容量阻擋。10:07:55 前兩者有新版本獲原生下載器接受；這不是 08:30 全群組驗收，也不代表法人資料已重新驗完。WSL 可用比例與 Windows 實體磁碟 64 GiB 保留線是不同條件。 |
| 分鐘曲線 | 12/10 公網八策略六條、三基準三條各 270 點；1 億、V8 各 0 點。12/11 盤中六策略及三基準有到期缺點。缺價不當零量，盤中不要求尚未到點的分鐘。 |
| V8 回補 | 8923 在 12/09、12/10 的櫃買日資料證實成交股數及筆數為零。原交易時鐘不變，標記延用估值。兩天都在隔離視圖核對 270 點；正式帳本唯讀，零新增委託、零新增成交。不能把私有讀回當作公網已補。 |
| 1 億／2646 | 11/27 持有 1,000 股；12/07 的官方資料是認購權，不是現金股利。依使用者決定保留待核，不假設認購、放棄或處分，不發布未核實報酬。 |
| 0050、2330、大台 | 兩個現股基準誤從首個策略選取只到 12/10 的參考檔。獨立執行用官方檔已驗到 12/11。大台舊引擎讀保留的平面檔，找不到 11/18 到期的 202611；原下載器選取的版本與期貨原始檔逐一核 SHA，兩者均為 **40,024**。結算價不是新約可成交 ask，也不是已轉倉。 |
| HTTP／UI | 公網實測導覽、日期、明細、事件、手機至 2K 版面、資產版本與存取限制。嚴格測試捕捉到兩次持倉快照、一次當日狀態 HTTP 503。12/03 是另一個缺陷：歷史 API 為 200、狀態為 404，頁面無法切換到已有估值的日期。樣本不足以出現第二頁時記為未驗，不算成功。 |

## 修正與重測方式

- 來源分片僅比較本次判定所需欄位，新版本只追加變更；沿用原生提交、目錄身分及容量護欄。新舊快照內容相同才可跳過，A→B→A 要保留三次版本。列數跟隨來源指標，不讀舊的保留檔。以同一真實版本唯讀對照：2,898,678 列為 **22.70→0.18 秒**，5,494,869 列為 **29.66→0.25 秒**。這是重驗，不是下載或成交耗時。
- 原盤後工作找出最早缺的前置交易日，一次只修同模式一個可驗證的**估值**前置，不重算整段、不補成交。分別標記「缺當日價」與「缺前一日估值錨點」；需要才把確切日期交給原下載器。認購權待核則不重抓現金股利。隔離重放用唯讀帳本與私有圖表目錄，沒有第二個交易服務。
- 歷史估值獨立使用該交易日的價格。只有持倉、費率、委託等經濟欄位不變，且變動的買賣盤／估值時鐘可證明在歷史日之後，才允許今日報價跳動不打斷昨日圖表。未解釋的聚合差異、跨引擎或帳本變動仍拒絕。
- 網站候選日期可以來自驗證過的當日估值，不等同交易日有成交；快照保留上一個已提交分鐘時標明「上一版」，不得跨帳本、日期、模式清單或行情權限。冷讀遇上真正的新提交才做一次重新驗證。固定 229 個封存分片、677,472 點，讀檔＋解壓＋SHA＋解碼由 **0.63–0.66 秒降至 0.22–0.23 秒**，逐分片比對值一致。公網全年互動曾達 **77.75 秒**，後續亦有 **8–9 秒**；不是同一冷啟基線，不能把差額歸功於解碼。
- 原每分鐘監控現在分列「最後一次群組錯誤」「來源觀測」與「之後是否有同版寫入收據」。原正式發布、收盤後回補與下交易日定時瀏覽器仍由各自既有服務擁有。不為了顯示綠燈新增排程、交易連線或放寬驗收。

嚴格瀏覽器檢查可一次測全站與指定收盤日；僅給 `--closed-curve-date` 則維持輕量單日探針。替換下列日期、階段與輸出路徑再執行：

```bash
source scripts/runtime_env.sh
run_fintech_python -B scripts/verify_tw_day_trade_dashboard_functions.py \
  --url https://penguin72487.dpdns.org/tw-day-trade/ --mode-count 8 \
  --expect-preview 2026-12-11 --expect-dashboard-day 2026-12-11 --expect-phase opening \
  --annual --verify-assets --detail-control-date 2026-12-02 --closed-curve-date 2026-12-10 \
  --require-complete --output /tmp/tw-dashboard-public-check.json
```

私有操作收據：[公網嚴格測試](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/public-strict.json)、[完整收盤網格](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/closed-1210-before.json)、[V8 隔離讀回](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/isolated-v8-verification.json)、[2646 的待核證據](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/2646-account-evidence.json)、[兩個官方結算檔](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/tx-terminal-proof.json)。這些不是對外行情或成交證明。

## 盤中交付邊界

- [10:39 正式狀態快照](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/live-health.json)：1 億 440 筆、Multi-Basis 9 筆、Multi-Basis 22 1 筆、V8 6 筆（原交易日 11/27），Unit MGDA 200 萬與 Projection L1 各 1 筆（11/30）；Factorized 與 Unit MGDA 1,000 萬沒有未平部位。實際共 458 筆。原生 14:31 回補時點已排程，尚非已套用收據。
- [隔離版本的真實瀏覽器](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/render-trace/isolated-reader-1203.json)可選 12/03，八策略及三基準在同一分頁各 270 點，無 5xx。這輪歷史請求 57.68 秒；當時隔離快取只載入部分索引，不能當作正式切換後的延遲。之前的隔離冷讀逾時及公網 404 均保留，未以成功一輪覆蓋。
- 10:44 [正式讀取器的只讀部署預檢](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/public-preflight/preflight.json)確認八模式與目前安裝版本，結果為 `preflight_passed`。未使用 `--apply`，預檢不是正式切換，也不是「公網已無 503」的驗收。
- 工作區資料、估值、讀取及守護程式[回歸 851 項](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/current-regression.txt)通過；引擎[基準與結算 27 項](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/engine-sources-tests.txt)通過。從當時正式版只挑兩個讀取器檔案製作[隔離版本](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/reader-scoped-release.json)，[發布契約的 335 項測試](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/reader-scoped-tests.json)通過。額外測試有兩個歷史基準重建相容性失敗，在[正式基線](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/reader-base-compatibility.json)與[候選](../artifacts/operations/tw-eight-mode-20261211.9ZshEWUf/reader-scoped-extra.json)都重現。盤中沒有將候選或其他正在修改的程式發布到公網。

## 盤後：開盤來源、對帳及公網的獨立驗證

12/11 正式開盤訊號仍是 **0/8**。08:58:40 全來源原排程取得寫鎖，09:00:28 才完成。[對齊開盤前封存邊界逐筆讀日誌](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/opening-failure-groups.json)，兩個空倉模式 Factorized 與 Unit MGDA 1,000 萬各 854 次：各 **8** 次在取價前碰到來源寫鎖，09:01:27／09:01:29 各 **1** 次在模型執行碰到 CUDA 錯誤，其餘各 **845** 次在追趕訊號時被全來源啟用命令擋住，持續到 13:19:55。其他六個模式有舊倉，其中 Projection L1 另有一次來源準備失敗。來源、GPU 與財務護欄是三個失敗層，不是同一支行情 API 超時。

| 正式 checkpoint | 6053 是否進模型 | 開盤判定 |
| --- | --- | --- |
| 1 億、Multi-Basis、V8 | 是，99 欄中有三個進出口／貿易差額衍生欄位 | 保留完整來源門檻 |
| Factorized、Unit MGDA 1,000 萬、Unit MGDA 200 萬、Projection L1 | 是，14,726 欄中有三個共同欄位 | 可使用已驗證、對準本決策日的上一交易日投影。不將今晨外部請求成功視為重新生成投影的必要條件；若正式收盤版本晚於投影，須重新比對公開特徵與 BASE |
| Multi-Basis 22 | 否，24 個有序價量欄位 | 僅此精確 ABI 可用按模式的驗收；今天四個未完成收集器各有來源清單，其他 157 個仍逐一核對。資格、公司行動、資料版本與執行守門不放寬 |

[逐模式實際權重檔欄位](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/6053-checkpoints.json)及[只用 09:00 前資料的稽核](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/0900-causal-evidence.json)：08:55:25 的下載結果、08:57:21 的事件檢查、08:50:03 的兩市資格都早於決策。對齊 12/11 的投影有兩份：12/10 16:51 的版本在盤前已建，12/11 14:01 才建的版本不能用來宣稱開盤成功。這是資料證據檢查，不是當時推論或成交。

- **V8：**原 14:31:05 工作完成 12/09，14:36:08 後續輪次完成 12/10。[原發行收據及內容雜湊](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/v8-native.json)與[12/09 公網](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/public-grid-2026-12-09.json)、[12/10 公網](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/public-grid-2026-12-10.json)各自驗證該模式 09:01–13:30 有 270 個不重複且有值的點。沒有新增成交。12/09 的 0050／2330、兩日的 1 億仍缺，不能把 V8 驗收算作全表通過。
- **458 筆：**核對[原日期、部位數量與來源雜湊](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/458-source-scope.json)、原交易日委託與成交紀錄，及後續帳本中是否已有終態記錄。11/27 為 456 筆，11/30 為 2 筆；[唯讀對帳](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/458-dated-reconciliation.json)未找到新的永豐模擬成交回報。正式帳本零寫入。2646 的 1,000 股仍待認購權證據，不公布未核實報酬。
- **公網：**兩項歷史重建相容性問題已在正式基線重現，修正限定為四個檔案，[387 項隔離測試通過](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/public-admission-tests.json)。[17:05 盤後切換及雙層瀏覽器驗收](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/handoff/activation.json)；[12/02 正向控制](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/public-positive-1202.json)有 31 項通過，3 項未驗證。[同一個外部分頁](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/public-passive-refresh.json)停留 74 秒自動讀取搶先看、最新狀態、事件與持倉，零額外導覽、零 404／503。這不是交易時段新訊號發布到畫面的測速。
- **冷讀：**在不同的正式來源版本、相同的 12/03 帳本與 API 查詢、各自新程序與空的應用索引快取下測量；未清除主機 OS 快取。[原版](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/cold-prior.json)日期狀態 9.13 秒後為 404，[新版](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/cold-release.json)24.86 秒後為 200；歷史曲線 26.79 → 19.79 秒。訊號明細在兩版皆超過 145 秒，並未驗出冷讀一秒。正常有持久索引的正式公網樣本不是這項冷讀。

## 訊號服務受控交付

- [使用真實 08:55 失敗收據重測排程](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/actual-bulk-retry-policy.json)：已失敗的整批重試在 08:58:40、09:00 讓路，09:10 恢復一般排程。這不改全域資料健康、不停止官方資格及個別資料的收集，也不自行生成任何訊號。[工作區來源整合 326 項](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/source-final-qualification.txt)與[隔離正式訊號版本 111 項](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/opening-v2-tests.json)均通過。
- 舊 Discord 程序在 13:19 的八模式暖機都遇到同一個 CUDA 錯誤。新流程不是把失敗改為就緒：只在盤後、工作佇列閒置、同一程序完整失敗、候選版本固定且新的獨立程序實際完成 GPU 配置、矩陣運算與同步後，才准許只復原 Discord。切換前再次檢查 GPU、帳本、引擎與程序版本；不重啟 Windows、WSL、GPU 或當沖引擎。[435 項部署／負面案例](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/reload-gpu-final-tests.txt)通過。
- 起初偵測到公網服務由啟動中轉為就緒，部署在停止舊程序之前退回。確認[公網後繼版本沿用四個修正檔](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/stable-new-boundary.json)，再由原控制器完成。[17:46 正式切換回執](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/discord-retry-cutover.json)：Discord 版本與 Gateway 已驗收，受保護服務未變，零券商委託、零操作員帳本寫入；[獨立讀回](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/post-deploy-independent.json)確認經濟帳本指紋不變、引擎確認訊息相符。暖機當時為 `pending`，不是八模式推論就緒或 12/14 開盤已通過。
- [現行公網版本重查三個日期](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/active-public-validation.json)：12/03 全部十一條通過、切日 2.74 秒；12/09、12/10 的 V8 都仍為 270 點。兩日全表的其他缺口仍如上所列。[冷／正常快取分開的對照](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/cold-comparison.json)保留逾時樣本，不用成功樣本取代。
- [兩項部署都完成後的最後公網觀察](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/public-after-both-deployments.json)：真實瀏覽器同一文件停留 67.44 秒，自動收到狀態、事件、通知、持倉及訊號回應，沒有 404／503；盤後沒有新開盤訊號可供測量。

## 18:14 交付：八模式功能、冷讀、模擬委託

**公網讀取端已部署；整體交易服務仍需修正，不能宣稱下次開盤已驗收。** [正式版本與雙層瀏覽器回執](../artifacts/operations/tw-eight-mode-health-20261211.5FE5ttds/public-cutover/activation.json)列出精確來源、八模式，以及零券商委託、零策略帳本寫入。部署前[35 項公網檢查](../artifacts/operations/tw-eight-mode-health-20261211.5FE5ttds/public-before.json)有 33 項通過；兩項都指出同一個 1 億模式缺曲線。真實換頁、保留分頁、手機／平板／筆電／2K 與拒絕匿名存取私有功能均納入。網站能顯示「沒有訊號」不代表訊號生產成功。

1. **訊號明細**：空應用快取會為單日詢問重建約 230 GiB 的邏輯訊號檔索引，原排程亦沒有發布可供復原的檢查點。現在由既有夜間工作發布有來源指紋的獨立檢查點；發布失敗不報成功。讀取端只驗該來源世代、該日必要的分片；沒有可信證據不回假空表。原生發布已讀回 [222 日／922 個檢查點成員](../artifacts/operations/tw-eight-mode-health-20261211.5FE5ttds/native-checkpoint.json)，沒有增加交易帳本。兩輪全空應用快取、未清主機 OS 快取：[12/03 無訊號 1.23／0.37 秒；12/02 有 1,538,406 筆，4.28／3.74 秒；重讀 0.26／0.24 秒](../artifacts/operations/tw-eight-mode-health-20261211.5FE5ttds/public-closed-signal-lookup-trials.json)。兩輪均核對總數與首 10 筆內容；不是網站全程一秒。
2. **曲線正確性**：12/09～12/11 七條策略加三條基準各 270 點。六個模式日只有現金、十五個模式日是有清楚註記的沿用估值，不能當新成交。12/09 的 0050 於 09:03 才有第一個觀測價；12/10 的 2330 原本「點數正確、除息錯誤」，已調整當日買入持有等值單位。[兩個現股基準 1,620 筆逐點交叉驗算](../artifacts/operations/tw-benchmark-grid-20261211.Szh4qwgq/verified-market-valuations.json)無差異；大台的 270 個價格點不等於另行證實換倉。1 億模式的 2646 保留待核，不發布假報酬。
3. **原始開盤、官方來源與 Discord**：08:30、08:45、09:00 原始八模式發布仍未驗到；收盤搶先看有 8 模式、2,526 筆。獨立核對 6053 [官方目錄可取得、CSV 在 TLS 連線重設且無內容](../artifacts/operations/tw-native-source-health-20261211.sfx6d1pz/native-customs-6053-isolated-probe.json)；改善原觀測器錯誤歸因不是已取得新版資料。Discord Gateway 已驗證，盤後維護曾等待資料、原生暖機仍待驗。12/14 既有觀測器 07:59、08:29、08:44、08:59 預先進入頁面；定時器不等於八模式發布、成交或瀏覽器已看到新版本。
4. **只用模擬帳戶**：自 12/14 起的逐交易日授權是可嘗試當日模擬對帳，不是永久免檢。只有已安裝政策的常駐、固定版本的模擬引擎可用；錯帳、舊收據、錯日、連線無回報、不完整基線均不能當佐證。保留舊單日試行、唯一回報日誌與冪等補量。[預檢](../artifacts/operations/tw-native-source-health-20261211.sfx6d1pz/native-release-preflight.json)見 458 筆舊倉、98 筆待處理及 2 筆保留終態；[按真正執行元件驗證](../artifacts/operations/tw-native-source-health-20261211.sfx6d1pz/role-scoped-release-tests.txt)。此收據不是引擎重啟、裝機或券商盤前對帳通過。未授權實單。
5. **持續檢查**：[每分鐘功能清冊快照](../artifacts/operations/tw-eight-mode-health-20261211.5FE5ttds/operational-inventory.json)覆蓋八模式四階段、原始發布、分鐘時標、舊倉原日期、三個基準、資料來源、暖機與容量。沿用同一批資料，不為每個模式重掃帳本或再查券商。保留每分鐘心跳；修復狀態沒變不重寫、保留觀測檔只掃一遍且不刪其他檔名或連結。重測條件見[同一批 4,096 個暫存收據的交錯測量](../artifacts/operations/tw-eight-mode-health-20261211.5FE5ttds/guardian-retention-benchmark.json)。不以業務異常觸發無限重啟。

**驗收計分：部分完成。** 下列分母是所列檢查範圍內的元件數，不是全站通過率；類別重疊。0 只表示未觀測到缺陷，不代表未知項通過。[逐元件來源、版本、失敗與未驗清單](../artifacts/operations/tw-eight-mode-health-20261211.5FE5ttds/coverage.json)。

| 面板品質 | 觀測缺陷 | 說明 |
| --- | --- | --- |
| 功能完整性 | 4 / 16 | 三個早盤階段未驗到原始發布，一條策略曲線無法發布。 |
| 訊息可判讀性 | 1 / 3 | 前期搶先看與估值有揭露；[手機實際畫面](../artifacts/operations/tw-eight-mode-health-20261211.5FE5ttds/screens-final/public-390x844.png)的第一個告警仍直接顯示 BotUserError／preopen_catch_up，須另補讀者能理解的原因。 |
| 顯示與互動 | 0 / 6 | 同文件、日曆、分頁、鍵盤及四種寬度由瀏覽器核對。 |

| 數據與可靠性 | 觀測缺陷 | 說明 |
| --- | --- | --- |
| 來源可信度 | 0 / 3 | 現股基準已核；458 筆舊倉缺券商終態，不能認列。 |
| 數值正確性 | 0 / 11 | 兩現股基準獨立逐點驗算，其餘九序列未在此輪逐筆重算全部損益。 |
| 圖內一致性 | 1 / 11 | 1 億曲線仍不完整。 |
| 來源揭露 | 0 / 2 | 官方資料進度、估值與成交之區別可見。 |
| 公網／守護結果一致 | 0 / 11 | 連缺的序列也要在兩邊一致顯示缺失。 |
| 資料品質控制 | 0 / 3 | 舊參考、私有存取與沒有終態資料均不冒充成功。 |
| 結論支持 | 0 / 2 | 冷讀有兩次獨立正負對照；下一個真實開盤尚不可驗。 |

**18:16:54 公網最終讀回：**[35 項完整瀏覽器檢查](../artifacts/operations/tw-eight-mode-health-20261211.5FE5ttds/public-final.json)仍是 **33 通過、2 失敗**。兩項失敗同指 1 億在 12/11 缺全部 270 個有價分鐘；其他七模式與三基準均完整。收盤參考已更新為八模式 **2,532 筆**（上一次讀回為 2,526 筆）；在此輪驗收中沒有重新載入文件、瀏覽器錯誤或 5xx。全年訊號頁的瀏覽器操作仍花 **22.93 秒**，不能以已修的單日冷讀宣稱全年查詢也快。守護收據整理的交錯測量中位數為 **115.94→40.08 毫秒**。最新 WSL 容量實測可用約 **3.76%**，低於 5% 保留線，本次沒有為此刪資料。

永豐原生候選另通過[重啟交握](../artifacts/operations/tw-native-source-health-20261211.sfx6d1pz/staged-restart-tests.txt)及[晚到回報與安全測試](../artifacts/operations/tw-native-source-health-20261211.sfx6d1pz/staged-late-and-safety-tests.txt)：跨日收到原委託回報的測例中，2,000 股只替換紙上補量，總數維持 3,000 股。這不是券商已回報的證明；八模式每日試行政策與對帳／裝機是不同的授權和事實。

## 19:35 受控重啟：12/14 起的永豐模擬每日盤前核准

只重啟當沖模擬引擎一次，沒有換模型或帳本。使用原先核准的八模式版本 `20261211T100940Z-c8f9c1704a08`。舊引擎運行時先用獨立程序還原八模式，再驗完六份日誌的**邏輯原始位元組**，不是對稀疏檔洞或樣本做雜湊。第一次嘗試長時間鎖定單一運行中提交曾被拒：其間估值更新時間已前進。未用鬆綁時鐘或跳過正式審核處理；經濟指紋、原成交和委託與先前收據吻合後，在舊程序實際停止的提交再用候選重新還原，重啟後於禁止執行期間重新核完六個前綴。

| 證據 | 盤後結果 |
| --- | --- |
| [切換前數量、金額及原始成交](../artifacts/operations/tw-broker-daily-cutover-20261211.REo9Tp5q/before-stop-independent.json) | 458 筆非零舊倉、98 筆待處理、另 2 筆已終態而保留。逐模式權益、已實現及未實現損益與委託內容一致；不沖銷，不改 2646 待核。 |
| [正式停機與受控切換](../artifacts/operations/tw-broker-daily-cutover-20261211.REo9Tp5q/engine-deployment.json) | 停在提交 **825630**。新引擎提交 **825631**，八模式所有值（含原時鐘）完整保留；六份日誌前綴核實。Gateway ACK 一致，網站、Discord 與期貨等受保護服務未重啟。19:35:39 放行。 |
| [控制器以外再次讀回](../artifacts/operations/tw-broker-daily-cutover-20261211.REo9Tp5q/independent-final.json) | 19:36:56 本機與匿名公網瀏覽器同為提交 **825635**。八模式各自的總權益、已實現與未實現損益一致；再次串流驗證原成交內容。模擬券商日誌的送單路由、取消、意圖及成交回報均無新增。 |
| [四階段排程實際狀態](../artifacts/operations/tw-broker-daily-cutover-20261211.REo9Tp5q/schedule.json) | 12/14 台北時間：07:59 預開頁驗 08:00 換日，08:29 驗 08:30 盤前，08:44 驗 08:45 期貨參考；08:58:30 追蹤交易畫面、08:59 預開頁驗 09:00 現股。另在 09:10:15 只讀原永豐模擬回報，09:19 關聯四階段、逐模式成交與公網顯示。兩項新增工作均無網路、無下單權；既有觀測器才接公網。 |

12/14 起，每個官方交易日的 **08:30（含）至 08:59（不含）** 都需重新通過模擬帳戶、既有連線、回報基線、未決委託與庫存檢查。不能拿舊的收據跨日送單；錯過時段只能恢復當日已通過的場次。這是模擬權限，未打開任何實單環境。盤前參考沒有成交意義；真實開盤的「永豐 StockDeal → 螢幕可見」要同一訊號、已入帳股數、受監控的同一文件與可信時鐘。紙上補量、ACK、晚到未入帳、零目標及未量到均有各自狀態。

驗收時，普通 Python HTTP 客戶端曾回 403；匿名 Chromium 公開頁與同頁 API 則成功。不因非瀏覽器無法取得回應而修改公網安全規則。[盤後診斷瀏覽器](../artifacts/operations/tw-broker-daily-cutover-20261211.REo9Tp5q/public-after-restart.json)未換頁，但八模式都沒有 12/11 原始開盤訊號識別碼可供觀察，故未宣稱量到成交顯示。[12/11 負面實測及缺段分類](../artifacts/operations/tw-broker-daily-cutover-20261211.REo9Tp5q/1211-triage-rehearsal.json)只通過換日，不補造其他三階段結果。週一的真實結果尚未發生。
