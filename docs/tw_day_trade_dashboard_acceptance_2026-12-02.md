# 當沖面板：功能清冊、事故與可重跑的驗收（2026-12-02）

範圍是 `/tw-day-trade/` 與餵養這個頁面的正式服務。八個正式策略採模擬執行，公開頁唯讀。以下四件事不可互相代替：可操作的網頁、原時間發布的訊號、帳本承認的模擬成交、可追溯的逐分鐘估值。本文不授權真實委託或變更交易規則。

## 完整入口清冊

編號對應 [公網瀏覽器驗收](../scripts/verify_tw_day_trade_dashboard_functions.py)；每個檢查保留狀態、耗時、回傳明細及可取得的瀏覽器網路計時。使用「未觀測」代表欠證，不是通過。

| 訪客能做什麼 | 要證明的事；測試編號 | 故障先找誰 |
| --- | --- | --- |
| 開站、切頁內章節、看時鐘、新鮮度、警示、8 張模式卡、目前是否只模擬 | 可達、模式身分與實際資產版本，非單看首頁 200；01、01b、02、03 | 公網入口、dashboard reader、靜態檔版本 |
| 搶先看、展開分頁、前次收盤與 08:30 參考、08:45 期貨參考、正式開盤版本 | 核對日期、模式與階段；04、05、06。08:30、09:00、收盤的準時性另按原排程瀏覽器收據；08:45 不包含在這三份證明內 | 官方資料與模型準備、原發布者、各階段觀察器 |
| 查看最新模擬持倉、模式狀態及最近事件，不刷新亦可更新 | 原位更新與原始提交識別，不能把訊號當成交；07、15、22 | 模擬引擎、已提交版本、通知及公網 reader |
| 執行進度、模式延遲、開盤稽核、盤前進度、交易日摘要、執行時鐘 | 所選日期與顯示範圍正確；02、17，再看今日原生收據；渲染有數字不證明一秒達標 | 排程、來源、模型、帳本與觀察器 |
| 八條策略分鐘曲線、0050／2330／大台無限轉倉、圖例開關、期間報酬、全年與單日 | 08、08b、08c、09、17、18：每條分開驗 09:01～13:30 的 270 個唯一有數值分鐘；昨收／09:00 不佔其中一點。估值不是賣出，選期僅重設報酬百分比 | 原分鐘 owner、TPEx／TWSE／TAIFEX 收據、財務錨點與圖表讀取模型 |
| 完整訊號與修訂、模擬成交、單檔詳細特徵、鍵盤選取 | 09b、10、13、16：正向測試另選確有資料的歷史日；歷史正例不能冒充今日成交 | 分日訊號索引、特徵來源、瀏覽器 |
| 持倉生命週期、進出場、TP／SL、尾盤沖銷階段、已實現與未實現、成交／撤換事件 | 11、12、14；頁面筆數和資料日期與原提交一致。正確顯示零成交是功能正常；不代表交易已完成 | 正式模擬帳本、委託回報、持倉與事件讀取模型 |
| 起迄日、跟隨最新、今年至今、模式／標的／狀態／修訂篩選、清除、載入更多 | 14～18b；換版與更新要保留已展開的頁，不能把前後兩個帳本版本拼在一起 | 分頁與版本鍵、年度分片、前端狀態 |
| 官方各來源／特徵、更新日期進度、價格來源與完整官方日資料 | 19；頁面有清冊 ≠ 所有來源已驗收，另核對原生取得與套用版本 | 原下載器、公告事件、收盤衍生特徵 |
| 手機、平板、筆電、2K 尺寸；匿名與受限研究入口 | 20、21、22；390／768／1366／2560 CSS px、無整頁水平捲動；受限路徑應明確拒絕、不可快取。HTTP 5xx 不是已證實的權限洩漏，也不是預期拒絕 | 同一份 CSS、入口代理與公開權限政策 |

## 今天的驗證與故障分工

- **原交易時鐘：** 08:30 和收盤 8/8；09:00 原窗口僅 Factorized、Unit MGDA 1,000 萬（2/8），有三筆訊號端點 503，整組同頁驗收不通過。08:45 個股期貨參考未取得八模式的當日原生參考或原時點同頁證明。晚上的重測不能改寫這些結果。
- **執行與會計：** 11/27 有 456 個舊部位（1 億 440、Multi-Basis 9、多基底22 1、V8 6）；11/30 的 200 萬與 Projection L1 各 1。兩日官方收盤價齊備，原對帳工具已建出 456＋1＋1 筆候選，兩個 11/30 模式分開驗研究成本。無當時終態回報即不能把候選列為成交，也不能偷偷放行下一交易日。今日 Unit MGDA 公網另明列有未成交數量，不是已下真實單。
- **分鐘估值與歷史：** 第一輪公網 5/8 策略完整；1 億、200 萬、Projection L1 各缺 270 個點。原修復收據分別指向公司行動，以及不在已接受財務提交內的期初錨點；應處理原帳務世代，不是再下載同一份價格。其他策略已有點，部分為明標前期持倉估值。0050、2330 有完整區間；大台初測 0/270，但是原 TX 合約有 300 個當日分鐘，屬於發布路徑問題。跨日原生端點與今日圖表是不同稽核。
- **取得、計算、Discord：** 原資料掃描曾為 161/161、0 探測失敗、10 個變更未套用。CBC 匯率原件已有，但衍生輸入當時仍引前版；容量尚在採樣不應升級為致命錯誤。原下載器重新建置。不以維護工作等待鎖推論 Discord Gateway 中斷；完整快取、Gateway 心跳、下一場開盤各有不同驗收。
- **公網可用性與延遲：** 兩輪 33 項原始正例和負例都保留。歷史訊號第一輪 TTFB 43.96 秒；第二輪同日首讀約 2.81 秒，已是不同快取狀態，不是正式冷啟動加速證明。第二輪受限路徑檢查曾不符；另輪六條匿名路徑均回 403 且 no-store。不可用後一次成功刪掉前一次異常。曾出現自動重啟、兩個隔離下載維護工作錯誤及磁碟預警；不是八個策略在同一時刻全部停機。

## 盤後修復與獨立讀回

17:40:28 官方 12/02 收盤衍生驗收已通過，並非所有原料仍缺。兩檔公司行動為 00984D、00986B；200 萬及 L1 均持有 3691，錨點屬重啟前引擎，尚須核對新舊世代連續性。[458 筆二次核對](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/candidate-crosscheck.json) 逐原件 SHA、原日標的與價格、唯一部位鍵均相符；沒有券商終態證明，未套用。

冷明細修正依實體行區間讀取，11/27 的 100 筆只須讀 2,469,778 列中的 10,162 列區間。[相同條件應用測時](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/signal-window-new2.json) 兩輪完整輸出由 1.306～1.872 秒降至 1.118～1.729 秒，公開結果雜湊一致。正式 reader 仍須兩次同版本冷啟動公網流程驗收，不能用已熱的 HTTP 回應代替。另見 [17:34 時點分項稽核](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/coverage.md)。

- 17:50 大台基準沿原 owner 通過切換，[正式收據](../artifacts/operations/tw_day_trade_minute_curves/tx_chart_recovery/2026-12-02.json)確認未寫策略帳本、未發委託。18:04 [真實公網單頁讀回](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/public-curves-before-stocks.json) 有 270 個有效日盤時點、236 種大台報酬。0050、2330 原本雖有時點卻是平線；第一次值修正後，兩者分別顯示 54、13 種值。這一版尚不能證明 0050 開盤最前面兩點的因果正確。
- [FinMind 原下載器逐筆與 K 棒互證](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/benchmark-minute-witness.json)：全市場原件各 1,872,032 及 211,097 列。0050 首筆 09:02:00.517394，有記錄 264 分鐘；2330 首筆 09:00:01.543269，有記錄 266 分鐘。有成交記錄的分鐘兩來源收價逐筆重建完全相符。兩者 13:26～13:29、0050 另有 09:01／09:02，兩表皆無正量，不能補造成交。0050 前收 97.90、當日首筆 100，後者不能倒填到 09:01。交易時間、資料下載時間、回補發布時間不可混寫。
- [現金權益原件核對](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/carried-actions-source.json)：同為 12/01 除息，00984D 為每股 0.085 元、12/23 付款；00986B 為每股 0.02 元、12/24 付款。這段期間沒有這兩檔的換股紀錄。先要核對原日是否仍有部位；不能一面把 11/27 認作平倉，一面再領取 12/01 權益。
- 原掃描器會在逾 10 分鐘的衍生工作中停止來源觀測。修正版把衍生工作限為單一背景執行，原掃描繼續，舊工作不能清掉新世代的待辦。相關四個測試套件 231 項通過；正在跑的舊 scanner 尚未切換，不把 17:40 的成功冒充新版實測。
- **最終股票基準讀回**：18:14:48 [正式基準切換收據](../artifacts/operations/tw_day_trade_minute_curves/stock_chart_recovery/2026-12-02.json) 的 SHA 為 `cf6ca17016812ef708c6646b4a3118360e8734f8ede85e094da3294328d71615`。0050 在第一個已完成的有量棒 09:03 以前用昨收 97.90，2330 在 09:00 用昨收 2,280，之後用各自有來源的分鐘收價。保留官方實開 100／2,340，不倒填。18:15 [公網真實瀏覽器](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/public-curves-final.json) 同頁讀到新版本 `8e99fedb9e587f88`：三條基準都是完整的 270 個日盤分鐘，該次無 API 5xx；三條缺少的策略曲線仍如實缺少。基準兩組回歸測試 147 項通過。
- **服務未清零**：[18:15 服務問題總表](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/service-register-final.json) 保留未通過的原時段、財務端點、來源更新和 Discord 盤後維護。另兩個隔離服務分別是 `stockagent-registered-data-backfill`（OOM）和 `stockagent-registered-data-daily`（exit 1，含非當沖資料群組）；不把它們算成 Discord Gateway 故障。新守護、夜間、瀏覽器驗收的[聚焦測試 155 項通過](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/acceptance-final-all.log)，不是全庫測試。

## 自動檢查與重跑

1. [守護程式](../scripts/check_tw_day_trade_unattended_health.py) 平日逐分鐘檢查；週末降頻，亦監控既有夜間驗收 timer。已成功的公網樣本至多重用五分鐘並保留原始時間；非新觀測不得重算。它不下單、不把舊倉自行改成平倉。缺點按策略和三條基準**分別**回報；零報酬有效，空值、布林和非有限數不算點。
2. [既有夜間驗收](../scripts/audit_public_tw_dashboard_nightly.py) 21:45 跑原公網 33 個互動檢查。即使完成日來源未好也留下 UI 結果，另核對新鮮的同日原生階段收據、訊號提交、270 點、盤後會計、來源與 Discord 維護。保留瀏覽器逐項收據及逐日 `*.session.json`；`last_ui_verified.json` 不代表整日服務成功。看 `latest.json` 的 `scope`，舊格式不是新版證明。
3. 要立即重跑，從專案根目錄執行。替換交易日及**已知可分頁**的歷史對照日；這是匿名讀取，切勿以此發送委託：

   ```bash
   source scripts/runtime_env.sh
   run_fintech_python -B scripts/verify_tw_day_trade_dashboard_functions.py \
     --url https://penguin72487.dpdns.org/tw-day-trade/ --mode-count 8 \
     --expect-phase close --expect-preview 2026-12-02 --detail-control-date 2026-11-27 \
     --annual --verify-assets --require-complete --output /tmp/tw-dashboard-public-check.json
   ```

另外，夜間驗收會讀原生 08:45 可追溯期貨首筆與每個模式的已提交參考：[12/02 原生結果](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/native-0845.json) 沒有有效行情截面，8 個模式皆未取得可證實的該階段發布；它不冒充 08:45 原分頁顯示時間。收盤後守護若發現兩支股票基準整條不動，會核對當天官方有成交量的開收盤；不一致標記須查分鐘來源，資料未齊標記未驗。不把原本就不動的線誤判為錯誤，也不以每日兩個價格取代整日分鐘。

完整證據：[公網初測](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/public-functions.json)、[公網重測](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/public-recheck.json)、[按服務／市場／錯誤碼列出的公開告警](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/public-operational-issues.json)、[原生業務核對](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/business-before.json)、[受限路徑獨立複測](../artifacts/operations/tw-dashboard-full-review-20261202.KhaOO2TA/denials.json)。操作工作目錄為私有現場證據，未收錄到 Git 或公開頁。

## 19 時後的正式修復與未解項目

| 對象 | 已完成／仍缺的證據 |
| --- | --- |
| 200 萬、Projection L1 | 證明 11/30 的帳本決策字節位於當前委託／成交／事件帳本的原始位置，且後綴無該模式交易、當前經濟狀態相同。[逐 journal 核對](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/original-lineage.json)。12/02 各 270 點已由正式維護排程發布；各有 31 分鐘延用估值。公網從 5/8 升為 7/8，沒有改交易、持倉或原發布時間。 |
| 1 億 | 12/01 的 270 點均已加上 770 元**應收**：2,000 × 0.085、30,000 × 0.02；付款日分別為 12/23、12/24。11/30 的[交易所原件及版本](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/pre-ex-date-source.json)已有兩筆條款，[發布收據](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/published-cash-1201-192204/chart-publication.json)沒有把它當已付現金。12/02 的 16 檔均有官方正成交量，但本機當日 FinMind 全市場 K 棒與逐筆均無可用行，不證明沒有交易。[16 檔逐一原件核對](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/inventory-16.json)、[FinLab 原排程狀態](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/finlab-16-status.json)。 |
| 原分鐘下載器 | 14:45 正常讓出夜盤所需連線時，2,782 檔只完成了 2,030 檔的本輪報告。原生全市場工作現先排已持有的股票，保留全部標的、原索引、原配額和停機時間；不讀到新鮮可信的持倉就沿用原序。用正式最新持倉＋本機 2,658 檔存量實測，優先排 412 檔、含全部 16 個缺口，[樣本](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/minute-priority-real-book.json)不等於已重新取得來源。 |
| 08:45、生產者和公網觀察 | 當班凍結引擎無期貨截面生產者。新 08:32／08:46 原生檢查與 08:44 公網觀察器已排定：只接受 08:45:08 封存後、與正確交易日及實際期貨輸入數量一致的八份參考和同頁畫面；盤前舊訊號或非執行試算不算。保留 5xx 後恢復的兩種證據，夜間不以最後 HTTP 200 算全程通過。[四個公網時鐘](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/armed-phases.txt)。新增觀測不能補回當天原現場。 |
| 官方 161 個來源、Discord | [正式切換與新一輪讀回](../artifacts/operations/tw-source-flight-20261202.EVzWcJE6/README.md)：衍生工作及等來源鎖不再停止觀測，舊完成通知不會清掉新版本。161/161、零探測失敗，19:25 確有清空；若稍後再發布，待辦可以重新增加。Discord 搶先看快取 8/8，盤後正式歷史 6/8；Factorized 等待、V8 執行中。凍結的唯讀 Python 檔被當成可執行檔，四模式 08:30～09:01 共出現 1,197 次 PermissionError。已在精確單檔候選改為同一 Python 解譯器呼叫；[正式部署最終預檢](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/discord-exact-activation.json)因 Discord 有未完成工作而拒絕，並未重啟。 |
| 原未平倉、隔離背景工作 | 458 筆價格候選仍非券商成交，不因曲線修復自動平倉。隔離的 registered-data-backfill 遭 WSL 全域 OOM；registered-data-daily 有六組非台股開盤來源失敗。兩者不能算成 Gateway 中斷，亦未為清除告警而重啟。 |

公網一輪操作涵蓋 33 項；[本輪起始操作](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/public-before.json)、[發布後逐分鐘公網核對](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/interim-grid.json)、[正式服務狀態及剩餘故障](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/services-final.json)。這些檢查分別回答操作、顯示、資料、執行是否成功；不同時間與層級不相互替代。

19:33 [最終公網瀏覽器](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/public-final.json)在同一分頁完成檢查：32/33 通過，剩餘一項為 12/02 所有策略曲線完整性（一億模式缺 270 個有效分鐘）。[分項檢查表](../artifacts/operations/tw-dashboard-remaining-20261202.HrTNPHb0/coverage.md)的分母是該範圍功能，不是全系統無錯率。次日 08:30／08:45／09:00 由原排程觀察，未來的結果不預填。
