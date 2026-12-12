# 12/12 台股當沖八模式檢查

台北時間，週六。查核交易日為 12/11。[正式站讀回](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/public-after-restore.json) 33/35 通過，跨 67 個已回應請求（63 個 200、4 個 304），同一頁未重載。兩項未過分別是策略全覆蓋與收盤每分鐘完整性，都是 1 億模式的同一個缺口。8/8、2,537 筆是收盤參考，不是 09:00 的執行；12/11 原生開盤未登帳，不能事後變成成功。

| 模式 | 12/11 公網估值點 | 仍待對帳的原日持倉 | 6053 輸入 |
| --- | ---: | --- | --- |
| 1 億 | 0 | 11/27，440 筆（含 2646 一筆） | 有 |
| Factorized | 270 | 無，已核對現金估值 | 有，既有投影須另驗 |
| Multi-Basis | 270 | 11/27，9 筆 | 有 |
| 多基底 22 | 270 | 11/27，1 筆 | 無 |
| Unit MGDA 1,000 萬 | 270 | 無，已核對現金估值 | 有，既有投影須另驗 |
| Unit MGDA 200 萬 | 270 | 11/30，1 筆 | 有，既有投影須另驗 |
| Projection L1 | 270 | 11/30，1 筆 | 有，既有投影須另驗 |
| V8 | 270 | 11/27，6 筆 | 有 |

0050、2330、大台連續轉倉各 270 點。[監測清單](../artifacts/operations/tw_day_trade_guardian/runs/20261212T102539433274.json) 將服務故障、原交易日舊倉、估值證據與暖機分列。原下載器監測的 161 項中，關務署 [6053](https://data.gov.tw/dataset/6053) CSV 連線重設。不能以目錄快取、較低精度的月報或其他時期的訊號冒充原始輸入。依[逐模型欄位](../artifacts/operations/tw-opening-dependencies-20261211.q6keO28w/6053-checkpoints.json)判斷關聯，仍需核對實際使用版本。OpenBB 封存另有告警，與當沖取價隔離。

## 已驗證的邊界

- [Discord 程式切換](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/discord-cutover.json)只驗程式及 ACK，沒有切換執行器。[切換前](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/compare-before.json)和[切換後](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/compare-after.json)的財務狀態、原始日誌與委託逐一比較相同。舊重啟清單按狀態字串分類為待處理 98、保留終態 2；完整事件核對後為 99、1，沒有多出委託。原生盤後維護已完成，盤前暖機仍待驗。[工作者後續修正](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/worker-qualified-tests.json) 470 項通過，未二次切換。
- [D 獨立還原](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/D-verified.tL9hVPBV/restored.json) 184,711 檔、282,288,892,765 邏輯位元組；只回收暫存樹，保留 D 備份。[原日核對](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/D-joined.json)將 826965 的還原內容與 827051 的財務內容比對，六模式原日各 270 點，457 筆是紙上結算試算，非成交。2646 的認購權缺少處分證據，保留 1,000 股，不推算獲利、不切換正式帳本。版本若再次變動，必須重驗。
- [清冊](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/marks.json)只允許前次已提交且全額一致的 270 點現金估值跳過估值重建；執行缺口不刪。10:15 原排程實際只處理六模式。Projection L1 在舊心跳失配後，改在尋找原決策後再次核對同引擎、完整日誌與經濟內容。[重新驗算](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/L1-witness/retained_carry_minute_curve.json)共 270 點、0 委託、0 成交，未寫回正式帳本。

## 前端與讀取效能

- 原監測器遇到超過 2 MiB 的持倉回應，即使 HTTP 200 仍會中止。全量持倉與發布訊號另設 16 MiB 解碼上限，拒絕截斷、串接與超限資料，解碼後仍驗內容。持倉 2,258,059 bytes 壓縮後約 156 kB。這是監測器的節省，不代表畫面延遲等幅下降。
- [高負載公網樣本](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/final.json)中 11/27 單日訊號首位元 25.069 秒，應用 24.846 秒、建置 1.057 秒、同鍵等待 0.002 毫秒；剩下約 23.790 秒尚未精確歸因。當時同時觀測到起訖日期間的中間請求；不能認定這是唯一原因。另一次在還原完成後公網讀完整回應 2.293 秒。負載不同，不能當作新版已改善的對照。
- 同一來源、同一回應雜湊，466,690 筆取第一頁 100 筆。獨立程序交錯 [A1](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/A1.json)、[B1](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/B1.json)、[B2](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/B2.json)、[A2](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/A2.json)。分片校驗並行後平均 30.56 → 26.87 秒。每版兩次，非服務保證，不代表一秒目標達成。
- [前端連正式 API](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/detail-retry.json) 27/29，訊號、持倉、事件各由 100 增至 300 筆，390、768、1366、2560 px 未溢出。兩項缺曲線仍失敗。[含 UI 的固定版本](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/dashboard-reviewed-tests.json) 338 項通過，[八模式預檢](../artifacts/operations/tw-dashboard-continuity-20261212.QkifZgt1/dashboard-preflight/preflight.json)不等同部署，07:00–14:00 仍在保護時段。

12/14 08:00 是換日、08:30 盤前參考、08:45 期貨參考、09:00 開盤。原排程提前啟動瀏覽器觀測。需同頁、逐模式、逐階段補驗。不得用本次週六的靜態讀回取代。

## 12/12 午前複核：五模式與 1 億帳戶分離

1. [分批清單](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/five.json)以原日及完整帳戶為界，從原 458 筆重新核對持倉、已登記終態、官方來源、帳本提交及 D 還原。11/27 Multi-Basis 9、多基底 22 1、V8 6；11/30 Unit MGDA 200 萬和 Projection L1 各 1。重算費用與研究成本，不將事後紙上結算當作交易所成交。[私有演練](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/rehearsal.json)驗五組各 270 點與[原生重啟讀回](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/native-rehearsal.json)，不代表已套用。批次餘倉是 0，不等於整本為 0：保留 1 億模式的全部 440 筆（含 2646 1,000 股），其他未選帳戶也要完整比對。
2. [正式站](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/baseline-public.json) 33/35，兩項未過都指 1 億 12/11 的 0/270。全年訊號 HTTP 200，8,101 ms，其中應用 7,856 ms。另以[正式帳本夾讀公網](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/before-inventory.json)核對 458 筆，耗時 17.77 秒；另[三次 HTTPS](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/edge-before.json) 1.68–1.77 秒，無法據此排除慢尾。
3. 相同訊號與官方價格來源、相同回應雜湊，全年 466,690 筆取首 100 筆，獨立程序交錯 [A7](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/A7.json) → [E7](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/E7.json) → [E8](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/E8.json) → [A8](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/A8.json)。首次讀取平均 20.82 → 18.30 秒，組頁 3.72 → 1.35 秒。每版兩次，非 P95，也非清空 OS 快取。淘汰加開併發讀取小分片的變體；最終候選[跨日與錯誤列號等 339 項](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/bounded-release-parity-tests.json)通過。
4. [6053 原始檔與下載器正式讀回](../artifacts/operations/tw-five-check-20261212.FoChp2Nu/customs-canonical-before.json)：保留的舊單檔不可代表目前代次。正式 reader 的 756 筆是多版累積；以原檔 SHA 對應其中 153 個月，年度、月份與三個金額欄位全符，最新僅 2026-09。事件中的 304 不是本輪失敗的 HTTP 狀態。當天目錄與資源錯誤分開記錄；讀回相符不代表來源已追上，也不等同開盤授權。

### 已排程，非通過證明

本次操作目錄：`artifacts/operations/tw-five-check-20261212.FoChp2Nu`。12/12 一次性 systemd 排程使用台北時間，重開機會失效；重新接手先確認計時器、啟動狀態、收據及版本，不重複執行。

- 14:00:15 切換讀取端（12/03 有完整點數的控制日，失敗回復舊讀取端）；14:10:20 切換原來源觀測器；14:14:20、14:18:45 讀回公網持倉和 12/11 全功能，原始結果分別見 `edge-after.json`、`post-public.json`。14:40:05 核對 `customs-canonical-after.json`。
- 14:32:15 原帳本重新預檢，只有完全符合時才停止模擬寫入者、重建私有候選、獨立讀回並交換。查 `cutover/status.json`、`blocked.json`、`after-inventory.json`。以重啟後原生確認及 16:22 公網讀回為準。15:50:10 獨立啟動 Discord 限時非發布暖機，`warm-evidence.json` 需當次八模式權重、常駐模型與新 ACK。
- 12/14 07:59、08:29、08:44、08:59 的原生觀測計時器已啟用。原始證據在 `artifacts/operations/tw_signal_phase_observer/2026-12-14`，另排 09:18:30 唯讀彙整，需八模式逐項、版本一致、同分頁、可核實的 HTTP 成功證據。若缺收據，不能以補跑取代真開盤。
