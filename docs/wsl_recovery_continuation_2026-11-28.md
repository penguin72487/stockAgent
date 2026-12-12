# 11/28：E 空間、D 獨立讀回、分鐘清冊與公網開盤讀取

時間為台北時間。承接[固定帳本世代與還原](wsl_fixed_paper_restore_and_monitor_2026-11-28.md)。這一輪沒有改寫原始行情、正式帳本、持倉或成交，沒有發送券商委託。各項證據屬於不同的驗收邊界。

## 磁碟和固定帳本

- E 上只回收 11/15 一個確定是合成效能試驗的工作副本，不是原始資料、種子或原生備援。原清理器過了掛載、程序／設定／服務、硬連結、pin 和不變乾跑驗收。先保存全部 **5 檔／1,173,507,179 B**，從約 **232.61 MB** 的私有封存逐件解碼並核對 SHA，再移除原 E 副本；E ext4 當下實測可用增加 **1,173,409,792 B**。見 [E 實際清理收據](../artifacts/operations/wsl-recovery-continuation-20261128.4E4ZYx/e-trial-release-proof.json)；可從 `retained-failed-native-trial` 還原這五檔。
- 固定提交 `580887` 原先在 C 的獨立引擎讀回核對到八模式完整值及 456 筆模擬部位。此輪同一 ZIP、清單、擷取及還原收據經原有 private D CAS 安裝，來源和 D 的裝置獨立。封存 SHA-256 固定為 `1cb21f94ca32b1594b2d6227cfb9138c08917877805535c579846a2c9dfd44d4`。18:06:26 從實體 D 完成 **168,313 檔／32,492,996,462 儲存 B／254,029,721,597 邏輯 B** 的逐成員原值 SHA 驗讀。這份 [D 獨立讀回收據](../artifacts/operations/wsl-recovery-continuation-20261128.4E4ZYx/fixed-d-accepted.json) 另計，不拿裝置掛載、CAS 頭或 C 的成功代替；未重拍更晚世代。
- D 私有 CAS 的外部整件物件安裝會先在 E 建約 6.7 GB 暫存；原先只算控制資料的預檢低估了此處。此暫存在 D 安裝完成後已消失；已將重跑預檢修為明確計入整份封存，已有確定 D 頭的純讀回則不再要求這筆 E 暫存。磁碟即時可用值仍會隨其他工作變動，不將暫存的生成或消失算成釋放使用者資料。
- 五個未套用候選共 610,234 檔，最後連結的配置量約 310.53 GB；仍有不同內容／不完整複製，固定正式帳本的可還原性不能證明這五份本身可復原。其原離線 owner 的新未封存來源仍先按邏輯大小做空間預約，最大單候選 242.44 GB，已超過 E 可用範圍；仍保留全部，不放寬空間或還原門檻。五候選可歸因的 WSL C 和 Windows C 釋放均為 **0 B**。17:54:14 Windows 原生 C 可用 **82,720,358,400 B**；主 WSL VHDX 實配 **3,089,433,100,288 B**，未壓縮或停止 WSL。

## 分鐘清冊

固定每日和盤中的 logger head 由原下載器鎖保護。發佈器驗證指定日誌的名稱及 inode，固定只讀進度索引和有效尾段；歷史清單掃描只用於一次性登錄／明示診斷。無有效頭時顯示 unavailable，不回頭走歷史全掃。以原有 systemd 30 秒計時器上線，相關測試 **123 passed**。

初段的獨立讀回批次在切換邊界後有七輪新發布，間隔約 **28.39～31.59 秒**（不把剛開始前一輪算成新版）。長測以 durable source barrier 真的前進、零 source errors 且兩個來源游標可核對為成功條件。之前 `service_state_and_runtime_progress` 最慢 **29.08 秒**；新版截至 18:00 的最大 **171.98 ms**、中位約 **53 ms**，日期欄位重讀 **0**。這不是說整個分鐘清冊達到硬性 30 秒：同段 **45 輪新來源、4 輪沿用**，最長新版本間隔約 **292 秒**。17:43～17:46 的原生服務日誌明示來源觀測 socket 逾時，仍保留舊清冊；另有總 worker 執行超過 30 秒的觀測。下一步需將廣域觀測及狀態工作和分鐘發布路徑隔離，或獨立證明負載調度的門檻，不能靠重新標時間。見[正式連測](../artifacts/operations/wsl-recovery-continuation-20261128.4E4ZYx/monitor-native-cadence.json)。

切換後第二次獨立讀回 18:03:22～18:06:52 全部 **8 輪有效**，沒有沿用舊版，七個間隔 **26.35～31.75 秒**，來源至正式發布 **2.10～6.14 秒**。18:09 的完整窗共 63 輪新來源和 4 輪沿用，不因此改寫早段的高負載失敗。見[連續八輪批次](../artifacts/operations/wsl-recovery-continuation-20261128.4E4ZYx/native-continuous-readback.diu3ew/formal-cycles.accepted.json)。

## 盤後來源和 Discord

11/27 TWSE／TPEx 官方收盤已到，修正前衍生特徵停在 11/26。原容量預估一次保留約 **39.4 GB** 整表，再加 64 GiB 安全線；先前代 149 個分區的整體實際編碼大小為 **905,038,570 B**。新版給正式 incremental-auto 工作者先驗證最低 headroom，沿既有 filesystem/native Windows reserve 按實際寫入分段保留，保留總寫入上限、資料源互鎖、類型讀回及舊參照。原有未消費來源證明也在同一個 Polars／原讀取依賴雜湊下重新核對，不能由變更商品目錄推論每列特徵都改變。相關正式 checkout 回歸 **159 passed**。

18:10:12 原 FinLab 派生和官方盤後驗收已完成 **11/27 `ok`**：版號更動後首次完整計算 **846.17 秒**（個股階段 629.56 秒），物理寫入僅 **3 個分區、20,178,131 B**，重用 **146 個分區**；累計寫入額度扣帳 **22,806,528 B**。沒有用快取命中代替來源驗收。見[正式盤後收據](../artifacts/data_refresh/tw_public/completed_session/latest.json)（會依日推進）。Discord Gateway 保持原 PID；原維護 worker 接受這份來源的結果必須另外驗收，不把 Gateway 或盤後來源成功當成八模式維護已完成。18:03 guardian 仍告警 C WSL 可用約 **3.45%**，低於 5% 開盤護欄。

Discord 18:11 實際重試仍把四個普通模式列為 `completed_session_not_ready`，另四個等 `factorized_projection_in_progress`。首因是舊 Discord 閘門只認整批公告，沒有讀懂本次正式盤後採用的 TWSE／TPEx 股票事件。已讓正式 finalizer 和 Discord 共用兩來源資格驗證，Discord 並核對已發布的正式收據、兩個 `observed_version == applied_version` 及資料根 inode；來源改版未驗收不放行。[固定原生版本對照](../artifacts/operations/wsl-recovery-continuation-20261128.4E4ZYx/discord-close-native-ab.json)在同一份正式盤後上，舊版兩道為 `false`，新版均 `true`。229 個 Discord 與 38 個 finalizer/盤後相關測試通過；沒有下單、沒有模型推論參與這次 A/B，也不代表維護段已產出八模式新成果。

18:21:00 [Discord 受控部署](../artifacts/operations/wsl-recovery-continuation-20261128.4E4ZYx/discord-stock-close-cutover.json)通過 `accepted_code_admission_only`：Gateway 已連線，載入固定碼、引擎確認及帳本前綴查核完成；沒有重新啟動當沖引擎或操作帳本。原重試器已看到可信的盤後依賴；原 FinLab/Factorized 工作者仍在建置，原生 GPU 暖機及八模式盤後維護尚待獨立成功收據。

## 公網及 11/30

- 11/27 開盤原生驗收有 `PaperReadChanged`。讀取修正版保留上一個已驗同 scope 的曲線、即時事件改為有已驗版本時不反覆讀忙碌舊日誌、即時持倉等待實際 ACK 變更；冷啟動缺證照常阻擋。保留回應標示 `X-StockAgent-Paper-View: retained`，不更新原時間或 ETag 驗收；下一版必須讀有效 durable ACK。
- 第一次公網切換觸發上一代 pinned journal 的匯入相容錯誤，原有發生的 502 保留在日誌；已回退。修正後先用**完整固定公網 namespace**實際匯入，再由原控制鎖只切 gateway、保持當沖引擎和 Discord Gateway PID。正式本機三條路由 200、八 mode；公網 Chromium 14 個 API 回應為 **11 個 200、3 個 304**、無前端錯誤，訊號與曲線在 **3.55 秒**就緒。週末公網實測四個模式有當日所選畫面資料，不是八模式新開盤發布驗收。見[公網讀回](../artifacts/operations/wsl-recovery-continuation-20261128.4E4ZYx/public-after-reader-cutover.json)。
- 11/30 原排程：08:29 掛上 08:30 盤前觀測，08:58:30 公網 Chromium，08:59 掛上 09:00 開盤觀測至 09:16，13:29 掛上盤後參考觀測；另外 09:20 只讀核對原生與 DOM 收據。固定八個模式，不把缺少模式、不同交易日、重新導頁或超時當作成功。真正開盤尚未發生，不能以此輪週末 HTTP 200 或測試代替。
