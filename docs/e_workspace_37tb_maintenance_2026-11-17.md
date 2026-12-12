# 2026-11-17 E 資料卷擴容與 C WSL TRIM：實際結果

E 已於台北 01:39:11 完成線上擴容。Windows VHDX、Linux 區塊裝置及
ext4 均讀回 **3,699,998,982,144 bytes**。原 UUID、裝置、boot 與絕對
16 GiB filesystem reserve 不變；C 虛擬容量維持 3,131,677,081,600 bytes。
E 擴容後即時可用約 464 GB，後續研究工作會繼續使用此工作空間。

C 的原 `fstrim.service` 僅執行 `/sbin/fstrim --verbose /`，於台北
01:49:16 正常結束，回報 711,625,363,456 bytes（662.8 GiB）。沒有刪檔或
E TRIM；這是 discard 回報，不能當成 Windows 實際回收量。其後原生讀回
C 實體可用 295,649,390,592 bytes、E 實體可用 787,546,992,640 bytes；
這些是具時間觀測，並非固定容量。原三個 Windows startup tasks 均啟用，
Ubuntu／Wazuh 運行；**C 離線 Quick compaction 未執行**。

最終沿同一 Windows owner、原 mutex、GUID／UUID 與完整實體 admission，
使用 `ExpandDataOnline`：先核對可寫整顆 ext4 與 SCSI rescan，再執行
`Resize-VHD`、裝置 rescan、mounted ext4 `resize2fs`，保留原 reserved-block
數量並逐層讀回。線上擴容不停止 WSL／服務。
[Microsoft 官方條件](https://learn.microsoft.com/en-us/powershell/module/hyper-v/resize-vhd)
與 [resize2fs 文件](https://man7.org/linux/man-pages/man8/resize2fs.8.html)
支持這個經實機核對的範圍。

先前兩份離線失敗收據保留：一次因繼承失效 WSL UNC cwd，另一次未取得完整
graceful poweroff 證據，且 WinPS 5 的 Bash 巢狀引號受損。沒有略過關機 gate。
新版固定 Win32／PowerShell cwd，以 base64 ASCII 無損傳遞 UTF-8 Bash，
並在 PID 1 mount namespace 核對；最終使用上述獨立線上分支。

E 擴容後原研究隊列已自動前進。永豐未封閉索引另因 C device number 由
2112 變 2096 受阻；來源根 inode、模式、時間、uid／gid、link count 均相同。
沿原 source lock、canonical enrolled-C guard 與 SQLite append journal
交易化保存 old/new intent，只更新 `st_dev`，保留 SHA／bytes／row state
及全部 E/source payload。完整 C/E 命名空間、SHA、D 發布、reader、退休
仍逐階段核對。原 worker 已正常退出、新版沿原 unit／timer 接續；永豐目前
已越過裝置阻塞進入 E 複本驗證，不能宣稱約 492 萬個剩餘檔案全部完成。

網站維持每分鐘更新，E 小型固定收據改為原每分鐘觀測波次直接核對，避免
排在深層 D 盤點之後；容量完成里程碑優先保留，不再被長清單截斷。未有完整工作量／速率的
階段顯示待估，不能拿某階段秒數冒充全程 ETA。772 項相關測試通過，包含
裝置變更交易的中斷恢復、拒絕錯誤來源及每分鐘無重複探測。
桌面 1440／手機 390 的 99 項瀏覽器檢查通過，包含原生 E 完成卡片與 3.7 TB
容量文字；移除舊前端把 E 固定改名為 E+C 聯合維護的過時標籤。公開 API
兩次生成時間相差 59.84 秒，永豐核對由 1,379,200 增至 1,500,096／2,622,114；
原 native 完成時間保持不變，當前檢查時間與同階段 ETA 正常更新。

整體稽核沒有不可用的關鍵服務，原掛載、Windows 觀測、PostgreSQL read 與
control code 驗證可用；整體 readiness 仍受原 lakehouse 備份觀測／暫停狀態
限制，不等於所有來源或 NAS 都已驗收。247 未確認 E 物件與 lab203 保留。

證據根仍為 `artifacts/data_quality/e_37tb_maintenance_20261117/`：
`online-native-proof.json`、原 Windows `latest-c-e-maintenance.json`、
`native-after.json`、`C-trim-accepted.json`、`offline-owner-adoption.json`、
`final-acceptance-tests.xml`、`public-minute-accepted.json`、
`browser-final/browser_acceptance.json`、`acceptance.json` 與具時間的網站快照。

## 最初離線方案：已由上述實際結果取代

使用者明確選擇 E WSL 資料卷擴至十進位 3.7 TB，並回答本次要執行 C WSL
TRIM。這一筆授權覆蓋前輪不做 TRIM；不加入 E TRIM、lab203 或 247 未確認
物件清理。維護期間 WSL、IDE 及網站會短暫中斷，Windows 原生 owner 持續
保存階段與恢復收據，服務恢復後沿原每分鐘觀測及遷移 timer 接續。

| 項目 | 固定範圍 |
| --- | --- |
| E 目標 | 3,699,998,982,144 bytes，較十進位 3.7 TB 少 1,017,856 bytes |
| E 裝置 | 原 StockAgentData VHD、既有 volume GUID／ext4 UUID，不格式化 |
| C | 原 Ubuntu-26.04 root；TRIM 與既有 read-only Quick compaction，虛擬容量不變 |
| 服務恢復 | 原三個 Windows startup tasks、Ubuntu、已明確納入的 Wazuh、原 finite resume plan |
| 保留 | 原值、SQLite／journals、reader pins、247 未確認物件及現行帳本 |

原生 Plan 已驗證 E VHD 原上限 3,298,534,883,328 bytes。E 實體可用
818,346,815,488 bytes；完整未來配置增長 450,624,487,424 bytes，加原
68,719,476,736-byte reserve 後仍有餘裕。C 原上限為 3,131,677,081,600
bytes，原配置約 2,963,570,425,856 bytes；本次 C 不擴容或縮小。

既有 Windows worker 只擴充 E target 的有限驗證範圍，保留 C 的 3 TiB cap、
原 owner mutex、原生路徑／GUID／UUID、完整實體 admission、graceful systemd
poweroff、工作排程保存／恢復及 boot readback。native verifier 另驗正負容量
案例；521 項相關維護／observer 測試與 22 項 resume／boot contract 測試通過。
首次 Windows 自動載入 Utility module 曾失敗；固定入口先明確載入標準模組後，
原生 verifier 與入口完整 Plan 通過。未把該失敗當作磁碟變更或重試 Apply。

執行沿原 `maintain_windows_wsl_storage.ps1` owner；固定 SHA 的 Windows-native
入口僅作一次性 Task Scheduler launcher，避免 WSL 關閉時把維護程序一併終止。
原子收據仍由原 worker 產生；launcher 保留執行歷史並只停用自己，不接管資料
發布。Public preparation v2 綁定新目標及原生 worker SHA，舊 v1 僅接受 3 TiB。

私有證據根：`artifacts/data_quality/e_37tb_maintenance_20261117/`。
`before.json`、`native-verification.json`、`native-plan.json`、`entry-plan.json`、
`dispatch.json` 及 `focused-tests.xml` 保存前置量測與測試。
Plan／派工不代表擴容、TRIM、服務恢復或永豐遷移已完成；完成後另記實際讀回。
