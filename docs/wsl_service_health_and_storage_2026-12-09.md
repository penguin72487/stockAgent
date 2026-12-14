# Penguin WSL 功能與儲存驗收 · 2026-12-09

以台北時間計。功能可運轉的最低證據是「應觸發時確實有觸發、在原責任程序寫出有效產物、讀者可以取得同世代結果、故障後能接續」。程序 active、HTTP 200、舊收據、磁碟存在都不能個別證明這四件事。以下不把正常等盤、權限拒絕、未知、上游等待和故障合併成一種狀態。

## 可重跑的清冊

### 2026-12-13 遷移檢查與估時

從專案根目錄執行。先將第一輪 JSON 存在私有操作紀錄中。每次使用不同的檔名，避免覆蓋對照組。

```bash
source scripts/runtime_env.sh
umask 077
report_dir="$(mktemp -d service_data/operations/migration-check-XXXXXXXX)"
run_fintech_python -B -m scripts.check_storage_migration --live --service-namespace \
  --check-automation --json > "$report_dir/baseline.json"
```

隔半小時到七天以相同的基準檔比對。嚴格模式仍有待處理項目時會回傳 75，必須查看實際原因。檢查只讀原本的工作流程、掛載、收據、容量及鎖。

```bash
run_fintech_python -B -m scripts.check_storage_migration --live --service-namespace \
  --check-automation --require-complete --compare-report "$report_dir/baseline.json"
```

- `D_turnover` 依上次實際封包及檔案系統配置單位試算。可能已有一包的空間，第二包仍需籌措。只有原寫入者取得寫入鎖，依實際編碼長度重測成功才允許提交。E 槽同時核對虛擬卷、Windows 實體容量及在途預約。短期週轉與持久寫入各有獨立的下限。
- `retirement_forecast` 依兩份佇列的時間差與淨減量估計未固定的部分，包含同期間新加入工作的影響。固定引用數改變、速度停滯、資料過期或計數不合時不顯示時間。新舊世代的大小及成本會變動，估時不能用於判定完成。
- `local_worker` 同時列出正在服務和等待載入的程式身分。先確認原工作已交鎖，再核對載入版本與原工作流程。FinMind 仍須等新版 D 清冊、E 讀取交接及 C 回收的分別收據。
- 本機量測六個同時到達的 E 槽查詢，四組交錯樣本每組從六次查詢降到一次，中位耗時從 4.26 秒降到 2.31 秒。每位寫入者仍須先個別登記空間。量測開始後才到的請求必須等下一次。這組結果只適用於該次負載下的容量檢查。

### 服務與網站

```bash
bash scripts/run_boot_recovery_audit.sh --service-health --windows --local-http --json
bash scripts/run_boot_recovery_audit.sh --service-health --runtime-only
```

第一條列出 systemd 宣告、載入與實際狀態、timer 觸發物/下次時間、原始退出資訊、C/E/D 兩層容量、既有功能收據、六條本機 HTTP 讀路徑，以及 Windows 上已在執行的 Wazuh 之 system manager。`--output 新檔` 保留唯讀私有收據；`--census PATH` 引用原檔案普查結果，不掃原始資料。`--runtime-only` 略過 installed/auxiliary catalogs，不把未查的單元視為健康。退出 75 代表存在異常或證據未齊，不會啟動新服務或刪檔。

- [完整清冊與異常明細](../artifacts/operations/wsl-service-health-20261209-validated.json)：約 01:01–01:02，Ubuntu **535 個已載入服務、641 個服務定義**，含服務、掛載與觸發器共 **1,895** 個項目；Wazuh **128 個已載入服務、209 個服務定義**。該次 Ubuntu timer 批次逾時，分母不冒充完整排程讀回。StockAgentData 發行版停止，但 E 的原生 ext4 已由 Ubuntu 掛載；不為觀測啟動資料發行版。
- [輕量巡檢](../artifacts/operations/wsl-service-health-20261209-runtime-before.json)：原 handler 及完整業務資料不重算，讀一次 systemd 清單、一次 timer 清單、一次必要的 `show` 批次。00:49 實測 Ubuntu manager 各階段約 85/165/2,248 ms；含 Windows、容量與 HTTP 的總時間 5.34 秒。全檔案定義不是每輪必要輸入：另一次單獨列出約 11.58 秒；高負載完整跨發行版觀測 46.85 秒含逾時，不是快速路徑的長期上限。
- [末次複驗](../artifacts/operations/wsl-service-health-20261209-final.json)：Ubuntu 與 Wazuh 的 runtime 巡檢含 Windows、容量及六條 HTTP 路徑共 8.05 秒；Ubuntu Manager 沒有觀測錯誤。與[前一輪同入口](../artifacts/operations/wsl-service-health-20261209-after.json)比較，額外 `show` 只取 19 個目前失敗或具名 owner，該段由 8.41 秒到 0.39 秒。不是固定負載 A/B；二者的全量單元名稱均保留，但快速路徑刻意不查非必要的成功程序退出細節。
- [短窗資源取樣](../artifacts/operations/wsl-service-health-20261209-resources.json)：8.05 秒 cgroup interval、全命令約 19.66 秒。註冊資料盤中工作約 2.34 核、FinLab local refresh 約 1.18 核、FinMind sponsor 約 0.86 核。CPU、匿名記憶體、file cache、I/O 與配額是不同量，I/O 流量不是磁碟成長；這不是全天平均，也不是證明上述任務多餘。

| 功能群 | 應驗的輸出與責任 | 本輪證據與界線 |
| --- | --- | --- |
| 主機與控制 | Windows holder、WSL/systemd、掛載身分、PostgreSQL、Temporal 工作及 code-release queue | 原 boot 稽核留有一次 PostgreSQL 觀測逾時；同一原查詢唯讀重測 0.11 秒、回 schema version 1。01:05 原 boot observer 重跑通過本機基礎設施 gates。業務與 D 原值還原仍另驗，未重開整台主機。 |
| 當沖／隔日／期交所 | 依日曆、開盤/收盤訊號、委託與帳務後置、分鐘曲線 | 當沖/隔日程序在跑，當沖 API 200 但 `critical`；隔日 `waiting`；TAIFEX 本機原 upstream 200、業務 `blocked`。未執行券商操作。 |
| Discord／網頁 | Gateway 訊息、各模式 artifact、HTTP 及真實瀏覽器 | 原 Gateway / Discord 程序仍在；四個盤後 artifact 模式 degraded，不能用 Discord Gateway liveness 取代。公網 12/8 夜測有全歷史分鐘曲線 504（first byte 約 90.34 秒）、年度訊號 origin build 約 50.82 秒，且策略、TX 基準均有分鐘缺口。原夜測證據未被改成通過。 |
| 資料取得／衍生 | 永豐、FinLab、FinMind、TEJ、OpenBB、台股官方、時間因果驗收 | 三供應者原排程收據 3,322 登錄、8 active blocked、exit 2；不是全歷史完整。SDK timer 仍是每小時 :40 + 05:30，這次夜間依原市場窗暫緩；最後官方版本收據為已裝／可用 1.8.0。分鐘回補本身正在等原永豐連線租約，樣本 `3 FOP + 2 stock` 已占其本機規定的 5 槽，未增開登入。 |
| 版本、冷庫與還原 | D 固定版本、E 原路徑 readers、增量封存、傳輸、異機 ACK 各自成立 | 冷庫基準 **62／68**；422 個既有世代待處理、C 原根退休至少一項待驗。NAS source replication 處於原使用者暫停政策，不能算 NAS 還原完成。Vast 進件的現行 SSH 收到 connection refused。 |
| 安全 | 來源採集、實際 enforcement、狀態輸出、日誌保留、Wazuh Windows 保活 | 恢復 CrowdSec 保留工作、Ubuntu 狀態投影及 Wazuh stack holder。Ubuntu 摘要真的更新，Wazuh stack 服務確認 active/exited，仍另查 Wazuh 來源／sender 及 Ubuntu enrichment；沒有宣稱封鎖資料路徑已驗收。 |

公開 gateway 匿名回應 403 表示未取得權限內功能證據，不把授權正確列成網站掛掉。清冊對未有 domain receipt 的單元只提供 manager 證據；不替 Wazuh 容器內服務、遠端主機或券商做無根據的驗收。更深驗證使用原功能 owner 和業務時計。

## 已修正與仍阻塞的項目

1. **CrowdSec 日誌保留。** 原 25% CPU 下先前成功 29.30 秒，後續多次在 30 秒遭終止。保留原 sandbox 及 retention 規則，只解除短命 unit 的 CPU quota。00:54 真實完成 22.69 秒、有新 `capacity_ok`，0 個刪除。當輪 21 個樣本檔清冊沒有 age/capacity 候選。
2. **Ubuntu SOC 投影。** 查 `/proc/<pid>/exe` 時停在 `systemd-executor`，還不是 Python；每個短週期重做有約 945 個掛載項的 sandbox。一次初始化建立原 ACL；投影改為同一 sandbox 內 30 秒一次、只在成功寫完才通知 readiness/更新 watchdog。第一次上線有 1 次舊 invocation 配置交接 `protocol`，紀錄保留；01:01:25 新程序就緒，後續同 PID 發佈具原語意的觀測。保留原 UID、ACL、限制存取目錄、私有網路與 read-only business access。
3. **Windows Wazuh 保活。** 目標仍是原 `Wazuh Local Security Stack` 工作、原 mutex、兩個 C 原生樣本及 30/35 GiB hysteresis。修正 `Set-Content` 可能先截斷狀態且異常退出保活；同目錄完整寫入後原子替換，診斷寫入失敗不重置容量政策或終止 holder。原生測試覆蓋完整更新、用檔衝突、原值保留與下一筆恢復。由原 Windows 工作啟動，觀察到 `holding`，未變更現有工作設定或停 WSL。無法從舊 0-byte 檔反推出當時是空間、sharing 或底層 I/O。01:11 的原 Compose containers 均運行；兩個 `security-block-{producers-directory,source-inbox}` 由 5%／20 秒使 `ExecStartPre` 逾時，修 startup budget 後均以原 sandbox 退出 0、active/exited，沒有切換 enforcement 模式。`soc-centre-health-sender` 仍有 exit 1，relay 尚須新業務收據。
4. **官方檔案刷新。** 12/8 嚴格表已作約 972 萬列，研究寬表另被容量拒絕，整輪花 10m20s、25m53s CPU、36 GiB peak。研究輸出仍先做原 ENOSPC gate，已驗 head 不必寫；重建改為按實際寫入逐次保留，原保留線、最大寫入及 source fence 都不放寬。容量暫緩原服務回 76 等正常 timer，不以 5 秒重跑已完成的來源和嚴格計算；真正錯誤仍失敗。配置已讀回（75 原短重試、76 等正常排程），未啟動第二份官方下載或宣稱下一輪真實成功。
5. **當沖固定 D 還原的晚失敗。** 01:02 左右原工作於約 25m55s、已複製超過 14 GB 後拒絕改變的 live SQLite WAL。固定讀回入口增加 DB/WAL 世代快檢：開始前、歷史檢查/複製時約每秒一次、完成全清冊前。保留舊的完整 D 復原與 SQL 核對；只是提早拒收已變動的來源，不把 live WAL 拼接成已封閉帳本。真實的新固定 D 快照仍需可自洽的 SQLite 與帳本世代；未因此換帳本或回收檔案。

本輪還不能驗收：12 組按需工作集容量等待；上個場次未對帳 6 模式（458 筆模擬部位）；跨交易日原開盤／收盤時鐘（12/8 close 因 WSL 在 15:00 後補跑而 `missed_arm`）；8 模式真實來源、清算、頁面分鐘完整性；Discord 4 個盤後模式；Wazuh 部分 aux security units；遠端 SSH 與離機還原；正式新碼的下一次自動重啟。不因查到資料缺口就補零、重送原委託、解除 live lease 或擅自覆蓋模型。

## C/E/D 容量與長期架構

### 同一帳本提交的 D 獨立還原

01:02 的第一輪在完整歷史作業中讀到不同世代的 SQLite WAL，保留原失敗收據。後續固定 D 作業把 SQLite 主檔與 WAL 直接納入提交 ACK 的短讀取邊界，保留原始位元組、大小、SHA 和 commit ID，不複製 SHM，也不再向 live SQLite 取後來的資料。D 的獨立讀回仍須正常開啟 SQLite 並核對八個模式。正式舊倉套用會拒絕沒有 SQLite 同提交證明的舊 D 副本；完整來源、寫入容量及財務世代都另外核查。

固定還原及收盤對帳聚焦測試 86 項通過，含 WAL 變更、錯誤 revision、晚到的金融或 SQLite 變更、RAM 額度不足、跨日分鐘格的一次讀取、獨立狀態匯出的雜湊與解析、D 原生讀回的錯 SHA／來源換代拒絕、隔離對帳及未知檔案不回收。[固定捕獲](../artifacts/operations/tw-paper-same-commit-20261209.4Ze6GF5o/capture.json)固定 revision 743636，訊號邏輯長度 246,663,927,042 B；它不是寫入 D 或已可回收的大小。01:02 之後這次捕獲本身通過，但 02:13 的 C 暫存壓縮包實體容量准入未通過，沒有發布 D。

02:15 RAM 流程啟動，使用最多 44 GiB、不可交換的私有 tmpfs，另保留 16 GiB 系統記憶體；只有原生 inode、journal head 及完整長度均一致才重用原訊號 SHA。02:35:52 [D 發布收據](../artifacts/operations/tw-paper-same-commit-ram-20261209.nAYjBCmK/D-published.json)固定 revision 743662、壓縮包 7,289,796,563 B，尚未獨立還原。WSL 掛載讀取抽樣約 10～20 MB/s，故 02:41 在該固定版本上改用原生 Windows 唯讀串流至有預算的 RAM 一次；驗完其完整 SHA 和來源身份後才解包，同一 D 版本不重寫。

[原生讀回](../artifacts/operations/tw-paper-same-commit-native-readback-20261209.KSYAPQdB/progress.json)於 02:42:53 核對 7.29 GB D 物件的原 SHA；資料串流用時約 56 秒、含前置 71.77 秒。02:55:23 [獨立還原](../artifacts/operations/tw-paper-same-commit-native-readback-20261209.KSYAPQdB/restored.json)通過：私有 RAM 從固定 D 版本還原 184,667 個檔案、281,324,241,995 B 邏輯內容；完整解碼訊號，重新開啟同提交 SQLite 與 WAL、通過完整性檢查，五個執行表沒有資料列；隔離引擎原樣載入八模式及 458 筆舊模擬部位。這不是 C 上的正式部署。後續唯讀工作者以三份原下載器計畫核對 458 筆、原成交防重、當下模式／SQLite 和確切分鐘格。正式 C 交換仍要求原 5% 水位；任一驗收或容量未齊不核發套用收據。

[458 筆來源／模式對帳](../artifacts/operations/tw-daytrade-recovery-20261209.MuSz2Wxz/paired-D-458-scope.json)以四份原下載器檔案和實體 D 前像核對：11/27 的 456 筆與 11/30 的 2 筆皆為各自原交易日的正式來源，沒有對應的已入帳結算；這六個「模式／交易日」均有 09:01 至 13:30 的 270 個原分鐘點。[隔離試算](../artifacts/operations/tw-daytrade-recovery-20261209.MuSz2Wxz/paired-D-458-accounting-preview.json)只複製已核實的模式狀態與所選分鐘列，以同一個收盤對帳實作算清楚費用、損益、研究成本與餘倉；試算全部歸零、未交換正式帳本。11/30 兩模式按原研究契約分別計 NT$26,250 與 NT$437,500，與正式入帳、券商回報、模擬執行當時的歷史證據是不同層次。

12/03 的舊 C 還原副本以當時包含 SQLite SHM 的清冊口徑核對 179,939 個成員；實際從 D 以原生通道重算 7.06 GB 壓縮包 SHA 通過。[回收收據](../artifacts/operations/tw-daytrade-recovery-20261209.MuSz2Wxz/legacy-C-retirement-result.json)：固定並保留原 D 版本，原 owner 重查程序、配置、pins 及服務，03:12:35 完成只針對舊副本的回收。檔案配置釋出 34,350,043,136 B（31.99 GiB）；同一短窗 WSL 可用量增加 34,445,578,240 B，Windows C 可用量未增加（差 −10,997,760 B），沒有縮 VHDX。原帳本、原始行情及兩份 D 證據不刪，當沖／公網／Discord 程序未因回收而更換。

03:12:51 C 工作卷可用 143,648,305,152 B，原 5% 水位 154,068,772,455 B，單是水位仍差 10,420,467,303 B（約 9.70 GiB）；完整私有候選的暫存估上限另有 18,048,712,704 B（16.81 GiB），還要預留收據／新增列。這些是容量檢查，不是「已套用」。維持同世代 D 備份的固定 pin；未授權另外搬移、刪除只有一份的 C 資料，不以 Windows C 的 `df` 增量代替 ext4 准入。

02:08、02:59、03:09 公網復測相同的全年分鐘 URL（`range=all&resolution=1m&encoding=v2`），都 HTTP 200；首位元組 5.44、11.11、5.44 秒，完整傳輸 6.11、11.93、6.18 秒，各 8,164,131 B。兩次有計時標頭的樣本代理為 `DYNAMIC`、應用走 `build`（4.94、4.92 秒）。與 [12/08 實際公網驗收](../artifacts/operations/tw-eight-mode-20261208.PI0p3J60/public-postcutover-full-browser.json)同樣的正式公網讀取器，不重新部署，只證明三個請求未復現 504，不等同長尾已消失或所有分鐘點完整。

Discord 兩路分開查：1. 四模式的原凍結版本在完整分鐘報表僅一個有效交易日（關閉事件壓縮）時，誤以 dense session 餵 packed 驗證，精確重現 `DayTradeCarrySession.validate`。只包含分派模組變更的 [凍結版本](../artifacts/operations/tw-formal-singleton-20261209.iVD0ghnA/prepared.json)通過 54 項測試。02:59 [原受控流程](../artifacts/operations/tw-formal-singleton-20261209.iVD0ghnA/native-adoption.json)核對載入版本、Gateway、帳本前綴與未改變的交易和公網 owner；沒有等同 GPU 暖機或完整報表。03:01 新版原盤後快取工作者完成八個模式，0 失敗。2. 主機已有 E 上的真實分鐘工作集，舊 Discord 私有掛載視圖只有 `autofs`；新版 PID 2543226 讀到 E ext4、與原 `active.json` 同 inode 5793825，不需重下載或展開全套。V8 正式報表用原工作者重試；四模式仍保留原 07:24～07:50 重試期限。此修復不是一般 D→E 工作的儲存容量驗收。

### 原分槽樣本與後續配置

01:01 取樣（GiB = 2³⁰ B，百分比是使用量除以總量，不含把客體和宿主相加）：

| 位置 | 已用 | 占用率 | 可用 | 常態應放 |
| --- | ---: | ---: | ---: | --- |
| C 客體 Ubuntu ext4 | 2,748.01 GiB | 95.76% | 101.82 GiB | 當日 journal、帳務恢復、控制 DB、必要 runtime／熱模型、近期查詢索引 |
| C Windows 實體 | 3,738.72 GiB | 98.02% | 75.62 GiB | Windows 系統、WSL backing、原 supervisor；客體回收不會自動縮 VHDX |
| E 客體工作卷 ext4 | 3,568.73 GiB | 97.24% | 97.44 GiB | 原下載增量和暫存、固定分區建置、租約式按需還原，不作永久備份 |
| E Windows 實體 | 3,707.43 GiB | 97.17% | 108.00 GiB | E backing 與其他已登錄用途；E 寫入先取宿主及客體較小值再扣租約 |
| D Windows／冷庫同一實體 | 3,684.79 GiB | 98.89% | 41.21 GiB | 已封閉版本、內容去重、可原值還原的不可變資料，及獨立收據 |

E 的啟動保留線 96 GiB，該次約 1.44 GiB 裕量，還要扣同時進行的租約；工作集可能需要遠大於裕量的完整空間。D 的原 cold capacity check 底線為 32 GiB，各 writer 另按下一個實際分區／carrier 的配額預檢。當沖 guardian 用 C guest 的 5% 拒絕，不等同 Windows backing 或全機空間足夠；該次差約 42 GiB 達到這條門檻。此前原壓力作業已回收 3,242,352,640 bytes E 配置的獨立集合，不是本次清理量。

[C 檔案分布](../artifacts/operations/wsl-service-resources-20261128.WViNgM/c-census/result.json)、[E 檔案分布](../artifacts/operations/wsl-service-resources-20261128.WViNgM/e-census/result.json) 是 11/28 歷史掃描，不是今天逐檔驗收。C 當時 `service_data` 約 1,671 GB（約 57.2%）、`artifacts` 234 GB（約 8.0%）、OpenBB 154 GB（約 5.3%）；E 的下載、遷移、傳輸、還原、build 約 3,093／424／143／111／84 GB。有掛載、內容變動或未掃範圍便如實為 partial。盤符 df、E 別名、C VHDX 與各目錄實配置不可加總。

1. **近期網站只走 C。** 由 canonical journal 的已提交位置更新近期索引和 UTC／交易日讀模型，保持 mode、範圍、版本一致。最近資料讀取不被 D 還原、全史 build 或外部 API 拖住。全年度輸出仍由既有 session shards 組成，但只讓增量受影響的日期重算；讀端預備已驗的不可變歷史及小尾段。要以固定版本的年度首次讀、每分鐘新尾段與 12/8 全路徑問題重測結案。
2. **排程只做變更工作。** 每項註冊來源一個 owner，以來源世代、日期、必要配額和真實變更決定重跑；同一 receipt 加入調度，不以另啟一份 downloader 搶鎖。把容量檢查放在重運算前，已封閉的來源或長期結果不再重算。快速巡檢消費小型收據；低頻容量清冊按原 owner 版更，不能每分鐘重掃數千萬 inode。
3. **關帳再進 D，內容等價才共用。** 延用 D CAS / 原 immutable inventory，保留唯一原資料、日期和版本；可重建的 E copies 要有精確 lease。需要重建時 D 固定 manifest → E 私有 scratch → 獨立 SHA、SQL／帳務及業務讀回 → 原租約下正式切換。最後才檢查 exact duplicate／開啟檔／映射／pin／peer convergence 後回收。Windows 實體縮盤和異機備份各是另一項驗收。
4. **分層復原，不用重啟整站當日常治療。** Windows 持有 WSL，systemd 持有各個 worker，業務收據標記資料等候。真正卡住依原 owner watchdog／重試；容量不足不重燒已完成資料、外源失敗不補假值、損壞保留證據。恢復驗收各自量冷啟動、第一個正常輸出、下一次實際排程和故障後一致讀回。無法保證未來零故障；可要求異常不靜默、可重現、保留證據及能獨立恢復。

本輪未縮 VHDX、刪原始行情或 D 備份、送券商訂單或改正式帳本；已釋放的是上述可獨立還原的 C 舊工作副本。D、E 無本輪回收。剩餘：C 容量放行後重新核對原生財務世代，再走既有六模式原子對帳；E 一般工作集容量、四模式完整 Discord 盤後報表的新版本 readback、以及獨立的分鐘缺口和冷開機驗收。

回歸：健康清冊、固定帳本、原官方來源衍生、working Parquet、儲存監控與 boot observer 共 **114 passed**；Windows 保活故障注入及 WSL systemd 讀回另驗。不宣稱全庫通過：納入較舊排程模板契約的早期廣測有 1 fail（該測試不允許 Shioaji 分鐘 timer `Persistent=true`，工作樹與正式 timer 已具小時 catch-up；本次未擅自改兩者）。
