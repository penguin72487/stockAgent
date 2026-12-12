# WSL 服務資源清冊與去除重複工作（2026-11-28）

本次以台北時間計。目標是保留原服務、資料、財務驗證與安全邊界，減少同一份工作被做第二次。服務單元、記憶體、讀寫流量、檔案配置量及 Windows 磁碟各自量測；不把共用資料疊加，也不把未觀測或未完成的項目當零。

## 兩層容量

| 配置位置 | Windows VHDX 實際配置 | 客體已用／可用 |
| --- | ---: | ---: |
| C 槽 · Ubuntu-26.04 | 3,086.11 GB | 2,919.66／140.32 GB |
| C 槽 · Wazuh-Security | 60.23 GB | 49.75／976.36 GB |
| E 槽 · StockAgentData | 3,949.69 GB | 3,864.69／70.24 GB |

客體與宿主取樣約 03:40–03:47。VHDX 以 Windows 原生 `GetCompressedFileSizeW` 查配置量，三檔均非 sparse；客體使用 `df`。同時段 Windows 原生 C／D／E 可用約 71.19／41.50／124.38 GB。Wazuh 看到的可用是其虛擬磁碟上限內的空間，不能取代 C 槽的實體餘量。StockAgentData 發行版停止，但其 ext4 工作卷仍由 Ubuntu 使用；`/srv/stockagent-workspace` 與 `/mnt/wsl/stockagent-workspace` 的同一工作卷不另加一份。D 冷庫不等於 WSL 服務本體。這些是不同時刻的快照，不等於本次操作的釋放量。

## 服務清冊

| 發行版 | 已載入 systemd 服務 | 服務定義 | 計時器 | 實測窗口 |
| --- | ---: | ---: | ---: | ---: |
| Ubuntu-26.04 | 535（49 個當下正在跑） | 623 | 168 | 47.83 秒 |
| Wazuh-Security | 139（17 個當下正在跑） | 205 | 20 | 35.48 秒 |
| StockAgentData | 發行版停止，不啟動它來取樣 | 不量測 | 不量測 | 無 |

完整狀態與宣告路徑：[Ubuntu](../artifacts/operations/wsl-service-resources-20261128.WViNgM/ubuntu-service-layout.json)、[Wazuh](../artifacts/operations/wsl-service-resources-20261128.WViNgM/wazuh-service-layout.json)。逐服務 CPU、區塊讀寫、匿名記憶體、檔案快取及 swap：[Ubuntu](../artifacts/operations/wsl-service-resources-20261128.WViNgM/ubuntu-cgroup-footprint.json)、[Wazuh](../artifacts/operations/wsl-service-resources-20261128.WViNgM/wazuh-cgroup-footprint.json)。清冊覆蓋系統 manager，不把使用者 bus 的兩個當時活躍服務、容器、子程序、祖先 cgroup 重複計入。短於取樣間隔的程序及無法跨世代接續的計數可為未知。宣告路徑不是獨占磁碟歸屬。

- Ubuntu 此窗口最重的 CPU 是 `stockagent-registered-data-intraday`，平均約 2.65 個邏輯核心；其後是分數歸因約 0.88 核、OpenBB 約 0.69 核（另有一個短期 TEJ 工作約 0.71 核）。這是觀測負載，不是長期平均，更不等於該工作是多餘。
- 儲存監控曾計入 6.4 GB file cache，但匿名記憶體約 218 MB；兩者分開。WSL 整體峰值 GPU 不能由瞬間裝置讀數反推：一次觀測 RTX 5070 Ti 約 4.71 GiB VRAM／9% 利用率，未歸屬個別 WSL 服務。整體 swap 約 14 GB 也不等於需清空。
- Wazuh 另有四個 Docker 容器；當次觀測 indexer 約 1.10 GiB、manager 約 429 MiB、dashboard 約 154 MiB。Docker 的 15 個 volumes 仍全數被使用（21.41 GB）；6.74 GB「reclaimable」是引擎估計，包含 SQL Server 映像與兩個未標記映像，並非已核對回復、可直接刪除的容量。未變更安全服務、容器與日誌保留。
- Ubuntu 的普通 guest 與含遮蔽目錄的 C、E 逐目錄清冊不混用。完整檔案掃描仍以低優先級執行；03:51 已完成 C 763／20,472、E 218／355 個計畫根。另有既有註冊根清冊（C 13／14、E 6／7）；兩者範圍不同，不能補成已完成的全檔案清冊。

## 主要磁碟與 I/O 發現

03:34 既有註冊根清冊顯示：現行當沖目錄約 90.46 GB、開盤快照約 7.65 GB、資料監控約 7.45 GB。當沖現行 `signals.jsonl` 邏輯 221.54 GB，但稀疏檔只配置約 57.42 GB；另有開盤取價修復日誌約 12.36 GB。不可再以這兩個檔案的大小疊加到當沖目錄總額。

[修復目錄查核](../artifacts/operations/wsl-service-resources-20261128.WViNgM/paper-repair-storage-classification.json)：所見 14 個候選／回復目錄共 812.86 GB，7 個有交換及回復點收據（396.14 GB），5 個收據記載未套用（310.67 GB），2 個在本次查閱收據中未分類（106.05 GB）。這是觀測配置量，不是退役許可；已套用者在交換後可能就是原帳本，未套用者也須查活躍引用、交易交換紀錄、保留需求和可回復性。

資料監控狀態快照：47.83 秒觀測窗記到約 754 MB guest 區塊寫入；其中一個完整慢輪次用時 509.6 秒，425.0 秒落在分鐘／日期清冊階段，systemd 記約 5 GiB 區塊寫入。另有較短輪次用非阻塞 Python 取樣看見等來源觀測器回覆；其後仍如實發布上次驗證過的清冊及獨立的最新進度。大的輪次尚未把 SQLite 建置、落盤和鎖等待逐一分離；區塊寫入不是磁碟增長。

## 實作、對照和回收

1. [面板的 session 索引](../stockagent/live/tw_day_trade_dashboard.py)：交換或重掛換 inode 時，只在不可變日誌證明「舊 head 與位移是本世代前綴」的條件下從尾端接續。不同歷史或舊格式仍全讀，保留原始索引與時間欄位。兩輪真實資料切片各以同一樣本做 A/B，約 48 MiB 實際訊號、12,810 列，原路徑約 248–374 ms；新路徑約 1.95–1.98 ms，只新增解析 1 列／77 B，日期範圍、列數、head 完全相同。這是索引階段，不是公網整頁。
2. [修復前置與複製](../scripts/prepare_tw_day_trade_scoped_repair_batch.py)：先核對模擬帳戶錨點再複製，並保留複製後原本的檢查。已知不符的測試在任何歷史寫入前停止；複製中改變的案例不能提交。對受管理日誌，把另一次 SHA 讀取合併進既有不可變逐區塊驗證；仍獨立複製實存尾段、仍比對全部邏輯內容與原來源雜湊。以同樣本 37,746,417 B 實存尾段對照，額外讀取從 37,746,417 B 到 0 B，私有 tmpfs 複製驗證中位數約 271 ms 到 241 ms，雜湊及 head 一致；沒有削減寫入量或宣稱整個帳本快等比例。
3. [服務量測器](../scripts/sample_workflow_resources.py)：未提供 systemd I/O 時，用同一 cgroup 身分的 v2 裝置累積增量；不疊加兩個來源。加入宣告路徑的一次性清冊與私有不覆寫收據。不上新輪詢，不改限流、快取期限或服務優先級。
4. 以套件庫索引核對 22 個 APT 下載副本的版本與 SHA，使用原 APT 清理流程，保留套件索引與已安裝版本；確認 `/var/lib/dpkg/status` SHA 不變。釋放 Ubuntu ext4 的 31,113,216 B 實配置區塊，副本可按版本重新下載。無 Windows VHDX 實體回收；無合格的編譯快取清理候選，沒有停用或重新啟動服務。

[A/B 收據](../artifacts/operations/wsl-service-resources-20261128.WViNgM/dashboard-repair-ab.json) 包含逐次牆鐘、CPU 與位元組計數。這次只做私有候選與讀回；當沖帳本、原始行情、Wazuh 映像及 recovery 目錄都未刪除，也未切換公網 release。公網健康檢查、當沖狀態 200；TAIFEX 與全資料監控匿名 403，非該兩個應用的功能驗收。

焦點回歸 504 個通過，涵蓋 cgroup 計量、公網 handler、日誌、精確回復與修復批次。尚未做全庫測試、切換引擎或新版本的公網瀏覽器驗收。現行當沖的唯讀核對顯示原始及提交後的八模式值、revision 相同，沒有券商下單路徑。

## 後續門檻

- 先處理有收據的未套用候選：逐一確認 inode、程序／設定／讀者引用、原操作與復原證據；只有通過者才由原 owner 退役。已套用的 rollback 需先有獨立可還原證明。Windows 磁碟是否縮小另驗，不能從 ext4 空間反推。
- 降低新增候選的空間：先沿既有「已收盤壓縮歷史＋尾段」封存可驗證前綴，再只寫入變更尾段；不可變共享若依賴同一 inode，不能當獨立回復。完整讀回、交易紀錄、每分鐘資料、當沖及 Discord 切換另行驗收。
- 狀態快照的下一步是量測並隔離來源等待、證明索引變更與 SQLite checkpoint 寫入；固定同一 source head 做冷／熱對照後，再移到只更新變動群組。不能以加長刷新週期或忽略來源未就緒冒充加速。
