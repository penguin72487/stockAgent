# 2026-11-18 全機採樣、分鐘更新與舊資料續作

執行依據為[事前驗收計畫](performance_inventory_plan_2026-11-18.md)。秒數未特別註明時是牆鐘；CPU 秒累計各執行緒。所有現場數字為台北時間。現行 CPU、RAM、I/O 與 worker 資源設定沿用既有配置。工作區及 Windows 實體碟仍各自執行原容量保留。

## 全機負載

| 量測項 | 10:40–10:41 高載輪 | 11:16 另一期 | 11:36 容量延後 |
| --- | ---: | ---: | ---: |
| Windows 實體 CPU 平均 | 99.91% | 96.07% | 96.37% |
| Windows `vmmemWSL` CPU | 9.30 logical cores | 9.81 logical cores | 9.93 logical cores |
| Windows `System`／HWiNFO CPU | 0.93／0.63 cores | 0.66／0.80 cores | 0.57／0.81 cores |
| Windows 可用 RAM | 約 12,286 MiB | 13,584 MiB | 13,909 MiB |
| `vmmemWSL` working set | 約 94.55 GiB | 94.45 GiB | 94.47 GiB |
| WSL page cache／匿名頁 | 72.29／11.75 GiB | 69.57／11.73 GiB | 58.53／20.15 GiB |
| WSL 可用 RAM | 79.86 GiB | 76.90 GiB | 74.36 GiB |
| C 實體碟忙碌／讀取 | 99.96%／189.74 MB/s | 72.51%／89.60 MB/s | 67.38%／53.88 MB/s |
| E 實體碟忙碌／讀取 | 48.18%／823.85 MB/s | 15.45%／5.88 MB/s | 15.24%／26.25 MB/s |
| RTX 5070 Ti VRAM／GPU 負載 | 15,101／16,303 MiB，15% | 14,983／16,303 MiB，26% | 14,990／16,303 MiB，22% |

物理 CPU 取 Hyper-V logical processor，Windows、WSL 程序和各層檔案系統依各自記帳範圍解讀。現場視窗的工作組合不同，因果比較依固定輸入與實際工作量。10:40 的 Linux 採樣在 Windows 有效窗之前，11:16 和 11:36 有部分重疊。GPU 的 dedicated allocation 涵蓋 `vmwp`、Sunshine、DWM 等重疊預算，NVML 只列到 Discord Python 的 compute PID，未取得其實際 VRAM bytes。Windows GPU engine 另見 Parsec 編碼活動，無法用 allocation 分配整張卡的實體使用量。[Microsoft Hyper-V CPU statistics](https://learn.microsoft.com/en-us/windows-server/administration/performance-tuning/role/hyper-v-server/configuration#cpu-statistics)

10:40 WSL 最大的工作單元是 Binance／OKX／Bybit 分鐘更新 3.62 cores，Discord 單元含 factorized 子程序 1.88 cores，日內來源優先更新 0.90 cores。單程序 Binance 約 1.51 cores、424.84 MiB/s 實際讀取。Binance RSS 約 1.43 GiB，Discord 約 1.38 GiB。11:16 優先更新的 factorized 程序 RSS 約 4.12 GiB，Discord 工作單元 1.85 cores，Monitor observer 0.79 cores。11:36 日內優先來源升到 1.90 cores，其中台股公開特徵建置程序約 1.81 cores、8.37 GiB RSS。SDK 原回收工作單元約 0.73 cores，Monitor observer 約 0.46 cores、cgroup 含快取約 7.98 GiB。程序、cgroup page cache 與 Windows VM working set 有涵蓋關係。[11:36 單元快照](../artifacts/operations/performance_inventory_20261118T1039/final/services.json)

使用原 Windows 橋取得管理員計數器和 11:24:59–11:25:15 的命名 WPR。WPR start／stop 均為 0，樣本 ETL 140,509,184 bytes，包含 rundown 的範圍 24.224 秒，lost buffers/events 為 0。錄製和合併約 88 秒。Windows root ETW 中 PowerShell 合計 27.22 CPU 樣本秒，HWiNFO 24.82、`vmmemWSL` 24.41、`System` 16.39。HWiNFO 裡 `ntoskrnl` 約 15.56 樣本秒，`nvlddmkm` 約 1.98。DPC／ISR 於 ETL 區間合計 0.892／0.643 秒。這份 trace 可確認模組及 root 程序成本，未取得完整檔案路徑、私有函式及 PowerShell 呼叫者的業務歸因。

10:40 Linux 採樣本身用 5.20 CPU 秒，11:16 用 1.11 秒；同窗的服務採樣及 Windows 採樣另外留有成本。11:16 Windows 採樣自身用 2.83 CPU 秒。WPR wrapper 和 xperf 的分步成本已保留，WPR 子程序完整成本未取得。完整區間和失敗原因見[機器證據](../artifacts/operations/performance_inventory_20261118T1039/)。

11:52 SDK 回收後重新採樣，Windows 實體 CPU 平均 86.18%，WSL 7.94 cores、HWiNFO 0.85、System 0.30。Windows 可用 RAM 16,924 MiB、WSL working set 94.33 GiB。WSL 當時最大的 CPU 單元為 Discord 2.12 cores，狀態快照 1.07、OpenBB 1.03、日內優先 1.03。單程序最大 RSS 之一為狀態快照約 5.28 GiB，OpenBB 單元峰值含快取約 13.96 GiB。C 碟忙碌 33.55%、讀 30.21 MB/s。E 碟忙碌 2.93%、讀 60.49 MB/s。WSL page cache 57.50 GiB、anon 12.85 GiB。此窗的 Windows sampler 用 2.33 CPU 秒。

11:52 GPU 為 2,500／16,303 MiB，運算 23%。11:50:51 原 Discord bot 服務有重新啟動紀錄，前窗唯一 NVML compute PID 2490670 及 `vmwp` 的 13.07 GB Windows allocation 列均在後窗消失。兩者與卡上用量下降時間相符；缺逐 PID VRAM 使用量及跨層配置對照，無法量化單一程序釋放了多少。[回收後採樣](../artifacts/operations/performance_inventory_20261118T1039/postretirement/)

## 程式修改與前後測速

- 在既有分鐘下載 owner 內，Binance、OKX、Bybit 重用同 kernel boot、同本機掛載、原參照、sealed manifest、原成員 inode／ctime／size／權限／連結及 xattr 完全相符的歷史基底 SHA 證明。原 schema／footer、參照及成員身分持續驗證，首次或變動時重讀 payload。普通讀取與獨立還原稽核仍走原完整校驗。執行端無 fsverity，常規證明的範圍是檔案世代，檢查同身分的底層媒體損壞仍需獨立 SHA。
- 同一標的尾端發布後重用有完整身分 fence 的基底結果。共用工作檔 writer 在原鎖內一次決定既有分片粒度，同一輪少讀一份舊 manifest。跨程序收據由原 owner 單次原子提交，三個 live 收據合計約 192 KiB，涵蓋 2,036 個基底。
- 3 來源、9 個固定標的、相同模擬 API 與完整獨立值讀回。只重用同輪基底時開啟數 93→75，SHA 仍為 216.26 MB，整輪 7.05→11.68 秒。加入持久證明後，未計 Bybit 最終清點的暖更新 SHA 216.26→18.57 MB，整輪 7.11→10.70 秒，CPU 7.39→10.21 秒；不變資料整輪 3.84→4.41 秒。加入原 Bybit 清點並將分片目錄預填到現場大小後，現行版本暖更新 SHA 216.26→75.56 MB，整輪 4.06→5.15 秒、CPU 5.03→5.71 秒。不變工作 3.41→4.67 秒。這些數字保留了讀取工作下降及合成測試延遲／CPU 退步。
- 試行用雜湊直接定位寫入中斷分片。36 個固定尾端更新加獨立讀回，分片名巡訪 11,556→0，平均牆鐘 1.12→3.09 秒、CPU 1.10→3.03 秒。此實作已撤回。正式排程中曾因 writer 在途版本變動拒絕 24 筆發布，另 32 筆碰到容量門檻。這輪保留為失敗證據。隔輪固定版本完成 2,036 筆，保留三個現場 base／tail 獨立唯讀樣本。其 3 分 24 秒、CPU 7 分 57 秒、cgroup memory peak 4.4 GiB，對照前兩輪 5 分 09／17 秒、CPU 15 分 30／50 秒、memory peak 24.6／18.9 GiB。這輪同時含後來撤回的目錄試驗，無法拆出最終保留版本的現場加速量。首次建立收據的正式輪耗時 5 分 49 秒、CPU 15 分 33 秒。
- 下一輪 E ext4 低於原容量門檻，837 筆工作未寫入，三個服務報告均只有容量失敗。11:30 實測 E 工作區可用 84.57 GB、原門檻 85.90 GB，E Windows 實體可用約 421 GB。D 實體可用約 62.96 GB。原工作區容量與 Windows VHD 配置分開記帳。最快完整週期需等 E 合法可用空間回復後，用最終版在同一正式入口重新量測。
- 原保留版本專項回歸 296 通過，7 項失敗全部用事前程式快照重現。失敗涉及既有設定／測試替身介面，保留兩份日誌。另有開發中 373 項相關檢查通過。固定素材每組完整輸出、型別與 API 請求相等。最終程式與測速範圍見[原排程](../artifacts/operations/performance_inventory_20261118T1039/live_intraday_final.log)、[固定輸入 A/B](../artifacts/operations/performance_inventory_20261118T1039/cex_benchmark_v3.json)及[獨立現場讀回](../artifacts/operations/performance_inventory_20261118T1039/live_warm_readback.json)。

## 儲存下界與後續驗收

分鐘尾端現場樣本約 4,840 列，8,192 列分片會為單筆或短重疊修訂重寫整片。用 4,820 列、24 輪追加及修訂實測各代新增配置。各輪獨立讀回，最後 SHA 和所有型別一致。

| 粒度 | 各代新增配置 | 新 Parquet payload | 平均牆鐘 | 平均 CPU 秒 |
| ---: | ---: | ---: | ---: | ---: |
| 8,192 列 | 6,782,976 bytes | 6,623,928 bytes | 0.521 s | 0.511 |
| 1,024 列 | 1,179,648 bytes | 1,024,953 bytes | 0.562 s | 0.532 |
| 512 列 | 589,824 bytes | 346,544 bytes | 0.773 s | 0.761 |
| 256 列 | 688,128 bytes | 346,544 bytes | 1.229 s | 1.179 |

候選 1,024 列在此輸入降低約 82.6% 的新增配置，代價是較多分片與約 7.8% 的牆鐘。正式切換前以完整持有期、交界修訂、回滾、observer 文件數及符合容量的逐標的原子切換驗收。既有舊世代的回收須有確定的保留範圍及原資料恢復證明；同值尾部的寫入量改善無法即時回收原檔。[粒度實測](../artifacts/operations/performance_inventory_20261118T1039/cex_tail_grains.json)

Monitor 10:15–11:17 冷登錄 62 分鐘，寫入 340,819 個來源描述；11:15 程序已有約 179.6 GB 實體讀取。冷建後 allocator 的 RSS 從 1.24 GB 降至 0.88 GB。獨立 socket pin 成功核對 epoch、sequence、237 owners 與三個 leaf，實際等待 299 秒，客戶端 CPU 0.25 秒。活躍堆疊出現在 writable FD／mmap 資格檢查與事件 drain。後續須量化來源依賴註冊、事件套用及資格檢查各自的成本，再以相同 mount／watch／進程身分和競態測試驗證增量化。OpenBB 仍觀察到正常 monitor 的 `tasks GROUP BY` 後端，minute status 已有的事件摘要尚未涵蓋此完整 SQL 的重試期限與動態配額欄位；需要由原 task owner 增量維護摘要，並驗證公開值與定期獨立稽核。Bybit 最終清點在成功輪約 54 秒，已納入前後比較。[Monitor pin 讀回](../artifacts/operations/performance_inventory_20261118T1039/observer_acceptance.json)

11:40–11:42 的日內特徵建置在讀取 258.65 萬列 TAIFEX 選擇權來源時，程序 RSS 由約 20.85 上升到 30.50 GiB。原特徵工作在 11:43 回報 11/17 資料切點有效。隔離候選把 Contract、交易時段與欄位投影移到原串流解碼的物化前邊界，保留同一個 eager 分組、公式及原來源校驗。用 60 萬列固定表測完整選擇權元件，實際解碼 20→6 欄；四輪產出 240 列，日期、型別與資料 SHA 一致。平均牆鐘 1.020→0.387 秒，CPU 1.649→0.850 秒，程序 `VmHWM` 約 395→268 MiB。第一次使用 `ru_maxrss` 受父程序高水位影響，原紀錄保留。已將候選留於隔離副本，因換程式指紋會讓剛成功的正式特徵產物重新全量建置；此元件測速未計全建成本。[隔離 A/B](../artifacts/operations/performance_inventory_20261118T1039/feature_projection/comparison_v2.json)和[適用補丁](../artifacts/operations/performance_inventory_20261118T1039/feature_projection/taifex_options_projection.patch)

隔離候選與事前版本各有 184 項通過、相同 22 項失敗，其列表一致。原優先來源整輪 18 分 11 秒、CPU 24 分 15 秒、cgroup memory peak 36.6 GiB。雖已提交固定面板 generation，11:48 終態仍為 `canonical factorized source recovery has no accepted receipt`，完整優先流程驗收仍待查。末段堆疊指向 `causal_report_events` 的 Python 字典轉 Polars 表；這項工作和選擇權欄位解碼有各自的成本。[候選回歸](../artifacts/operations/performance_inventory_20261118T1039/feature_projection/semantic_regression.log)及[事前回歸](../artifacts/operations/performance_inventory_20261118T1039/feature_projection/semantic_regression_baseline.log)

## 舊資料進度與可回收性

固定 33 個來源的工作表已增量化 101,500／101,514。原 Yahoo owner 續作補回 3 張、1,882 列；剩 14 張原檔缺有效 Parquet framing，等待原 lab203 的 NAS 版本回執或可驗證的替代原始來源。FinMind 43,873、Bybit 4,439 張固定清冊均已讀回通過。此分母為固定工作表清冊。[逐檔續作](source_working_continuation_2026-11-17.md)

既有離線回收清冊 214 個 cohort，起始已完成 212 個。SDK 依原 D manifest、E reader handoff、原 owner 與 unlink journal 接續。截面窗口內曾被現行日內來源 PID 2894863 的舊 C inode 映射擋下，原服務保留逐批進度後重新驗證。最新一輪又遇到原面板建置 PID 3051920 的舊 inode 映射。另一個 close cohort 的現行外部硬連結、247 個未知 E 物件、Yahoo 未復元原件均保留。工作快取兩次 dry run 都只有 5 筆保留、0 可排除。現行 C 用量的原生卷觀測中，該 WSL 發行版底層配置約 2.96 TB，E 的已登錄工作區底層約 3.65 TB；C 已刪成員與 VHDX 實體回收另看收據。

11:51 原 owner 確認 SDK 回收完成，移除 7,555,883 個 C 舊名稱，原 root 與 lock inode 保留。C 配置估計回收總計 42,463,559,680 bytes（39.55 GiB），其中本次觀測期間新增移除 4,775,189 個名稱及 29,531,869,184 bytes（27.50 GiB）。原 `.shioaji/data` 路徑重新讀取 mount 資料，後端為 E ext4；原 placement timer 為 active/waiting。固定離線清冊已完成 213／214。SDK D archive 已提交，獨立 D 回復讀回與 NAS 驗收仍待完成。C 回收後 E ext4 仍僅有約 84.05 GB，距原門檻約 1.86 GB，C 的已回收空間不會增加獨立的 E 檔案系統餘裕。Windows VHDX 實體容量的變化需另驗。[SDK 終態收據](../artifacts/operations/performance_inventory_20261118T1039/sdk_C_retirement_final.json)及[原路徑掛載](../artifacts/operations/performance_inventory_20261118T1039/sdk_reader_mount_final.txt)
