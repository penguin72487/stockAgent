# stockAgent 文件索引

從根目錄的 [`README.md`](../README.md) 開始。它包含安裝、資料冷庫、自助解封、
Syncthing 驗收、下載、訓練與服務操作的日常指令；本頁負責把深入文件依用途分類。

閱讀優先序：

1. 執行工作前先看現行正確性契約。
2. 部署或維運使用 operational runbook。
3. 修改某個市場／策略時再讀對應設計文件。
4. 歷史 review 只作 provenance，不覆蓋現行程式、config 或契約。

## 現行正確性契約

- [`project_architecture.md`](project_architecture.md)：全專案模組／服務責任導航與可重建的 AI 可讀清單。
- [`architecture_modernization_2026-10-03.md`](architecture_modernization_2026-10-03.md)：第一性原理分析、開發清單與真實工作流效能比較。
- [`architecture_readiness_repair_2026-10-03.md`](architecture_readiness_repair_2026-10-03.md)：續作的破產收益、來源版本一致性、服務修復及冷封存恢復驗收。
- [`architecture_technology_trials_2026-10-03.md`](architecture_technology_trials_2026-10-03.md)：Parquet／Arrow／Polars／DuckDB、PostgreSQL、DuckLake、Iceberg、Temporal、TypeScript、systemd 的真實引擎試驗與 Miniforge／Mamba 工作流程。
- [`architecture_unresolved_repair_2026-10-03.md`](architecture_unresolved_repair_2026-10-03.md)：混合分鐘來源 schema 的正式修復、同一快照的離機 PG 還原與當下遠端 Mamba／還原並行度實測。
- [`target_architecture_execution_2026-10-03.md`](target_architecture_execution_2026-10-03.md)：目標的五階段實作、真實跨節點控制／還原、遠端重建與相容性驗收。
- [`remote_build_workflow.md`](remote_build_workflow.md)：依遠端機器條件實測完整工作流、重測候選並套用版本綁定的最快設定。
- [`remote_build_measurement_2026-10-03.md`](remote_build_measurement_2026-10-03.md)：遠端 CPU quota／NUMA／RAM 清冊與完整來源建表的實測紀錄。
- [`packaging_and_runtime_releases.md`](packaging_and_runtime_releases.md)：可安裝套件、角色依賴、code/runtime receipts、GPU admission 與 API 型別邊界。
- [`../AGENTS.md`](../AGENTS.md)：point-in-time、fee/mask、checkpoint、重現性與目前量測建議。
- [`training_spec.md`](training_spec.md)：第一性訓練、評估、checkpoint 與驗收契約。
- [`training_mode_adapter_architecture.md`](training_mode_adapter_architecture.md)：共用訓練核心與模式 adapter 邊界。
- [`tw_execution_modes.md`](tw_execution_modes.md)：台灣日／現金／隔夜 execution mode 語意。
- [`windowed_tensor_pipeline.md`](windowed_tensor_pipeline.md)：lazy window 與 panel-slab 表示。
- [`temporal_multi_basis.md`](temporal_multi_basis.md)：online-safe temporal multi-basis 表示。

## 資料與多機維運 Runbook

- [分鐘資料全量驗證與自動入庫](minute_validation_and_recipes_2026-10-07.md)：下載終止、內容驗證與來源覆蓋分開驗收，保留真實缺口與試組合證據。
- [訓練資料集組合方法](training_dataset_rebuild_methods.md)：各家族 canonical builder、歷史逐項清冊、固定來源配方及遠端按需重建。

- [`ducklake_temporal_replication_2026-10-05.md`](ducklake_temporal_replication_2026-10-05.md)：最新正式四節點 lakehouse、PostgreSQL-backed Temporal、rclone 按需複寫、自動 NAS archive 與恢復證據。
- [`lab203_immutable_lake_relay_install_2026-10-05.md`](lab203_immutable_lake_relay_install_2026-10-05.md)：已完成的一次性固定 relay 安裝；日常不需逐批轉貼。
- [`nas_send_verify_parallel_2026-10-06.md`](nas_send_verify_parallel_2026-10-06.md)：來源持續發布、lab203 同時驗收、個別失敗固定重傳及實際暫存容量控制。
- [`nas_source_backpressure_repair_2026-10-07.md`](nas_source_backpressure_repair_2026-10-07.md)：來源暫存回收的失敗批次飢餓修正、容量／SnapshotError 診斷，以及固定剩餘清冊驗收。
- [`nas_sync_completion_2026-10-08.md`](nas_sync_completion_2026-10-08.md)：36,096 檔冷庫清冊全部 NAS 機器驗收、雙向傳輸收斂、immutable 來源積壓清空，以及後續增量的自動接續。

- [`all_services_boot_recovery_2026-10-05.md`](all_services_boot_recovery_2026-10-05.md)：Windows／WSL 持續存活、正式 owner 退避與依賴接續、命名空間一致的自動稽核及跨節點驗收界線。
- [`four_node_storage_architecture_2026-10-04.md`](four_node_storage_architecture_2026-10-04.md)：
  penguin／Vast／lab203／NAS 的檔案系統實測、資料權責、完成產物自動回傳與精確 cold 重建 ACK 後的受控回收。
- [`four_node_storage_optimization_2026-10-05.md`](four_node_storage_optimization_2026-10-05.md)：
  四節點清冊、CPU quota／雙 socket 實測、D 原生完整還原、縮短共用鎖與訓練機角色。舊 cache 回傳重試流程已退役。
- [`lab203_complete_backup_rollout_2026-10-04.md`](lab203_complete_backup_rollout_2026-10-04.md)：全量冷庫盤點、明確放棄已缺歷史、硬體實測與 NAS ACK 後有界傳輸回收。
- [`lab203_automatic_backup_2026-10-04.md`](lab203_automatic_backup_2026-10-04.md)：持續自動同步／NAS 檔案驗收；固定程式一次安裝後，自動派送 packed 與新 PostgreSQL 邏輯狀態的還原任務、重試及回傳。
- [`lab203_parallel_backup_2026-10-04.md`](lab203_parallel_backup_2026-10-04.md)：四批並行來源與接收管線、來源完整流程實測、失敗獨立重排，以及 lab203 固定 v10 修正升級與實際 NAS 並行度量測。
- [`continuous_nas_backup_2026-10-04.md`](continuous_nas_backup_2026-10-04.md)：來源端持續增量服務、lab203 既有 worker 回傳收據交接、固定 NAS snapshot 重建與受控 USB 金鑰保管。
- [`lab203_nas_recovery_acceptance_2026-10-04.md`](lab203_nas_recovery_acceptance_2026-10-04.md)：lab203 本機執行三個固定 NAS snapshot 的 packed／SQL 獨立驗收；USB 保管已由使用者確認完成。
- [`agent_workflow.md`](agent_workflow.md)：本機 agent 工具安裝、唯讀狀態、任務紀錄與 tmux／systemd 命令監督。
- [`agent_terminal_tools_2026-10-07.md`](agent_terminal_tools_2026-10-07.md)：zsh／mosh／Herdr／tmux 實測、採用的 SSH 連線重用設定與完整操作方式。
- [每日技能與手冊稽核](agent_workflow.md#每日技能與手冊稽核)說明如何核對現役訓練實例、預覽並同步自訂技能。[2026-10-06 同步紀錄](codex_skill_sync_2026-10-06.md)保留當時的合併、備份與載入驗收，舊命令僅供查考。
- [`stockagent-storage-operations` skill](../.agents/skills/stockagent-storage-operations/SKILL.md)：供其他 agent 使用的四節點操作流程；含進度查詢、唯一 owner、自動 NAS 備份、遠端按需資料與恢復／回收判準。
- [`control_plane_workflow.md`](control_plane_workflow.md)：正式固定程式碼驗證 owner，以及 PostgreSQL 工程工作、版本／lease／attempt、私有節點與備份還原。
- [`architecture_production_completion_2026-10-05.md`](architecture_production_completion_2026-10-05.md)：第一性原理技術取捨、四節點正式服務、精確 code work 與重啟／同步驗收。
- [`penguin_source_only_storage_2026-10-01.md`](penguin_source_only_storage_2026-10-01.md)：
  現行源本／服務機分工、遠端按需訓練生成、公開資訊與來源清單、安全清理收據及保留阻礙。
- [`markets_storage_review_2026-10-03.md`](markets_storage_review_2026-10-03.md)：
  markets 容量排名、歷史規則版本、服務保留範圍及逐檔冷覆蓋差異；不是刪除許可。
- [`markets_safe_retirement_2026-10-03.md`](markets_safe_retirement_2026-10-03.md)：
  四個研究目錄的完整 D 冷封存／立即回收、恢復指令及 117 個期貨解析版本的保留阻礙。
- [`vastai_storage_cleanup_2026-10-04.md`](vastai_storage_cleanup_2026-10-04.md)：
  Vast 容量盤點、逐檔核 SHA 去重、到期熱副本回收及 QUIC 冷索引／產物 ingress 修復。
- [`vastai1t_training_layout_2026-10-07.md`](vastai1t_training_layout_2026-10-07.md)：訓練結果與 panel／cache／code 分流，固定搬移排程、遺失結果還原及七天熱保留。
- [`vastai1t_storage_cleanup_2026-10-06.md`](vastai1t_storage_cleanup_2026-10-06.md)：
  現場清冊、unused materialization 回收、測試產物直接丟棄及活動訓練保護。
- [`vast_all_artifacts_cold_return_2026-10-04.md`](vast_all_artifacts_cold_return_2026-10-04.md)：
  全部遠端 markets／ablations 的逐項 D 封存、獨立恢復、回收安全閘門和自助進度／恢復指令。
- [`vast_bulk_compressed_return_2026-10-04.md`](vast_bulk_compressed_return_2026-10-04.md)：
  一次性整根 tar/zstd 回 D、Windows 原生 binary I/O、cache 精確去重、續傳和逐根冷驗證回收。
- [`vast_sync_cleanup_acceleration_2026-10-04.md`](vast_sync_cleanup_acceleration_2026-10-04.md)：
  共用鎖交接、精確批次掃描、Vast 索引傳輸實測與當時的回傳、NAS 補齊及四個來源回收紀錄。
- [Vast 驗證與歷史回傳退役紀錄](vast_verification_decommission_2026-11-09.md)：
  舊批次的來源與收據保留，完成狀態須逐批查證。訓練成果回傳見[自動冷保存](automatic_cold_storage.md)。
- [`packed_dataset_storage.md`](packed_dataset_storage.md)：現行 packed 冷庫、增量 pack/blob、
  多寫者 head、materialize、lease 與非持久 Vast 的 index-only edge cache；
  penguin 以現行儲存契約的 D 槽單份主冷庫為準，舊 C retention 不再啟用。
- [`packed_cold_backup.md`](packed_cold_backup.md)：已退役 C→D 獨立備份的歷史救援說明，
  不是現行部署指令；D 單份主冷庫見 [`d_cold_store_migration_2026-09-25.md`](d_cold_store_migration_2026-09-25.md)。
- [`live_artifact_sync.md`](live_artifact_sync.md)：退役的 artifacts hot transport 與現行
  完成產物 cold release、衝突政策、hard-link 去重；不得重建舊 folder。
- [`storage_pressure_maintenance.md`](storage_pressure_maintenance.md)：磁碟高水位下只回收
  allowlisted 可重建編譯快取、訓練程序保護與 receipt 稽核。
- [`automatic_cold_storage.md`](automatic_cold_storage.md)：既有 owner 的自動增量回傳、
  完整恢復／新鮮 ACK 後回收、七日熱租約、Vast 明確 compiler profile 和單一唯讀狀態入口。
- [`desync_multiwriter_sync.md`](desync_multiwriter_sync.md)：舊 desync snapshot 的遷移／救援流程；
  不再是新部署的日常入口。
- [`RUN_GUIDE.md`](RUN_GUIDE.md)：補充 operator 指令；使用前仍要核對當前 config 與本機路徑。
- [`data_api_credentials.md`](data_api_credentials.md)：資料 API credential 邊界。
- [`public_dashboards_architecture.md`](public_dashboards_architecture.md)：公開面板的唯讀邊界、資料責任、快取、前端更新、安全與部署驗收契約。
- [`acquisition_pages_hierarchy_2026-10-03.md`](acquisition_pages_hierarchy_2026-10-03.md)：抓取頁摘要優先、來源機制差異、原生折疊與共用呈現層。
- [`acquisition_pages_engineering_2026-10-03.md`](acquisition_pages_engineering_2026-10-03.md)：抓取網頁全鏈架構、先行方案、故障／競態／按需工作量、安全與正式站驗收。

## 資料取得、修復與儲存

- [下載器功能清冊與驗收](downloader_function_audit_2026-12-01.md)列出各來源、實際下載能力、FinMind 續費與到期行為，以及可重跑的測試與讀回檢查。

- [TEJ 目錄故障自動恢復與下載驗收](tej_metadata_self_healing_2026-10-10.md)：未送出負證據、持久逐表退避、共享介面恢復、原始欄位逐值核對及唯讀網頁通道狀態。

- [新聞逐來源自適應容量與正式驗收](news_adaptive_capacity_2026-10-09.md)：65 個鉅亨分類、批次／日期範圍、階梯測速與恢復、Fed PDF／舊版解析、清冊及可驗證的未完成邊界。
- [鉅亨新聞抓取效率與分頁修復](cnyes_news_acquisition_efficiency_2026-10-09.md)：批次正文、日期自適應分區、實測速率、限流降速與同 owner 持久化驗收；不冒稱全歷史抓完。

- [`tej_smart_wizard_acquisition_2026-10-02.md`](tej_smart_wizard_acquisition_2026-10-02.md)：TEJ 全 30 類／255 表／45,826 欄清冊、v4 可操作來源範圍驗證／下載器、桌面與 API 限額邊界、唯讀進度網站及未完成驗證。
- [`tej_startup_search_2026-10-05.md`](tej_startup_search_2026-10-05.md)：登入後 Windows／WSL 自動恢復、精確搜尋／操作等待優化、通道 drain、收據／網頁／AB／BA 驗收，以及登入前任務的管理員權限缺口。
- [`tej_full_flow_speed_2026-10-05.md`](tej_full_flow_speed_2026-10-05.md)：TEJ 全流程操作與有限換表優化、真實來源完整 AB／BA、批次讀回候選拒絕、部署收據與剩餘速度瓶頸。
- [`tej_smart_wizard_export_runbook_2026-10-01.md`](tej_smart_wizard_export_runbook_2026-10-01.md)：維運 runbook，記錄 Smart Wizard 查詢復原、日期／欄位讀回、Excel 唯讀擷取、單位轉換與有限樣本驗收。
- [`tej_smart_wizard_inventory_2026-10-01.md`](tej_smart_wizard_inventory_2026-10-01.md)：TEJ 已讀資料表逐欄清冊、未讀目錄、兩階段取得與後續跨來源校驗候選；尚未完成全帳號歷史權限查驗。
- [`finlab_stage_eta_scheduling_2026-10-01.md`](finlab_stage_eta_scheduling_2026-10-01.md)：FinLab 分階段 ETA、SDK 增量查核、防飢餓與動態剩餘配額排程，含公開畫面及計算驗收。
- [`finmind_tick_efficiency_2026-10-03.md`](finmind_tick_efficiency_2026-10-03.md)：FinMind 106 項清冊、剩餘分鐘／分點／tick、可逆日曆排除、價差 tick 整日形狀與分階段估時；工程快照，不是全歷史完整性保證。
- [`finmind_progress_calendar_repair_2026-10-03.md`](finmind_progress_calendar_repair_2026-10-03.md)：FinMind 進度與重試條件估時、台股官方休市尾端、缺漏優先／共享配額快照、計算與正式網頁驗收。
- [`finmind_resilience_throughput_2026-10-04.md`](finmind_resilience_throughput_2026-10-04.md)：FinMind 同源故障探測、排程成本、SQLite 連線釋放、共享配額及實際短窗吞吐／新資料／原歷史保留驗收。
- [`tw_public_download_resume_and_rate_limits.md`](tw_public_download_resume_and_rate_limits.md)：
  台灣公開資料 rebuild、repair、daily、續傳與 rate limit。
- [`openbb_archive_downloader.md`](openbb_archive_downloader.md)：OpenBB archive ingestion、resume 與 compaction。
- [`okx_historical_features.md`](okx_historical_features.md)：OKX 歷史資料與 feature 契約。
- [`dune_sec_crypto_etf_history.md`](dune_sec_crypto_etf_history.md)：Dune、SEC 與 crypto ETF 歷史來源。
- [`columnar_storage_architecture.md`](columnar_storage_architecture.md)：columnar storage 設計。
- [`shioaji_hft_dataset.md`](shioaji_hft_dataset.md)：Shioaji Tick/BidAsk capture 與 HFT dataset。

## 訓練、策略與解釋

### 台股與日內

- [`tw_day_trade_daily_no_default.md`](tw_day_trade_daily_no_default.md)
- [`tw_day_trade_realistic_execution.md`](tw_day_trade_realistic_execution.md)
- [`tw_minute_kbar_research.md`](tw_minute_kbar_research.md)
- [`tw_minute_cash_asset_contract.md`](tw_minute_cash_asset_contract.md)
- [`tw_public_explainability_guide.md`](tw_public_explainability_guide.md)

### 期貨與選擇權

- [`tw_index_futures_day_strategy.md`](tw_index_futures_day_strategy.md)
- [`tw_futures_portfolio_day.md`](tw_futures_portfolio_day.md)
- [`tw_stock_futures_day_trade_minute.md`](tw_stock_futures_day_trade_minute.md)：08:45 決策、08:46 分鐘執行、13:30 退出的個股期貨當沖。
- [`tw_index_derivatives_day_multi_basis.md`](tw_index_derivatives_day_multi_basis.md)
- [`tw_index_derivatives_tick_strategy.md`](tw_index_derivatives_tick_strategy.md)

### 跨資產

- [`cross_asset_standalone.md`](cross_asset_standalone.md)

## Review 與歷史工程快照

- [`prompt_audit_2026-10-13.md`](prompt_audit_2026-10-13.md) 合併雙節點新增偏好，修正機器訊息抽取與數值實驗限制，補上新增策略流程並同步驗證既有 7 個 skills。
- [`prompt_audit_2026-10-06.md`](prompt_audit_2026-10-06.md) 納入 penguin／Vastai1T 主對話、後續偏好修正及既有技能整理；7 個自訂 skills 已合併同步並驗證兩邊實際載入。
- [`prompt_audit_2026-10-05.md`](prompt_audit_2026-10-05.md) 是新增儲存 skill 與偏好的增量稽核，釐清低頻 NULL／訓練視圖、正式服務恢復、可攜交接及 dry run 的實際副作用。
- [`prompt_audit_2026-10-04.md`](prompt_audit_2026-10-04.md) 是後續指令與偏好的增量稽核，涵蓋自動化／並行、重試、特徵 panel 與具名研究修正。
- [`prompt_audit_2026-10-03.md`](prompt_audit_2026-10-03.md) 是提示規則與個人偏好的增量稽核，包含來源、適用範圍與本輪驗證。
- [`user_working_preferences_2026-09-30.md`](user_working_preferences_2026-09-30.md) 是個人偏好技能的初次建立紀錄；後續修正見上方稽核。
- [`PROJECT_REVIEW_2026-09-05.md`](PROJECT_REVIEW_2026-09-05.md) 是該日全專案 review 的歷史快照，包含當時修正、驗證與保留的決策邊界；後續架構進度見本頁現行架構文件。
- [`PROJECT_REVIEW_2026-08-10.md`](PROJECT_REVIEW_2026-08-10.md) 保留為當時的 review 快照。
- `ARCHITECTURE_REVIEW.md`、`COMPREHENSIVE_ANALYSIS.md`、`FIXES_*`、
  `OPTIMIZATION_*`、`EXECUTIVE_SUMMARY.md`、`ANALYSIS_INDEX.md` 與
  `CODE_ORGANIZATION.md` 是特定日期的工程快照。
- `QUICK_START_GUIDE.md` 與舊 review 中的命令可能早於目前 runtime、config 或 storage
  架構；執行前以根 [`README.md`](../README.md)、`--help` 與現行 YAML 為準。

新增永久文件時，必須在本頁標明它屬於現行契約、維運 runbook、研究／策略文件，或
歷史快照，避免舊量測被誤當成不可變規格。
