# 五份未套用候選：只分包差異、由 D 還原、再回收

對象僅限原回收清冊中五份有 `blocked_not_applied` 收據及原始 inode 的模擬候選；不包含正式帳本、原始行情或其他工作目錄。使用原遷移服務、來源鎖、使用者／服務引用檢查、不可變快照和逐筆刪除日誌。

1. 五份名單各固定自己的來源索引與 SHA。能由固定 D 快照重現的檔案／位元區間用引用；其他區間每 32 MiB 以內壓縮、存入 D、固定版本。已完成區間由 SQLite 記錄，容量不足或另一發布者持鎖不代表資料遺失。E 不先容納整個候選。

   另一候選若已通過完整 D 還原，後續可複用它的區間配方。條件是檔名、位元組數和原 SHA 全部相同，且當下的 D 固定版本與完整還原證明仍吻合；只追加相容的缺少區段，不覆寫已完成的工作。目標候選仍須重新從 D 驗遍所有檔案。[可重用量清點](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/matched-peer-work-plan.json)是規劃量，實用量由原生工作者的 `paper_range_reuse.added_bytes` 記錄。
2. 每份的 D 根快照保存完整原始索引及還原配方。**還原解碼不使用 C／E 原檔、線上位置資料庫或研究 pin 目錄**；由 D 固定清冊、庫存、載體及差異包讀取位元，逐檔核對原 SHA、總檔數與位元數。稀疏零區也要核對原始 SHA；不能拿較新的正式帳本填補無證據的位元。
3. 來源退役還須重新驗證 D 依賴未變、原候選／鎖 inode 及服務／程序無引用。線上保留 pin 是防止回收被依賴物件的控制，**不是**獨立解碼的資料。只有既有退役日誌能移除該候選的原檔。需求式實體還原須先依原始大小保留空間，重建完再讀回原檔、權限、時間及硬連結後才發 READY。
4. 指標分開：候選已移除的配置區塊估計、WSL ext4 可用空間淨變化、Windows C 實體可用空間淨變化、VHDX 配置變化。後三者是全磁碟觀測，也包含同時運作的其他服務。未執行 WSL 停機壓縮。

重新稽核單份時，先載入 `scripts/runtime_env.sh`，用 `run_fintech_python scripts/run_offline_replay_pair_migration.py --verify-paper-D DATASET SNAPSHOT MANIFEST_SHA`；三個參數出自同一份 D 發布收據。此模式完整串流解碼，只回報比對結果，不使用 E、不退役 C，也不必另外寫一棵展開的目錄。

## 這次的證據

- [分包發布範圍與來源 SHA](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/final-parts-release.json)、[D 供體與來源逐檔比對](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/donor-source-index-comparison.json)、[回收前 WSL／Windows 原生基線](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/space-before.json)。
- [第一份正式 D 根快照讀回](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/first-native-catalog.json)：242,439,088,926 個邏輯位元組、157,076 個檔案；差異包 17,802,427 B、索引 23,042,977 B、配方 43,689 B。這是**依賴固定 D 供體**的增量，不是 40.89 MB 的獨立全備份，也不是已釋放 242.44 GB。
- [第一份實際退役與還原指標](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/first-native-retirement.json)：完整 SHA 核對後，原退役日誌移除 157,075 個候選檔案，原根與零長度鎖保留，配置區塊 78,797,287,424 B。[第一次正式分槽測量](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/space-after-1.json)：WSL 淨增 92,985,491,456 B，Windows C 淨減 6,925,787,136 B；VHDX 實體配置不變。不能把兩者差額歸到候選身上。
- [首次實測超過 WSL 5%](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/first-observed-WSL-five-percent.json)：21:57:38，WSL 可用 155,922,595,840 B（5.06%），Windows C 可用 165,536,833,536 B。相對基線分別為 **+105.02 GB**、**−10.26 GB**，VHDX 配置差 **0 B**；量到時已完成與進行中的候選日誌合計約 91.11 GB 配置區塊。
- [儲存與還原測試](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/physical-staging-tests.log)：包含實體還原、C 登記路徑不可用、D 毀損／缺 pin 不刪除、來源異動拒絕、持鎖重試、原固定 blob 與較新 pack 並存，以及壓縮器內外兩層 RAM 暫存。在 14 個實際分包上核對了[較新封裝與原固定版本](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/fixed-versus-repacked-parts.json)。候選實際進度及分槽測量見[原生進度讀回](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/rollout-status.json)，不把測試或 D 分包當作已回收。
- 清冊切換限原生舊 PID/epoch、固定新版本、同一次開機、正常停止與 120 秒授權。五份通過且 WSL 可用至少 5% 後才在離峰切換一次。不把錯誤、舊 epoch、舊時間戳或未獲 `dates` 與 `record` 確認的輪次算作新清冊。真實發布間隔完整保留；排程 30 秒不保證每個間隔都小於等於 30 秒。[觀測器與公網驗收測試](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/observer-tests.log)。
- [已更正的原觀測器測量邊界](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/legacy-cadence-corrected.json)：五分鐘 10/10 個獨立新讀回。26.58～36.43 秒是**整輪完成日誌**的間隔；舊版在來源 ACK 後還取樣服務趨勢，不能用該時間代替面板發布。新收據在完整面板與摘要檔原子更新完成、來源 ACK 完成時分別打點；任一必要時鐘缺失，不給發布間隔驗收。舊、新正式觀測器各用固定五分鐘窗口，同時保留日誌間隔。
- Discord 維護啟動器原先把包含其他下載器設定的 dotenv 交給 Bash 執行，以 127 中止。現在只讀對應角色的設定，按資料處理；CPU 重試工作不需載入行情與 Discord 憑證。[啟動與重試回歸](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-launch-retry-tests.log)。Gateway、快速快取、正式盤後維護、GPU 原生暖機為不同證據；缺少對應交易日衍生驗收時，不放寬門檻。
- [Gateway 與引擎冷啟動測試](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/launchers-final-tests.log)通過；這兩個仍在線的正式程序沒有重啟，其固定版本尚未包含新的 shell 載入器。正式維護重試器已用新入口成功喚醒原 owner。變動中工作樹的暖機測試曾被版本檢查拒絕，未繞過；另在[正式唯讀版本](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/pinned-warm-window-tests.log)以測試程序跑過 44 項暖機規則測試，並未把它算為八模式已常駐。
- 11/27 盤後[同一讀鎖下的來源驗收](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/current-close-source-proof.json)顯示交易日正確仍可能輸入版本不符。原始目錄和帳本唯讀的重測，TWSE／TPEx 的 2025 與 2026 回應皆在寫可重建的年度重試提示時失敗。現在唯讀、滿盤或配額不足只影響這個提示；若原始回應沒有成功留存或逐位元吻合，整筆仍拒絕。[52 項來源／驗收測試](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/protected-close-semantic-tests.log)。
- [11/29 週日公網抽測](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/public-sunday-opening.json) 只有 13 筆核心 API 回應，不代表交易日已通過。11/30 原盤前、開盤、瀏覽器與 09:20 讀回排程維持；同頁實際版本變動與 503 計數看當天收據。

## 盤後逐項驗收

- `qy3h6ihd` 與 `no51asd` 都各自從 D 解碼通過後才移除來源。三份完成的候選合計 224,694,255,616 B 配置區塊（不含其他候選的部分回收）。[第三份完成後的原生分槽收據](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/space-after-3.json)：WSL 可用 289,404,514,304 B，較起點 +238,504,165,376 B；Windows C 淨增 3,018,014,720 B，VHDX 實體配置差 0 B。
- 原觀測器在[事先固定的 22:08～22:13 窗口](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/old-observer-instrumented-full-journal.json)有 9 輪、8 輪新來源、1 輪 20.001 秒逾時，最新鮮兩次發布最長相隔 63.64 秒。新版驗收同樣保留逾時；另外會保留前 15 分鐘與 11/30 08:25～09:15 整段的結果，不擇優、不拿工作者結束日誌冒充發布時間。
- 11/27 官方收盤的[完整來源驗收](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/public-close-accepted.json)已於 11/29 22:09:49 由正式入口接受。四層都沒有缺件；原始目錄與正式帳本在核對程序中唯讀。原生 Discord 22:20:45 起的收盤訊號快取在 22:21:54 完成八個模式；完整歷史維護是另一份收據。
- Discord 原工作者的[實際輸入對照](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-formal-contract-before.json)拒絕兩個帶未覆蓋空股研究費用的模式與分區換股來源。[隔離修補的同條件讀回](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-formal-contract-candidate.json)驗過八個原模型的費用契約，並從原來源讀回 621 筆換股紀錄。這不是正式歷史算完、GPU 暖機成功或 Gateway 已部署的證明。V8 的已建完整輸入若因容量無法再寫可重建快取，可由獨立年度單程序推論選擇留在 RAM；未放寬磁碟安全水位、正式輸出、來源完整性或多程序協調。

## 五份回收完成，服務分開驗收

[五份逐檔 D 還原、版本與來源讀回](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/all-five-complete-readback.json)：共 **610,239 個原始檔、1,129,283,954,884 B 邏輯內容**，從固定 D 物件串流解碼比對，未建立五棵展開的暫存樹。回收 610,234 個候選檔，共 **310,527,295,488 B 配置區塊**。保留五個原鎖與冷庫入口；空的目錄骨架不是資料副本。五份的 E 全量暫存次數皆為 0；不碰正式帳本或原始行情。

| 11/29 22:50:21 原生測量 | 回收前 | 五份回收後 | 淨變化 |
| --- | ---: | ---: | ---: |
| C 所在 WSL 可用空間 | 50.90 GB（1.65%） | 374.97 GB（12.17%） | **+324.07 GB** |
| Windows C 槽實體可用 | 175.80 GB | 174.89 GB | **−0.91 GB** |
| WSL 虛擬磁碟實際配置 | 3,089.77 GB | 3,089.77 GB | **0 B** |

GB 採十進位。全槽淨變化包含同期其他讀寫；只把候選日誌的配置區塊歸於本次回收。數字取自[原生分槽收據](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/space-after-5.json)。

- 觀測器首次切換曾失敗：舊程序雖已持久化失效原因，卻超過 systemd 的 30 秒停止期限；新版又拒絕正式 `artifacts/live` 目錄別名。保留[舊 epoch、停止證據與重新註冊收據](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/observed-stop-and-reenrollment.json)；只接受指向正式 `service_data/live` 目錄的已知別名，不接受檔案連結、任意別名、舊時間或仍存活的前任。新 epoch 完成完整盤點並通過核對前都不是新清冊。
- Discord 受控版本已在與正式工作者同環境的[原生 CUDA 測試](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-native-targeted-v4.log)通過 130 項；用[真實來源](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-v4-real-source-contracts.json)確認八個模式費用契約與換股清冊。較廣回歸另有五項訓練／其他市場測試在[未修補的正式基線](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-baseline-unrelated-abi-tests.log)也失敗，不能宣稱全庫通過。正式維護、同一個 Gateway 的模型駐留均須分開憑實際收據驗收。限時部署只採用本次受控版本；不改共用憑證、不在早盤重啟、不調整引擎或模型契約。
- 回收後的[週日公網實測](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/public-after-all-five.json)：11 個已觀測核心請求為 10 個 200、1 個 304，0 個 503，無瀏覽器例外。不是 11/30 的開盤驗收；[原排程](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/native-schedule-readback.json)在 08:29、08:59 開始監聽，08:58:30 再啟動公網瀏覽器，09:20 才核對兩階段。最新狀態請查[持續更新的原生證據](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/rollout-status.json)。

11/29 23:03 的[八模式實際歷史末日](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-formal-dates-before.json)只有 Multi-Basis／多基底 22 的報酬與 fold 完成標記都到 11/27；1 億模式仍到 11/26。八份收盤快取不等於八份完整正式報告。修正後的[同版本實源排程判斷](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/actual-missing-close-admission-readback.json)只對缺一天的 1 億模式找出 11/27 的原交易日工作，沒有替兩個已完成模式重排；這份讀回沒有派工。原工作者另會核驗目前官方收盤、該模式已提交的同版本訊號、過去報表末日與既有工作狀態，才以當下時間補排，不偽造週日交易或覆寫 11/26 紀錄。[150 項原工作者測試](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/genuine-original-session-final-tests.log)。

23:17:32 [正式 Discord 程式切換收據](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-v4-adoption-231342-result.json)確認 Gateway 重連、其他受保護服務不變、事件／委託／成交三份前綴一致。23:19:56 原工作者建立 11/27 的 1 億模式工作。這次切換的驗收是程式採用，不是暖機：原應用程式在啟動後第二次讀取 dotenv 會蓋掉限時暖機設定。[同設定檔 A/B](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/native-double-env-readback.json)實測原版本關閉、僅修補 Python 設定讀取的後繼版本開啟；[後繼版本原生 CUDA 回歸](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-native-targeted-v5.log)通過 131 項。只有正式新程序、相同 run ID、八模式各自成功且 GPU 駐留的收據可認列原生暖機。測試或排程均不等於這張收據。

## 11/30 凌晨交接：盤後報表、來源清冊與公網各自判定

11/29 23:33:23 已採用[正式 Discord V5](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-v5-adoption-233111-result.json)。該正式 Gateway 的[原生暖機](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/actual-v5-warm-observation.json)在 23:33:08 完成八模式，共 29.144 秒；限時盤後暖機結束後正常釋出 GPU，不等於 11/30 盤前已暖機。正式工作者沿用原交易日，只有能對應到舊失敗和修正版的四個工作[提早進入原重試流程](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/qualified-failed-job-v5-apply.json)，不改費率、原委託或成交。

23:59 的[隔離版本逐模式讀回](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-formal-after-readback-2026-11-29T155915.json)已有六模式的報酬表末日與 fold 完成日期都到 11/27；剩 Projection L1、V8。V8 缺的指定快取檔名不在[固定 D 原始檔案索引](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/v8-fixed-D-catalog-identity.json)裡，不代表原始行情不存在。壓縮目錄的原讀取器遇到 D 重新掛載，不能只靠相同大小與時間假設內容相同：原 SHA、原快照與現有檔案世代均須吻合，再逐包完整重算 SHA 才允許使用。既有 E 可寫層保留，不複製或全量解壓 D；[回歸](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/fixed-minute-remount-tests.log)。即時證據把「已產生雜湊收據」「讀取器可用」「報表已完成」分開。

新觀測器正式取得新 epoch。事先固定的[首五分鐘](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/new-observer-cadence.json)9 輪中有 7 輪新、2 輪保留，計入窗口兩端最長 103.24 秒沒有新清冊；[首十五分鐘](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/new-observer-first-15m.json)30 輪中有 24 輪新、6 輪在等來源證明回覆時逾時，最長 234.86 秒。不是每 30 秒成功。每輪必須有本次來源證明、相同世代的 record／dates 消費確認及實際原子替換時鐘；不能把來源未確認時發布的舊值、或稍後才輸出的工作日誌當作新清冊。

11/30 00:03–00:09 與 00:09–00:15 另外用原生服務實測[固定串行／並行窗口](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/native-aux-trial-plan.json)。只重疊相互獨立的本機讀取，原來源快照仍留在同一執行緒；有缺證的一輪不啟用，過期即恢復原路徑。[246 項回歸](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/aux-overlap-complete-tests.log)。窗口包含所有失敗；另紀錄實際串／並行策略、讀取耗時及從啟動到原子替換的耗時，不能拿額外試驗覆蓋首十五分鐘失敗。11/30 的公網驗收要讀真實 Chromium 同一分頁逐模式版本與實際 HTTP 回應，不以週日樣本代替。

| 正式服務固定窗口 | 實際新發布 | 本機讀取 p50 | 開始至公開狀態替換 p50／p95 | 最長沒有新發布 |
| --- | ---: | ---: | ---: | ---: |
| [串行](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/new-observer-reader-trial-serial.json) | 13／13 | 3.84 秒 | 11.30／20.40 秒 | 40.81 秒 |
| [並行](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/new-observer-reader-trial-overlap_v1.json) | 11／11 | 4.35 秒 | 11.15／28.58 秒 | 48.60 秒 |

這是相同正式入口的兩個連續時段，來源負載並非恆定；不能推論並行一定比較慢，但沒有足夠依據常態啟用。最慢輪來源回覆 253.48 ms，本機逐筆清冊耗時 17.40 秒、分鐘清冊 7.20 秒。試驗設定已退場，保留來源驗證、逐筆清冊鎖／快取讀取／建置／寫入時鐘，以及下一個真實開盤的固定觀察窗口。

11/30 00:07 [Projection L1 正式報表也已通過](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/discord-formal-after-readyset-bca3075f0571aefb0b4a8b259f087b31a4141c6ae67338047199205a37b383c5.json)，累計 7／8；V8 仍待來源與原讀取器，沒有推算成績。00:14 的[公網閘道啟動後讀回](../artifacts/operations/paper-streamed-d-20261129.KRAO2g/public-1130-after-gateway-start.json)首頁與搶先看均為 200，搶先看回傳八模式及已完成的 11/27，耗時 3.90 秒。不能由此證明 08:30／09:00 會在一秒內更新或不會有 503。兩階段均排定由正式公網瀏覽器實測，09:20 的彙整器同時檢查同頁實際更新及期間沒有觀測到 503。
