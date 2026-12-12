# C 快取與研究產物：按需讀取及原值封存

## 11/16 21:01：合成測試子目錄回收與原排程接續

本輪先核對原剩餘 E benchmark roots：合計 8,673,882,112 allocated bytes，
其中兩個 performance parents 混有 native rollback，不能整根當測試副本刪除。
新 v3 policy 僅登錄五個已完成的合成測試 children：`maps_flow`、
`response_cache`、`openbb_key_lookup`、`full_flow`、`openbb_key_lookup_retry`；
兩個 `native_rollback` siblings、其他 native backup／rollback、mounted minute
fixtures 與 247 未確認物件繼續保留。完整 child paths 及固定 policy identity 見
`configs/data_sync/workspace_benchmark_disposition_20261116_v3.json`。

原 discard owner 完成 fresh dry run，0 blockers；602 項相關語義及 observer
測試通過後，由同一既有 service 自動 apply。21:01:10 完成 **5／5**，
journal 估計釋放 **1,656,504,320 allocated bytes（1.54 GiB）**，
移除成員的 logical bytes 為 1,582,155,892。兩個原生回滾根的 4 個 metadata
成員，在前後 census 的 inode／mode／links／size／mtime／ctime 均未變；
這不是 rollback payload 的獨立 SHA 或 NAS 驗收。v1、v2 舊收據保留，
新 v3 有自己的 policy/state generation，沒有原地改寫舊清理結果。

原遷移 timer 隨後完成 `offline-workset-futures-8f4ca9254650bbdc`：
固定 D manifest `b6530c694319b33f0235252f579103fc489486ca2c004cb21c59371d7d046ee2`，
原 C journal 在 21:04:57 回收 61 個名稱，估計釋放 12,386,304 allocated bytes。
這是新增的一份研究，不重複算入先前四個大根的 220.64 GiB。
21:09 非原子佇列為 **112 completed、102 waiting_retry**；101 筆仍是容量，
1 筆舊 close candidate 仍有現行外部 hardlink。永豐仍有 4,928,195 個 pending
名稱，實際 E admission 缺口仍約 32 GiB；其他原 writer 會使用釋放的空間，
不能拿此次 gross 回收量推算 E 淨可用量或承諾完工時間。

新 observer／public owner 只採用明確兩個 source overlay，1,714 個原生唯讀
source bindings 已核對；v130 桌面／手機驗收確認 5／5 清理結果分列在 E。
兩次公開 HTTPS generated clocks 為 **13:07:11.736Z、13:08:12.857Z**，
相差 **61.12 秒**，回應耗時 **1.12／1.51 秒**。原 SDK continuation 與 retry
clock 同時保留。247 未確認物件、lab203、TRIM 與其他視窗的 factorized
generator 未納入修改；沒有擴大原 3 TiB 工作卷或降低任何容量 floor。

本段私有證據：`benchmark-v3-tests.xml`、`benchmark-v3-native-acceptance.json`、
`benchmark-v3-rollback-before.json`、`benchmark-v3-new-C-completions.json`、
`benchmark-v3-owner-after.json`、`public-v130-native-proof.json`、
`browser-v130-retry-count.json`、`public-v130-minute-readback.json`，位於
`artifacts/data_quality/c_sdk_research_archive_20261116/`。擴容選擇尚未收到
使用者回答；原 timer／每分鐘觀測會繼續運作，完整遷移仍未完成。

## 11/16 晚間：清冊平方複雜度修復與公開頁面驗收

公開 API 的實際診斷曾出現一次 restart 後的 504，其後仍需約 11–13 秒
回應。對完整投影 profile 找到重複 enrollment 讀取：冷啟動計入匯入可達
953 次；每個來源 label、`scope()` 及 `source_view()` 都重讀並驗證近 200
個項目的相同清冊。這是 O(N²) 的重複中繼資料運算，與搬移資料量無關。

修正後，refresh 及 labels 共用本次已完整驗證的 rows；保留全部 existing
identity precheck、缺席來源的舊保護範圍，以及後續 copy／reader／retirement
驗收。沒有跨 generation 的清冊 cache。原 frozen v128 程式與新版，以同一
真實快照、同一 `now` 做完整公開投影 ABBA：

| 次序 | 投影耗時 | 清冊讀取 |
| --- | ---: | ---: |
| 舊 | 5.0547 秒 | 571 |
| 新 | 0.3670 秒 | 1 |
| 新 | 0.4155 秒 | 1 |
| 舊 | 4.5857 秒 | 571 |

四次完整輸出 SHA-256 均為
`c1428bfc570a4417f965e679b706098db3567dc6bccaa21316c738219a5327b3`。
這是全公開投影的實測，不能當作全部封裝／搬移吞吐提升。新增回歸另驗證
128 個 enrollment 僅讀一次、後續新增立即可見、缺席的舊來源仍保護、
已登錄 identity 變更仍拒絕；相關共用、交接、排程及監控 **781 passed**。

v128 公開頁已通過 1440／390 桌面及手機的真實 API rendering，確認永豐
pending、原 retry 時鐘、舊來源封包與最新已發布項目分列，沒有 pageerror
或水平溢出。公開 generated clock 實際從 12:31:28Z 前進至 12:33:11Z；
這兩次包含 observer restart，間隔不是穩態的每 60 秒證明。v129 載入後的
穩態 clock／延遲驗收另存，不把排程設定當作實際分鐘更新成功。

v129 已於 20:41 載入原 observer 與 public owner；1,714 個原生唯讀 source
bindings 通過核對，overlay 僅選本次兩個模組。桌面／手機真實快照驗收通過。
隨後三次公開 HTTPS generated clocks 為 **12:45:11.865Z、12:46:11.733Z、
12:47:11.844Z**，相差 **59.87／60.11 秒**；端到端讀回耗時
**1.18／1.41／1.39 秒**。原 timer 持續自動重試，沒有重新啟動交易服務。

20:48 的本機非原子清點為 **111 completed、103 waiting_retry**；後者有
102 筆 E 容量等待、1 筆舊 close candidate 的外部硬連結仍被現行來源引用。
這一筆保留原始引用；不為清空佇列而 unlink。永豐剩餘 4,928,195 名稱，
原 admission 的 E 缺口仍約 32 GiB。E Linux 資料卷目前約為使用者原指定
3 TiB，而外層 E 實體尚有約 762 GiB（12:46 native Windows observation）。
擴大同一工作卷 128 GiB 或維持原上限的選擇已提出，尚未取得回答；沒有
擴容、降低 floor 或啟動 TRIM。這些等待仍無可信的有限完工時間。

本段證據：`public-v128-projection-profile.txt`、
`linear-enrollment-benchmark.json`、`linear-enrollment-tests.xml`、
`browser-v128-retry-count.json`、`public-v128-minute-readback.json`，均位於
`artifacts/data_quality/c_sdk_research_archive_20261116/`。
最終載入、分鐘更新及本機等待分類另見 `public-v129-native-proof.json`、
`browser-v129-retry-count.json`、`public-v129-minute-readback.json`、
`linear-finalization-owner-status.json`。

## 11/16 20:02：封包完成階段的容量、格式與排程阻塞

原 prepared-install timer 已自行完成一筆 Coinmetrics 封包交接，沒有另開
publisher 或強制清除鎖。原有 64 個 D 物件改為 2 個，encoded bytes 從
5,585,537,308 降至 4,872,207,822；44,685 個來源檔案及其原始中繼資料、
portable fingerprint 保持一致。新 manifest 為
`f4f94d5c971ece5a869ee8571ad44dd115aef4b589a0ae94c3cd06c36196f768`。
原 install／cleanup journal 確認移除 4 個 E 暫存成員，合計
**4,881,133,006 encoded bytes（約 4.55 GiB）**；這是已刪成員長度，
不能當成量測過的 allocated 或 E 淨可用空間增加。

本次修正三個已重現的阻塞：

- 普通 sealed generation 只須寫入有界控制檔，原 admission 卻固定要求額外
  1 GiB E 容量。現在按實際 prepared／install／cleanup 控制檔估算未來增量；
  已占用的 E payload 不重算。歷史比對及 temporary-authority index 仍保留
  原較大門檻，64 GiB application floor 與 16 GiB ext4 reserve 未降低。
- 原 v3 inventory 保留時，普通 ZIP 重新封裝需要記錄實際 physical member
  counts 及 `incremental-shared-v1`；不能繼承不符合本次物理封裝的嚴格去重
  宣告。修正後保留全部原 inventory 欄位、symlink 與不同 inode 語義。
- D 物件已依原 journal 安裝且 generation 未變時，剩餘 payload bytes 為零，
  不再等待只用於 payload I/O 的 retirement-turn 排程提示。原 publication／
  install locks、D reserve、完整 inventory 與原 generation 驗證仍執行。

來源舊 manifest `2195e37da46d8128c0fb806eb86b828f2a613dee7e866edf12c53c7035aae761`
仍保留。本次不是全量 native D payload 解壓讀回或 NAS 驗收。另有較早的
Coinmetrics sealed generation 因 source head 已前進而保留在 E；沒有改寫其
舊 journal，也沒有把「最新已發布」誤作「舊歷史全部可刪」。網頁分列最新
發布及舊世代整理，sealed retry 顯示 D 核對階段，不重設成來源封裝 0%。

相關封裝、原佇列及 observer 語義共 **295 tests passed**。包含中斷後重用
既有 E/D 物件、低 E headroom 的普通 sealed commit、零 payload bytes 的
排程、原 v3 內容重建與兩種 observer owner。新版網頁與載入證明另記於
下列私有 evidence root；測試成功不等於永豐或剩餘研究遷移完成。

20:18 非原子快照中，原離線 owner 累計 111 completed、101 waiting_retry、
2 running；比 19:17 恢復時多完成 14 筆既有研究。這是佇列項目計數，不能
加進上段四個大資料集的 C 回收量。永豐仍有 **4,928,195 個 pending 名稱**，
剩餘增量容量估計 34,314,383,360 bytes；其他工作也會使用釋放的 E 空間，
因此仍無可靠的有限完成時間。原每分鐘觀測與 retry clock 持續接續；
247 個未確認物件、lab203 與 TRIM 維持排除。

本段證據位於 `artifacts/data_quality/c_sdk_research_archive_20261116/`：
`native-sealed-finalization-completed.json`、
`native-sealed-finalization-source-binding.json`、`sealed-finalization-tests.xml`。

## 11/16 晚間接續：分鐘與 FinLab 完成，研究逐批回收

固定原 owner 的完成收據已確認：

| 資料集 | 已完成範圍 | C 實際 journal 回收估計 |
| --- | --- | --- |
| 分鐘交易驗證快取 | 16／16 D 影像、40,316 名稱的完整 reader、原路徑交接，40,314 名稱退休 | 173.39 GiB |
| FinLab SDK | D 固定版本、mutable E reader 與 911,653 名稱退休 | 15.49 GiB |
| 隔夜研究／歷史帳本產物 | 11/16 18:28 完成，25,178 名稱退休；外部硬連結保留 | 15.07 GiB |
| 策略切換／回滾研究產物 | 11/16 18:39 完成，10,164 名稱退休；外部硬連結保留 | 16.69 GiB |

以上四項合計約 **220.64 GiB**；不是 Windows VHD 縮減或 NAS 驗收。
19:17 原 timer／worker 自動恢復，19:29 的非原子快照另確認續跑後完成
9 個期貨研究小資料集。不能把整體佇列的歷史完成量當成本輪新增回收。

永豐來源在中斷期間新增了 **4,228 個檔案**。本輪在原 migration owner
已退出、原 SDK `.download.lock` 持有期間，核對含根目錄的 44,696 個目錄及新檔案，
以 52.73 秒完成 append-only 清冊交易，保留全部舊 rows、E bytes 與舊 intent。
交易 `cc3a52b27bdf61b59d90a505bde30d6aee9a853168437581b03865f2d94f5ab1`
未刪來源、未變更原數值。這不是完整 source/readback acceptance；後續 copy、
namespace、完整 SHA、D 發布及 C retirement 的原 gate 全部保留。若 DB 已
commit 而 intent 寫入中斷，只恢復同一 committed revision，不重設已複製進度。

永豐舊 index 尚有約 493 萬個 pending 檔案。19:23 的 admission 仍缺約
29.75 GiB（含其他在途租約及原 64 GiB application floor），因此沒有有限
完成 ETA。實際缺口會隨並行寫入而變動，以網頁最新 capacity receipt 為準；
64 GiB application floor、16 GiB ext4 reserve 均未降低。新 owner 先檢查
剩餘增量容量，不再反覆掃描 750 萬來源名稱才發現容量不足。

E 新增回收的是另外 24 個已核對的 Nov 14–15 效能測試副本：原 discard
owner 經 exact dry-run、現行引用／pin／hold、quarantine 與 journal 後，
在 18:56:49 完成 **24／24、13,662,326,784 allocated bytes（12.72 GiB）**。
小型結論另保留；native rollback、mounted tests、來源資料及 247 個未知
物件不在這份 policy。這與先前 38.61 GiB interrupted-reader 回收分開計算。

新增的純 admission cache 只重用未變 SQLite/index/WAL/rollback generation。
真實 1.7 GB SDK index 的首算 22.33 秒，未變重用為 0.00282／0.000437 秒；
這是容量算式的實測，不是完整搬移倍數。SDK 仍完整核對原值及目的地。
尚未到期／不存在的普通 materialization lease 可在下一個原 owner 自然
邊界跳過無用 D pin lookup；到期或未知 metadata 仍走全部原驗收與回收 gate。

網頁已分開顯示 capacity、重建 reader、原檔時間還原與中斷副本清理階段。
固定測試清理的 v1／v2 收據分列，不能重複加進 C 回收。11:20:11Z 至
11:23:11Z 的公開 API generated/checked clocks 實際前進；v126 的 97 個
瀏覽器案例在 1440／390 寬度通過，涵蓋真實快照與獨立的虛擬鐘輪詢。
v127 另補剩餘 pending 檔案及原收據的下次 retry 時鐘；容量等待不推算
假的日曆完成時間。部署與後續 minutely proof 保存在下列私有 evidence root。
v127 的實際公開 generated clock 從 **11:33:11.416Z** 前進至
**11:34:11.816Z**，兩次均確認四項完成、原 owner 自動接續、永豐剩餘
4,928,195 個 pending 名稱及原 retry 時鐘。新 public PID 192366 的
1,714 個原生唯讀 source bindings 已核對；沒有把其他 dirty source 一併部署。
相關 reader、排程、observer 與 working-set 共 **573 tests passed**；另有
145 項 copy/reconciliation/cleanup 共用測試及前述 97 項 v126 瀏覽器案例通過。

目前仍進行中的項目是永豐 SDK 與其餘期貨研究；已開始的來源／reader
交易沿同一原 owner 接續。未發布 source identity、缺完整 consumer visibility
或實際容量不足時保留原件，不能因這份報告宣稱已完成而刪除。
247 個未知 E 物件、lab203、TRIM 與現行資料值均未擴大處理範圍。

本段證據：`native-shioaji-appended-namespace.json`、
`native-capacity-plan-empty-wal-benchmark.json`、`public-final-native-proof.json`、
`public-final-clock-{1,2}.json`、`public-v127-minute-readback.json`、
`public-v127-native-proof.json`、`browser-final-v126-public/browser_acceptance.json`；
清理收據位於 `service_data/operations/workspace-benchmark-discard-20261116-v2/`。

## 11/16 17:30 本機接續

分鐘快取已完成全部 16 批 D 影像、完整 reader 與原路徑交接，原 C journal
在 17:00:34 完成 **40,314／40,314 個名稱**的回收；估計釋放
**186,171,539,456 allocated bytes（173.39 GiB）**。原根、控制檔及 journal
保留。FinLab SDK 的 911,653 名稱及 15.49 GiB C 回收亦已完成。網站實際
讀回兩項均為 completed；不是 Windows VHD 縮減或 NAS 驗收。

E 的新容量瓶頸來自先前中斷的五份同版本研究還原副本。原 cache/fetch
locks 與固定冷庫 publication owner 下，完整核對同一 D 版本的 25,180 個
原檔一次，再按每份副本的 source inventory、完整 SHA、原 inode/generation、
單一連結及現行 process/pin 檢查回收。17:26:32 的 apply 共移除
**13,824 個吻合副本、41,450,868,736 allocated bytes（38.61 GiB）**，
source、D 物件與完整 reader 均未刪除。原逐份 dry-run/apply 與批次收據保留在
`offline-workset-overnight-research/abandoned-copy-receipts/`。

永豐已解除本次 E 容量等待並回到來源清冊核對。舊 E copy 計數
2,622,114／7,546,081 不能當作這次清冊核對的完成量；舊的 233 files/s
和約六小時 copy ETA 也不能直接沿用。後續 ETA 依新階段的完整分母與
實測速度產生，容量／鎖等待沒有有限完成時間時如實顯示。

本輪新增修正：

- 多份同一 release 的中斷副本共用一次冷庫原值重建，不接受外部 supplied
  proof；原 cache/fetch locks 及 shared publication owner 持有至逐檔 unlink。
  未知、不同內容、共享 inode、其他版本與正在使用的名稱保留。
- 已登錄 working-set reader 在重新 admission 前，沿同一清理入口處理其
  固定版本的 canonical UUID partial。已核對後仍保留的未知成員不反覆解碼；
  新的 UUID 中斷副本獨立核對。完整／mutable E reader 不在此範圍。
- expected capacity/owner waits 在同一原 source slots 依 60 秒重試鐘接續，
  不再等長 SDK 整體結束；真正來源錯誤仍保留到下一輪，沒有緊密熱重試。
- 驗證進度最多每秒彙整，另保留 phase transition 與 terminal event，避免
  每檔都產生一次 durable JSON/fsync。這不減少逐檔 SHA 或固定版本驗證。
- SDK admission 的未變 index/WAL/rollback-journal 可重用純容量計算；
  任一 generation 變化即重新計算，且不作 source/readback/retirement proof。
- 網頁分開顯示中斷副本回收、reader materialization 與原始檔案時間還原，
  子階段不被父 reader 狀態覆蓋，ETA generation 也隨實際子階段切換。

新增與相關語義測試為 **139 passed／2 native skipped**，監控為
**488 passed**。新版載入與後續 native/minutely public readback 另留收據，
不能由測試通過推定永豐或全部研究已完成。247 個未知 E 物件保留，
lab203 與 TRIM 均不在此輪範圍。

## 11/16 下午接續：完整 reader、容量與派工修復

16:46 最新 checkpoint：分鐘最後兩批及完整 reader／原路徑交接已完成，
C journal 已回收 **28,160／40,314 名稱**，尚餘 12,154，未宣稱整體完成。
FinLab C 回收完成；永豐與部分研究仍有 E 實際容量 admission 等待。
已建立 active 持續目標；原 timer active，最新 classifier 經 87 項共用測試與
8 項精確回歸後採協作 checkpoint 載入。修改涵蓋核對前、返回前的 FD 重查，
以及不同原始 bytes 的 pin 在名稱／hardlink 數改變時仍屬同一現行物件。
原值、未知來源及無法觀測的 FD 仍保護。窗口中數次 reader 準備被安全中止，
未完成的研究 materialization 仍有重做成本；本輪不把已排程當作實際完成。
最新記錄見 `goal-continuation-checkpoint.json`、
`accepted-classifier-owner-adoption.json` 及 `afternoon-engineering-validation.json`。

14:29–14:30 原分鐘 owner 已完成 **16／16** 個 D 壓縮影像、完整
**40,316 名稱／22,374 個 unique inode／17,942 個硬連結 alias** 的原 SHA 與
奈秒時間核對，並完成原路徑及既有服務 namespace 的 E reader 交接。
固定 D manifest 為
`296013a308d5cf90ce3d06e1b063ae33869d5815aca6177f4234db99e67a2d62`。
來源 unique bytes 為 186,079,342,020；D 影像為 70,524,112,896 encoded bytes，
未建立 313,771,974,092 logical bytes 的原始 E 展開鏡像。

FinLab 原 C 回收已完成：**911,653 個名稱、15,781,107,723 logical bytes**，
原 journal 估計釋放 **16,628,338,688 allocated bytes（15.49 GiB）**。
SDK 控制檔、mutable E 工作副本與固定 D pin 均保留。這不是 Windows VHD
配置縮減或 NAS 驗收；本輪沒有 TRIM，247 個未確認物件及 lab203 不動。

15:40 的分鐘 journal 已繼續實際 unlink 至 **14,336／40,314**；先前的
40,314／40,314 `retirement_plan_recheck` 只代表核對計畫，不是已刪除。
最終數量與各階段 ETA 以原 owner 的後續收據和分鐘網站投影為準。

本輪修復的實際阻塞：

- E 原生 ext4 保留 40,265,316 個 4 KiB blocks，與應用的 64 GiB 餘裕重複。
  核對 E UUID `88b0b710-f9c5-425f-a414-e3ca36edc802`、實體 backing、登錄及
  不同於 C 的裝置後，原 manager 將 ext4 reserve 降至 16 GiB。增加
  **147,746,865,152 bytes（137.60 GiB）** 的工作額度，未刪資料、調整 VHD
  或降低 64 GiB 應用門檻。持久政策只降低更大的 reserve，不會提高較小值。
- 網站長查詢持有的已替換 state/status 檔，重用已回收分鐘 NPZ 的 inode。
  只比對 inode 數字導致假阻塞。新證據先綁定 fixed prepared/index/journal，
  確認所有原 alias 均 state=2 且仍不存在，再 O_PATH pin 現行物件。
  已刪除／shared 的 unrelated FD 還須長度不同於原始長度，或穩定完整讀回
  SHA 不同於唯一原 SHA。長度不同已可證明不是原始 bytes，不重讀大型
  OpenBB 暫存檔；shared Parquet 與 inode-only mmap 也須綁定同一有效 pin。
  原始路徑、原值、未知 SHA、不穩定的等長物件及超過 16 MiB 的等長探查仍阻擋。
  不關閉持有者 FD、不修改帳本或中斷 engine。
- 原 `/proc` 掃描在繁忙時可花數秒以上；早先掃到的 atomic temporary FD 在
  掃描結束前已關閉，卻仍被當成正引用。新增返回前的 fresh FD 重核：只排除
  已退出／已關閉，或按相同原 path/inode 規則已成負例的 FD；重用為另一個
  原始 inode、仍存在的真引用與不可觀測錯誤均保留。這避免連續原子寫入
  造成永遠有「上一個已關閉暫存檔」的假阻塞。每次 full scan 本身仍有實際
  耗時，原兩秒 retry sleep budget 不是整次 reference scan 的硬 deadline。
- SDK 安全接續加入 retained E readback 的逐批取消邊界，保留既有 verified
  rows。曾因容量不足等待的 SDK 先按原 index 計算剩餘增量，沿同一容量租約
  保留到 census／copy，避免盤點之後空間被搶走；更大需求仍重新 admission。
- 已發布研究可能長時間驗證／準備 E reader。它改排在原兩個 source slots，
  SDK 用第三個既有 slot，不再等待主執行緒同步處理完整研究。總同時作業仍
  至多三個，原 D/common locks 及容量租約不變，單一來源失配不阻塞整輪啟動。
- 最小 private ext4 mountinfo 正常只有十欄；修正原先錯誤排除它的條件，
  保留 fresh kernel mount、private 與 same-inode 檢查，省去重複 findmnt。
- 盤後原 guard 不再為每個 8 MiB block 讀取盤中 override/calendar。20,000 次
  A/B/B/A 微測試為 A=4.1454／3.2229 秒，B=0.04281／0.05413 秒；這只證明
  該盤後 guard 的重複工作減少，不是整體遷移加速倍數。盤中即時撤銷仍生效。

最後兩個影像另完成 **8,486,277,120 bytes** 的循序 D→E SSD cache 與獨立 E
SHA 讀回。原生 read-only `LOOP_CHANGE_FD` 保留既有 inode／mmap／硬連結與
mutable overlay。原 D 影像未移除；不把 E cache bytes 計入 C 回收。
8 MiB readahead 試驗沒有穩定改善，已恢復全部原設定。

網站 v125 修正 optional SSD cache row 缺少 subject／被固定列數 validator
拒絕的問題。快照必須含完整原作業集合，最多加一列固定身分的 SSD cache；
重複、異種或未知身分仍拒絕。FinLab／永豐／分鐘及累積 C 回收列不被清單
截斷隱藏。SDK 重核既有 E 副本與實際新複製分別估算，阻塞時停止 ETA。
正常 TLS 實測 checked 時間從 07:35:11.956Z 前進至 07:36:13.173Z；原驗收器
在 1440／390 寬度通過真實快照渲染、展開收合與虛擬鐘每分鐘輪詢檢查。
這不是每分鐘重跑全盤或遠端歷史驗收。

證據集中於 `artifacts/data_quality/c_sdk_research_archive_20261116/`：
`native-E-filesystem-reserve.json`、`postclose-guard-abba.json`、
`minute-C-reference-detailed-afternoon.json`、`minute-deleted-generation-readonly.json`、
`work-conserving-adoption.json`、`final-projection-public-release.json`、
`public-afternoon-minute-samples.json` 及 `browser-afternoon-v125-public/`。
較早的中斷／錯誤收據保留；owner 用原 SIGINT checkpoint 與 timer 接續，
沒有強殺 writer、刪除 lock、宣稱所有 SDK／研究已完成或 NAS 已驗收。

## 最新接續：11/16 10:59 起略過本輪時段暫停

使用者最新指示優先於早先的 13:30 接續安排。本機原 offline migration owner
已啟用同 boot、root-owned 0600 的 runtime 授權，仍有原 8 小時工作界限；
容量、固定版本／pin、原始資料、reader、FD/mmap 及 C journal 條件不變。
網站與 ETA 讀同一份控制，不再替這輪工作插入當沖時段延遲；移除控制或
重啟即可恢復原規則。其他 owner 的時段與 lab203 範圍沒有放寬。

實際已清理 FinLab 14,858,046,339 logical bytes 的 E 封裝中介檔，保留其
服務工作副本。另查出兩個已完成 C journal 回收的 inode 被 Codex 鎖檔重用；
原索引僅按數字比對而誤認為舊資料讀者。新判定要求 prepared/index/journal
一致、所有原始 alias 都是 state=2 且名稱仍不存在，以及新單連結 FD 的
現存路徑與 generation 前後一致。未知、deleted、shared FD 或未完成 proof
仍保護；若原掃描已達 20 筆上限，重掃以免漏掉第 21 個真正讀者。
實際 native 唯讀核對已排除這兩個重用 inode；FinLab C 回收已恢復前進。

12:10 的唯讀重採樣另看到現行隔夜服務的短命 atomic JSON 暫存 FD；下一次
採樣已關閉。寫入中的 unrelated FD 不能通過 generation proof，因此仍保留
原保守檢查；只在原 owner 增加最多兩秒的新鮮重查與取消檢查，持續／未知引用
仍阻擋。這避免短命引用直接造成 911,653 筆退休計畫再次從頭核對。新增 4 個
語義測試涵蓋消失、持續、取消與不可觀測；連同 inode／retirement focused
測試 15 項通過。未刪除、關閉或重啟任何持有者。

網站另把 `retirement_source_namespace`、`retirement_planning` 與
`retirement_plan_recheck` 分為「核對 C 回收計畫與固定來源索引」，其計數
不能當作已刪除數量。受影響觀測模組 471 項通過，先前共用回歸為
654 passed／1 skipped。正常 TLS API 與 1440／390 寬度實際快照渲染通過，
無 page error 或水平溢出；渲染證據不替代輪詢與遷移完成驗收。

12:16:08 native 收據：分鐘快取已交接 14／16 個固定批次，對應
162,737,512,409／186,079,342,020 unique bytes；下一批正在發布，尚未
完成整體 reader／C 退休。FinLab 原 journal 有 61,440 個 state=2 名稱，
另 512 個在中斷可續的 state=1，總數 911,653；不能將完整計畫核對數
算作回收數。新版原 owner PID 1350211 已實際接續，原 timer active；
現行當沖 engine PID 2830843 未更動。固定 public namespace 逐檔讀回
已通過，來源進度快照見 `latest-window-override-progress.json`。

已封好的 SquashFS 發布只新增 D 物件，E 改為預留 512 MiB metadata/scratch；
新編碼仍保留完整單批上界與原 64 GiB 最低餘裕，不再為既有影像重算 raw
差額。11:31 分鐘快取已完成 8／16 批，D encoded bytes 為 33,480,314,880，
unique source bytes 為 93,097,353,886；這不是全快取 C 回收完成證據。

依使用者先前允許刪除舊效能驗證資料的指示，三個 11/14 的 E 測試目錄經
原清理器 dry run、引用／pin／型別檢查及新鮮重新核對後完成回收。移除的
配置量為 **29,317,566,464 bytes（27.30 GiB）**，保留 bounded 比較結果；
沒有移除 D／NAS 物件或 247 個未確認 E 物件。清理暫時 checkpoint 原遷移
owner，try/finally 已恢復 timer 與同一 unit。E 回收在網站獨立列示，不計入
WSL C 或 Windows VHDX 實體釋放。來源與收據見同目錄私有 evidence：
`native-e-benchmark-discard.json`、`user-window-override.json`、
`finlab-C-reference-inode-reuse.json`、`finlab-C-reference-fixed-readonly.json`。

延續 `storage-single-authority-20261025`。本輪不處理 lab203，247 個未確認物件
不加入來源、封存或回收名單。先固定來源和 reader 交接，再由原封存 owner 回收。

## 方案

1. 明確登錄分鐘驗證快取、永豐 SDK `data`、FinLab SDK cache，以及固定研究產物。
   身分綁定原 root inode、完整來源索引與控制 SHA，未知目錄不自動納入。
2. 延用原 C→E source-index archive、D immutable publication、retention pin 和
   journalled unlink。大型 SDK 清冊使用 SQLite／串流，網站只讀分鐘快照。
3. 有引用的目錄保留原相對路徑。先把固定封存版本在 E 準備成工作副本，再由
   原 owner 交接 Linux mount；原始 C tree 另保留固定 inode 視圖，避免切換後
   誤刪 E 或失去中斷續跑能力。依實際 FD／mmap inode 保護舊 consumer。
4. 系統層按需 mount 使 SDK 原生檔案讀取也能觸發 E 準備，不修改帳號、token、
   憑證或登入流程。原路徑只有在 E、D pin、準備結果和 writer gate 通過才切換；
   缺卷與缺證據不回退至 C 建新資料。
5. 可寫的 SDK 工作副本與固定封存版本分開：新增或修改的 E 資料不能用舊 D
   READY 當作已保存證據。服務引用、仍在寫入及尚未保存的增量保留。
6. 已通過交接的固定 C 名稱由原 retirement journal 回收；共用硬連結另外判定
   實際可釋放 blocks，研究／救援引用不刪除、不改成「已完成」。

## 執行順序與驗收

先核對原生 SDK 路徑、鎖、目前 consumer 及目錄分布；完成小型固定資料集的
封裝／切換／中斷續跑測試，再加入原分鐘 timer。先處理固定且無寫入的範圍，
有 writer 的 SDK 部分等原 owner 安全邊界，不為遷移中斷服務。

各根顯示來源清冊、E 封裝、D 發布、E reader 準備、原路徑交接、C 回收及
E 增量保護。ETA 取自相同階段實際 byte／file 計數；尚未解除引用或尚未量測的
階段標明待估，不能用每分鐘檢查時間冒充完成時間。

原始觀測與測試證據放在 `artifacts/data_quality/c_sdk_research_archive_20261116/`。
既有數量是前輪非原子盤點，須以本輪 exact index 和實際回收收據更新。

## 本輪已實作

- 195 個正式範圍：190 個期貨研究子資料夾，以及分鐘快取、兩個 SDK cache、
  隔夜研究和策略研究目錄。另有兩個明確標示「非金融資料」的工程驗收範圍。
  期貨父目錄的跨範圍連結及控制檔保留，不宣稱整個父目錄已封存。
- FinLab 使用 SDK 真正的 `expiry.pkl.lock`，不再錯用僅接受 `.download.lock`
  的 helper。擷取期間維持 SDK 原控制邊界；未完成清冊若因控制檔更新而失配，
  僅在尚無 E payload、固定 source identity 或 D 發布時保留舊清冊並重新盤點。
  已固定的索引和來源值不重新綁定。C 上保留的 SDK 控制檔另計，不算已回收。
- 大型來源以串流清冊及 SQLite 分頁 SHA 處理。SDK 可先建立原始
  C→E 複製、獨立 E 讀回與世代證據；D 發布後直接重用這份 E 工作副本，
  避免再從 HDD 解出同一份內容。來源檔案的模式、擁有者與奈秒時間保留。
- 分鐘與 FinLab 在原 owner 內共用兩個處理槽、既有容量租約和發布鎖；大型
  永豐清冊不再排在這兩項前面。D 寫入與 C 回收維持原來的序列化 owner。
- 原路徑交接使用現行 namespace transport，保留服務原有唯讀限制，並辨認
  同一個 systemd autofs 世代。Windows PE bridge 不當作 Linux SDK reader。
  C 回收前重新檢查原 inode 的 FD、mmap 和子目錄 cwd；受保護的 SDK 控制檔
  不誤算成待回收 payload。
- 原維護時段和 deadline 不變。新版收到 TERM／INT 時先讓複製工作協作退出，
  再釋放 queue owner；僅清除本次取消且 C 世代未變的自有未發布 temporary。
  來源改變及一般讀回失敗仍保留 partial 證據。已在執行的舊 owner 先完成
  FinLab 當前交易，再由原 timer 載入新版，沒有強殺正在處理的 SDK thread。
- 網頁區分清冊、SHA／E 複製、封裝、D 發布、原路徑交接、C 回收與暫存清理。
  原 owner 未持有該資料夾的來源鎖時，顯示等待接續；舊辨識錯誤只有在較新的
  原 admission audit 通過後才改列待清冊，並保留原錯誤收據。

## 2026-11-16 04:17 本機進度快照

下表是非原子收據盤點，不是 Windows C 實體空間增加量；沒有執行 TRIM。

| 項目 | 本輪紀錄 |
| --- | --- |
| 正式範圍完成 D 發布、reader 交接、C 回收與 E 封包清理 | 35／195 |
| 正式範圍已回收名稱 | 68,861 個檔案 |
| 正式範圍回收收據的配置量 | 4,342,566,912 bytes，約 4.04 GiB |
| FinLab SDK | 已修復清冊接續，正在 C→E 複製及獨立讀回；總計 911,658 個檔案名稱，包含鎖與控制檔 |
| 永豐 SDK | 總計 7,546,081 個檔案名稱；約 103.8 萬個已複製核對，保留進度等原 owner 接續 |
| 分鐘快取 | 40,315 個檔案，實體配置約 173.4 GiB，名稱對應的邏輯內容約 292.2 GiB |
| 未確認 E 物件 | 247 個，全部保留 |

分鐘快取存在大量硬連結。現行逐名稱工作副本需要的空間會大於 C 的配置量；
不能以 `du` 的 173.4 GiB 當作完整複製上界。本次實測 admission 需要
382,641,370,572 bytes（含在途工作與 64 GiB 餘裕），當時可用
213,353,340,928 bytes，差 169,288,029,644 bytes，約 157.7 GiB。
因此這一項仍保留 C，沒有降低門檻、假裝完成或刪除未確認物件來通過。
以上是舊完整 E 工作副本方案的歷史觀測；已由下列分批壓縮讀取方案取代，
不能再當作新版的必要工作空間或最新容量。

## 06:50 後接續：移除完整 E 原始副本

第一個瓶頸是用逐名稱的 292.2 GiB 配額估算硬連結快取；第二個是即使保留
硬連結，173.4 GiB 原始工作副本仍必須長期留在 E。單純把複製切小無法解決
後者，因此僅對已登錄的衍生分鐘快取使用版本化壓縮讀取，不改 SDK 格式。

1. 完整原始 SQLite 索引固定每個名稱、SHA、mode、uid/gid、奈秒時間及 inode。
   原硬連結群組跨資料夾時，先求連通分量，同組不拆批；每批最多 16 GiB
   獨立來源內容，另留 512 MiB 編碼 overhead。所有最低安全餘裕維持原值。
2. E 只產生當批 LZ4 SquashFS，D 沿既有 packed snapshot/CAS/pin 發布。
   D 固定版本接手後回收該批 E 影像，接著才做下一批。未完成的批次保留 C；
   已發布的批次從固定收據接續，不必再建立完整原始樹或重抓 API。
3. 最後固定 D catalog 與原索引。D 影像作唯讀 lower，E 作可寫 upper；
   `index=on` 保留硬連結，`metacopy=on` 讓原奈秒時間用 metadata-only copy-up
   還原。直接 `utimensat`，避免 `touch` 開啟寫入而把整個檔案複製上 E。
   每個影像各有獨立 overlay，再按原頂層名稱組裝，原路徑及 namespace 使用
   recursive bind 交接；已實測多個 SquashFS lower 疊成同一 overlay 會因
   null UUID 關閉 index，因此不使用該形式，也不接受靜默失去硬連結保護。
4. 讀取層核對全部來源 SHA、獨立 inode、硬連結、mode、擁有者及原時間，
   不建立全量解壓目錄。通過原路徑／現有 namespace 交接及 FD/mmap 檢查後，
   仍由原 C retirement journal 回收，未通過就保留，不刪正在使用的舊 inode。
5. 後續 E 寫入保持可用且不改 D 影像，不以舊 catalog 宣稱新增資料已備份。
   既有 timer、交易時段保護與單一 owner 持續接手；大型 SDK 執行期間，每
   60 秒給已發布但尚未完成 reader／回收的工作一次接續機會。

補充排程修復：優先 SDK／分鐘 lane 先啟動，其他已發布研究 reader 在同一
owner 中接續，避免一個研究還原擋住分鐘封裝。原始 C 回收的唯讀規劃使用
獨立的 market/cancellation/volume guard；刪除批次仍執行完整新鮮引用、reader、
固定 D 發布及 source-generation gate，避免在純盤點每 1,024 檔都重掃全部 FD。

永豐接續配額改按原 copy journal 中尚未 verified 的名稱，逐檔以目的 ext4
block size 取整，再留 metadata/index 餘裕；已占 E 的 verified 檔不重複預留。
07:19 實測剩餘預留為 36,604,135,424 bytes，原 64 GiB 最低餘裕維持。

另修復多服務同時發起 Windows bridge marker probe 的重複啟動：只共用已通過
空 marker handshake、同 boot／原 socket inode／原 init 身分的 60 秒私有收據。
不快取容量、資料或真正 I/O；每次 E admission 仍取得新鮮實體與 guest 數值。
07:23 原生 namespace 讀回共享 admission 約 0.002 秒，之後的新鮮容量與
17 GiB 寫入 admission 約 5.82 秒，未重播任何檔案寫入。

驗收：相關回歸 732 passed、1 個須明確啟用的 native case skipped；另在真實
D／E 執行該 native case，所在模組 8 passed。native case 涵蓋兩批發布、
固定 pin、中斷接續、metadata-only 時間還原、全 SHA、硬連結與獨立檔案、
mmap、recursive reader clone、新 E 寫入、卸載重掛，以及原 C retirement
拒絕 active-reader 後實際回收工程來源。namespace enrollment 在工程範圍
替換，不將其描述成正式分鐘快取已完成交接。

網站顯示來源核對、影像批次、D 發布、壓縮 reader、C 回收與中介清理，
分開列出 logical/unique bytes、硬連結別名、已發布壓縮量及單批上界。
ETA 由該階段當前計數取樣；尚無速率樣本的下一階段維持待估，不沿用舊的
205 GiB 短缺或把每分鐘輪詢時間當完成時間。

估時使用完整影像批次的累計 unique bytes，來源 generation 與 denominator
固定跨越編碼／D 發布／中介清理，不把發布器單檔 100% 或子步驟切換當整批
完成。若本階段跨過維護的實際 08:00–13:30 邊界，使用執行者相同的台股
日曆加入暫停時間；休市日、例外週末交易日與未知日曆沿相同規則處理。

07:39 真實 minute owner 已完成 2／16 批的固定 D 發布，兩批 E 影像均已移除；
07:48 計數前進至 4／16。C 回收仍等全部 source image catalog、完整壓縮
reader SHA 核對及原路徑交接，不以部分影像完成宣稱整個 C 來源已回收。
當沖 PID 2830843、Discord PID 3979734 維持原程序；247 個未確認物件未動，
沒有 lab203 工作。實際後續進度由每分鐘 API 與原 queue 收據更新。

實測技術依據：Linux 官方 [SquashFS](https://docs.kernel.org/filesystems/squashfs.html)
與 [OverlayFS](https://docs.kernel.org/filesystems/overlayfs.html)。採用前另做了
本機 D/9p 影像、E/ext4 upper、原始 hardlink/metadata、mmap 與重掛驗收；
沒有僅憑文件宣稱本機格式、核心選項或正式資料已完成遷移。

上述檔案數是儲存層名稱，不能當作交易筆數、K 棒筆數或 API 下載完成比例。
最新數量與狀態以原 queue 和面板每分鐘投影為準；這份文件保留快照時間。

### 08:10 盤中保護與最新本機接續

分鐘影像已固定 4／16 批，涵蓋 48,149,249,548／186,079,342,020 unique
bytes（25.88%）；D 已發布 15,541,960,704 encoded bytes（約 14.47 GiB）。
四份逐批 pin 均保留，四批 E 影像已清理；第五批未完成發布，仍保留原來源
及接續材料。正式分鐘 reader、完整 SHA 與 C 回收尚未完成。

FinLab SDK 已發布完整 D 版本並交接原路徑 E reader。08:08 的原 C retirement
journal 有 24,064／911,653 個 payload 名稱完成回收，配置量估計
147,918,848 bytes；鎖、控制檔與未完成名稱繼續保留。網站沿原 worker 進度
收據顯示保守的 23,552 名稱；中斷邊界後 journal 多完成的一批不是另一次
完整交接，也不能把原 SDK 全部配置量算作已回收。

本機動態登錄清冊當時為 54／214 範圍完成；這是含過往完成範圍的累積觀測，
不能與較早的 35／195 直接相減當成本次淨釋放。當前逐範圍身分與回收
收據仍是依據，沒有刪除 247 個未確認 E 物件或執行 lab203 工作。

原維護 wrapper 在 08:00–13:30 台股保護時段回傳成功暫緩碼 75，原 timer
每分鐘檢查，13:30 起可再嘗試。觀測器現在核對精確 ExecStart、inactive／
MainPID=0、Result=success、status=75 及同一實際日曆，才顯示此原因；
124 timeout、不同命令或真正失敗不會被改寫成正常暫停。既有程序、原鎖
及 journal 保留，當沖與 Discord MainPID 仍為 2830843／3979734。

08:00 後維護的目前階段不顯示虛假的完成倒數；最早恢復與完成時間分開，
恢復後以新進度量測更新階段 ETA，沒有量測的 reader／回收階段維持待估。
原每分鐘觀測、網站 v121 與相關排程／日曆回歸 476 項通過。
最新私有證據為 `minute-runtime-final.json`、`public-minute-https-final.json`
及 `browser-maintenance-pause/acceptance.json`；公開 HTTPS 與桌面／手機
讀回另外核對，不以 observer 重載提交或 source namespace 可見性代替。

### 後續容量與回收鎖的接續順序

另找到 SDK 流程的長期重複占用：FinLab 的 E 封裝 stage 約 14.0 GiB，
其中 14,858,046,339 logical bytes 是已固定 D 的 packages／inventory／resume
checkpoint，原本會保留到近百萬個 C 名稱全數回收。現在只對兩個精確登錄
SDK，在固定 D 版本、pin 與原路徑 reader 通過後，由原 `cleanup_stage`
先回收這些中介檔。E 服務工作副本、原始 source index、prepared/install
證據與 C retirement journal 保留，沒有用舊 D 證明回收新的 E 寫入。

清理中斷時，原 cleanup intent 可接續；只有 exact completed cleanup、
相同 prepared/install 身分、未返回的中介名稱及精確 C enrollment，才可用
metadata 接續 C journal。其他資料集與原預設仍要求完整 E preparation。
真正 unlink 前的固定 D、pin、來源、FD/mmap 與服務引用檢查繼續執行。

同步研究 lane 排空後，永豐可使用第三條 lane，不再等待 FinLab 全部 C unlink。
分鐘快取已完成 D 與 reader 交接、可回收大量 C 資料時，SDK 在既有安全
日誌邊界讓出共用回收 owner；若分鐘快取被讀者或資料錯誤擋住，SDK 繼續，
不能用優先權讓其他來源永久停住。所有 lane 共用原容量 lease 與最低餘裕。
這些步驟在原盤後維護時段自動執行；此快照尚未實際回收上述 FinLab E 包。

最終相關回歸為 546 passed、1 個需明確啟用的 native case skipped；工程案例
實際完成 D 發布、提前 E 清理、中斷續跑、錯誤身分／active-reader 拒絕、
C journal 退休和 D 重建比對。原生分鐘案例的既有獨立驗收另列，沒有把
這組測試描述成全部正式資料已完成或全專案／GPU 驗收。網站更新至 v122，
未完成的分鐘／SDK 工作優先顯示；實際狀態、阻塞與最早工作時間每分鐘更新。

08:35 公開正常 TLS 再讀回：分鐘工作 metadata 檢查時鐘已前進至
08:35:11，設定間隔 60 秒，automatic=true，最早工作時間仍是 13:30；
完整 operations 盤點時鐘與輕量逐工作檢查時鐘分開保留。Chromium 1440／390
兩種寬度均讀到原生分鐘工作位於前六張卡片、4／16 批和 13:30；另兩項
明確標記為 synthetic 的案例核對「E 中介已清、C 未完成」不被描述成
C 全部回收。公開 owner namespace 固定來源核對、實際 API 和瀏覽器驗收
分開保存；原當沖與 Discord 程序仍未重啟。

## 驗證與實測

- 相關回歸與生命週期測試 800 項，以及 Windows 唯讀範圍實測 6 項通過；
  另有來源重新 admission 的針對性測試。這不是全專案訓練或全資料驗收。
- Chromium 原有儲存面板驗收 91 情境通過，涵蓋實際頁面、響應式版面、
  折疊操作、排程與合成 fixture 的前景每分鐘更新；原始快照與 fixture 明確分開。
- 原生工程資料完成實際 C→E 讀回、D 發布、原路徑交接和 C 回收；固定 SHA
  與原路徑讀值吻合。驗證副本重用 `verified_original_C_to_E_copy`，沒有多做
  D 解壓，也未宣稱 NAS 驗收或 D 原始資料獨立解包完成。
- namespace 原生測試涵蓋 11 個既有 reader namespace。當沖與 Discord 的
  原 MainPID 分別仍是 2830843、3979734；本輪未重啟這兩項服務。
- E 原生小檔案 ABBA：512 檔／1 秒組平均 7.292 秒；4096 檔／5 秒組平均
  7.993 秒，反而慢約 9.6%。正式流程保留 512／1 秒。此為合成 SDK 尺寸
  檔案、既有並行負載下的局部測試，不推論成整批遷移速度或硬體全域最優。

證據目錄中的 `cohort-status.json`、`native-copy-cadence-abba.json`、
`native-verified-copy-handoff.json`、`public-runtime-readback.json` 和
`browser/browser_acceptance.json` 分別保存盤點、效能比較、原路徑驗收、
載入版本與瀏覽器證據。私有逐檔清冊與 generated payload 不納入 Git。

## 05:28 接續：SDK 真正的值更新

FinLab 全量暫存複製後，原完整來源檢查發現三個世代差異：
`investors_conference.feather`、`expiry.pkl`、`_reset_data_time.txt`。
其中第一個是實際資料更新，不能當成純控制檔漂移而略過。

已在原 owner 加入尚未固定來源的逐檔 reconciliation：只補變動檔，保留
舊 E 值、原索引與 journal，以同檔案系統 atomic exchange 接續；檔案交換後
或索引切換後中斷均可恢復。變動 feather 使用 SDK 原共享讀鎖，允許讀者繼續
讀取，避免同一檔在擷取／發布期間再次被改寫。新的來源仍須通過原全量核對。

三個舊值已實際發布到私人 D 層
`offline-finlab-sdk-delta-6f189730a97bfb70396371a1657de72c`，manifest 為
`75282ee77f74d118dde9248144662fdac9caebe089de028a92d54a85f9eeb4c6`，並由
原 retention registry 綁定 pin。這是三個變動檔的恢復層，不是完整較早 SDK
snapshot，也不宣稱可直接用作 point-in-time 訓練。

05:28 FinLab 已回到原 C／E 整體核對，重用已複製的 911,658 個名稱；完整
SDK 的 D 發布、原路徑交接與 C 回收仍需後續收據。SDK 吸收新資料期間的
正常世代變動不再要求重跑整份複製，舊值也不直接覆寫。

05:44 已通過接續核對並進入完整 SDK 的 E 封裝。新共享功能與相關生命週期
測試 819 項通過，另 6 項 Windows 原生唯讀範圍測試通過；最終公開投影模組
459 項回歸通過。瀏覽器既有 91 情境外，新增實際三個工作集在桌面／手機的
6 項驗收，確認七階段、保留舊值和容量差額都能展開閱讀。

公開 HTTPS 已讀回 `storage.js?v=119`、工作階段與 247 個保留物件；容量差額
明確標示為上次 admission 檢查值，即時容量另看每分鐘磁碟快照。原生
web 工具無法連線時，以正常 TLS 的 HTTPS 讀回交叉核對。持續觀測的 API
時鐘有推進，設定的容量及介面更新週期均為 60 秒。凍結來源可見性驗證
只證明 owner namespace 讀到固定版本，不擴張成所有 Python module 已載入
或完整資料恢復的證據；實際公開 API 與瀏覽器行為另外驗證。
