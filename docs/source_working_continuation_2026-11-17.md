# 來源工作檔增量化續作與 Yahoo 歷史修復

本次接續固定的 33 來源清冊，分母為 101,514 張現行工作表。
新資料仍由各來源原下載器追新；這個分母不是所有供應商的歷史完整度、
NAS 備份驗收數或已釋放磁碟空間。工作表與原查詢／日／月不可變資料分開計算。

原排程持續更新各來源固定數量、狀態及條件式耗時。最新數字見
[即時進度](../artifacts/data_quality/source_working_followup_2026-11-16/live-progress.md)
及其 [CSV](../artifacts/data_quality/source_working_followup_2026-11-16/live-progress.csv)。
11/18 10:15 的比較基準見
[前輪快照](../artifacts/data_quality/source_working_repair_2026-11-18/progress-final.md)。
11/17 的快照和驗收證據存於 `source_working_continuation_2026-11-17` 與
`source_working_repair_2026-11-17`。

## 11/18 續作

11:14 台北核對固定清冊已轉換 101,500／101,514 張。Yahoo 26,606／26,620，
其餘 32 個來源待轉換為零。Yahoo 搜尋目錄有帶數字尾碼的代號。比對本機資產目錄與
CoinMarketCap 的鏈上合約地址，確認 `MTD21418-USD`、`SENTAI35169-USD`、
`ST39802-USD` 後，透過原 Yahoo 下載器的優先修復佇列補回 1,882 筆日線。
同名 Silver Coin 的合約地址不同，留在待取得資料。

Yahoo 日線回應在 `period2` 之外仍帶當天報價。復原流程只收指定範圍內已結束的
UTC 日期，核對代號、幣別、K 棒粒度與欄位後，沿用原增量寫入器。
獨立讀回驗證三張表的日期鍵、列數與原始損壞檔 SHA。補回日期依來源實際返回為準，
Minted 與 Sentio 的最後一筆為 11/16，SentAI 為 11/08。
尚待確認舊封存曾提供的日期。原下載器重跑本批時送出零次請求。
[逐檔進度](../artifacts/data_quality/source_working_repair_2026-11-18/yahoo-legacy-daily-resolution.csv)
與 [讀回證據](../artifacts/data_quality/source_working_repair_2026-11-18/yahoo-daily-alias-independent-readback.json)。

其餘 14 張經原解析器判定缺少有效 Parquet framing。只有這種已驗證的檔案錯誤會進入
「等待可驗證來源」。原檔的 inode、大小或時間變動，出現新的來源指標，或解析器更新，
都會重新安排驗證。相同清冊的已驗收游標可略過已完成檔案的逐檔 metadata 檢查。
同一份清冊建立由 10.09 秒降至 1.07 秒，已完成、剩餘檔數及原檔 bytes 均相符。
原 timer 接手後，11:11 剩餘檔案未變動的輪次用時 2.66 秒。
14 張仍等 NAS 舊索引回執或可驗證的原來源，完成時間待定。
[清冊計時](../artifacts/data_quality/source_working_repair_2026-11-18/cohort-resume-timing.json)
與 [進度驗收](../artifacts/data_quality/source_working_repair_2026-11-18/continuation-alias-acceptance.json)。

### 10:15 觀測

固定清冊已轉換 101,497／101,514 張。Bybit 為 4,439／4,439，待鎖數為零。
本輪核對六把輸出鎖 inode 與原登錄一致，原分鐘下載持續提交新一輪收據。
交接包重建測試發現 Storage Observer 與 Relay 兩包缺少新匯入的
`offline_sdk_forecast.py`。補入原 allowlist 後，Bybit 和交接包測試共 100 項通過，
包含兩版 Yahoo metadata 查找包，以及原小包容量限制和封存不可覆寫的驗證。

FinMind 剩餘 17 張都是 `TaiwanOptionDaily` 歷史表，單檔小於 1 MiB，但有
70,160–293,416 列。原單批列數限制使它們反覆排到後續空檔。本輪讓原工作者
使用多批 Arrow 串流。每批前、發布前會再次檢查追新和插隊需求。
若先讓出執行權，重試時可驗證並重用已封存分片，直到整張表核對完成才更新收據。
新大表使用 8,192 列分片，原本已有相同 schema 的分片沿用其粒度。
17 張同批來源以 512 列計需 6,438 個分片，新版實際寫出 409 個。
隔離轉換用時 37.2 秒，獨立讀回後全數相符。

FinMind 在零進行中請求與零 claim 的邊界接手新版，原進程等待磁碟 I/O 結束後，
由既有 systemd 重啟策略接續。現在固定清冊 43,873／43,873 達成。
實際正式資料讀回 17 張、3,292,168 列，原始檔 SHA、欄位、資料型別、順序、
空值、值與原收據時間均相符。210 項排程、容量、轉換及重載驗證通過。
讀回證據見 [FinMind 收據](../artifacts/data_quality/source_working_repair_2026-11-18/finmind-live-readback.json)。

Yahoo 還有 17 項。DuckLake 第 1100 版的 metadata 提供 10/18 與 10/23 原 manifest，
兩份完整長度和 SHA 均符合原恢復索引。已找出對應的兩件壓縮 inventory，合計
5,503,006 bytes。查過本機 D、公私有清冊、原 E 工作區、移交前保留目錄及
候選小檔 ZIP 的本機位置。11/07 世代與現行壞檔的 17 個 SHA 全部相同。
已把兩件 inventory 的路徑及 SHA 交給 lab203 原 NAS reader，接收端已公告
封套五檔皆到齊。現在仍等舊索引的查找回執與可驗證原檔，完成時間待定。
Yahoo 原下載器的精確日歷史插隊在 11/17 回報 17 次 HTTP 404，今日讀回收據、壞檔與證據副本。
查找順序與回執格式見 [11/18 NAS 續件](lab203_yahoo_inventory_lookup_2026-11-18.md)。

監控程序上一輪在開機核對期間遺失事件佇列。這次讓它在有已驗證的舊 epoch、
已變更的開機 ID 及明確失效原因時接手，並從最後已提交的根與游標重建。
事件佇列溢位與檔案系統卸載會各自留下原因。
49 項相關測試通過。實際網頁狀態以本輪 [驗收收據](../artifacts/data_quality/source_working_repair_2026-11-18/final-delivery-summary.json) 為準。

## 原理與實作

同一筆資料只有一個來源執行者；格式轉換取得原 writer 的鎖，不另外呼叫 API。
舊 Parquet 基底留作驗證與恢復，現行工作表改由 `.parquet.source.json` 指向
固定 generation manifest 與共用不可變 row parts。後續更新只新增／替換有變更的
parts；資料值、單位、順序、空值及來源觀測時間保持原有語義。
原始版本保留、格式轉換、冷庫重建及空間回收各自驗收。

本輪修正：

- Bybit 根目錄共享鎖只負責工作區交接，不再拿它排斥所有輸出分區。
  在原共享 writer 自然結束、取得原根目錄排他鎖後，以小型 metadata 交易登錄
  各輸出鎖；既有分鐘／日資料鎖保留 inode，funding、衍生日資料、公開特徵及根目錄
  舊檔有各自的排他鎖。原下載器與轉換器共同沿用這些鎖，仍保留根目錄共享 fence。
  同分區互斥，不同分區可並行；登錄未完成或路徑／inode 改變時拒絕寫入。
  11/17 11:57:32 台北已由原 timer 完成登錄，沒有停止下載器或刪鎖。
  metadata 登錄不會順便觸發來源搬移；另外統一六個舊入口的 lock module import，
  避免同一個 timeout 例外因模組別名不同而漏接。
- 忙碌分區改留精確等待項目，游標可以繼續處理其他分區。
  每八次向前派工給一次到期重試，避免大量舊鎖等待反覆搶走全部執行機會。
  同一鎖域最多快取 60 秒「尚忙碌」提示；真正寫入一律重新取得鎖與容量證據。
  分鐘下載批次間隙過短時，原 timer 改在原生 output 鎖上排隊等候最多 60 秒，
  不停止下載器，也不以反覆非阻塞取樣等待碰巧空閒。各 root 仍獨立派工，
  一張表完成後立即釋放原鎖；手動整根轉換另外取得全部既存輸出鎖。
  原 service 已在自然週期採用，4,439／4,439 張固定 Bybit 工作表已轉換，
  1,428 項最初等待降為零。新一輪分鐘下載另已觀測 722 個標的更新成功，
  BTCUSDT hot tail 獨立讀回的最新分鐘為 `2026-11-17 04:39 UTC`，非僅核對 service active。
- FinMind 觀測器對恢復可讀的 legacy head 重驗 footer 列數與 receipt generation，
  清除過期缺檔診斷，不增加已轉換數，也不更動原下載任務。
  另以兩個唯讀執行緒對原 929 項逐一比對完整 SHA、列數與穩定收據，929／929 通過。
- 原 FinMind owner 可利用容量 backoff 的空檔轉換；每張表仍取得新容量證據，
  到期追新與有效有限查詢會讓它停止。原有較長每日歷史可在一個 65,536 列 Arrow
  batch 內處理，超限表留下原 idle retry，不偽裝為來源錯誤。
- 11/17 最新優先序將自動美股歷史分鐘 K 留在最後，包括自動補最近已結束的交易日。
  `release_priority=8` 與既有最後一個歷史階段共同生效；舊的 priority-zero 任務由原
  owner 在排程版本更新時調整，進行中的 claim、來源值、收據與重試時間不改寫。
  來源查詢版本維持 9，發布排程版本為 10，避免只改順序就把舊資料判過期重抓。
- 當原 owner 即將派自動美股分鐘回補時，先給本機轉換一個有界工作回合。
  有實際進展才重新選擇下一項；收到真正到期工作／精確查詢時讓路，沒有進展也不空轉。
  轉換期間持續更新原 worker heartbeat。詳見
  [原優先查詢指引](provider_priority_scheduling_2026-10-27.md)。

## Yahoo 17 項

16 個原檔全零，一個缺完整 footer。完整壞檔 bytes、SHA 和隔離前證據已保存。
後者只剩 3,738 個非零 bytes，尾段為零，檔內只有開頭的 `PAR1`；
不是在完整 footer 後多一兩個 bytes 的既有可修復型態，不能僅靠重寫 footer 還原原值。
上一輪透過原 Yahoo 下載器查詢 17 個精確標的一分鐘來源，全部回報 HTTP 404；
查詢結果位於獨立的既有 `crypto/1m` 粒度，沒有覆蓋舊歷史檔。
一分鐘來源會把起點限制在目前可查範圍，不能把近期重抓宣稱為早期歷史恢復。
後續核對到這 17 個舊檔屬於 legacy 日資料。已將同一批精確修復意圖登錄回
原 quality priority plan，沿原 Yahoo writer fence、共享 limiter、session 與 chart
下載函式查詢 `2000-01-01` 起的日歷史，兩個 worker，17 項仍全部回報 HTTP 404。
結果見 [日歷史來源核對](../artifacts/data_quality/source_working_repair_2026-11-17/yahoo-daily-source-recheck.json)。
每項已留下實際來源嘗試與結果收據；17 個毀損原檔 SHA 均未變。
這批來源意圖恢復為等待可驗證備份，避免反覆對已確認不可取得的範圍呼叫 API。

本機兩個 11/15 公開 manifest 與一個 11/07 私有 manifest 的完整 inventory
均含同一組 17 個壞 SHA；metadata 命中不等於已獨立恢復 payload。
舊恢復索引另找到 10/18、10/23 的固定 Yahoo manifest 與 NAS snapshot。
已透過既有控制發布器發布約 12 KiB 的有限查找包，先讀回總共約 1.93 MB 的
兩個 manifest，再定位所需 inventory；不先搬整個 22 GB pack。

NAS 端仍須由原 owner 接手固定 snapshot 查找。控制包發布、Syncthing 掃描已受理，
以及 NAS 真正找到有效舊值是不同狀態。目前 **17 項仍未修復完成**，也未宣告不可恢復。
精確交接及限制見 [NAS 查找文件](lab203_yahoo_history_lookup_2026-11-17.md)。
12:10:41 台北取樣：原配對已連線，正反向資料夾均 idle、completion 100%、need 0；
最近 11 份有界反向 JSON 尚未出現本查找 request identity，傳輸完成不等於 NAS 已找到原值。

## 驗證與時間估計

本輪 408 項來源、容量、優先序、row parts、batch、原 owner 重載及查詢測試通過。
新 NAS metadata 交接與原控制發布流程的選定測試亦通過；交接包已核對 READY、
封套和全部檔案 SHA。來源程式以測試前後 SHA 固定，在已驗證沒有進行中請求及
claim 的邊界重載，重載前後、受保護服務及原資料樣本另有機器收據。

另抽查四個加密貨幣來源共 31 張表，其中 26 張完成原基底／新 manifest 的
完整串流型別、值、順序、schema metadata 及 SHA 比對，共 3,135,701 列；
5 張已由原來源推進，未用目前新版冒充舊基底的相等證明。
這是分層抽查，不是四個來源全量重新解碼或 NAS 恢復驗收。

既有舊版 NAS 執行碼交接包的 15 項隔離測試失敗已修正：補入依賴 closure 的
`kernel_locks`、`working_set_policy` 及不含機密的 `cache_capacity.json`。
已超過 2 MiB 的三個明確 source-only profile 沿用既有版本化程式包的 3 MiB 上限；
metadata-only 包仍為 2 MiB。超限、非 allowlist 與覆寫 frozen 包仍拒絕。
47 項交接測試全部通過；包含依賴隔離匯入、封套／全檔 SHA 與超限拒絕。
沒有重發原 frozen 包或替換 NAS runtime；這是原發布器的程式修復，與遠端採用分開計算。

本輪來源／鎖／交接／Yahoo 回歸共 341 項、監控恢復 47 項，合計 388 項全部通過。
另對新轉換的 Bybit 根目錄、分鐘、
funding、衍生日資料各抽一張，共 1,930,917 列，以獨立串流切片比對 schema metadata、
順序、空值遮罩與浮點 bit（包括原 NaN），全部相符。最初直接用 Arrow `equals`
遇到 NaN 比自身不相等，改以 bit 比較確認；沒有清洗或改寫來源 NaN。
這不是 Bybit 全量或 NAS 還原驗收。

另修復網頁監控索引的開機恢復：舊 boot receipt 已保留，但冷啟動途中寫入的新 epoch
未完成 attest，導致後續啟動永遠拒絕。現在只允許「不同 kernel boot、未完成 enrolling、
sequence 0、原 owner 已結束」的精確恢復；同 boot、有效異 epoch、未知損壞仍拒絕。
原 observer 在建立第一個 head 前即綁定 CLI 的明確 repository，並保留舊 epoch。
舊未完成 head 缺該欄位時，還需對全部既有 auxiliary prefix 驗證根目錄，不能猜位置。
還移除每次冷啟動都重壓全部既有 proof 的多餘工作；既有 JSON／ZLIB node 的
解碼、membership 與來源驗證仍完整執行，實體重封裝留給原專用工具。
47 項來源索引、scope、daemon 與事件消費回歸包含舊 JSON node 的恢復驗證。
原未 READY 的唯讀初始化以 PID／invocation 核對後合作結束，沒有強制 kill；
舊 run 保留其未送 READY 的 protocol 失敗，原 timer 另行啟動新版。
實際恢復／網站讀回見
本輪 `source-observer-*` 收據，不能僅以服務啟動受理宣告面板恢復。
12:46 固定快照中，新 observer 仍在完整 metadata 登錄、原網站快照服務尚未再次成功，
因此網站恢復仍待驗收；未用測試通過或 `activating` 冒充網站已更新。

FinMind 原進度 JSON 會被每個工作回合取代，觀測器一次輪詢可能已跨過多個回合。
已修正把整段輪詢間隔除以最後一回合筆數、錯算成閒置時間的問題；改用原 worker
完整回合的耗時攤入檔案樣本，不能把輪詢頻率當下載速度。只有原轉換仍在近期
持續執行、沒有追新／容量／長表等待時，才顯示條件式日期。

估計使用實測每檔開銷與輸入 bytes，分開顯示快／中／慢的處理耗時，以及含
已觀測排隊的耗時。換版後重新收樣；鎖、容量、追新需求或毀損修復等待未知時，
不填確定完成日期。未知等待不會把健康分區阻塞在同一輪 barrier。

機器證據目錄：
[source_working_repair_2026-11-17](../artifacts/data_quality/source_working_repair_2026-11-17)；
上一輪證據仍保留於
[source_working_continuation_2026-11-17](../artifacts/data_quality/source_working_continuation_2026-11-17)。
