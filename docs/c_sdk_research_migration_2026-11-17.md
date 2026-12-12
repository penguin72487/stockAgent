# 永豐與研究資料：本機遷移接續

## 11/18 17:38 D 舊封包優先回收接續（台北）

E 工作卷可用 63.87 GiB，距 96 GiB 差 32.13 GiB。D 可用 33.60 GiB，
扣除 32 GiB 預留後可再寫 1.60 GiB。按這次容量量測，單靠原 E 回存
仍需 D 再釋出 30.52 GiB。172 包已完成 D SHA-256 獨立讀回、原位置索引
交接及 E 副本回收，共回收 33,345,810,432 E allocated bytes。已逐包重核
當前 D 簽章及 E 路徑消失，247 個未確認物件仍在原位。

FinMind 的來源檔案盤點先於 D 發布鎖執行。進入實際封存前沿用既有的
退休輪替閘、共用發布鎖、資料集鎖及來源 generation 檢查。17:36 以正式
worker 的行程堆疊與 FD 核對，FinMind 正在盤點且未開啟兩個 D 發布鎖。
D 既有清冊的完整驗證改為串流單遍。需要重複比對的索引先按當前 RAM
容量使用原記憶體路徑，仍有原 E 空間檢查的落盤路徑。最終提交短暫占鎖
時，沿原 owner 有界等待，完整引用、pin、generation 及程序核對都要通過。

D 固定替代已提交的工作在容量不足時優先於一般舊版清冊盤點。當前期貨與
新聞兩個大型舊版均已完成原精確比對。兩者各保留一個現行資料未涵蓋的
舊版，當次未釋出這兩份舊版的 D payload。原排程繼續輪替其他候選，
取得足夠 D 容量後接續 E 回存。網站 17:27–17:28 重新讀取的瀏覽器
實測間隔為 60.55 秒，容量缺口存在時保留待估狀態。

## 11/18 盤後 E 空間回收接續（台北）

13:19 實測 E 工作卷 63.91 GiB，距 96 GiB 目標差 32.09 GiB。D 槽可用
57.16 GiB，扣除 32 GiB 保留後可寫 25.16 GiB，合併缺口 6.93 GiB。
原 D 槽舊版回收與 E 回存定時器都依 13:30 的交易時段界線接續。D 已驗證的
既有物件可以完成 E 交接和回收，無須再占一份 D payload。未完成的 8 MiB
固定交易仍沿原 inode 日誌重試。未確認的 247 個物件保留。

原回存 owner 分別發布 D 寫入、D 獨立 SHA 讀回和 E 回收的階段。E 讀者未
釋放時保留已核對的 D 和原 E，先繼續獨立封包。回收配置量在 unlink 前寫入
原日誌，接續時重做目錄同步。自動 D → E 新波次採用同一 E 容量目標，已
完成複製的固定交接仍依原復原和引用檢查接續。面板只在配置足以完成時提供
整體估計。13:18–13:19 瀏覽器實測更新間隔 59.90 秒。

14:19 核對本輪 40 個已完成交易的原獨立 D SHA-256 讀回收據、D 檔案
簽章、位置索引與 E 路徑消失。D 已核對 26,833,797,378 bytes，E 已回收
26,833,825,792 allocated bytes（24.99 GiB）。再核對 247 個未確認物件都
仍在原暫存位置，檔案長度合計 55,357,416,101 bytes。

14:23 E 工作卷可用 76.13 GiB，D 槽可用 32.17 GiB。保留 D 的 32 GiB
後，依當次量測尚需釋出約 19.71 GiB，才有足夠空間以回存達成 E 的 96 GiB
目標。E 可用量持續受並行寫入影響。FinMind 的來源盤點仍持有私人冷庫共用
發布鎖，D 原排程繼續處理可獨立執行的舊版項目。容量不足時，已寫入 D 的
固定交易繼續核對及交接，新寫入等待 D 釋出容量。E 回存與 D 舊版回收定時器
均已驗證仍在運作。

原回存對大型封包改用 Windows 原生循序 SHA-256 讀取。已以測試核對路徑
與簽章，盤後實際完成的大包仍走當時載入的跨檔案系統讀取。14:20–14:21
對外面板瀏覽器重新取樣間隔為 60.01 秒，顯示已回收量、D 可寫空間、容量
缺口與待估狀態。

## 11/18 本機回收與讀回驗收（台北）

11:51:35 原排程提交永豐 SDK 的 C 槽回收。原交易日誌記錄
7,555,883 個檔名、24,996,449,871 bytes 資料和 42,463,559,680 bytes
檔案配置已回收（39.55 GiB）。C 原根與來源鎖保留。當天 11:47 的
引用診斷捕捉到已回收 inode 被其他服務的 Parquet 檔重用，只有 mmap
仍存活。已讓後續接續流程在同一個引用核對中 pin 此類仍有獨立路徑的映射，
並沿原日誌確認每一個舊別名均已提交且消失。未取得此證據的映射仍會阻擋。
本輪最後一批沿原定時器與同一日誌完成。

11:57:30 同一排程完成 `local-acceptance.json`。Windows 原生循序 SHA-256
讀回 231 個資料封包及 1 個壓縮清冊，共 26,707,677,837 bytes，均符合固定
manifest。E 槽與永豐原路徑的根裝置及 inode 相同，台積電的 2020-03-02 分鐘
資料與 2026-03-05 逐筆資料兩個樣本均符合原 SHA，實際讀出 266、11,955 筆。
原封存提交、C 回收、D 全封包讀回及 E 樣本是各自的證據。

11:51:49 WSL 檔案系統可用 1,278,180,302,848 bytes，較當日 11:33:23
的取樣增加 13,886,955,520 bytes，期間仍有其他寫入。Windows 量測的 Ubuntu
VHDX 配置在 11:35–12:00 仍為 2,963,570,425,856 bytes。本輪的檔案回收量
計入 WSL。Windows 端實體容量沿既有每分鐘觀測另列。

E 回存已排入既有固定封包位置管理定時器，目標是讓工作卷可用量達到 96 GiB。
先挑可填足缺口的大封包，逐件回存到 D 原位置、獨立 SHA 讀回及切換索引，
最後依原引用檢查回收 E 物件。D 保留 32 GiB。D → E 暖封存的排程及實際
容量檢查也採用 E 此段目標，避免把剛回收的工作空間用於同一種封包。永豐 SDK
的臨時下載預留已透過原交易復原。只處理已登錄封包，193 份可寫研究掛載與
247 個未確認物件保留。

原排程最早 13:30 配合交易時段開始。前 12 個大型完成交易的端對端速度為
19.89–78.66 MB/s，面板用每分鐘實測的 E 可用量計算盤後區間，開跑後以本批
完成物件的配置量與實速更新。切換時近 19 GiB 缺口，實際回存量仍由開跑時的
E 可用量與 D 保留門檻決定。

## 11/18 回收接續（台北）

10:47 的公開快照為 **2,939,392／7,555,883 檔**，日誌估計已釋出
12.64 GiB。10:39 採用後已完成固定索引與日誌清冊重核，目前回收持續前進，
原定時器保持自動接續。10:44–10:47 公開計數連續增加，最新實測約 840 檔／秒。
剩餘整段典型預估約 12:19，近期速率範圍推算約 12:07–12:55。此估計會
每分鐘隨進度修正。10:47:58 本機收據又前進至 2,972,160 檔。
這組實際樣本保存在 `SDK-C-20261118-v24-steady-runtime.json`。

D 槽已提交 232 個物件，共 26,707,677,837 bytes，固定 manifest 為
`95712d4d6bfbca8af09deede952b995afadb40c28ed490613e8836b9463a3f5a`。
固定 pin、原路徑 E 掛載及 10 個 namespace 已完成，233 個 E 運輸檔已回收。
保留 E 可寫 SDK 與 247 個未確認物件，本輪範圍為 Penguin。

原 worker 已回收到 2,480,128 檔後於 10:08 自然退出。10:10 原 timer
載入集中核對 inode 的版本，將回收推到 2,554,368／7,555,883 檔。
日誌的 allocated 合計為 11,994,234,880／42,463,559,680 bytes，約
11.17／39.55 GiB。當時一個實際 C 回收取樣為 607.50 檔／秒。

原引用檢查每輪最多取 20 筆。唯讀診斷的一輪有 43 筆 FD、49 筆 mmap
引用，共 25 個已回收且重用的 inode。原作法會多次重讀 2.16 GB 固定索引。
新作法每程序建立一次 inode 到 SQLite rowid 的對照，保留每個別名的
原內容和日誌核對，並在保留已驗證 FD 時重新掃描現行引用。真實取樣初始化
含一輪掃描 40.91 秒，其後 1.38–1.46 秒。D 物件逐項 generation 核對在
量測中為 0.67–1.71 秒（四路），E namespace 約 0.62–0.97 秒。
因此已完成 E 運輸清理的 SDK 接續時重用其固定證據，讀寫共同使用一次 E
namespace 驗證，並將獨立 C 檔的最大日誌批次由 512 改成 8,192。

10:17 首版大批次在五秒中途重查前，未先提交已 unlink 的檔名。再次讀到的
兩個阻塞 inode 已被其他服務檔案重用，而其原名稱都已不存在、原 indexed
簽章仍吻合、日誌為 state 1。已改成 fsync 並提交該批完成的前綴，再重查引用。
接手時先對帳已經不存在的 state 1 名稱，維持原 D、pin 與 reader 核對，
完成原目錄 fsync 後才提交日誌。這一段不做新的 unlink。需要處理尚存原檔時，
維持原有完整引用及逐檔 generation 核對。故障注入驗證了中斷接續及批內
提交順序，相關回歸共 131 項通過。10:28–10:29 原 controller 沿全量 E
讀回憑證協作接手，未強制停程序，新的 Python owner PID 為 2719288。

10:33 短暫日誌讀取程序的 FD 已關閉，但舊的 mmap 陽性使本輪再等一次。
新的重查只保留仍存在的 FD 或 mmap，並持續 pin 已證明的重用 inode。
第一次掃描達上限時仍重掃可能遺漏的範圍。10:35 原排程自動恢復，10:39
在原 checkpoint 採用此項變更，沿同一日誌接手 2,775,552 個已提交名稱。
新的 181 項回歸涵蓋實際 mmap 關閉後的讀回，以及超過舊掃描上限的案例。

10:13 公開 monitor／gateway 載入兩份針對性觀測修正，保留同時部署的
三份其他公開程式改動。固定環境 578 項測試通過。頁面分開顯示日誌已回收
檔數及本輪清冊核對，未通過依賴時暫不顯示有限截止時間。回收的 ETA 用實際
檔數取樣，完成的檔不再計入剩餘工作。1440／390 寬度的公開瀏覽器讀回均通過，
原 60 秒輪詢中的資料時間前進 59.83 秒。驗收及故障診斷收據位於
`artifacts/data_quality/migration_continuation_20261117/SDK-C-20261118-*`。

## 11/17 22:26 進度留存（台北）

- 原佇列完成 212／214；本輪新增完成全部 5 份共享研究，已完成封裝、D 提交、
  E reader／命名空間交接及原 C journal 回收，共 21,386,338,304 bytes，
  約 19.92 GiB WSL allocated 空間，不等同 Windows VHDX 實體縮小。
- 原生分鐘作業自然釋鎖後，SDK 已自動接續；原 SQLite WAL 修復已有實體
  收據。7,555,885 檔、24,996,450,103 logical bytes 的完整 E 讀回及清冊
  核對通過，原 SDK 可寫路徑已切 E；C 基底仍保留，主 SDK D 提交已完成。
- 16 個原生 API 更新檔的先前內容已獨立固定於 D／pin，E beforeimage 保留。
  最後含現行帳本共用名稱的收盤候選保留，不阻擋 SDK。
- 主 SDK 串流封裝已完成 7,555,885 檔，231 個完整保存點封包合計
  26,461,684,614 encoded bytes；封裝後來源清冊已完成，E prepared 已封閉。
  D 物件安裝已完成 232／232、26,707,677,837 bytes；正式 D manifest 為
  `95712d4d6bfbca8af09deede952b995afadb40c28ed490613e8836b9463a3f5a`。
  固定 pin 與 10 個 runtime namespace 的原路徑 E reader 交接均完成。
- 不可變 E transport 已回收 233 檔、27,662,209,677 logical bytes；mutable E
  SDK 保留，新寫入不被較早的固定 D baseline 覆蓋。這不是新增的全量 D 還原或
  NAS 驗收。C 尚未回收：完整回收前 namespace 核對為 6,028,288／7,600,588
  項（79.31%）；其後仍有回收規劃、即時引用檢查與 journal unlink，不能把
  本階段百分比描述成整體完成度。預計可回收原 C allocated 39.53 GiB。
- E 容量阻塞已解除：原 placement timer 已將 252 個登錄的 immutable objects
  返回原 D CAS 路徑，完成獨立 D 全 SHA、位置索引交接後，實際釋出
  104,010,309,632 E allocated bytes（約 96.87 GiB）。19:10 已達本輪 headroom
  目標，SDK 沒有再受原容量不足阻擋；並非 Windows VHDX 實體已縮小。
- v21 已於 20:43 自動採用父目錄 FD 回收規劃與 24 小時時段；v22 於 21:29
  再沿原協作交接採用 sealed retry 與 bridge 等待修正。來源清冊的 8 路
  no-follow metadata 檢查、完整 E 驗證與 C 刪除前核對均保留。21:29 的資料
  worker PID 1083966 持續執行，沒有為面板修正重啟。
- 網站每分鐘更新實際階段、等待原因、本階段與 SDK 整段的預估區間。
  整段包含後續 D 發布、reader、E transport 清理、C 完整清冊及 journal 回收；
  以目前速率與固定量測情境估計，信心低，等待／停滯時撤掉有限截止時間。
  247 個未確認物件保留，不處理 lab203。

22:26 公開模型的當前清冊核對估計約 22:32 完成（約 22:28–22:46）；
這不包括接續規劃與真正逐檔回收。SDK 剩餘整段典型情境為 11/18 04:14，
範圍約 11/18 01:21–21:38，信心低，並已使用當前階段實測速率。
這是條件估計，不能視為截止保證；後續真正回收速率開始取樣後會繼續修正。

21:40 的舊版公開模型典型情境為 D 發布 22:05、reader／E 運輸清理
22:05–22:07、C 回收完成 11/18 05:12；整段情境範圍為 11/18 01:08–
11/19 02:13，信心低。這是當時的條件估計，不能視為截止保證。
D 安裝／串流事件原先反覆重設速率世代；此面板修正現已驗收並載入，
D/pin／reader／C journal 仍另以實際旗標驗收。
21:39–21:41 三次 HTTPS 讀回為 1.050／0.919／1.358 秒，row clock
相隔 59.704 秒，D counter 增加 1,143,081,671 bytes；固定觀測見
`artifacts/data_quality/migration_continuation_20261117/SDK-v22-public-minute-readback.json`。

## 22:14 面板採用及每分鐘公開讀回

同一來源與 owner 的 D 串流 prefix、物件完成事件共用單調遞增的 encoded-byte
世代，不再因每個 pack 的事件名稱不同重設速率；換來源、owner 或進入 inventory
核對仍會重取樣。此改變只修正觀測，沒有改動傳輸或回收授權。

原固定網站版本缺少部分新增觀測依賴。最初 v8–v10 的固定環境測試失敗均保留，
未部署；沿原 release builder 固定精確 import／實作 fingerprint resource 閉包，
只選 125 份必要來源，沒有把其他 dirty work 全部發布。最終 v11 的 1,829 份
固定來源 SHA 與 namespace 驗證通過，固定環境 575 項測試通過。
22:14 僅原 monitor／gateway 在 idle 邊界重新載入；資料 owner 沒有重啟。
gateway 的 1,826 個實際唯讀來源 mount 與 release 相同；monitor 使用 canonical
workspace，已核對其原 unit、Python PID／start ticks 與新來源 SHA，不能把兩種
部署方式混稱為同一個 frozen namespace。

22:19、22:20、22:21 三次 HTTPS 均成功，耗時 1.979／1.191／1.131 秒；
operation clock 間隔 60.101／60.198 秒，清冊項目由 3,960,832 增為
4,508,672、4,787,200。本階段 ETA 已由 sampling 進入 estimated，整段
forecast 的 `uses_current_phase_rate=true`。D 已實際完成，新的 D 事件速率
連續性由語義回歸驗證，不能把這組 C 階段公開讀回稱為再次實測 D 傳輸。
證據為 `SDK-D-rate-public-loaded-v11.json`、`SDK-D-rate-frozen-v11.xml` 與
`SDK-post-D-public-minute-readback-v11.json`；頁面仍由原觀測器每分鐘更新。

22:25 的同 PID 六秒資源抽樣：資料 owner 消耗約 0.32 個 CPU core；C 虛擬
block device 的 busy time 為 5.828／6.002 秒，讀取 363 次、累計 read time
5.861 秒。E device 的 busy time 為 0.764 秒。這支持當前 C 小檔 metadata
I/O 是主要等待點；數字是整個裝置的短樣本，尚未證明實體 SSD 已達上限。
原先 16-thread 樣本沒有穩定優勢，這輪保持已驗收的 8-thread 與原資料 worker，
沒有再為 CPU 摘要改善重跑清冊。完整樣本保存在
`SDK-C-census-live-resource-sample.json`。

## 21:29 續修：封閉資料重試與原生握手

原 v21 確已於 20:43 接手，但原程式只對 unsealed SDK 避免重複摘要；
sealed 重試仍會在完整 E 驗證前後各做一次沒有使用結果的 C count-only
摘要。21:11 的原生 bridge 錯誤使 worker 自然退出，21:12 原 timer 接手後
又重掃這兩遍，造成資料已封閉卻長時間停在 C 清點，舊預估因而延後。
現在固定 index 全 SHA、root／lock、完整 E prepared、consumer gates 不變，
只省去這兩次 unused summary；新封裝的前後完整來源檢查與 C retirement
的新鮮完整 namespace／逐檔 unlink 核對全保留。另提前拒絕固定 SQLite index
的 redirected／live WAL 狀態，避免只雜湊 main DB 而忽略尚未 checkpoint 的改變。

共享 empty probe 可能需要 15 秒與 2 秒 capsule grace，原 busy retry 卻
只等 .25＋1 秒便拒絕。現在在第一次 busy 的原有時限內，只等待已驗證的
跨程序 marker；保留最多八次 probe、owned /init socket、boot／generation／
60 秒 TTL、錯誤 marker 拒絕及原 lease，不重送任何檔案操作。兩次隔離
真實 empty handshake 為 1.805／1.708 秒；這不是所有歷史故障的歸因證明。

148 項來源／bridge 及 191 項 D lifecycle 回歸通過；v22 於 21:29 沿
full-E checkpoint 協作採用。24 個原 pin 均匹配，完整 prepared identity
仍為 `3ef651db6bff709f9a9e4e23f99660a65e4e7efc094a4053af3f31bab424bb0f`。
其後 D 收據由原先 19 個增加至 226 個，沒有再重做上述 C 摘要。
新工作期間原 D／C gate、原 lock／journal 與 247 未確認物件均保留。

## D 索引摘要 CPU 改善（原排程自然採用）

只對此 canonical index summary，以等價 POSIX text 驗證取代重複的 Path
物件與 parent 物件，並避免每一列建立已存在的 children 字典／list。
來源 namespace、directory closure、count／bytes、portable fingerprint 的
排序與雜湊演算法不變。98 項來源發布／還原回歸及 1,400 多種路徑的
canonical oracle 比對通過，包括 Unicode、反斜線、newline 與 dot component。
真實完整固定 index 共 7,555,885 檔、44,703 目錄，唯讀重建耗時 84.028 秒；
此為 metadata 驗證，不能代替 D payload、head 或 C 刪除驗收。
21:54 時正在寫 D 的 v22 保持原 process，其後已完成 D 提交並進入 C 清冊；
此額外摘要改善由下一次原 owner 自然啟動載入，沒有為此中斷資料工作。
新摘要與實際已提交 D manifest 的來源 metadata 完全相同；固定結果保存於
`SDK-full-index-summary-new-parser.json`，來源與測試資格為 `SDK-index-summary-qualification.json`。

## 20:24 續修：C 回收規劃減少重複父目錄查找

原逐檔規劃為每個檔案重做完整 `parent.resolve`。改為至多 256 個固定
index rows 一批、同時只開一個父目錄 FD，以 `O_DIRECTORY|O_NOFOLLOW` 固定
目錄；前後皆核對完整路徑與全部九項父目錄身分，每個 leaf 仍做 no-follow
stat，原檔案九欄 signature／allocation／硬連結規劃與 row order 全保留。
SQLite 與 journal 仍由原 thread 寫入；批次父目錄有變便拒絕未發布的計畫。
實際 unlink 段維持原即時路徑／signature、D／pin／reader／process gates、
durable journal 與 directory fsync，沒有並行刪除或跳過來源核對。

原 C 的 2,048 檔固定 cohort ABBA：舊 0.418／0.328 秒、新 0.211／0.215 秒；
九欄及 blocks 完全相同。另一組 1,024 檔直接加八路反而由串行
0.147／0.098 秒變為 0.541／0.532 秒，因此不採用該並行方式。這些是
快取／競爭未受控的局部樣本，不能外推整段倍數或宣稱硬體極限。
保留原冷端／process guards；僅 128 inode keys 的唯讀 process scanner
量測為 0.338／0.326 秒，也不是完整七百萬 inode 的回收驗收。

156 項封裝／讀取／回收測試及 185 項 lifecycle 測試通過，另 2 項跳過。
新測試涵蓋跨批次次序、完整 metadata、規劃期間替換目錄或 symlink、以及
規劃完成後新增獨有值仍阻擋 unlink。測試與實測分別保存於
`SDK-anchored-planning-regression-final.xml`、`SDK-anchored-planning-lifecycle.xml`、
`SDK-anchored-planning-implementation-ABBA.json`（本日 evidence 目錄）。

20:24 時 v18 的原資料 worker PID 3380755 未重啟，繼續完成封裝後清冊。
v20 因這次已審閱來源修改按原規則拒絕，沒有發出停止訊號；其失敗收據保留。
新 v21 計畫只更新該單一來源 SHA，其餘 23 個原 pin 不變，沿原 controller
等待完整 E prepared 才協作載入此改善及原已授權的 24 小時時段。
當時為 `waiting_sdk_checkpoint`；其後 20:43 已真正採用，見上述後續接續紀錄。
247 個未確認物件沒有納入候選，沒有聯絡 lab203。

## E 工作空間接續與原位置索引

SDK 原本需要 22,110,870,179 bytes 的剩餘工作空間，E 已接近原本 64 GiB
保留門檻，因此重試不會自行解決。現在沿原 `run_packed_object_placement.py`
及 timer，僅挑原 locations.sqlite 登錄的不可變 E archive；mutable SDK／研究
reader、未確認物件皆不在候選中。固定 row／plan、原生 immutable install、
獨立 D SHA 通過後，提交既有 `E_retired` 解析狀態，再核對 E inode、nlink、
FD／mmap，沿持久 journal 回收精確 E 名稱。D manifest、研究 pin、邏輯路徑
與原值不變。中斷 incoming 僅能依 copier 的持久 inode intent 處理。

完成的 D 返回證明可供原 immutable generation 檢查核對，普通 E GC 不能
提供此證明。單 turn 至多 64 objects／180 秒，保留 D 32 GiB 與 E 64 GiB
門檻；不因增加並行數把 HDD 拆成多路競爭。每輪釋鎖後由原 timer 接續。
回存同時額外保留 SDK 尚未提交 D 的完整估計工作量
33,807,418,167 bytes；原 D 32 GiB floor 不變，避免釋放 E 卻占滿 SDK
下一階段所需的 D。SDK 自身 D 提交後才釋除此工作量保留。單一資料集
的 publication lock 忙碌時，保留其 plan／journal，當輪略過同一資料集
並處理其他已登錄物件；最多雙倍候選嘗試數與原 turn 時間，其他錯誤仍
停止並保留。107 項相關回歸及獨立資料集的實際 fixture 讀回通過。
源端退休在自然 batch 邊界讓新鮮已資格核對的 headroom request 先行，
失敗／過期 request 不保留優先權，原資料 worker 沒有被強制中斷。

原 acquisition-only 容量政策初始暫時提高至 108,010,216,099 bytes：原 E floor、
SDK 剩餘工作量及 16 GiB 已在途 allowance。原下載 owner 在派出新工作前
自然等待；這不更改交易／cache 的配置政策。原始 policy bytes／SHA 與
原子更換 intent 均持久保存；SDK C journal 回收後，由同一 placement timer
自動恢復原 68,719,476,736-byte 政策。遇到其他 operator 修改則保留並報錯，
不覆蓋。工作中的 SDK、D 與現行服務資料仍受原 gates 保護。
22:20 SDK 封閉後的動態要求已降至 85,900,603,408 bytes，E 可用
111,463,223,296 bytes，仍為 `headroom_ready`；SDK D 提交後，額外的
33,807,418,167-byte D install 保留已自然歸零。C 回收後的原政策恢復仍待接續。

## metadata 並行量測與換版

原 C metadata 核對只有一條 no-follow stat 路徑，冷 inode I/O 會讓 owner
等待。保留每個名稱與全部 9 個 stat 欄位，使用有界的 8-thread pipeline，
每個 Future 16 項，最多暫存 256 項，輸出仍維持原 scandir 順序；預設
caller 仍串行。SDK 封裝前、封裝後與 C 退休前的完整清冊檢查都保留。

固定原生 cohort 的 ABBA 掃描：串行 265／375 items/s，8 threads
751／667 items/s。包含原 SQLite lookup 的另一組量測，8 threads
4,079／6,758 items/s，16 threads 5,551／5,458 items/s；16 路沒有穩定
優勢，選 8 路。不同 cohort、快取與競爭程度未控制，這些只是局部證據，
不能宣稱整段等比例加速，也不承諾已到硬體極限。原 v17 checkpoint 已由
controller 核對後協作停止，v18 重做完整核對；104 個已提交封包保留。

原 wrapper 的八小時期限可能在大份完整清冊中途截斷。沿既有 root-owned
0600、同 boot、只限此 offline migration 的 runtime authorization，增加
可選的 8–48 小時執行期限；缺少或無效設定維持八小時，其他 owner 維持
原時段。此次選 24 小時，僅下一次原 owner 接手才採用，未停止或重開目前
v18。原 checkpoint controller 已排定：等待 SDK 完整 E 封裝封閉，核對
其原 prepared identity 與完整 E readback，才協作換版；原 owner 自然退出
也可接手。既有 104 個 checkpoint 保留，目前來源掃描不因這次排程設定
而重跑。若還未形成封閉 prepared，就不送停止訊號；若此時另有自然
中斷，接手仍須執行原完整清冊核對。移除 runtime record 仍撤銷其時段
例外；原來源／容量／pin／C journal gates 全保留，controller／wrapper
69 項回歸通過。最新固定計畫為 `plan-20261117-v20.json`，並非已完成換版。

17:49／17:50 的公開 HTTPS 讀回，operation clock 相隔 59.415 秒，SDK
counter 771,072 → 805,888，當前 ETA 與八階段 whole forecast 皆更新。
已獨立核對 monitor／gateway mount namespace 內的兩個來源 SHA 符合固定
release，並通過 desktop／mobile 瀏覽器驗收。E headroom 額外補接明確的
owner receipt 路徑，並將此容量完成里程碑納入長清單保留優先權，避免被
其他已完成項目擠出 1,024 筆上限；這只影響顯示，不提供刪除授權。

18:04／18:05 的第二組實際 HTTPS 取樣 clock 差 60.471 秒，SDK 計數
1,316,864 → 1,337,344。新增容量里程碑已出現在真實公開 API 與
1440／390 寬度瀏覽器中，81 項畫面／互動檢查通過。容量輔助程序會因
其他已在途工作重新消耗 E 空間而繼續回存，與主 SDK 的當前執行狀態
分開顯示；不以其等待另一個 publication owner 推定 SDK 已停滯。

## 原生 Windows admission 的並行重試

18:14 背景回存收據出現 `No verified local WSL interop bridge`；其後
隔離快取的唯讀 empty-marker 實測，現行同一 owned `/init` endpoint
1.056 秒核對成功，沒有原始檔讀寫或修改共用 admission。不能將此觀測
描述為所有歷史錯誤都已證實是同一原因。

另外重現程式上的並行問題：另一個程序正持有 empty-probe lease 時，
原本把 `BlockingIOError` 視為本次端點失敗，並在 backoff 之後漏看 peer
剛發布的有效 marker。現在保留其 lease，於原 .25／1 秒有界重試內再查
同 boot／socket generation／60 秒 TTL 的完整 admission；最多八次 probe、
每次 15 秒的限制及錯誤 marker／permission 拒絕均保留。這只重試空的
startup admission，不重播任何原生檔案操作。新 placement turn 自然載入，
資料 SDK owner 保持原狀。interop／capsule／headroom／controller 88 項
回歸通過；橋接等待的網頁原因另有精確公開白名單測試，原始錯誤／路徑
不送進瀏覽器。18:23 已看到原 timer 繼續回存第 102 個固定物件。

## 階段與公開讀回驗收

另修正封裝前清冊、索引整理、封裝後重查、E inventory 寫入原先共用
同一個階段名稱的問題。四段各有獨立的公開 phase、計數及速率世代；
後續預估仍歸在同一個 E 封閉生命週期，574 項觀測／預估回歸通過。
索引段從零開始不再被描述成重做來源掃描。來源核對的已完成證據與
其後索引／封裝時間合併計算保守 throughput 下界，用於後續情境估計；
不捏造精確的階段開始／結束時間。

18:27 曾有一次外網 504；Caddy 記錄等待上游 response header 20.157 秒。
保留錯誤事件，沒有放寬 proxy timeout 或更改交易服務。其後 WSL 與
Windows localhost 讀取約 1 秒，18:38–18:40 三次公開讀回為
2.044／0.906／0.763 秒；19:00 前後最新版三次為
0.724／0.607／1.145 秒，分鐘 counter 皆增加。這是當時的恢復與連續取樣
證據，不宣稱已證實所有外網逾時原因或長期零失敗。前端遇到失敗保留
上次快照、標示過期並暫停 ETA，再沿原 60 秒 timer 重試。

相關驗證分別為：headroom lifecycle 224 項、metadata／原交接回歸 191 項、
source／operator 部署回歸 154 項、forecast／observer 回歸 568 項；測試集合
有重疊，不加總成獨立案例。新增 forecast 狀態邊界另有 24 項通過。
桌面 1440 與手機 390 寬度、SDK 分階段預估及 workspace headroom 顯示，
已於 17:27 通過瀏覽器驗收；合成狀態不是實際資料驗收。

## 後續根因與採用邊界

固定 SDK 清冊掃描之後實際碰到未收斂的 SQLite WAL。原追加交易已
提交，但舊 repair 只接受單檔索引，因此拒絕切換；不能手動刪 WAL。
修正為在原 SDK／歷史／分鐘互斥鎖及未封閉索引下，由 SQLite 執行
非強制 `wal_checkpoint(TRUNCATE)`，忙碌就保留並等待；容量查詢也明確
關閉唯讀連線。已封閉索引、完成 E 證明及不同來源都拒絕此修復。
WAL 舊 SHA／長度另記，原始值不變；66 項對應回歸通過。08:45 原來源鎖
釋放後的實際 checkpoint 另有固定收據，不以單元測試取代實體修復證明。

同一批 32,768 個真實 C SDK 成員做原／新／新／原的順序實測，直接使用
`scandir` 的 no-follow stat 並帶相對名稱，可省去每檔重建 Path／parents。
所有名稱、種類及 9 個 stat 欄位完全相同。原平均 5.023 秒，新平均
0.321 秒；原最後一次暖讀 3.317 秒。這是清冊掃描段約十倍的暖讀改善，
不宣稱封裝、D 讀取或整段遷移也有同樣倍數。共享語義測試 197 項通過。
另對 E 的 SHA／metadata／unlink 實測，1／4／8／16 threads 平均為
0.514／0.831／1.031／1.085 秒，因此保留該段串行執行。

中斷 E 副本的回收原本只在整個目錄刪完時回報，會長時間停留在
「已核對 100%」。原回收 owner 現在逐檔回報實際處理數，沿用完整 SHA、
來源／D 保留與原子稽核；中斷後可接續，93 項回歸通過。

另發現分鐘服務的交易日曆仍將舊 Parquet 實體檔與新分區 manifest 的
收據混比。讀取已接上原 `ParquetSource`／`ParquetLineage`，包括 cache
命中後的完整成員世代／SHA 檢查；沒有更改 raw 或放寬發布與交易日規則。
實際可解析最近完成交易日 2026-11-16，原分鐘服務已正常進入資料整理。
日曆、排程及原生讀取回歸 185 項通過。

歷史下載器的實際 stack 顯示第 250 個 query 後仍持登入鎖做全量收據
稽核。固定批次已移除第 1／250 次的重複全量稽核，保留每 query 進度
與最後完整 summary；API 成功登出後只釋放其相同 inode 的繼承登入 FD，
來源輸出鎖保留到 summary 完成。失敗登出或其他 FD 不會被解鎖；稽核
另送不增加進度的 heartbeat，45 項回歸通過。當時舊程序後來自行結束，
未對它送停止訊號。此後 SDK 等待的是仍持原來源鎖的分鐘資料集整理，
觀測器以原 wrapper、實際 FD／鎖與直接子程序區分，不誤報成 API 下載。

另補上原 fetch 漏傳的完整 E 檔案／清冊驗證回呼；兩段有各自的計數與
ETA 世代，不能繼續顯示上一段解包的速度。此驗證仍檢查所有原值。

新版採用沿原 timer／固定 SHA 交接計畫自動接續。v8 以後的計畫關閉
「中途唯讀 E 核對取消」，保留目前研究 reader，先等待指定的第一份
研究完成讀取交接及 C／E 回收，再允許 SDK 的純 metadata census
保存點接手快版。這個保存點另須原 queue／source 及兩把 native mutex
同一 owner、20 秒內計數、未封閉來源；新程序完整重做 census，不是
新的資料驗收。88 項交接邊界回歸通過。程式碼、實際採用、D 發布及
C 回收仍分開驗收。

控制器讀取 kernel flock 的純解析器已移至 `kernel_locks.py`，面板保留
相同函式別名，原控制器改用同一核心；禁止面板模組載入的真實 flock
測試仍可取得正確 owner。這消除 writer → dashboard 反向依賴，774 項
對應回歸通過。固定換版計畫 v11 只綁定控制程式，不再因面板文字
更新而拒絕控制器接續。它另允許 SDK 等待原生寫入時換掉封存執行者，
但指定研究須先完成，其他正在還原的工作也不得中斷；原生程序不收訊號。
原 C／E 完整驗收與 C 刪除要求保留。

## 後續實際阻塞：SDK 舊空快取被改寫

原追加接續已實際保留並補上 283 個新名稱，但下一次完整清冊仍拒絕
完成證明。沿原索引對照後，找到 `ticks/TAIFEX/.../2022-01-03.parquet`
從舊 1,076-byte 空結果原子替換成新 3–40 KB 有值資料。這是真正的來源
版本變動，不能只放寬 metadata 或刪去新值。舊 E 副本仍保留原值。

v5 已由原服務接手，採用兩個下載器原有 mutex：共用歷史登入鎖與分鐘
來源鎖。正在進行的 API 批次正常完成，下一批等待同一把鎖；交易和串流
不使用這兩把歷史鎖。取得邊界後才掃描修訂，沿原 file-reconciliation
流程保留舊 index/intent 與所有被換下的 E 原值，分開發布 recovery layer，
再完成最新 C/E 的完整核對。不是把舊空結果回填成新值。

完整 C/E 證明通過後，用原 working-set prepare／automount／namespace
接線將 SDK 後續寫入切到同一份 E mutable root，保留 C 基底；原歷史鎖
隨即釋放，下載器自行接續。D 之後封存穩定的 C 基底；C 刪除仍等待原
D/pin、reader、引用與 journal。E 新增資料不以舊 D baseline 宣稱已備份。
重新開機沿原 prepare unit 驗證 provisional receipt；已有 D binding 時，
D gate 失敗不能退回 provisional 分支。新舊 beforeimage、交換／index
中斷恢復、原 mutex 競爭與 mutable E 保留已有測試。

v5 相關共享與生命週期回歸 210 項通過，新增兩把 mutex 的範圍測試亦通過；
面板／交接回歸 537 項通過。v5 實際接手與原生批次等待由小型原收據記錄，
不能把接手或等待當作 SDK 已完成。後續狀態以每分鐘網頁與原佇列為準。

## 已觀測進度

2026-11-17 05:31（台北），原 `offline-replay-pairs-v1` 佇列共 214 項，
207 項 completed。剩餘是永豐 SDK、5 份期貨研究與 1 份仍有現行帳本
外部硬連結的 close candidate。獨立的舊 close 資料已由其獨立任務封存；
不能為清空佇列刪除現行服務共用名稱。247 個來源未確認物件繼續保留，
本輪不操作 lab203，也不再執行 TRIM／擴容。

永豐原複製於最後的來源清冊驗證發現新增 126 個期貨快取檔，因而拒絕
完成證明；原服務自行結束，新服務在相同佇列鎖下接手。當時尚未有
`verified_E_seed`，不能描述成已完成 E 驗收。新一輪正在驗證保留的
7,550,309 個 E 檔案，另 126 個新增名稱仍待複製。SDK 資料檔總數為
7,550,434（另有一個原下載鎖），原始 logical bytes 約 24.98 GB。
這是目前階段的分母，並不是 D 發布、reader 交接或 C 回收的完成率。

5 份研究的已固定來源索引沒有被改寫。現行 C 裝置重新編號，另外僅見
先前兄弟名稱退休造成的 hardlink nlink 減少及 ctime 改變；對這些變動
成員實際讀取完整 SHA 並比對原索引均通過。第一份共享研究已繼續從
既有 E checkpoint 封裝。其餘按共享 inode 世代串行交接，SDK 保持獨立。

## 修正與效能證據

- 同次來源裝置核對共用一份已驗證 enrollment，移除重複開啟整份清冊。
- 完整來源 metadata 檢查改為有界的 SQLite 批次查詢。32,768 個檔案加
  33 個目錄的 ABBA 實測，查詢 32,802 → 258 次，平均 5.19 → 3.71 秒。
  全部項目及原 namespace／signature 判準保留，不能推算為整段遷移倍數。
- 4,096 檔 C→E 完整複製與獨立 SHA 讀回，8／16／32 threads 的交錯實測
  沒有隨 threads 增加改善，因此保留原 8 個 copy workers。
- 實際 E SDK 的 16,384 個分散成員做對稱順序核對，完整 SHA 與 portable
  metadata 保留。8 threads 平均 4.99 秒，spawn 2／4／8 processes 平均
  0.99／0.63／0.55 秒。這是抽樣核對測試，尚不是全 SDK 的九倍加速證明。
  新版只對這個 SDK 的保留副本核對採 8 個 spawn workers，以有界 batches
  避免一次排入百萬 futures，其他 copy／共用 inode proof cache 不改。
- 新的同次 SDK append 接續只保留已完成的當次 SHA 讀回，追加原 journal，
  用原容量 lease 重新 admission，再核對完整 C／E 清冊。舊值改變、未獲
  額外容量、持續追加超過有界嘗試時都保留 C／E，不能寫完成證明。
  跨程序不沿用未重新驗證的 E payload trust。
- 硬連結 metadata override 綁定 prepared identity 與原 C retirement
  journal，保留 mode、mtime、原值及不可變索引。讀取交接與 FD 檢查照常。
- 新碼沿原服務自然結束、完整 E checkpoint，或明確固定的唯讀 E 核對
  保存點接手。後者核對原 source／queue owner、收據 20 秒鮮度及未退休
  狀態，再向精確 Python PIDFD 送出協作式停止；原程序自行保留 journals
  退出，不強制終止或清鎖。新程序仍從頭核對所有保留 E 檔案。
  固定 plan、舊完成及未送停止要求的舊 code rejection 記錄均保留。

接續與多程序生命週期測試 146 項通過；observer、階段計畫及交接 535 項通過。
較早的完整 observer／排程測試 645 項通過。公開新版桌面／手機瀏覽器
97 項驗收通過，包含每分鐘輪詢、階段 ETA、
前置條件與未知分母。原服務已於 05:44 完成固定 v4 採用，保存點為
`read_only_retained_recheck`，`graceful_stop_requested=true`、`force_kill=false`。
全 E 核對確實重新執行，8 個 spawn workers 在原服務 cgroup 內工作。
大型實際作業觀測約每秒 5,900–7,600 檔，沒有把小型暖快取抽樣的九倍
當作全流程結果。

05:57–05:59 的三次實際 HTTPS 快照，SDK 來源進度 clock 前進
60.677／60.472 秒，卡片檢查 clock 前進 64.042／59.885 秒；檔數確實
前進，均無 stale／progress_stale。一般 census 的 clock、每分鐘快速
投影、來源工作時間及固定完成收據分開保留，沒有改寫舊收據時間。
當時第一份研究已完成 E 封裝，12 個物件合計 31,454,651,534 bytes；
其後 D manifest `1e16e7b81d9bcfd0f6dded81c119a885f9f11c6f511dc802ad0e15d13bd1ecf0`
已提交並轉入 E reader。D 發布、原路徑交接、C 退休分開顯示，不互相代替。

## 自動排程與完成條件

原遷移 timer、兩個研究來源槽與獨立 SDK 槽接續，不另建 publisher。
SDK 原生批次釋鎖 → 原索引 WAL checkpoint／變更成員保留 → 完整 E readback →
SDK 可寫路徑先交接 E（C 基底保留）→ 固定來源索引與 E 封裝 → D 原值讀回／pin →
原路徑 reader 驗收 → SDK 的 E 運輸封包回收（保留 mutable E SDK tree）→
原 C 完整清冊及 journal 回收。
5 份共享研究在同一 alias owner 下逐份完成，不與已退休兄弟的 link count
變更競跑。仍有現行引用的名稱繼續保留。

網站 `data-monitor/#storage-inventory` 每 60 秒觀測小型原收據。修正本機
ETA 原先漏算獨立 SDK 任務及 C 回收前完整 namespace check 的問題；
當前階段有速度才使用其剩餘時間。後續以相同來源／索引／boot 的固定
量測作低信心情境區間，沒有模型、正在等待或來源收據過期就明示待估，
不能用目前驗證 ETA 當總完工。整體 SDK 範圍不包含 247 物件或現行帳本。
完整現行吞吐與新完成數以每分鐘原收據為準。

私有證據位於 `artifacts/data_quality/migration_continuation_20261117/`，
包含 SHA 診斷、實測、測試 XML、固定 public release 與瀏覽器驗收；
operator plan 位於 `service_data/operations/offline_migration_rollout/`。

## 08:40 接續驗收

原佇列已完成 **209／214**。`remaining_gap_repair_v3_20260930` 在 08:33
完成原路徑 E reader／命名空間交接，C 原 journal 移除 340,898 個名稱，
估計回收 20,046,729,216 allocated bytes；外部硬連結的其他名稱保留。
`.rule-facts-baseline` 也已完成同一路徑；不能把其 4.39 GB logical bytes
當作實體回收量，因大部分原 inode 與其他研究共用。

固定 v11 plan `470d480813bab7bb6592f13e8f324110d49721796c3c18c74547b21164a965bc`
由原服務自然結束後接手，`checkpoint_kind=natural_owner_exit`，沒有送出
停止訊號。共同鎖解析器已從觀測模組移至 `kernel_locks.py`；控制 owner
不再匯入網站模組，觀測文字更新也不再改變控制換版的來源指紋。

永豐分鐘原程序已完成本機日資料彙整，正在執行原冷發布器；這時仍持有
原來源 FD 9，但不是 API 下載。觀測器以來源鎖 inode、原 systemd cgroup、
parent／child 身分、固定發布程式及 `--source-lock-fd 9` 區分本機整理、
發布和未確認的原生批次；不讀 payload、不取得鎖，也不提供刪除權限。
SDK 仍等這個正常工作自然釋鎖，原 WAL 折返尚未宣稱完成。

本次觀測／接續套件 568 項測試通過；公開新版已固定來源並沿 observer
空閒交接採用，沒有重啟資料處理／下載 owner。先前桌面／手機 99 項驗收
通過；本次固定來源及實際分鐘取樣證據另存於同一私有證據目錄。
247 個未確認物件保持保留，沒有修改 lab203。

08:46 原分鐘發布／整理程序已自然釋鎖，SDK 原 owner 自動取得原生與來源
互斥鎖。原索引 2,739,832-byte WAL 已由 SQLite 正常 checkpoint 折返，
固定 `wal-checkpoint.json` 記錄原 SHA，`source_files_deleted=0`、
`source_values_changed=false`；沒有手動刪 WAL。SDK 已進入 7,600,588 個
來源項目的變更比對。另 `all_products_rule_facts` 完成交接與 C 回收，
原佇列為 **210／214**；其餘兩份共享研究與 SDK 繼續原排程。
最後一份收盤候選仍有現行帳本共用名稱，保留該名稱；已獨立保存的舊資料
不因此重跑。這個保留不阻擋其他研究或 SDK，也不把它當作可回收容量。

公開 HTTPS 三次實際取樣的檢查 clock 間距為 60.003／60.076 秒，完成
收據保留原時間，247 個未確認物件一致；桌面／手機本次 99 項驗收通過。
SDK 的即時核對計數已出現在網站；當前階段完成估計依原 observer 的同階段
取樣產生，後續 E 核對、封存及 C 回收不使用目前 census 的速度外推。

## 封裝前政策檢查的重複工作

E writer 交接後的真實 stack 顯示，`hash_index_rows` 每一檔都經過
`TradingPriorityGuard`，在使用者允許的盤中遷移時段重讀相同 JSON 和 boot ID。
新版每個 callback 仍 `lstat` 原政策檔，只有相同 dev／inode／mode／uid／gid／
nlink／size／mtime／ctime 世代才重用已解析、已綁定 boot 的判定。
刪除、原子替換、改內容或權限、hardlink／symlink、觀測失敗均立即失效；
讀取前後世代不同也不寫入快取。取消仍逐 callback 檢查，容量／D 身分仍走
原 guard，不以快取授權回收。

同一批 32,768 個真實 C SDK 成員的原／新／新／原實測，metadata 索引階段
平均 10.000 → 3.021 秒，原 SHA／signature／state 和最後計數完全一致。
這是約 3.31 倍的該段改善，未將它外推為完整封裝／回收倍數。對應政策撤銷、
來源索引、接續與生命周期 93 項測試通過。v12 僅能在原完整 E checkpoint
及 5 份研究全部完成後，由原協作式 reload 接手，沿用已驗證 E 副本與 writer
放置，不重複複製或讀回 755 萬份檔案。09:15 原 operator 已沿完整 E checkpoint
採用 v12（`8b94c9588de7f3be1fd842f23d0fc8cdf13f4265d66600569b7fec2dc1059682`），
原程序協作式停止，無強制終止；E copy receipt 與 writer 放置保留。

這段已有完整 SHA 的索引世代核對，ETA 改按檔數估算；不再把 logical bytes
當作重新讀取的位元組量。只接受原 E writer 與 seed 的配對 proof，缺失或
不吻合就維持原估算語義；D 發布／C 回收仍未完成。已完成 E 交接的
待複製檔數投影為 0，避免沿用原容量規劃中尚待複製的舊數字。
面板、政策與接續 600 項回歸通過；各套件有重疊，不將歷次測試數相加。
