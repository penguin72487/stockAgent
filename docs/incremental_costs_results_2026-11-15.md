# 2026-11-15：OpenBB 初次登錄、writer、私有索引與 observer 成本

本輪接續 `performance-legacy-upgrade-20261114`。原計畫見
[incremental_costs_plan_2026-11-15.md](incremental_costs_plan_2026-11-15.md)。
固定軟體、先反例／語義測試，再做隔離 A/B 與原服務採用；不新增 CPU、RAM、I/O
配額，不降低程序優先級、不縮 CPU affinity，也不清空全機快取。原取得、交易、訓練
owner 沿用。以下 CPU 秒均是實際計算時間，與使用者等待的 wall 秒分列。

## 已實作的工作減量

- 初次 segment facts、paths、pending 與 declaration 先批次寫普通列，再一次建立
  認證樹；日期／schema 的 deterministic treap 用線性 Cartesian seed，保持原節點
  bytes、優先序及根值。正常變動仍只更新其分支。
- source selector 依實際 literal prefix dispatch；一般 watch 用共用 tuple／整數，
  hardlink／alias 才升為集合，刪除無依賴者的 dictionary entry。同批目錄只登錄一次。
- 大型初次 declaration 串流在同一交易內完成，進度 ACK 不表示發布。最終 root 與
  cardinality 必須精確相符；中斷回滾並使 actor 失效。修正空宣告留下空目錄身分，
  導致首次校驗完整讀兩次的問題。80 檔反例舊版讀 160 次，修正後讀 80 次。
- OpenBB 在現有私有 proof table 保留自己最新的來源 Merkle tree；只比較、替換
  變動分支，與 pending/cursor 一起提交，不依賴 Monitor 全域 journal 的保留期限。
  新增 journal 被其他三個 consumer 清理後，仍只 audit 一個變動 segment 的反例。
- FinMind capture v3 的普通同 PK 更新只編碼 task key 一次，PK 移動獨立處理。
  僅接受精確已知 v2→v3 metadata DDL 交接，epoch/cutoff/token/task values 不變。
- 私有 proof 的大型 canonical JSON node 用 zlib level 1 儲存；digest、routing、ABI
  與所有原值不變。短小 task body 不逐筆壓縮。混合舊／新格式可讀，損壞拒絕。

## 實際 186,227 segments 的初次登錄重播

原 1,451.300 秒是上一輪**原生完整 unit**；其 actor CPU 只有部分觀測，不能拿來與
本表的完整 CPU 直接相除。本表讀取實際 segment metadata 與原 Parquet 檔案身分，
隔離重播登錄、完整私有 SQL／節點值讀回與來源證明；它**不包含**原生 7.3M tasks
全流程或所有 payload 查詢。原來源 cohort SHA 為
`6c9f01dd8aabdd615f725a4f86f3e86138dc0bda76b5db60ece70180229e612f`。

| 同一登錄子流程 | 原版 | 修正版 |
| --- | ---: | ---: |
| 完整 wall 秒 | 757.072 | 164.608 |
| producer + resident actor CPU 秒 | 735.672 | 162.519 |
| actor CPU 秒 | 174.630 | 98.240 |
| actor RSS bytes | 474,648,576 | 272,158,720 |
| segment 私有 DB bytes | 819,634,176 | 703,250,432 |
| source index bytes | 552,521,728 | 475,226,112 |

六項原值／root 檢查全部相等；新增 source mirror 的 4,559 節點也與來源逐節點相等，
body 共 12,376,135 bytes，額外成本未隱藏。原生規模第一版 prototype 的 actor CPU
反而升至 200.82 秒；另一版首次 barrier 超過 120 秒失敗，均保留原 log、資料與
時序。後續以實際處理筆數回報長作業進度，最終仍完成原 snapshot pin handshake。

## 完整 fixture 流程，含常駐 actor

兩組均使用增量實作，ABBA 暖流程各兩次；cold 各一次。Monitor 使用 1,800 檔 ×
50 欄、每個 provider 1,200 receipts，包含 durable publication、約 55.7 MB 的完整
公開 JSON 匯出、實體寫入／讀回、parse 與原值比較。OpenBB 使用 12,000 真正 Parquet
segments，包含 footer/source SQL、pending、view/status 發布、完整 catalog/status 及
所有 fixture payload 的 COUNT/SUM/MIN/MAX 查詢。未省掉負向結果或讀回來縮短時間。

| 流程 | wall 秒：前→後 | 全流程 CPU 秒：前→後 |
| --- | ---: | ---: |
| Monitor cold | 31.693→29.346 | 31.420→29.843 |
| Monitor unchanged | 4.657→5.007 | 4.521→4.914 |
| Monitor sparse | 5.868→5.127 | 5.651→4.957 |
| Monitor queue | 8.133→9.173 | 7.802→8.740 |
| Monitor grow | 9.878→8.529 | 9.607→8.274 |
| Monitor broad | 15.820→13.421 | 16.596→14.419 |
| Monitor burst | 6.956→6.254 | 6.783→6.210 |
| OpenBB cold | 35.118→22.641 | 43.379→33.165 |
| OpenBB unchanged | 2.466→3.633 | 7.624→9.545 |
| OpenBB touch | 3.396→3.583 | 8.490→8.364 |
| OpenBB grow | 5.458→5.739 | 12.220→13.150 |
| OpenBB warmup | 3.310→2.613 | 8.320→8.515 |

Monitor 26 flows、OpenBB 16 flows 的 logical oracle 全部通過。actor startup、10 秒 idle
及完整生命週期另存收據。fixture 生成／readiness harness 與正式工作分列；每個 flow
已包括 producer/writer imports、工作／完整指定讀回及同期 actor CPU。小樣本、cache
狀態及共用機器的其他工作會影響 wall；上述實測不保證每次重現同一百分比。

## Writer 的因果與負向結果

沿用原生 table/index schema，生成 30,000 tasks；每 trial 10,000 updates、六次／組。

| writer 本身 | wall 秒：前→後 | CPU 秒：前→後 |
| --- | ---: | ---: |
| complete values | 1.076→0.887 | 0.574→0.460 |
| unchanged values | 0.597→0.511 | 0.227→0.186 |
| reschedule | 0.988→1.029 | 0.290→0.313 |

普通完成值更新的 VM opcodes 410→337，JSON key functions 4→1。reschedule 兩版均
279 opcodes、零 capture trigger program；原先的 UPDATE OF 已有效，不能把這項
8.2% CPU 退步說成 capture 的已證實回歸，也不能隱藏它。完整 Monitor queue CPU
仍增加 12.0%，故 writer 的 19.9% 改善不代表整條 queue 流程已變快。其第一次完整
讀回由 6.56→7.71 秒，是當次較大的耗時差；尚未證明該差異由哪個實作造成。

## 原生私有索引升級成本

先保留 coherent original，再逐個 canonical 值讀回驗證。只有可重建 Monitor index
使用 VACUUM；OpenBB authoritative manifest 不做 VACUUM。SQLite 的 compact 行為與
工作空間需求依[官方 VACUUM 文件](https://www.sqlite.org/lang_vacuum.html)；不以 index
整理授權刪除任何來源。指定新格式採無損 codec，適合繼續用 JSON 的短 body 保留原表示。

| 維護本身（備份＋編碼＋前後完整校驗） | bytes：前→後 | wall 秒 | CPU 秒 |
| --- | ---: | ---: | ---: |
| Monitor bar DB | 2,479,382,528→1,793,871,872 | 226.713 | 193.073 |
| source DB | 670,199,808→432,312,320 | 63.511 | 41.260 |
| OpenBB manifest | 20,511,277,056→20,511,277,056 | 18.878 | 15.175 |

OpenBB freelist 7,270→21,981 pages，代表可重用頁面增加，**不代表檔案實體縮小**。
完整 bar/source 原件、OpenBB 被改動的 node bytes／owned roots 及舊 code 存在 E rollback
目錄；這些保留空間另算，不宣稱已淨回收。source DB 完整 re-enrollment 後為
477,519,872 bytes，與維護後立即 432 MB 的數字不同。最終恢復正常增量後，bar 為
1,821,114,368 bytes、source 為 477,986,816 bytes；後者 WAL 約 10.65 MB。OpenBB
主檔仍為 20,511,277,056 bytes。新舊 source owner 成員均為
336,561，沒有少監看來源。

本輪保留的 coherent private rollback SQL 共 3,305,295,872 bytes，另有原版本 code；
它們不是已回收空間。已通過原值／root 比對的 20 個工程 component DB 副本，經
固定清冊、原 seed SHA、重建程式與全機 FD/mmap 引用檢查後退休，釋放 guest allocation
7,947,071,488 bytes。保留 immutable seed、原 Parquet alias、全部原始資料、固定程式、
收據、失敗 DB 與完整 fixture；不宣稱整個工作區相對本輪開始淨減少同一容量，也不
把 guest 釋放直接當作 Windows VHD 或 NAS 實體回收。

2026-11-28 將這三個已封閉的 SQLite 回滾原件集中到原 E 槽私有 rollback 目錄的
`coherent-original-sqlite.tar.gz`。封包為 1,101,575,776 bytes。串流讀回三個成員的原始長度與
SHA-256 後，回收未壓縮副本，降低 E 槽檔案系統配置 2,203,717,632 bytes。原始程式與各成員
雜湊保留在同一目錄。需要回滾時可用 `tar` 解到隔離目錄，再依
`coherent-original-sqlite.retention.json` 核對成員 SHA-256 和長度。

## 原生採用驗收與仍未解決範圍

已接回原 canonical service/timer，原 provider Python PID 3318／3351 未停止。第一版原生 source 重登錄後，
RSS 580,800→587,872 KiB，幾乎持平；cgroup file 28 MB→1,023 MB，kernel
421 MB→326 MB。這個負向結果促成第二次修正，不能把隔離子流程 RSS 的改善直接
當作整機常駐改善。

完整 336,561 成員的隔離 replay 保持每個 owner 的成員數一致，RSS 為 499,344 KiB。
首次 telemetry 被後續 barrier 重設，該次 heap 欄位為 null，原 log 保留；最終版將
enrollment telemetry 獨立保存。只在初次建構完畢釋放 temporary candidates／proof
buffers、將已無引用的 allocator heap 歸還 OS；同時對已提交的初次 WAL 做 nonblocking
checkpoint，遇到 pinned reader 就保留 WAL，不強制處理它。沒有 per-refresh trim
或 memory ceiling，也沒有清空全機快取。

最終原生同一程序內，heap release 前後 RSS 557,400,064→457,687,040 bytes，花
0.0123 CPU 秒；WAL checkpoint 回傳 `[0,0,0]`。完成後續 OpenBB/Monitor 與 20 秒
背景觀察後，RSS 521,842,688 bytes，相較本輪前 594,739,200 bytes 下降約 12.3%。
cgroup current 1,032,556,544→826,068,992 bytes，anon 577,007,616→502,943,744、
file 28,389,376→180,355,072、kernel 420,999,168→142,508,032 bytes。file cache 與
kernel charge 受冷啟動、其他工作及回收時機影響，這不是 Windows 全機記憶體測試。
兩個 20 秒共用服務背景視窗 actor CPU 為 2.710→0.384 秒；不是工作量完全固定的
常駐 CPU 因果比較。與 OpenBB 首次採用重疊的另一視窗花 7.678 CPU 秒，也保留。

| 原生完整 unit；加同期共享 actor | unit wall 秒 | unit CPU 秒 | actor CPU 秒 | 合計 CPU 秒 |
| --- | ---: | ---: | ---: | ---: |
| 本輪前 OpenBB warm | 1.045 | 0.895 | 0.293 | 1.189 |
| 最終 Monitor recovery | 54.376 | 21.089 | 30.136 | 51.225 |
| 最終 Monitor warm | 9.507 | 7.984 | 0.918 | 8.902 |
| 最終 OpenBB adoption | 96.219 | 80.211 | 16.303 | 96.514 |
| 最終 OpenBB warm | 0.895 | 0.834 | 0.191 | 1.025 |

第一次原生 observer 登錄約 185.010 CPU 秒；因原生 RSS 未下降而再驗證／部署修正，
最終 observer 登錄 210.275 wall 秒、約 196.677 CPU 秒。完整原生成員隔離 replay
另花 202.734 wall／199.351 actor CPU 秒；這些採用與診斷成本沒有算成加速收益。
OpenBB adoption 已有 segment/footer proof，與上一輪空索引首次 1,451.300 秒不是同一
起始狀態，不能據此宣稱 24 分鐘整段已縮為 96 秒。

最終 OpenBB warm：source tasks/segments 讀取、footer opens、source mirror changed
nodes、declaration names 全為零，view 為 `reused_incremental_inputs`。另行完整原生
catalog 67 列／13 欄、66 個持久 SQL SHA 與 status Parquet 驗證花 0.560 wall／0.636
CPU 秒；該獨立讀回不包含在上表 unit wall。原生 338M payload cells 未全數掃描，完整
payload oracle 位於前述固定 fixture。此處不以服務成功或 HTTP 200 代替原值證明。

Monitor 舊／新 reader 完整讀回同一 generation 948，89,810 欄、56,582,559 bytes，
body SHA 同為 `6740f9028598c3492482d02b7242baf40bd72b8e4c5f57ae8cf947f9898d0edd`；
實際 owner HTTP 完整 JSON 原值亦相等。這是該固定 generation 的驗收，不承諾來源
後續不變。服務及 parent cgroup 的 CPU/memory/I/O quota 檢查通過，affinity 未縮小。

測試包含 101 項共用語義／生命週期測試、修補後 59 項來源測試、heap 37 項、checkpoint
34 項及最終 daemon/lifecycle 30 項（有重疊，不加總為 distinct test 數）。完整流程
與 code SHA 對應記於 `native_final_acceptance.json`，最終 source code 的 heap/WAL
變更以原生完整 cohort／生命週期驗證，沒有把較早 frozen replay 當作該變更的 A/B。

尚有完整公開讀回、暖 OpenBB SQL 讀回與小增量的負向結果，以及 observer 恢復時的
完整 census／重寫成本。這些成本未被證明達到硬體極限。Windows WPR 與全域舊資料／
NAS acceptance 仍屬原任務的獨立未完成工作，本輪 private index 升級不能替代它們。

證據根：`artifacts/operations/incremental_costs_20261115/`。固定版本／SHA、所有失敗
log、完整 JSON／CSV、lifetime/idle receipts、node/cohort oracle 與 native adoption
state 均保留；彙總為 `workflow_costs.json` 與 `workflow_costs.csv`。
