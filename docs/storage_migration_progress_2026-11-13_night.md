# D／E 遷移執行結果：2026-11-13 夜間

時間皆為台北時間。先完成[執行計畫](storage_migration_execution_plan_2026-11-13_night.md)，
再沿原 owner 實作與驗收。全遷移、所有軟體瓶頸及 NAS 驗收尚未宣稱完成。

## 當前資料及真正完成項目

22:36:37 原完整盤點涵蓋 1,303 個 packed 公開／私有資料集：**1,233 個新主版本、
68 個舊主版本、1 個混合主版本、1 個無主版本，零未盤點**。
較早 21:25:53 是 1,221 個新、77 個舊、3 個格式待確認、1 個混合、1 個無主版本。
這是 packed metadata 清冊，不是 D 所有目錄的總表；Restic／SQL／程式備份
仍有各自的原 owner。後續發布不能直接加在盤點總數上，以免和既有新版本重複。

相較上次回覆，OpenBB 已在 21:11 發布新 D 主版本；8,015,768 個來源檔案、
110,435,440,350 logical bytes，245 個資料包加 1 份 inventory。原發布收據、
固定 D manifest SHA 和當前 head 已分別讀回核對。21:23 的原 cleanup journal
亦已完成 E 準備物件／checkpoint 清理。這是來源檔數，不是金融資料列數。
E 可用量由先前約 333 GiB 回到約 430 GiB；不以整卷淨差額當作逐檔回收證據。
本輪未新增展開整份原始資料的驗證樹。

21:25 時 77 個舊主版本的來源組成如下；後續已完成的部分以最新 CSV 為準：

| 類別 | 個數 |
| --- | ---: |
| legacy Vast 研究／程式回傳封存 | 44 |
| 舊 WSL 離線封存 | 4 |
| FinLab／FinMind／TEJ、新聞及其他來源狀態快照 | 17 |
| 其他舊訓練／測試封存及 gaprepair 來源 | 12 |

其中 44 份 legacy return 的固定 metadata 均指向已封閉 `archive`，不是正在
使用的 factorized 工作目錄。合計 5,510,645,408 logical bytes；2 份各有 14 個
當前引用名稱未定位，保留缺件，不當成已完成。其餘 **42 份、26,719 個檔案、
5,470,409,074 logical bytes**，已按每份精確 SHA／原資料夾登錄原 repacker。
加上先前 3 份固定來源，登錄表共 45 份，discovery 合約升至 v11。
原探索已自然採用 v11；新增項目沿原佇列接續，沒有另開資料 writer。

新主版本包括 FinLab／FinMind 主資料、台股公開與分鐘、新聞、主要加密貨幣及
多份研究封存。精確資料集與引用量見
[完整 CSV](../artifacts/data_quality/storage_migration_20261113_night/dataset_archive_inventory.csv)；
[新登錄封存稽核](../artifacts/data_quality/storage_migration_20261113_night/legacy_archive_enrollment_audit.json)
及原來源清冊保留每項身分。新 head 不等於舊研究引用已可刪除。

22:36 的剩餘項目分工為：33 份已登錄 v11 的固定封存、6 份原 parent／pin
保護、4 份當前引用名稱未定位、25 份由原來源 owner／scope 保留，另有混合及
無主版本各 1 份。前四項合計 68 個舊主版本；
[逐項執行清單](../artifacts/data_quality/storage_migration_20261113_night/remaining_owner_plan.csv)
將盤點時間與後續 queue 狀態分開，避免混用不同快照當作同時完成。
22:43:44 容量快照的 D 可用 **446.14 GiB**、E 工作卷可用 **436.50 GiB**；
新包安裝、舊引用及其他服務寫入同時進行，淨容量變化不是單項回收收據。

本輪另逐份核對台股分鐘原始冷庫、training recipes 及數份新增 legacy 封存的
原發布收據與固定 D manifest SHA；結果保存在 `new_publications_readback.json`。
這些完成項可能和後續全庫盤點重疊，不將它們直接加到靜態總數。
固定讀回快照中已有 10 份新發布（8 份 legacy、2 份資料來源），原 D manifest
SHA 均吻合；這只是這組讀回的範圍，沒有當成整庫或 NAS 驗收。

## 瓶頸、選擇及實作

1. **反覆啟動相同缺基準的 history 請求。** 初始有 17 筆，原 replacement
   manifest 均已不存在。部分資料集已只剩唯一主版本，原 no-history 路徑可自行
   結案；其餘仍有歷史保留版本，不能假定為空。新排程精確辨識此錯誤，綁定
   固定請求、原 install／發布身分、目前 head／manifest／stage 及後繼證據
   metadata 世代。未變時不重複 spawn，已觀測依賴改變即重試；未知、重定向、
   超界或損壞提示不延長等待，最遲 15 分鐘仍完整重查。
2. **缺基準仍先預取大型引用圖。** 現在只在確定該原基準缺少時省掉無效
   prefetch。原 child 的 successor、唯一現行版本、引用、pin、鎖與真正 unlink
   判斷完全保留；提示不會把來源缺件改成成功。17 筆真實請求的 metadata 小測
   約 5.66 秒，16 筆取得提示，一筆因未知／競態保留原路徑。這不是整個退休流程
   的速度測試。正式新狀態等原持續執行中的批次自然到邊界，不為讀新狀態中止它。
3. **不必要的 JSON 編碼／解碼。** 實際 `py-spy` 取樣看到原普通歷史覆蓋檢查
   正在把 path/type 投影逐筆 JSON 編碼進 SQLite。新增窄介面 `PathKindIndex`，
   沿原 memory/spill、E scratch、容量保護與 BLOB Unicode key 保存 typed path/kind，
   查詢直接取 kind。完整來源 inventory 仍走原實作；每個舊 path/type 的覆蓋判斷、
   缺舊路徑保護、來源世代與最終退休 gate 不變。
4. **32／32 卻還在跑。** 原 owner 保留舊 head 的完成快取；網站之前把它算進
   正在重新驗證的新 head。觀測端現在扣除這個尚在重新核對的來源；正式 API
   已確認顯示 31／32，而不是 100% 等待驗收。舊 journal 與 owner 狀態不修改。
5. **新發布後仍沿用六小時前的格式盤點。** 原 observer 的完整快取現在另綁
   E 上閉合發布的固定身分，去抖後沿原排程重盤；未變的資料集繼續命中既有
   generation/code-bound cache。進度與歷史欄位更新不會觸發重掃。盤點途中的
   新發布不會替先前觀測取得六小時有效期。這個 token 只要求真正盤點，不證明
   任何資料已到齊，也不能授權刪除。
   原 timer 已自然載入：22:32:39–22:36:37 的真實盤點用時 238.07 秒，重用
   1,291／1,303 份 metadata cache，並取得前述新格式清冊。這是本次工作量與
   競爭環境的實測，不用它推算整庫遷移加速倍數。

## 實測範圍

型別化索引小測使用固定 120,000 個 path/type、相同 E 工作卷、同一 memory
spill 上限，依原版／新版／新版／原版順序測建索引和全部查詢：

| 指標 | 原版平均 | 新版平均 |
| --- | ---: | ---: |
| 建索引＋全部查詢 | 17.45 秒 | 12.18 秒 |
| CPU 時間 | 8.55 秒 | 4.45 秒 |
| 當次開啟中的 SQLite 檔案已配置量 | 38,309,888 bytes | 16,297,984 bytes |

結果 SHA 全部一致；此元件約快 1.43 倍、CPU 時間減少約 48%。最後一列只是在
這個小測內、索引開啟時的檔案配置量，不是冷包壓縮率或完整 durable DB 大小。
不包含原始 gzip inventory 讀取、來源值驗證、整庫 graph 及 unlink，不能外推
為全部遷移加速 1.43 倍。背景工作仍在運行，保留每次 wall／CPU 原始樣本。

- 相關回歸 **940 項通過，零失敗、零略過**；新增 42 份登錄後另跑原排程
  **168 項**，發布快取另跑 **36 項**，均通過。這些集合有重疊，不相加充當獨立數。
- 桌面／手機 Chromium **107 項檢查通過**，CPU 2D、零 provider API 呼叫。
- 原 lakehouse code-only handoff 已驗收新 worker 身分；沒有主動打斷 active
  owner，保留 24 份既有遷移 release，原設定前後 SHA 相同。舊批次原已建立的
  大型索引保留進度，後續程序自然載入新實作。
- 監控器經原空閒交接載入，公開 gateway 只在當前驗證 base 覆蓋
  `storage_progress.py`；native Python namespace 獨立讀回 1,663 個掛載源碼檔。
  原退休、封裝、placement、盤點 timer 持續運行，不依賴這個對話逐批手動命令。

## 剩餘分工與限制

D 保持原循序寫入及容量交接 owner；E 的來源準備、雜湊、metadata 與獨立來源
維持有界平行。單一 HDD 任意增加 writer 會增加 seek，程序數不是吞吐量。
包與波次繼續依容量，保留成員／記憶體界限與原 reserve。

仍保護現行服務、研究／prepared reference、來源 parent、FD／mmap 及未解缺件；
兩份缺物件 legacy 與其他未釐清的歷史不刪。來源備份依既有指令仍暫停，本輪
沒有新 NAS ACK；lab203 當地舊包仍等完整遷移及 NAS 驗收，Penguin 繼續依原
條件邊遷移邊回收。Vast 備份／驗證未恢復，保留訓練。

每分鐘的網頁容量／節點／操作狀態，和較慢的完整盤點，各保留自己的觀測時間。
只有當前工作有足夠同世代樣本才估其階段 ETA；未知後續、引用保護及來源缺證
不以虛構的全程完工時間取代。

計畫、固定來源、實測、逐份發布讀回、部署、測試與未解事項保存於
`artifacts/data_quality/storage_migration_20261113_night/`，總收據為 `acceptance.json`。
