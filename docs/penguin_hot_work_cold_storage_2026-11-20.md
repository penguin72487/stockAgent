# Penguin：C 即時、E 工作、D 封閉歷史

## 本輪計畫

容量與延遲要分開驗收。前景服務讀取的最小資料是目前帳務狀態、當日追加及查詢所需的本機索引；
它不需要等原始行情歷史解壓，也不應查 D 是否掛載。封存的最小單位是已驗證的內容範圍，
不是目前檔名或整份服務資料夾。發布、原值還原、載入正式服務、舊配置回收各有獨立收據。

| 層 | 工作責任 | 本輪實作與通過條件 |
| --- | --- | --- |
| C WSL ext4 | 當日追加、帳務恢復、熱模型、近期索引與未移交歷史 | 沿用既有 journal 與交易日索引。用來源世代與所選邏輯範圍驗證；近期讀取隔離 E/D 後，結果、排序、缺值仍相同，不能借用尚未還原的冷資料或退回舊現場快照。 |
| E ext4 | 原下載器、增量建置、獨立封存前驗、受租約控制的還原 | 留在原 workspace owner。正式訊號以已封閉的頭為界，只封存新尾段；沒有新資料或帳務終態未過時先早退。封存可續跑，保持收據、原始時鐘與 byte offsets。 |
| D 私有冷庫 | 已封閉的固定歷史、共用不可變內容 | 讓原盤後排程把 E 已獨立驗收的封閉鏈交給既有 private packed CAS 發布。相同 head 無新 payload，不重新壓舊檔，不把今日未通過風險驗證的尾段納入。新內容需在 D 讀回後才記為已封存；從固定 D 版本按需還原到 E 的新目錄。 |

實作順序：① 量原路徑、固定封閉來源及未通過事實；② 做讀路徑與每日追加的精確測試，
再接入原 D 發布／還原；③ 實測正常新增、無變更、讀取／容量故障與恢復；
④ 讀回正式排程，再評估實際換版與回收。不能以幾個檔案或測試 `active` 代替整站、全歷史或下一交易日驗收。
原策略、持倉、成交、收據與備份不因此修改或刪除。

初始觀測（11/20 18:09）：C 的訊號是既有壓縮物件加 sparse 追加；E 有已驗收的
11/19 封閉基底；D 已登錄三個私有紙上帳務資料集。11/20 當沖原帳本只有一個模式留有
同日終態，其餘仍為 11/19，現有盤後護欄拒絕封存今天。這不是磁碟壞或資料被誤刪，
也不是可放寬交易驗收的理由。本輪先處理已驗收範圍。上一輪 provider 比對、FinMind
唯讀子樹、OpenBB 搬移沿其原 task／owner 繼續，與此處的 daily signal 封存分開。

## 實作

- 盤後原排程 `stockagent-tw-signal-daily-archive` 先用 C 的精確帳本 head 判斷
  是否有新尾段，再檢查每一模式同日終態。無變更或阻塞時不搶 engine lease、
  不等 Discord ACK、不讀 E 的舊封包；成功候選仍通過原 calendar、八模式、
  native ACK、帳務世代、獨立 E SHA 與持久化條件。沒有放寬交易或補寫成交。
- 新 `publish_tw_closed_signal_history` 是上述原排程的第二步，借用現有 D
  install turn／private CAS publisher，沒有另起 timer 或更換任何下載器。
  D 工作只接收原 E 的已驗證 carrier；只有具名 base 與前一個接受的鏈首之後的
  delta。E 以空占位＋固定真實檔案路徑提供封裝視圖，不複製一份原始 payload。
  既有 D 物件的清冊被沿用；大而已壓縮的 ZIP 用完整 bytes SHA 定址與
  native 整檔安裝。資料相同的完整 carrier 多個名稱共用同一物件。
  不是跨不同編碼 ZIP 或來源 Parquet 的重編碼去重。
- D 先持久提交，後獨立從實體 D 逐一讀回新增 carrier，再寫 C 的接受收據。
  如果程序在兩步之間停止，只重驗同一個 D head，不再發布新版本。
  D/E 不可用或容量不足，封存延後；近期 API 和前景 engine 不等待這一步。
  相同鏈首無新 payload 時只讀少量 C 控制檔，不把舊收據當成本次讀回。
- 新的近期尾段讀法在可證明的已封存記錄界線後先找當日資料，所有選定模式的
  ID 和完整標的數都命中才採用。跨界或缺少標的時回原有的有界讀取與索引，
  不裁掉結果。它目前是已測試候選，正式 gateway 尚未為此換版。
- 已封閉歷史的按需還原，以固定 D snapshot ID 加完整 manifest SHA 選版，
  從 D 在 E 的新目錄物化；用共用 E 容量租約，保留 C 服務目錄和原 writer。
  `--verify-only` 只建立和清掉自己當次私有測試目錄，不產生服務 READY。
  目前還原的是正式 archive carrier 與清冊，沒有重新綁定線上帳務。

## 11/20 驗收

- **D 首個封閉快照已驗收。** 18:31:45 的收據固定 11/19 頭
  `2912296fe5a0…`，涵蓋 **164,121,603,167 B** 邏輯訊號。物理 D 讀回
  封包與清冊 **2,122,152,518 B**，完全符合原獨立 E carrier 的 SHA。
  首次試驗逐小塊啟動 Windows 複製，超過三分鐘仍只有約 40 MB Linux 寫量，
  未提交 D head；僅對本次試驗送 TERM，已產生的物件與失敗紀錄保留。
  整檔路徑約六分鐘內完成安裝並獨立讀回；這是首次建置，不是日增量速度。
  [D 收據](../service_data/operations/tw-signal-tiering-20261119.TzC8to/formal-signal-tier-v2/closed-signal-D-accepted.json)。
- **固定版 D → E 還原已驗收。** 18:32:21–18:34:03，約 102 秒，按
  snapshot ID 加 manifest SHA 從 D 還原 **2,122,152,518 B** 的 carrier 與清冊。
  驗證後只清掉當次 E 測試目錄，未重綁正式帳本。原 E 基底此前已驗收解壓後的
  邏輯 SHA；這次驗證固定 D 版本的封包位元組等價，沒有再掃 164 GB 的解壓內容。
  [還原收據](../artifacts/operations/agent-workflow/runs/tw-fixed-d-restore-to-e-20261120T103214-62533f5c/run.log)。
- **無變更和磁碟故障不觸發重建。** 私有 namespace 把 E、D 掛載入口遮蔽後，
  同鏈首排程回 `no_new_closed_range`，0 B carrier I/O，含新程序啟動約
  0.65 秒。11/20 正式前檢是 `waiting_terminal_proof`，七個模式缺當日帳務，
  舊 payload 0 B；1.95 秒的實測是一次採樣，不宣稱尾延遲 SLA。
- **C 查詢隔離實測。** 以相同 11/20 source head、同篩選與私有的既存
  C 日期索引，遮蔽兩個 D 路徑，另加遮蔽 E 工作卷再重測；「最新版本、隱藏零目標」
  查詢皆為 2 列、SHA `792e60e0…`，並讀到 213 個可選日期。C/D 隔離最新尾段的 ABBA 四次
  全部列值一致；基準 1.72、1.40 秒，候選 1.65、2.17 秒。
  這個真實帳本未封存尾段還有 1.12 GB，超過近期有界掃描窗口，
  不把這個候選寫成已經縮短公網延遲。可重測入口是
  [audit_tw_hot_storage_read.py](../scripts/audit_tw_hot_storage_read.py)。
- 新增與中斷測試證明：上次 E carrier 不再可見時，仍能以精確 D 父版加入
  新 carrier；同內容共用實體 blob；同大小改內容不能發布；遺失 C 接受收據後
  可核同一個 D head；C 最近讀取不走全史，缺資料仍有原 fallback。
  263 項相關 Python 測試通過；後續 13 項交疊聚焦驗證不相加。
- 正式 systemd drop-in 已驗證、daemon-reload 並讀回。18:35 定時自然執行：
  C 前檢如實回 `waiting_terminal_proof`，D 步驟回 `no_new_closed_range`、0 B，
  單元於 18:35:08 正常結束。這驗收了自動排程與無新增分支，不是新封閉尾段的實盤驗收。
  本次工作未發出引擎、Discord 或 gateway 重啟命令。正式本機閘道頁面回 HTTP 200；
  同上述最新訊號篩選回 HTTP 200、2 列、213 個日期，單次約 0.55 秒；不代表所有模式
  資料已齊，也不是公網尾延遲或完整交易日的證明。

目前仍保留 C 已壓縮歷史物件與 E 原始封存，來源刪除及舊原檔回收均 **0 B**。
在舊版讀者與恢復都改走固定 D／按需 E、核對引用與還原後，才能另行回收。
OpenBB 的清冊已完成（8,020,182 檔）但實體 E headroom 門檻仍阻擋完整搬移；
不擠占其他租約，不因這輪 D 驗收就把下載器改讀半份 E。

## 11/20 晚間：先回收實體重複配置

本節接續同一 `penguin-hot-work-cold-20261120` 作業。原先 164.12 GB 的正式切換
原檔已在 01:15 回收，不能重複計算。現存試裝與影子 `signals.jsonl` 是稀疏檔，
三個名稱的實體資料配置皆 0 B；影子壓縮物件也和正式 C 物件共用硬連結。
E 的 11/19 封存基底仍由盤後正向路徑查核，不能先拔掉；六個一般 cache 仍被
lease／pin 保護，另有 E 原路徑讀取的 working-set 掛載，不以過期日期代替引用查核。

最優先候選是原 11/12 盤後回滾根 `official-close-settlement-atvdxj97/ledger`、
以及已下線候選 `tw_day_trade_unit_mgda_projection_l1.addition.s06xjidx` 的兩個
`signals.jsonl`。兩者不是現行 `tw_day_trade_simulation` 的 inode，現在合計只占一份
**147,072,245,760 B 實體配置**。11 個採樣只用來判斷值得全驗，不能據此退休。

實作／驗收順序：核對兩個名字與最後連結 → 把 C 原檔全量 SHA 與固定 D carrier
獨立解碼的邏輯前綴對照 → 實體 D SHA、讀者與原 owner 鎖預檢 → 以固定版本登錄
常駐 pin 並先移入同卷隔離 → 比對正式舊日訊號、持倉、分鐘曲線、近期訊號及 paper
transaction fence → 只 unlink 兩個驗證過的名稱。原回滾根其他檔、E 原救援封包、D
主冷庫與今天未驗收的帳本均不動。固定 D 選擇及前綴的 SHA／長度可獨立重測；
`verify_tw_closed_signal_prefix --materialize` 檢查容納完整 raw 後才還原到新 E 目錄，
不用時只做串流校驗、不把 147 GB 解壓落地，也不把訊號檔還原宣稱為整份交易帳本還原。

這不是 Windows VHDX 停機壓縮。以最後一個連結的配置塊計 WSL 回收，另記 guest
可用量、Windows 盤符與實體 VHDX 的觀測；不同層的容量不能相加。

### 21:48 實際回收與讀回

只移除上述兩個舊 `signals.jsonl` 名稱，最後一個連結釋放 **147,072,245,760 B**
（約 147.07 GB／136.97 GiB）。同期 ext4 可用量淨增 **147,113,881,600 B**，含同卷其他
活動，不能加到已回收量。Windows C 的 VHDX 讀回長度仍是 **2,963,570,425,856 B**；
未停 WSL、未做離線壓縮，未確認 Windows C 已釋放實體容量。E／D 本次無備份或原件刪除。
原名稱旁留固定 snapshot、原始 metadata、完整 147,072,150,901 B 邏輯內容的 SHA 與範圍，
D 版本已以既有 retention pin 固定，可用同一指令再驗，不依賴 moving latest。

實測從 D 解碼時不開兩個原 C 路徑、未落地整份 raw；所得完整前綴與 C 原檔的全檔 SHA
`2f8a0b55…` 一致。D 的三個實體 CAS／清冊成員另外用 Windows 原生 SHA 驗證。
正式訊號帳本 commit、封閉歷史與當日尾端讀回指紋，和發布訊號 2,572 筆、持倉
抽頁 32 筆、分鐘曲線 10 組，皆在隔離前後及最後 unlink 後相同。回收區間當沖、
公開 gateway、Discord PID 不變；另有原修復流程較早執行的服務切換，並非此次回收。
逐筆訊號明細在回收之前已觀測到逾時，不以發布訊號 API 的成功代稱明細已修復。

D 原 owner 19:40 做了等價實體重封，刷新了 `latest`，不代表邏輯頭有變。
回收的固定 reader 改明確綁已獨立解碼的版本；盤後增量可在原重封收據與兩個原成員
名稱／長度／SHA 均相符時，接續等價的新物理父版。實際正式 `latest` 已唯讀預檢通過，
不重掃舊 payload；新尾段分支在隔離 fixture 驗證，沒有為此製造新的正式收盤資料。

21:49 的刪除後核對：固定 D pin 和實體成員 generation 相符，公網 HTTPS 頁面回 200，
發布介面回 2,572 筆與八個模式。同步檢查為 `idle`／100%；本批私有恢復內容沒有增加
外部複寫範圍。21:50 原排程自然跑完，四個模式仍缺正式當日終態，D 舊 payload 0 B；
未收盤驗收的尾段留 C。聚焦相關回歸 **188 項通過**。

[最後連結回收收據](../service_data/operations/tw-signal-tiering-20261119.TzC8to/formal-signal-tier-v2/old-signal-alias-retirement.json)・
[固定 D 前綴完整讀回](../artifacts/operations/agent-workflow/runs/tw-fixed-D-logical-prefix-20261120T132549-565ddab7/run.log)。
