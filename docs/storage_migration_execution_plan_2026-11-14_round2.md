# D 遷移與引用核對優化計畫：2026-11-14 第二輪

本輪沿原 `storage-single-authority-20261025` 接續，不建立第二個搬移／刪除者。
C 留服務及控制；E 是原下載、封裝、索引、整理及按需還原工作區；D 留相近
資料集的壓縮封存。保留資料集界線、容量驅動波次、原引用與恢復條件。

## 已核對的起點

01:32 的原 source-local 佇列只剩兩個既有已發布來源、六個 parent pin 狀態及
一個較新 head 已接手的舊 prepared generation；上輪新增的十二份已不在待封裝
集合，仍須逐一配對原發布、現行 head 與退休收據，不能由空佇列宣稱完成。
原完整清冊仍停在 00:09：1,266 新、35 舊、混合與無 head 各一個；後續盤點
正確保留該時鐘並回報全域 publication owner 忙碌。

真實持鎖程序是原 `retire_stream_repacked_release.py`，stack 位於
`fresh_manifest_references` 的 `_read_manifest`，八個 metadata 執行緒都在等待。
原備份清冊較舊；新發布及變動 manifest 不吻合舊 signature，於是每個舊版本的
最後引用核對都會重新序列讀取、解析同一批新 manifest，延長全域獨占鎖。
這是必要 fresh graph 檢查裡的重複工作，不是可直接清除的鎖。

## 修正分工

1. 保存新舊、容量、原 queue、實際持鎖 PID 與 stack；先核對十二份固定來源
   最新發布結果，維持個別資料集／觀測時間與 NAS 驗收分離。
2. 在原退休引用掃描增加 E 上的有界、可丟棄 SQLite 參照快取；每個 authority
   使用獨立資料庫，沿原全域退休 owner 讀寫，不新增 publisher 或鎖。
   只保存由原 `_read_manifest` 完整驗證過的 snapshot／完整 object reference 集。
   綁 cold root／volume generation、精確相對名稱、原五欄 file signature 與
   loaded validator 身分；快取內容也綁 checksum，損壞／變版／變動必須重新讀來源。
   每次 final scan 仍在原 owner 下完整列舉與 fresh stat 全部 manifest、移除
   已消失名稱的 ownership；命中快取不能省掉這些真正的 final reference gate。
3. 將 cache miss 的來源讀取放進原有八個 metadata 執行緒，以有限批次和來源
   bytes 限制供料；超大單檔單獨處理，不截斷或跳過。按原目錄順序合併引用，
   無新增 D writer。快取缺少、busy、損壞或無空間一律回原完整讀取路徑。
4. 驗證原版與快取版圖相同，包含不同 targets 的第二次掃描、新增共享 manifest、
   ctime／inode 改變、刪除 manifest、損壞快取、validator 改變、跨 authority、
   active pin／process／head 的保留與 crash journal。原移除及 source SHA gate 不改。
   測一次固定 metadata 工作負載的冷／暖 wall、CPU、來源讀取次數；不將其
   當成整體硬體極限。再用原 timer 實際採用與工作進度驗證，不強停在跑的 child。
5. 透過原 code-only 安全交接載入共享 reader；原 workflow、24 份已驗證 releases、
   私有設定與暫停來源備份政策保留。網頁仍每分鐘投影原工作／容量，完整盤點
   等真正取得 owner 後更新，絕不把較早快照改標現在。

## 完成與保留界線

本輪要完成的是上述程式修正、適當測試、原 timer／worker 採用、逐份讀回及
可檢查的進度／分工。當前研究／服務引用、來源缺件、原 disposal 與跨節點
head 交接仍各由原 owner 決定，不能以「全部自動化」清除 pin 或偽造恢復。
不新做 raw 解壓樹、不降低 reserve、不做線上 TRIM，不恢復已取消的 Vast 驗證。
lab203 舊封存仍等完整遷移及配對 NAS 驗收；Penguin 沿原流程邊遷移邊回收。

證據目錄：`artifacts/data_quality/storage_migration_20261114_round2/`。

## 執行中新增的實測阻塞

02:04 的完整盤點已完成 1,186／1,303 個 metadata 工作，之後遇到另一個
原 publication owner，整輪結果丟棄。這不是資料異常；立即取消策略雖保護了
舊完整顯示，卻會在持續發布時反覆重做已完成的部分。補充修正為：起跑時
先檢查全域 owner，不在忙碌時列舉 namespace；預檢與每個 dataset 在取得
任何 owner 前，容許最多 60 秒的短暫讓步，期間不持有部分 owner，逐次
重查交易優先 guard。原 collector 呼叫者預設仍為零等待。到期仍
保留原等待及舊快照。個別 dataset owner 忙碌仍是原 partial 結果，不套用重試。
不跨程序保存一個假的原子快照，也不持有全庫讀鎖擋住 publisher。

正式 reader 驗收亦觀測兩個原 code-only handoff 重疊；其中一份在 post-test
遇到 worker 改變而正確退回。保留失敗與已載入程式，待原 handoff 結束後用
既有 reader-only 流程核對，避免再次重啟取得不到額外證據的 worker。

02:23 的後續持鎖 stack 已不在 JSON validator，而在主執行緒的
`manifest_entries`；八個 worker 閒置。原 namespace 目錄列舉仍序列供料。
補充把每個 dataset 的列舉與 no-follow stat 一起沿原八個 worker 處理，
每個活躍 iterator 一次最多 512 筆；大目錄續取下一批，不一次收進記憶體。
主執行緒合併完成批次；離開或失敗時先取消／等候原 worker，再關閉 iterator，
不讓背景工作越過 owner 邊界。引用集合採集合合併，列舉完成順序不是語義。
固定測試要驗證平行列舉、單一大目錄分批、namespace／symlink 拒絕與關閉。

02:41 的原盤點仍在 1,183／1,303 項遇到超過 30 秒的實際 owner 交接；
observer 採用 collector 已有上界 60 秒，不更改 collector 預設、不延長交易
優先 guard 的檢查間隔、不新增冷卻。這個獨立 observer 設定不改封存程式
或其驗證身分，避免為監控調整再次使全部 metadata 快取或 worker 失效。

02:47 仍觀測到 1,266／1,303 項完成後的全域 owner wait。補上原 observer
同次執行內的有界延後重排：僅把未取得全域 owner 的工作重排兩次，保留
其他已完成的 metadata、計數與原非原子觀測語義。不重排已觀測資料、
來源錯誤或單一 dataset owner busy；耗盡仍保留原完整快照。等待進度
只更新操作時鐘，不能冒充新資料時間。既有 collector 預設仍為零重排。

再沿呼叫鏈確認，部分 `PackedPublicationBusy` 其實來自 observer 每個
progress／內部檔案步驟的公平退休 turn guard，而非全域 publication lock；
它會把已完成 97% 的 census 主動丟棄。將退休 admission 和交易／容量 guard
分開：在資料集讀取前、尚無 owner 時讓步，已取得的有限資料集讀取完成後
釋放；後續資料集沿有界等待／延後處理。進度回報與已排定的唯讀 presence
完成自己的有限工作，交易優先 guard 仍逐步執行。既有退休 reservation
仍阻擋新的 metadata admission；不持有讀鎖等退休，不把既有工作重頭再讀。

03:20 的獨立 metadata 診斷確認兩個未觀測 head 現在可讀；訓練配方的
current-layout 八層檢查為 false，但同一份 manifest 沿原
`source_layout_confirmed` 預設最多 32 層為 true。現行 head 改為沿用該
共用上界，保留相同逐代 source／object 證明與缺件失敗行為；歷史列和
遠端 eligible 的非 inherited 模式不放寬。新增真實十二代 manifest
fixture，驗證八層不足、共用檢查成功以及歷史列仍不直接放行。

另將 observer 的 classifier admission 身分固定在工作起點；若執行途中
其他工程改版，保留這次真實觀測並標示原起點身分，下一輪依新版重驗，
不拿結束時才讀到的新程式 hash 讓舊分類結果取得六小時的新版快取資格。
