# 剩餘四條增量路徑：設計與驗證

延續原工程任務 `performance-legacy-upgrade-20261114`。本輪不設 CPU、RAM、I/O 佔用上限，不停止原取得／封存執行者，不刪除來源。既有收據與負向測速保留。

## 資訊與複雜度

增量不是少做必要驗證，而是持久化已證明的未變部分。新輸入第一次建立 baseline 的資訊量無法省略；事件中斷／溢位或未納管 writer 不得被解讀為沒有變動。正常更新不得因 TTL、成員集合改變或批次大小，自動退回全庫運算。

| 路徑 | 持久化狀態 | 每次更新 | 失效／恢復 |
| --- | --- | --- | --- |
| owner 欄位校驗 | 具 namespace、路由與基數的 authenticated radix map；葉綁定欄位值 digest | 從變動區塊解碼得到欄位集合，只驗證相關舊值與 Merkle 路徑，合併更新共用分支 | 舊布局先驗證舊完整證明、局部 owner 一次登錄；節點／葉損壞只修該 owner |
| 日期 audit | 每成員身分／日期 contribution、每群組 reference counts、unknown／invalid 計數 | 加入扣除舊貢獻、加入新貢獻；來源身份重用同一 record frame；公開日期 union 從正 reference counts 得出 | 日期欄位／時區／parser policy 改變只失效相應分區；不能從 OR bitmap 相減 |
| OpenBB task counts | 沿用同交易 task-ID journal，私有索引保存上次確認的完整 contribution、精確聚合與連續 cursor | 成功／active／plan／endpoint／rows 改變時扣除上次貢獻、加入當前貢獻；不新增來源 trigger，保留 SQL NULL 與整數 SUM 語意 | journal gap／未知 SQL、schema、collation 或值型別明確拒絕證明；不能默認讀舊值或靜默全量 SQL |
| 來源探索與身份 | 在檔案事件覆蓋下的成員／身份索引、觀察 epoch、連續 cursor 與輸入根 | create／modify／attrib／rename／delete 只重查變動路徑及新增子樹 | observer 重啟、事件溢位、失去 watch、未覆蓋來源明確 invalid；首次 baseline 在 watch 已建立的區間驗證 |

## 先測試，再接到原路徑

1. 保存本輪 Git／源碼與正式服務基線；沿用原 task。先寫足以重現每條舊全量路徑的失敗測試。
2. authenticated map 測試空／新增／替換／刪除、hash 路由碰撞、Unicode、隨機差分、交易回滾、未訪問與訪問葉損壞、分支損壞、namespace 隔離；計數實際讀寫節點，禁止以全表讀取代替路徑驗證。
3. owner 測試沿用原完整算法逐列比對，涵蓋 schema／型別／null／超大整數、owner 轉移、跨世代及持久化待發佇列；顯式完整匯出仍須輸出全部欄位，不能拿部分輸出測速。
4. OpenBB 測試 INSERT／DELETE／UPDATE／plan-only／REPLACE、nullable rows、數值邊界、並行寫入與讀回、journal gap／hook／schema 漂移、caller transaction；量測原 writer + reader 的總 CPU 與 I/O。
5. 日期測試重疊日期、移除仍被其他成員引用的日期、全 null／未知日期、來源更換、跨群組共享、政策變更、交易中斷；對照原完整日期結果。
6. 來源事件測試新增／刪除／原地寫入／原子替換／改名／移入目錄／移出目錄／symlink 變更、watch 遺失、observer 死亡／重啟與 overflow。沒有證明的區域不可標示 fresh。
7. 固定真實輸入，分別測試無變動、少量變動、廣泛變動及首次登錄。A/B 平衡順序、獨立程序，記錄整段 wall／CPU／RSS／讀寫量、來源身份與全部輸出 parity；保留首次較慢、廣泛變動較慢與恢復成本。
8. 使用已測試的相容 consumer，再讓原 Monitor／OpenBB timer 採用；核對實際 namespace、來源根、世代收據與完整讀回。`active`、exit 0、HTTP 200 與空佇列各自不足以證明完成。

## 完成條件

四條路徑各有實際部署、正常增量／中斷恢復與完整輸出證據。尚有 fallback、未覆蓋事件、需要完整舊狀態讀取或缺少端到端測速時，逐項標示未完成；不宣稱計算極限。
