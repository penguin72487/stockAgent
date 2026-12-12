# 2026-11-14：剩餘完整物化、日期與 OpenBB 的增量化計畫

沿用 `performance-legacy-upgrade-20261114`。先保存本輪源碼／正式程序基線，在隔離源碼副本寫反例與差分測試，再實作與測速，通過後一次接到原服務。無關 dirty work、來源資料與原始收據保留；不增加 CPU、RAM、I/O 佔用上限。

## 成本與不變條件

一次更新的工作量應是：新來源必需的讀取 + 變動舊貢獻的校驗／扣除／加入 + 相應索引路徑 + 本次請求的輸出。完整公開匯出本身至少需寫出全部輸出 bytes；不能將它藏到計時外。首次登錄、事件遺失恢復與未知契約不冒充日常增量。

| 路徑 | 實作設計 | 先建立的測試 |
| --- | --- | --- |
| header／schema | 沿用 v4 record SQLite 容器、footer codec 與原 writer flock；固定世代的 lazy file／schema 讀取；owner 保存可扣除貢獻與認證根，日期 bounds 用可驗證的有序引用計數；同交易發布 file、schema、owner 與小 metadata | 舊完整算法的全部 dataset／feature 值差分；新增、刪除、跨 owner、schema、invalid、null、超大整數、partial refresh、交易回滾、損壞；少量變動不得 SELECT 全 files／schema_fields／footer_stats |
| owner 退步 | 已認證 source root 相同時直接沿用已驗證的 contribution，不因 epoch 更新重做全 owner；合併 metadata ACK，避免多次事件鏈驗證與不必要物件／索引寫入 | 完整發布＋完整值讀回；跨 epoch 同根與不同根；未送出的 outbox、journal gap、異常中斷，不以較快子階段取代完整結果 |
| observer 負載 | 合併同一事件批次的身份工作，重用已證明的 inode／watch；區分普通 write/close 事件與 mmap 補充證明；保留無法證明的來源明確失效 | 真正的常駐 actor＋writer＋consumer 子程序成本；hardlink、mmap、alias、queue loss、root rotation；相同事件數的負向與 idle 成本 |
| FinMind 日期成員 | 原 queue writer 同交易 journal，保存 task 舊 contribution／receipt 成員；來源檔變動由合格事件證明失效；共享日期 reference counts 只套用差分，不因 queue mtime 改變重列全部 receipt | INSERT／DELETE／state／rows／path／PK 變動與 REPLACE、SQL NULL、重複 payload、來源檔單獨變動、跨日與日期政策、原完整結果差分 |
| OpenBB SQL／footer | 擴充原 task／segment mutation 證明；聚合保存舊貢獻，MIN/MAX／重複值用有序引用計數；時間條件另外消費到期事件；footer 證明綁定 segment contract 與來源事件，不用 TTL 觸發全庫掃描 | task、plan、endpoint、segment、檔案身份與 clock 各自變動；未知 SQL／schema／journal gap 明確拒絕；顯式 deep/payload audit 保持完整語意 |

## 測速與採用

1. 保存正式服務 cgroup／程序成本、輸入／輸出身份、源碼 SHA 與原版本；不停止原取得／交易 worker 來製造安靜環境。
2. 原算法作 oracle。先 red，再實作，再跑 focused 與共享契約回歸。隔離副本避免每次原型修改都讓正式 observer 失效或重登錄。
3. 固定 fixture／來源觀察，在獨立程序平衡 A/B 順序；包含來源 writer、常駐 observer、record／date／feature／OpenBB 更新、公開發布與完整讀回。記錄 actor 全 CPU、子程序 CPU、wall、RSS、I/O、私有索引空間；cold／warm、無變動／少量／廣泛變動分列。
4. 固定觀察 replay、工程 fixture 與實際正式服務觀察分開標示。正式來源持續變動的前後觀察不能冒充同輸入因果 A/B。
5. 保留全部反例、失敗、較慢的 cold／warm 結果與額外空間。發布後核對實際採用的來源 epoch、三 consumer 提交、schema／數值與正式 namespace 完整公開讀回。

驗收以範圍清冊逐項判斷。仍有全量路徑、未涵蓋變動、退步或缺少含常駐成本的測速時，明列未完成，不宣稱計算極限或整機降載。
