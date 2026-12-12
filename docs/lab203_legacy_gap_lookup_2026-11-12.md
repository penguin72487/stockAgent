# lab203：舊回傳封裝的固定物件查找

這是查找來源副本的交接，不是 NAS ACK、刪除許可或不可恢復的結論。
本機新封裝、遷移及舊版回收照原排程繼續，不等待這份查找完成。
lab203／NAS 的舊封存仍依 11/11 政策，完整遷移驗收後才評估刪除。

固定請求在既有通道 `tools/storage-migration-gaps-20261112-v1/`，
請求檔 `exact-gap-lookup.json` 的 canonical identity：

`833c5bfad8067f504ebf49400234bd8ffcf9a86468af06c4beb687033ddb9d82`

Penguin 在 2026-11-12 00:37（台北）沿正式 namespace 核對兩個既有固定
`legacy-vast-return` 資料集，29 個物件目前未在原路徑／原 E 位置索引定位，
共 57,928,548 bytes。請求含每個原 manifest、snapshot、物件相對位置、
SHA-256 與長度，不含原始資料內容或憑證。
另對已移交 E 的 525 個 staged 物件查既有身分紀錄，沒有找到精確摘要／長度候選；
這不是全機或全部 NAS 歷史的搜尋證明。

請原 owner：

1. 核對控制包、READY、固定請求 identity，以及原 producer／receiver／repository。
2. 優先只讀既有 NAS／Restic 清冊及已驗收來源索引，查這 29 個 exact SHA／長度。
   不新增整批備份，不為查找解出整庫，不改寫舊封存、pins 或原錯誤回執。
3. 有候選時回傳固定 snapshot、成員描述、來源配對及可由既有修復管線提取的方式；
   實際提取與 SHA 驗收仍走原 owner。沒有候選時回報查過的固定範圍和逾時／未查範圍，
   不把逾時或單一索引沒有命中說成不可恢復。
4. 沿原反向回執通道回傳 JSON，綁定上述請求 identity，逐物件記錄
   `found`／`not_found_in_checked_scope`／`not_checked`，以及實際觀測時間。
   查找診斷不得標成 NAS ACK 或完整遷移完成。

此工作不恢復已取消的 Vast 備份／驗證服務，也不刪除兩個舊資料集。
