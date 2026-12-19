# Binance / OKX 工作庫：單一主版、固定時間分區與歷史引用（2026-12-16）

接續 `architecture-migration-20261212`。本章是下一輪工程與驗收的入口，不等於部署證明。

## 問題、範圍與不變條件

容量取決於 **獨有的資料內容、版本索引和在途空間**，而非有幾個檔名。相同 SHA-256＋大小只證實位元組相同，不能判定不同的 Parquet 是否只差一部分行情，也不能證明可刪。保留相同自然鍵下曾對訓練或研究有效的舊觀測，避免把後來修正當成當時已知資訊。資料來源、現貨／永續／交割、合約識別、粒度、時鐘、欄位語義、權限邊界都必須分開；尤其不得把 Binance Vision 公開歷史視為 USD-M 行情的重複資料。

使用者提供的 E 槽待選基線為 **1,012.272 GB 實際配置**，已對帳：13.957 GB 有歷史引用應保護；0.048 GB／1,012 片已知同內容，待讀者查證；968.196 GB 舊分片與 30.071 GB 舊清冊未分類。**998.267 GB 未分類，不是預計回收量。** 若只處理相同整檔，已知份額僅 0.048 GB；本章不解除任何現用 pin、不改正式服務、不刪 E 原件。

## 目標資料面與控制面

1. **單一主版。** 資料集只有一個正式 head；每個分區按 `domain / provider / market / instrument / grain / clock / schema / calendar bucket` 定位。同一權限域內，內容鍵用 SHA-256＋大小；Parquet 實體位元雜湊與 Arrow 逐列型別順序語意雜湊分開。若兩檔語意相同但編碼不同，只在讀者契約及復原路徑驗證後改用共用物件。私有與公開不共用封包。
2. **只重算真的變動。** Producer 提供已驗水位、更新分區及鍵；只讀 touched bucket，按正規化交易時間自然鍵合併。禁止從 max(timestamp) 自猜為純追加；修正須保留原觀測，明確 tombstone 才能刪除邏輯欄位/列。內容沒變不寫物件、不建新世代。空桶處理、重送、缺口與更正要有明確規則。候選以 4 小時為第一試點，時間要以原 provider 已核對的 UTC/交易日契約為準；這次只比較既有 date 的精確值，沒有替來源推定時區。
3. **資料不複製，索引可重建。** Head 指向同一快照的 checkpoint 和少量 delta。歷史以變更分區、發佈／可知時間、來源 SHA、程式版本、訓練配方及 checkpoint 指標保存。由讀放大與 replay p95 觸發 bounded checkpoint；不按每次下載都寫一份全清冊。舊客戶若驗清冊 bytes，保留原序列化契約並重建到原 SHA；先前已對樣本 826/826 份世代清冊驗證，任意重編 JSON 則 0/826。這不是全庫相容證明。
4. **封裝與邏輯粒度分開。** E 上保留小而有界的熱分區；已封的冷歷史可合為可 seek 的分段封包，按有效索引定位原分區。避免以 1 小時為全庫粒度後增加數倍檔名、清冊、inode 遍歷。先用原有 Parquet+Zstd；壓縮調整須與架構改動分開測。同檔可共享不等於不同 ACL 可硬連結或公開。
5. **寫入安全。** 在正式鎖外對已固定輸入編碼及驗證，按壓縮上限、物件及清冊預留峰值；只在已有寫入權的短鎖內驗證 expected head、producer epoch、容量與 ACL，持久化不可變物件並以同檔案系統原子更新 head。競爭失敗重讀新 head，不覆寫。跨卷用 copy→校驗→同目標卷提交，不能用跨卷 rename 充當原子提交。運作中 reader 固定整個版本；正式驗收後只跑新路徑，不長期雙寫或雙維運。

## 實測與選擇

兩個真實封存樣本（Binance BTCUSDT、OKX BTC-USD-SWAP，各 3,072 筆 1 分鐘特徵列），離線重放 122 筆尾部追加、1 筆歷史修正、重複寫入、明確刪除及還原。三種固定粒度使用相同型別和 Zstd level 3。比較欄為以現行 1,024 列邊界重編等量改動的**同樣本 payload 基準**；非現行程式完整計時，也不含 metadata、I/O 或整庫配置量。

| 粒度 | 兩來源追加寫入 | 兩來源修正寫入 | 取捨 |
|---|---:|---:|---|
| 1,024 列基準 | 442,907 B | 438,564 B | 位置分塊；插入／刪除可能推移後續邊界 |
| 1 小時 | 190,868 B | 53,561 B | 修正最佳；檔數及 header 較多 |
| **4 小時** | **168,447 B** | **107,208 B** | 比基準少 62.0%／75.6%；先驗高更正率及讀取 p95 |
| 24 小時 | 151,693 B | 568,233 B | 追加最低；歷史單筆更正比基準多 29.6% |

所有候選粒度樣本均驗得精確重建。有改動的桶才讀寫；相同資料重放寫 0 B；把修正改回已封內容時重用內容物件。相同欄位型別／排序、舊 pin 與新版本，以及錯誤的 schema/市場、跨桶資料、重複鍵、壞雜湊、衝突刪除都要分開驗。**這些收據不證明 998.267 GB 可回收，不能線性外推，也不證明正式服務已切換。** 舊 `single-partition-delta/integration.patch` 對現在工作樹套用失敗，現行 writer 另有 factorized reuse，不能蓋回舊檔；正式應在當前 writer 接續，不另建寫入 owner。

## 續作順序與驗收

- **A. 根集合證明，再跑分類。** 以工作庫既有清冊及 SQLite 來列（正式 head、活躍訓練及排隊配方、研究可重現性、暫存 writer、備份、移轉／封存與隔離收據），釘住各根的版本／SHA／權限與 observation epoch。以索引做分段反向 join，不反覆對三百萬檔重算 payload；先以內容 SHA/大小及 source scope 篩，再逐 bucket 比日期涵蓋、全部欄值、順序、重覆鍵、schema 與可知時間。分類一律互斥：現用／歷史 pin／可從等價封存復原／可重建暫存／缺證據（保留）。
- **B. 影子讀寫，從各市場一個系列開始。** 沿既有容量主管、寫入鎖及原子發佈合約接候選；先在封存歷史重放實際修正率、冷熱讀取、全週、整月範圍；測 **寫 bytes／新資料、讀 bytes／查詢、metadata 數、open/stat 次數、峰值額外空間、重建 p95**。驗證同一份訓練配方的輸入雜湊和附近交易自然鍵、UTC 及缺口語義。故障注入涵蓋 staging 完成、提交前、CAS 競爭、先關程序再讀回。沒有新 writer 根與真實 consumer 證據就不能上線。
- **C. 一次切換，再分批回收。** 需同一固定 head 上的服務讀者驗收、重放、原子發佈及一個 writer 安全窗口。新的 pin 保護立即生效；原有研究／訓練 pin 不會被替換。只對確證內容和無引用候選回收；以當前鎖內重新確認、封存可讀及復原驗證，記逐批各物件、bytes、實際配置及卷前後驗證。勿將 WSL guest 可用空間與 Windows 宿主可用空間相加。
- **需維持的優化佇列：** (1) 以 pinned index 的排序歸併取代每輪全目錄走訪；(2) 只為小熱尾重讀，從寫入者封好的 watermark 做 dirty buckets；(3) 冷段用有界 seekable 封裝，測最小索引粒度及每次還原讀放大；(4) 用 scope-aware 故障事例驗證 source receipt byte-no-op，避免相同 bytes 重寫 inode 則中斷封存；(5) 檔案數與 payload 分開做成本圖，優先移除生產格式中的重複全清冊；(6) 以天然斷點確認退役批次，新 head 或任一讀者根漂移即中止回收。

證據在 `artifacts/operations/architecture-migration-20261212/dot-dedup-20261215/stable-calendar-v1/`：
`calendar_delta_grid.py`、`verify_grid.py`，1h `pilot-d606872b…`、4h `pilot-0237092a…`、24h `pilot-eeeaccd…`；清冊原 bytes 閘在上一層 `reader-byte-gate-c4f078a9…`。上述試點未開啟網路、未動正式寫入或刪資料。

## 已有清冊入口與補充驗證

- 直接沿用 `one-cut/single-generation-atlas/rollup.json`（SHA `4c6e12eda68a76c559bd98ee2eed34d8e0df3b60f6d79a24c1e6c157e047c8bd`）及其 `generation-index-ad01689c7ef3` 控制庫作物件、版本和 reader join 的基線。原收據覆蓋 1,128 表；封存時重用約 295.7 萬筆登錄而未重拆，未驗市場 payload，也沒有回收授權。不要重建整個索引。沿 `single-generation-links` 和 `single-generation-reach` 釘住正向邊，再對疑似無引用檔做負向證明。
- `single-live-roots/active.json` 有正式運作中的正向 fd 觀測，Windows 原生 handle 未納入，不能將沒看到 Linux 引用解讀為無讀者。缺原生證據、任一 root 無法重讀、或 archive 未驗可還原，就留在「缺證據」。
- `stable-calendar-v1/shadow_cas_test.py` 的 SQLite 影子試驗收據 `cas-4b2fe0a9…` 通過 9 個場景：兩 writer 的舊版本拒絕、釘住舊訓練版本、插入 generation 後／更新 head 後故障不曝光、tombstone、同內容不新增世代、跨域拒絕與重開讀回。只證明試點可用的控制契約；未驗真實強殺、停電、正式 reader 或跨卷操作。

## 真實封存世代重放（12/16）

沿用封存索引，各取 Binance BTCUSDT 與 OKX BTCUSDTSWAP 最近五個固定世代，重放同一系列的四次歷史轉換。只讀兩個尾部分片；全世代前綴 SHA 相同，12 個尾部來源物件合計 929,083 B，逐件驗原 SHA、物件長度與列數。10 個影子版本逐列、逐型別重建一致；前一版 pin 不變，重放不新增物件。這八次真實轉換共新增 98 列，沒有觀察到更正或刪除，不能替代真實更正／缺口的驗收，也不把世代順序當作可知時間。

| 兩來源合計，不含初建與共同前綴 | 新 payload bytes | 每世代控制清冊 bytes | 合計 |
|---|---:|---:|---:|
| 已觀察舊分片＋完整原清冊 | 390,778 | 145,136 | 535,914 |
| 4 小時 shadow 分片＋差異清冊 | 243,966 | 5,074 | 249,040 |

樣本少寫 286,874 B（53.5%）。以上為編碼 bytes，未含檔案系統區塊、SQLite、初建、冷索引、寫入延遲及分批提交；不是整庫節省量或實際釋放。證據 `stable-calendar-v1/real-history-1aa560ff979ae0ebd94f11f790ab9e70b0c687e6bc29d702bd7f6333fd35fb94.json`，重跑 `verify_real_history.py`。下一批由相同固定索引篩選有實際歷史修正、缺口變動或跨分區切換的族群；不能以上述純追加樣本批准正式寫入。相容的 caller 仍需要既有正式 reader 契約和獨立原生 pin 證據。

## 真實跨分片與大量歷史修正驗證

- BTC 永續分鐘尾段實際跨越舊 1,024 列分片邊界，各來源原末段由 2 個物件變成 3 個。合計追加 23 列，4 小時方案各只更新 1 桶，逐列重建新舊版本一致。分片加清冊從 218,484 B 降至 54,408 B（少 75.1%）。收據：`stable-calendar-v1/real-boundary-2cc6281c8d500ac3f20a7be46d5d041e8d647bcaf1a38ab4136fa7f3a52b806b.json`。
- 在另兩組固定封存（Binance BROCCOLI714USDT、OKX AVAXUSDTSWAP）找到真實大量歷史改寫。同自然鍵、全欄位位元驗證：2,885 列值改變、65 列新加入、0 列移除；兩來源都跨 7 個 4 小時槽。三種粒度都精確重建兩來源新舊釘選尾段，重放 0 B。下表只計這兩次轉換全欄分片和清冊，不含初建、成熟索引、查詢、暫存、fsync 或刪檔。

| 大量修正 | 合計新寫入 bytes |
|---|---:|
| 舊制觀察值 | 685,033 |
| 1h | 1,486,722 |
| 4h | 747,212 |
| 24h | 558,491 |

4h 在這批比舊制多 9.1%，24h 少 18.5%；先前單點修正反而 1h 較好。不要把單一粒度強加所有工作。下一步量實際變更的是哪些欄位、是否總集中在約一天，及回看指標的掃描範圍。優先測固定時間分區搭配小型欄位差異，密集改寫才合併重編，以實測寫入、讀取放大、重建成本和容量判斷，不增加長期雙主版。只有整個密集修正經一次 head 交換才算正式發布，不可讓影子程式的批間狀態曝光。待驗真實補洞／刪除與正式讀者；不推定修改來源或發佈時間，不釋放現行檔。

收據：`real-typed-changes-6648923a307fa8a420dd6779080e6ea82eb786f53e8f2ef8f3a3156e92520b51.json`、`real-typed-changes-1h-96521a045899ecde7252e3ab2dfe063e5922eb31e3c805cdd8983291c81137c2.json`、`real-typed-changes-24h-1bac2168587041fe4bb9e6749ad6967b824e96f23940dabe97328dcaf0aefb3e.json`（同一 `stable-calendar-v1/` 目錄）。

### Dense corrections: reject per-column patch objects as the default

The same fixed, sealed Binance BROCCOLI714USDT and OKX AVAXUSDTSWAP history pairs changed 43/63 and 36/47 columns respectively. Binance changed 18 fields throughout its shared tail and OKX changed 21; the other changed fields followed a roughly five-minute cadence.

Shadow replay wrote 994,731 payload bytes plus 58,028 manifest bytes (1,052,759 total), versus 685,033 legacy bytes, 747,212 for 4h whole-bucket replacement, and 558,491 for 24h replacement. Per-column objects are 53.7% larger than legacy here. Full Arrow reconstruction, 14 projected equality checks, old preimages, and 56 negative binding/integrity checks passed. Projection proves equality after opening a full base, not I/O performance. No production publication, capacity release or availability-time proof.

Evidence: stable-calendar-v1/real-field-delta-fabdcca1b911430f0acc8c7b6c8b1720edc27d258a61a8aa94fe7da3762f405c.json and verify_real_field_delta.py. Keep 4h immutable append slots; compare bounded coarse replacement for broad corrections under reader and point-in-time gates. Test a grouped five-minute patch only if it can cap fan-out and show real projected I/O and write gains. Do not adopt a new format just for one sample.

### Existing reader ABI rejects calendar partitions

Four real-history fixture pairs (Binance and OKX, 4h append and 24h dense corrections) passed the actual working reader when encoded as fixed-row parts: exact old and new full read, old immutable pin after head replacement, and a projected tail read. All four time-partition fixtures were correctly rejected when declared as legacy row parts: today's reader requires every non-final member to have the same row count. Example: a true 4h sequence starts with 143 rows, then 240, then ends with 231. The reader, current layout and references were not modified.

Evidence: stable-calendar-v1/reader-abi-real-91845cf196b74b282560489319a1c968c13c5fda430ca5fabcbb21810ee65ab7.json. Introduce a distinct manifest contract routed through the same caller-facing read interface. Reuse member integrity checks; preserve the legacy invariant and old immutable pins. Require sorted non-overlapping time bounds, single-version binding throughout read, exact filter/projection/tail semantics, trusted availability, and a bounded read/write budget before shadow integration. Never disguise calendar members as fixed-row parts or remove the old guard; do not rewrite a second full copy in production.

### Calendar reader shadow: candidate passes real inputs and mixed intervals

The isolated calendar ABI uses the same working reader entry points, reuses the member SHA, size, owner, schema and namespace fences, and scans only the date column to prove that actual keys are valid UTC minute values within nonoverlapping aligned half-open intervals. It retains the legacy fixed-row rule untouched. Four sealed real Binance/OKX old-to-new fixture pairs passed full typed reads, projections, bounded tails, time filters and Polars collections across 4h append and 24h dense corrections. The old fixed-row generation remained readable after the same pointer advanced.

In a separate fixture, one 24h partition replaced the six 4h slices of that day and left adjacent slices and gaps intact. Cross-midnight reads returned each timestamp once, the old pin still reconstructed exactly, identical replay added 0 payload bytes, and a stale base was rejected. Negative tests include overlapping calendar partitions, duplicate/out-of-window keys, invalid row accounting, path escape, digest mismatch and malformed manifest. This proves a bounded shadow fixture, not production concurrency or observed exchange tombstones.

Evidence: stable-calendar-v1/calendar-reader-shadow/receipt-8163780e53012c72d18c15877faf66c77aad771a5aadaa348e00166234623832.json, verify.py and calendar-reader.patch. From the project root, run with the project Arrow/Polars runtime, Python -IB and an isolated network namespace. The patch was checked, not applied to production. Released bytes: 0.

Next: bind the calendar schema and logical venue/product/provider/ACL to a generation and use a real single-writer CAS publication with crash/concurrency tests (the fixture's stale check is sequential). Prove production consumers' scanned bytes and projected p95 latency; the date validation currently scans every member's clock, and a stat/SHA-bound memoized clock proof may be needed. Avoid a separate cache unless live measurements justify it. Verify source availability semantics and the 4,096-member fan-out/manifest bound over real retention windows before scheduling an authorized pilot cutover or reclamation.

### Calendar publication on Penguin ext4: process interruption and contention

An isolated writer reused the project's durable atomic-file helper and a per-head exclusive lock; the compare-and-swap checked the captured prior generation before changing the head. With two real processes writing from the same capture, only one committed and the stale writer was rejected. Separate SIGKILL cases after the first immutable member, after the durable generation archive, and after the durable head returned the complete old, old and new version respectively. Exact typed rows, including a deliberate missing minute, matched across each read, and the original pin remained valid. Same-generation replay was a no-op; a change in scope was rejected. The test did not simulate electrical power loss or authorize touching a live generation.

Evidence: stable-calendar-v1/calendar-reader-shadow/publication-7016d38c14540e49ffa053d3adad698a09a3eb302acbe69c307f98173b44625e.json and verify_publication.py. No production writer installed, no file released. Next verify production WSL paths and free-space admission without widening scope, then profile 32-day and longer reads with unchanged inputs for incremental write and measured tail latency. A dense 4h stream uses six objects per day: the current 4,096-member manifest bound is at most 682 full days before other overhead. Consider immutable coarse historical partitions or one indexed hierarchy only after measurement; never increase the limit blindly or copy all history into a second main version.

### 64-day real minute-read profile: prune proofs before opening payload

A fixed 64-day window from each sealed Binance BTCUSDT and OKX BTCUSDTSWAP full-minute generation produced 92,160 rows / 384 immutable 4h members per venue. Selected source bytes were SHA-verified and bounded to three existing objects per venue. The same shadow reader and exact same Parquet objects were read with a flat 64-day manifest versus a prebuilt query-bound reference manifest. Query outputs matched the original typed, sorted source, including across midnight at a month boundary. Three columns were projected. No production objects, service settings, training, or active heads changed.

Unprimed process validation-cache median (five observations per cell; OS page cache not flushed):

| Range | Members verified, flat to bounded | Binance flat to bounded | OKX flat to bounded |
|---|---:|---:|---:|
| 1 day | 384 to 6 | 2,219 to 38 ms | 1,770 to 36 ms |
| 24h straddling a month | 384 to 6 | 1,883 to 31 ms | 1,638 to 27 ms |
| 32 days | 384 to 192 | 1,467 to 896 ms | 1,314 to 711 ms |

On a primed footer/SHA cache the flat method still decoded all 92,160 clock rows on every query; the test ruled out hash caching alone as a fix. In the unprimed one-day query the verified payload dropped from 31.15 MB to 0.49 MB (Binance) and 20.86 MB to 0.34 MB (OKX). These are hashed bytes, not physical I/O. Five repeats, ordered rather than randomized, support a routing signal, not a production p95 or service SLA. Building and authenticating the query-bound manifest was outside timing. The result is an upper bound on the savings attributable to pruning, not validation of a published index format.

Evidence: stable-calendar-v1/calendar-reader-shadow/profile-d50b43719659833927b04c7b8e80e9f1781cd47c5854d1f2181cd872d35a316e.json and profile_real_reads.py.

Implement the smallest next shadow: one immutable generation root binds source scope/ACL, schema, rows, calendar, and ordered nonoverlapping page ranges with digests; publish by a single CAS. Start by comparing immutable monthly pages with digests against a flat indexed manifest using the identical payload. Pages and their partition bounds must be validated at sealing; selected pages still verify exact identities, checksums, and actual clocks at read. Test missing/tampered selected page, reordered/overlapping ranges, cross-scope replay, and old-pin consistency across head advance; distinguish query verification from a separate full-generation scrub. Benchmark selection and checks inside the timer; report cold process vs warm and filesystem cache separately. No need to re-encode old payload or extend the legacy member limit to test this. Avoid claiming strictly monthly pages achieve six file opens: edge-page pruning must be measured. Keep 998.267 GB unclassified until reference and retention coverage is proven. Released bytes: 0.

### Root-to-payload monthly index shadow

One content-addressed root binds scope, schema and ordered month ranges. Each immutable page binds the same scope/schema, exact range and row counts plus partition proofs. A query verifies the pinned root, checks page order and totals, loads only overlapping pages, then performs the existing immutable member SHA, schema/footer and actual timestamp checks for overlapping Parquets. Sealing validates whole page metadata; full-payload scrub is separate. An empty range opens no payload. Changing one bucket writes one new test payload and one new page; unchanged page hashes are shared and the old root still returns exactly its original rows. Missing and corrupt selected pages, cross-venue replay, unrelated scope, order, overlap and count negatives passed for both venues (14 total). No new production routing or pointer.

Measured root read through projected Arrow result, using the same 64-day sealed source windows as the earlier benchmark:

| Query | Index pages | Payload members | Binance median | OKX median |
|---|---:|---:|---:|---:|
| 1 day | 1 | 6 | 31.7 ms | 29.7 ms |
| Across month, 24h without projecting date | 2 | 6 | 40.5 ms | 37.8 ms |
| 32 days | 2 | 192 | 935 ms | 755 ms |
| Beyond pinned scope | 0 | 0 | 0.34 ms | 0.39 ms |

Six timed repeats after one untimed first read; file hashes are rechecked on every query, OS page cache not flushed. Index metadata read: 52–78 KB for one day, 125–152 KB for the two-page queries. Do not compare this as apples-to-apples latency against the earlier flat test: this variant filters projected data at the selected member reader and ran separately. Exact output parity is checked against sealed input and existing flat reader. Evidence: stable-calendar-v1/calendar-reader-shadow/monthly-index-14260993e8c753c1ee365d8961cfae26664a1f515e15c226fc5feb44ea35c1e0.json and monthly_index_shadow.py.

Next: verify a long-history bound above 4,096 members and corruption of an overlapping payload vs unrelated payload during full scrub. Compare the indexed prototype and a single flat manifest with identical scan/verification implementation in one measured run so the index's own incremental cost is isolated. Bind the trusted pin to the existing CAS reader/writer in the shadow before considering live integration. No space has been released.

### Long-retention stress test: separate query and scrub

A synthetic 720-day calendar (one typed observation per 4h bucket) stored 4,320 distinct Parquet files under 24 authenticated pages. The root was 4,665 B, the largest page 72,024 B, and the flat manifest 1,671,247 B. The one-day query read one page and six payload members, checked 51,213 metadata bytes and 5,052 payload bytes, and returned exactly the intended six typed rows. Warm-filesystem median 18.949 ms (seven timed repeats); the sparse synthetic payload is not a production latency estimate or a like-for-like flat benchmark.

Changing one byte in a selected payload caused the query to reject the data. Changing one byte outside the query kept the query result exact, while the separately bounded month-by-month scrub detected it. After restoration the scrub validated all 4,320 payloads. Evidence: stable-calendar-v1/calendar-reader-shadow/long-index-1daa7dd5f9941cdefb618f018ae8554d27db03091e3fdc581f85bda2e69727d8.json and long_index_shadow.py. No production changes or release.

Prioritize a reference and coverage audit for a bounded real retention cohort next, using the sealed generation atlas and live-root evidence. Keep unknown-reader and coverage-unknown distinctly protected. Only optimize flat-versus-page metadata latency further if that audit or the real consumer profile makes it material. Before live integration, bind the root to the CAS handoff, prove legacy pointer coexistence only during migration, and verify consumers against the exact same dataset. The 998.267 GB classification remains outstanding.

### Resumed 139 production evidence (2026-12-16 11:01 Taipei)

The Windows handoff manual remains unchanged and is pinned by SHA-256 109162f087fc5acad8cc0cca2b3dd968b032ac4ee0deb648810df57e47fe5bca. Use the original routed Binance/OKX single owners. On the follow-on queue, stage 7c98c39d had 35 sealed batches; a fresh projection made binance-29 and okx-28 eligible. Only those batches ran, in parallel under the existing market locks. 3,919 members across 27 tables restored against the exact pinned directories; 446,644,224 B source allocation and 304,033,792 B staged C allocation. Stage 72107e7237f4fb3d94560cb7a4896e22ce659baab6a664328e9e54528513c3a9 verifies 37 total, and links both receipts. No original, training pin, backup, or service changed and no physical bytes were reclaimed.

FinMind attempt 68 ended at 10:59:11 Taipei with a different mutating sponsor receipt (3716/2025Q2), terminal SHA 9e6896410a5aa1d8c6d75f6dc355cc38b4d6abbef9590d2c2ab0d01c6115561f. The live 11/12 head is unchanged. Keep raw market/financial payload checks unchanged. The narrow financial-report control fix binds the stable-FD JSON to the exact immutable original and revision in the same cohort. It was absent from the 139 successor; those two candidates were composed in isolation at one-cut/dot-resume-139/finmind-combined/stockagent/data_sync/packed_snapshots.py (9c95c0cf69cf61503bc4f99c84436a6bd0193711898553ed8b928abbe730dcb6), with 81 tests passing, including resumed census, report mutation, and source-seal checks. No release, deployment, service restart or new publication. Before adoption, reconcile the original single-index-adopt waiter and its loaded worker/reader hashes, independently qualify the composed release and run the new publication to a verified formal head before changing reader pins.

The downloader's read-only outbox continued from 2,311,535 to 2,316,515 at a frozen high-water mark: 4,980 complement batches, 7,917 distinct candidate paths, no source payload read. The outbox is an incremental change evidence source, not independent coverage, publisher acknowledgement or retirement authority. Resume from its d80a2719 receipt, validating cursor identity and preserving sponsor/raw payload guards. The momentary D publication window closed when the original Taiwan public job acquired it; never reuse the old idle approval hashes. Before any safely bound D reclaim, require a fresh ready state and all original locks, exact Windows identities, live reader and training checks, and independent custody.

Follow-up proof 23f81cafad9087f511edc17659add4a3bb279ad05baaca1a894ac42c3c3a538c (one-cut/dot-resume-139/report-identity-*.json): #67 and #68 names refer to distinct report IDs, 1101 and 3716. At point check both current JSON aliases matched their own immutable revision for every field except next-check, checked-at, and unchanged; both original PDF hashes independently matched. This is current evidence, not access to the failed attempt's exact earlier receipt bytes. The 81-test candidate covers stable descriptor, retry without reclist, hint recheck, changed or missing originals, and missing revisions; its binding tuple proves digest, size, and type, but does not compare all semantic provenance fields such as historical publication time. Before promoting this candidate, compare the revision's stable, SHA-bound receipt fields with the observed alias; allow only explicitly defined operational churn, and force fresh qualification for genuine provenance changes or missing evidence. Reuse only verified immutable packs with an exact cohort dependency, never merge timestamps across separate observations.
