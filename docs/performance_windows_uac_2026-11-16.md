# 2026-11-16 Windows UAC 採樣與核心 CPU 歸因

延續 `performance-legacy-upgrade-20261114` 與
[上一輪完整測速](performance_batch_recovery_results_2026-11-15.md)。使用者要求直接
觸發 UAC，已由既有 Windows bridge 呼叫 `Start-Process -Verb RunAs`，不再依賴
手動轉貼環境變數或 UNC 路徑。兩個收據均確認 `administrator=true`。
本輪只新增有限診斷及證據，尚未修改 ChatGPT／Windows 的實際工作流程，
不宣稱全機已降載；沒有修改 CPU/RAM/I/O 上限、停止應用或取消其他追蹤。

證據目錄：`artifacts/operations/performance_uac_20261116T0059/`。
原始 ETL 位於 `E:\StockAgentDiagnostics\CPU20261116T0059\cpu.etl`，沒有再複製
一份到工作區。以原 script SHA、原生 PID、開始／結束碼及讀回資料核對，
不把 UAC launcher exit 0 單獨當成採樣完成。

**00:58:52–00:58:56 的三個有效區間。** 管理員 sampler 的完整操作是
00:58:45.908–00:58:57.319，Windows PowerShell 自身共 2.609 CPU 秒。

| 項目 | 實測 |
| --- | ---: |
| 實體 Hyper-V LP non-idle | 平均 99.38%，範圍 99.14–99.78% |
| root VP total | 平均 60.50% |
| guest VP total | 平均 38.82% |
| Hypervisor LP run time | 平均 6.62% |
| WSL PID 23320 | 平均 6.72 cores，範圍 6.17–7.71 |
| ChatGPT PID 82440 | 平均 1.64 cores，其中 privileged 1.51 |
| System PID 4 | 平均 0.76 cores |
| Defender PID 5568 | 平均 0.67 cores |
| Task Manager PID 98224 | 平均 0.28 cores |
| Windows available memory | 平均 16,453 MiB |
| WSL working set | 98,936,987,648 bytes，約 92.14 GiB |
| C／E 磁碟平均忙碌 | 約 25.10%／12.10% |

CPU 的 cores 以單一 logical core 為分母，機器共 16 logical CPUs。一般
Processor 的 privileged 平均 76.72%、DPC 1.53%、interrupt 1.80%，屬該
counter 的記錄域，不能拿它們直接分配實體 CPU。root／guest／hypervisor
也不是三個可任意相加的獨立工作量。計數器語義依
[Microsoft Hyper-V CPU statistics](https://learn.microsoft.com/en-us/windows-server/administration/performance-tuning/role/hyper-v-server/configuration#cpu-statistics)。
4 個無效 counter 全屬 FortiVPN 的 private-bytes／read 指標，保持 null，
沒有當 0 或影響上述完整 CPU 區間。

C 平均讀／寫約 22.90／11.66 MB/s，E 約 4.10／5.64 MB/s。這個短時窗
不支持磁碟飽和或記憶體耗盡的說法，但不排除其他時刻的排隊。vmmemWSL
已包含 Linux，不和 Linux unit 再加總。後續 00:59:15–00:59:31 的 Linux
窗口不同，不能冒充同步：原 source-local repack 約 1.03 cores、retirement
0.99、storage monitor 0.94；觀測器自身 1.899 CPU 秒，缺失 I/O 留 null。

**新的核心 trace。** 原生命名 session `StockAgentKernel20261116T0059`，
start／stop 均為 0。明確取樣區間 01:01:27.762–01:01:43.266；包含 rundown
的 ETL 範圍為 01:01:19.967–01:01:44.307，共 24.340 秒，lost events／buffers
均為 0。174,063,616 bytes；完整啟動、15 秒等待與合併花 117.614 秒，
不能只報 15 秒而漏掉合併。wrapper 的 0.234 CPU 秒不含 WPR 子程序，
WPR 的完整 CPU 成本本次未取得，不填成零。

自訂 profile 保留 sampled CPU stacks、process/thread、loader、CPU config、
DPC、interrupt。設定依
[Microsoft 的 system provider 範例](https://devblogs.microsoft.com/performance-diagnostics/authoring-custom-profiles-part-2/)，
這次未收 context-switch stacks。與前輪 1.814 GB profile 的事件、時窗及
負載不同，174 MB 不是同條件加速比或長期空間改善的證明。自己命名 session
事後回報 `WPR is not recording`；沒有取消其他 session。

**追到 ChatGPT 主程序的目錄建立路徑。** 在同一固定 ETL，另以 PID 82440
單獨分析，共 48,380 個 sampled stack hits。39,056 個（80.73%）包含
`Kernelbase!CreateDirectoryW`，37,336 個（77.17%）包含 `ntdll!NtCreateFile`。
可確認的路徑為 Chromium native caller → CreateDirectoryW →
InternalCreateDirectoryW → NtCreateFile → Windows I/O／filter callbacks。
30733 個（63.52%）含 pre-callback worker，24498 個（50.64%）含檔名查詢。
同一 stack 可包含多項，這些比例不能相加，也不是成功建立目錄的次數。

此程序 exclusive stack hits 分布包含 kernel 63.12%、NTFS 11.32%、
filter manager 9.66%、WdFilter 2.72%。它證明了高 privileged CPU 的一條
實際呼叫來源，沒有證明所有 WSL 或 Windows 滿載都來自這裡。Chromium
私有符號缺失，且本 profile 未收 FileIO 路徑／返回碼，不能推定哪個目錄、
是否每次都已存在、建立頻率或應用內哪段程式負責。下一個可驗證步驟是
限定時窗的目標程序 FileIO 歸因，再判斷可減少的重複目錄操作。

**DPC／ISR。** 本 ETL 的 DPC 執行時間合計 5,134,276 us，按 24.340 秒
約 0.211 cores；ISR 1,400,562 us，約 0.058 cores。DPC 的前幾名是 storport、
winhvr、vmbusr，ISR 前幾名是 dxgkrnl、kernel、storport。這是 ETW 記錄域的
時間，不等同前一窗口的實體 CPU 百分比；目前不能把全部滿載歸給單一中斷
驅動。原始模組表與遲延分布都保留，沒有靠停止驅動取得較低數字。

**診斷成本與失敗。** 離線符號只使用既有 local cache，沒有再下載。CPU
函式匯出約 70.8 秒，最後觀察到 CPU 5.594 秒／peak 244.9 MB，但該版
Start-Process 的 ExitCode 為 null，所以保留為不完整的退出狀態；資料檔
已可解析，未偽造 exit 0。DPC／ISR 與四程序 stack 匯出 exit 0，分別約
12.11／19.13 wall 秒，最後觀察 CPU 至少 6.938／8.016 秒、peak
244.9／279.8 MB。單獨 ChatGPT 匯出 exit 0，8.13 wall 秒、最後觀察 CPU
至少 5.188 秒、peak 279.9 MB。這些成本屬診斷，不當成業務改善。

初次 xperf `profile -detail -util 1` 被本機工具拒絕；後來單步 PowerShell
array 被攤平成字元，也已修正為有明確欄位的 step object。原始錯誤、stderr、
各版 script 與收據仍保存。stack exporter 實際輸出 HTML，未將 XML parser
失敗當成 trace 損壞；改用 HTML parser 後核對同一組獨立程序結果。這些
分析失敗沒有重跑 UAC 或重新錄製 trace。
