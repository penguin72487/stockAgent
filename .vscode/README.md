# 遠端編輯效能

`settings.json` 將專案根目錄的 `data_*`、隱藏舊資料 `.data_*`、`artifacts`、`artifacts_*`
排除於 VS Code 檔案探索、遞迴監看與預設全文搜尋；Python 快取與虛擬環境
另排除於監看及預設全文搜尋。
根目錄限定的規則會保留 `configs/data_sync`、程式碼、測試與文件的監看。
VS Code 原有的 Git 等預設排除規則仍由設定合併保留。

這些設定不刪除檔案，也不修改下載、訓練、Git 或 Syncthing 的行為。
資料與訓練輸出仍可用 `File: Open File` 指定路徑開啟；檔案總管會隱藏
`files.exclude` 所匹配的內容。需要搜尋輸出或資料時，在搜尋面板關閉
「Use Exclude Settings and Ignore Files」，並指定狹窄的搜尋路徑。
移除對應設定項目即可恢復原來的監看與搜尋範圍。

## 2026-11-12：排除隱藏舊資料與過期監看要求

`.data_finmind.pre-e-20261103` 等隱藏舊資料不匹配 `data_*`。
`files.exclude` 和 `search.exclude` 新增 `.data_*/**`，TypeScript 的監看
排除同步涵蓋這些目錄。原生監看器另以 `**/.data_*` 和 `**/.data_*/**`
同時排除目錄本身與內容；只排除內容仍會建立該目錄的監看。

當輪執行中的 VS Code 已讀回新設定，但原負責者仍保留同一工作區的兩份
遞迴監看要求，其中一份沿用舊排除。單純重建子程序會重播過期要求。
已將該份要求同步到已保存的新排除，再由原監看器重建；其他監看範圍與
extension host 保持連續。後續開啟工作區由這份設定建立新的排除範圍。

正式視窗的 npm `findFiles` 探索約 0.49 秒完成，保留兩個有效套件，
`npm.autoDetect` 仍為 `on`。新 watcher 的三個五秒取樣約 0–0.004 核、
來源讀取 0 MiB/s、RAM 約 60 MiB；修正前另一次五秒取樣約 0.55 核、
5.02 MiB/s、RAM 約 1,742 MiB。這是指定程序的前後觀察，不是整機受控測速。
已核對 30 個隱藏舊資料根目錄都沒有原生監看；程式、測試、文件、
`configs/data_sync`、`.vscode` 與 `.agents` 仍被監看。
原始設定、執行中設定、完整搜尋結果與程序證據見
[本輪修正紀錄](../artifacts/operations/vscode_hidden_data_exclusion_20261112/report.md)。

## 2026-10-27：npm 套件探索仍在掃描資料樹

當日 VS Code 的 npm 背景探索執行 `rg --files --no-ignore --follow`，
在整個工作區尋找 `**/package.json`；取樣時約佔 353% CPU，已執行約 223 秒。
該輪之後自行結束。既有 `search.exclude` 無法排除這條 API 路徑，
此版 npm 擴充套件的 `npm.exclude` 也在完整探索後才過濾。

新增根目錄限定的 `files.exclude`，讓 VS Code `workspace.findFiles` 在遍歷前
跳過資料與產物樹。執行中的 extension host 已讀回三個規則與原有預設排除；
同一 npm 探索 API 約 0.95 秒找出根目錄套件和工作區內的插件套件。
這是新探索的實測，沒有把先前自然結束的程序當成受控前後對照。
本次未改動 CPU、I/O、記憶體或工作的並行上限，也未停用 npm 自動探索。
完整負載、API 讀回與儲存改善的證據見
[CPU／磁碟報告](../docs/cpu_disk_load_2026-10-25.md)。

## 2026-09-08 遠端主機觀察

- 檢查當下 CPU、記憶體與磁碟空間充裕；Git status 約 14 ms，
  尊重忽略規則的 `rg --files` 約 9 ms。這些是當下量測，不能排除間歇性壓力。
- `artifacts` 有 140,040 個檔案；兩個 VS Code fileWatcher 程序各有
  9,914 個 inotify 監看項目。這是調整前數值。
- 設定寫入後，目前視窗的監看項目自動降到 96，減少約 99%。另一個
  視窗仍為 9,914，需在該視窗重新載入設定後確認。已核對程式碼、
  `scripts`、`test`、`configs/data_sync`、文件與 `.vscode` 仍被監看。
  監看項目減少不代表使用者操作延遲同比改善。
- 兩次 extension host 從啟動到 `Eager extensions activated` 分別約
  94 秒與 90 秒。Java modernization 與 .NET upgrade 擴充套件自動啟動，
  日誌另有擴充套件相容性、工具註冊與重連錯誤；尚未逐一歸因。

若仍卡頓，先執行 `Developer: Show Running Extensions`，在重現等待時
錄製 CPU profile。若本專案不使用 Java／.NET 遷移，可在擴充套件面板
對 `vscjava.migrate-java-to-azure` 與 `ms-dotnettools.upgrade-agent`
選擇 `Disable (Workspace)`，於工作儲存後執行 `Developer: Reload Window`
並比較啟動時間。不要直接編輯擴充套件程式或執行中的狀態資料庫。

斷線問題應另外檢查本機的 `Remote - SSH` Output；遠端日誌只能證明
連線曾中斷，不能單獨判定本機介面、網路或 SSH 的根因。

參考：[VS Code 效能診斷](https://github.com/microsoft/vscode/wiki/Performance-Issues)、
[檔案監看機制](https://github.com/microsoft/vscode/wiki/File-Watcher-Internals)、
[搜尋路徑規則](https://code.visualstudio.com/docs/editor/glob-patterns)。

## 2026-09-09：連線後卡頓的修正

當日 Windows 的 Remote - SSH 日誌顯示，09:38 的 SSH 建立約 2 秒；
遠端 CPU／memory／I/O pressure 接近零、Git status 約 10 ms，
兩個 fileWatcher 已分別只有 93／96 個監看項目。

透過執行中 extension host 的 VS Code API 查到同一視窗有 521 個分頁，
其中 501 個是 `artifacts` 輸出。15 秒 CPU profile 顯示垃圾回收約
5.702 秒、閒置約 7.337 秒，另有分頁模型更新與 RPC 反序列化。

先保存完整分頁清單，再透過 `window.tabGroups.close` 關閉 496 個
位於 `artifacts/`、未修改、未釘選、非各群組目前顯示的分頁。
五個目前顯示的圖表、程式碼、對話與終端機均保留，分頁從 521 降至 25。
同一 PID 的後續 15 秒 profile，垃圾回收降為 0.0062 秒，閒置約 96.8%。
這是相鄰取樣的結果，並非每種互動延遲都改善相同比例。

本工作區已設定 `workbench.editor.limit.enabled: true`、`value: 80`、
`perEditorGroup: false`、`excludeDirty: true`，限制整個視窗的普通分頁數；
未儲存與釘選分頁受 VS Code 原生規則保護。重要長期圖表可使用 Pin。
此設定作用於分頁，不會刪除資料或改變訓練；既有 watcher/search 排除保持原樣。
設定經執行中 VS Code API 確認已載入，無須重新載入視窗。

遠端備份與 CPU profiles 位於
`/root/.local/state/vscode-performance/20260909/`，包含
`workspace-settings.before.json`、`tabs-324854-before-close-1788918216787124230.json`
與 `extensionhost-324854-{before,after-close}.cpuprofile`。
要撤回分頁上限，刪除本次新增的四個 `workbench.editor.limit.*` 設定即可，
避免覆寫日後其他設定。收起的分頁可由原檔案或備份中的 URI 重新開啟；
不建議一次恢復全部 496 個分頁。

另觀察到 `.NET` 安裝鎖重試及 Java 遷移套件啟動錯誤；本次未修改或移除
擴充套件。CPU profile 未將持續卡頓歸因於它們，應將啟動延遲另案評估。
