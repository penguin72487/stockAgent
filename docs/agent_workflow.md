# Agent 工作流程

這是本機工程工作的薄層入口。架構、資料、訓練與服務的責任仍由原本元件持有；
任務收據保存目標與操作證據，不能替代 source receipt、訓練 manifest 或部署驗收。

## 安裝與目前狀態

已安裝的工作區可直接查任務。僅在需要建立或修復 launcher 時使用安裝器。

```bash
bash scripts/install_agent_workflow.sh
stockagent-agent doctor
stockagent-agent status
```

安裝器只補缺少的 `tmux`、`ripgrep`、`jq`、`sqlite3` 系統工具；保留已有套件。
它建立 `/usr/local/bin/stockagent-agent` 指向本 checkout 的啟動腳本。
重跑不覆寫其他來源的同名啟動器。無 root／apt 的節點先用自己的套件管理器準備
工具，再執行 `--skip-packages --bin-dir PATH`。Python 一律由 `runtime_env.sh` 選定。

`status` 只讀本機 Git、工具路徑、systemd 程序狀態、既有公開快照的檔案 metadata、
本流程任務與 run 收據。它不查 provider API、不掃大型資料樹、不下載、不啟停服務。
需要全專案配置診斷時才執行 `status --architecture`，沿用
[`audit_project_architecture.py`](../scripts/audit_project_architecture.py)。
其中 `config_errors` 必須保留；狀態查詢成功不等於所有設定通過。

```bash
task_id=repair-example  # 換成本次任務 ID
stockagent-agent status | jq --arg id "$task_id" '{
  git: {head:.git.head, branch:.git.branch, dirty_count:(.git.dirty_paths|length)},
  tasks: [.tasks[] | select(.task_id == $id) | {task_id,state}],
  runs: [(.runs | map(select(.task_id == $id)) | sort_by(.queued_at_utc, .run_id)
          | .[-10:])[] | {run_id,name,state,exit_code}]
}'
stockagent-agent status --architecture --output artifacts/operations/agent-workflow/context.json
```

上例先篩本次任務，再取其最近十筆 run。新任務尚未建立時兩個清單會是空的。
需要服務狀態時另選相關服務。需要原目標或較早收據時，用 `task show`／`run-status`
定位原紀錄。摘要省略不表示已刪除紀錄或完成所有工作。

重複查詢已有私有索引的任務時，可用
`stockagent-agent status --brief --task-id "$task_id" --limit 10`。
先看 `observed_at_utc`、`age_seconds` 與 `selected_task`。這是快照，任務變更後
不會自動更新。需要最新狀態可直接用上方篩選，或以 `stockagent-agent index refresh`
更新索引。重試或完成前仍須核對原收據。

Git remote refs、遠端節點、載入的服務程式版本、來源 freshness／完整性仍需對應驗收。
快照檔案的 mtime 只表示檔案年齡；`active` 只表示程序活動。

跨主機回傳的 run 收據可與本機紀錄並存；`status` 會保留為
`foreign_unverified`，列出宣告的 host／checkout／結果與未驗證外地紀錄
數量，不查它的 PID／log 在本機是否存在，不冒充遠端即時觀察。
這些紀錄不阻塞無關本機 task 的 launcher；同 task／同名的未驗證紀錄
仍不能授權重試或完成。定點 `run-status`／`_execute`／`run-reconcile`
與收據寫入仍要求當前 host 和 checkout 完全一致。原收據不改寫，
格式損壞的本機紀錄也不因這個分類被略過。

## 每日技能與手冊稽核

penguin 的 `stockagent-prompt-audit.timer` 每天台灣時間 20:00 觸發。
若機器當時離線，計時器在恢復後補跑一次。手動可在 StockAgent 對話呼叫
`$check-prompt-audit`。兩種入口都依現行需求與可讀對話核對技能及操作手冊，
按證據修改、合併、新增或淘汰過時內容，保留前版和引用對照。

查下一次排程、上次執行及實際結果時，從專案根目錄執行：

```bash
systemctl list-timers stockagent-prompt-audit.timer --no-pager
journalctl -u stockagent-prompt-audit.service --no-pager -n 30
cat artifacts/prompt_audit/recurring/latest.md
```

排程服務在執行前寫入主機快照。若工作環境無法查詢 systemd，讀取
`artifacts/prompt_audit/recurring/timer-state.txt`，比對檔案時間、`LastTriggerUSec`
與本次啟動時間。手動啟動服務不一定更新計時器的上次觸發時間。快照缺失或過期時
將排程狀態列為待查。執行中的 `latest.md` 可能仍是上一輪摘要。

以摘要指向的當次報告核對完成時間、變更與驗收。每輪在 penguin 和目前訓練用的
Vastai1T 查核使用者與專案 `.codex` 主對話，按實例接續有效基線，跨機合併自訂技能。
未產生會話的節點記錄實際目錄與零檔數。連線失敗時保留前版、未同步清單與有效索引。

對話工具 `scripts/inventory_prompt_history.py` 與合併工具 `scripts/sync_codex_skills.py`
預設從訓練監控的 `live.json` 和 `status.json` 解析同一個 Vast 實例，使用已登錄的
SSH 設定、主機金鑰與備援路徑。核對 `summary.json` 的 `peer.instance_id` 及兩端
`nodes`，用該 ID 作為後續預覽與套用的 `--expect-instance`。套用時以
`--reviewed-plan` 指向本輪預覽目錄。實例或成員內容改變時，重查並重新預覽。
最後以接收端內容、權限、共同基線和零差異預覽驗收。

在同一個 Bash 工作階段，將 `audit` 設為本輪已完成對話盤點的私有目錄。
先確認兩端來源及候選審閱結果，再預覽。

```bash
source scripts/runtime_env.sh
instance=$(jq -er '.peer.instance_id' "${audit:?}/history/summary.json") &&
run_fintech_python scripts/sync_codex_skills.py \
  --expect-instance "$instance" --output "$audit/sync-plan"
```

檢查 `sync-plan/receipt.json` 的 changes、retirements 與 conflicts，對照
`before.json`。只有已審閱、有差異且無衝突時才執行第一條命令。零差異也執行最後的重驗。

```bash
run_fintech_python scripts/sync_codex_skills.py --apply \
  --expect-instance "${instance:?}" --reviewed-plan "${audit:?}/sync-plan" --output "$audit/sync-apply"
run_fintech_python scripts/sync_codex_skills.py \
  --expect-instance "${instance:?}" --output "${audit:?}/sync-recheck"
```

## 接手、執行與交付

多步任務以能接續為準。保留原任務 ID、有效版本、寫入責任、驗收證據與下一個可執行動作。
查單一任務時，`stockagent-agent task progress` 或原始收據可直接回答的部分不用重掃全機。
查跨主機狀態時另核對當前實例與時鐘。以下命令各自獨立，查詢不會授權建立、重啟或結束工作。

```bash
stockagent-agent task start repair-example \
  --objective '修正本次指定問題並通過相關驗收' \
  --next '定位共用責任入口及根因'
stockagent-agent task show repair-example
stockagent-agent task update repair-example --next '執行相關測試' --note '根因與修正範圍已定位'
```

在支援 `scripts/agent_task_progress.py` 的 checkout，接續長任務時可先用唯讀查詢。

```bash
stockagent-agent task progress "$task_id" --include-next --evidence 2 --paths
stockagent-agent task progress "$task_id" --if-known "$revision"
stockagent-agent task progress "$task_id" --expect "$revision" --verify
stockagent-agent task progress "$task_id" --verify --next-prompt | jq -r .next_prompt
```

第一次查詢取得 `revision`、下一步和最近的證據路徑。重查時可傳入上次回傳的
`revision`，未變更就省略明細。需要核對任務原文時用 `--verify`。
`--expect` 的版本不符會以狀態碼 3 結束，請重新讀取現況。查詢不啟動工作，
也不查背景執行或驗證收據內容。開始寫入前仍須核對收據、實際持有者與進度。

每次對話結尾提供可直接貼上的下一步 prompt。長任務可用 `--next-prompt`
依任務狀態產生草稿，再加上本輪已核對的成果與下一個驗收目標。草稿只引用
任務 ID 和版本，不轉貼自由文字或私有路徑。任務狀態變更時重新核對，保持
既有暫停與權限。搭配 `--if-known` 時，版本未變會連同明細省略草稿。
一般問題直接附上適合接續的提問，不必另外開任務。

若 `stockagent-agent task --help` 列出 `handoff`，可用
`stockagent-agent task handoff repair-example --refresh` 從本機任務收據建立或更新
交接摘要。後續省略 `--refresh` 可唯讀查詢。缺少或過期時先核對原收據再更新。
只有需要讀取私有下一步時才加 `--include-next`。交接摘要未查驗 run 或證據內容，
不能據此宣告完成。

需要固定設定時加 `--config configs/markets/EXACT.yaml`；收據保存檔案 SHA，
正式實驗仍以解析後設定、資料身分與 canonical manifest 為準。
任務的 objective 不會由 update 覆寫；下一步、理由和證據依序保存。
同 ID 再次 start 會拒絕，避免覆蓋未完成工作。`task list` 用於找回既有任務。

長命令選擇其中一個既有監督工具：

```bash
stockagent-agent run --name regression repair-example -- \
  run_fintech_python -m pytest -q -s test/test_runtime_env.py

stockagent-agent session repair-example
stockagent-agent run --backend tmux --name diagnostic repair-example -- \
  run_fintech_python -c 'print("bounded diagnostic")'

stockagent-agent run-status EXACT_RUN_ID
stockagent-agent logs EXACT_RUN_ID --tail 80
```

`run` 接受 argv，不經 shell 解讀；確實需要 shell 的命令請明確傳 `bash` 與既有腳本。
`run_fintech_python` 的首個 argv 會解析成當次已選定的 Python。
stdout／stderr 留在完整 log；實際 exit code、開始／結束時間、boot/PID/start time
留在原子寫入的收據。PID 重用或原 runner 消失會顯示 `interrupted`，不能推定成功。
同名 run 尚在執行或結果未知時拒絕再啟動；需要先核對程序與既有工作狀態。

2026-10-21 起，完成的命令另保存 `performance`：以 monotonic clock 記錄
child launch 至 wait 結束的耗時，以及已回收 child 的 CPU／block I/O 計數差。
它包含命令內的匯入與完整工作，排隊、最後收據落盤及脫離監督的 worker 另計；
失敗命令同樣保留耗時。舊 UTC 起迄只能作 wall-clock 估計，不能冒充這個計時契約。
跨下載、訓練、服務與儲存的可重測索引見
[工作流測速基準](workflow_speed_baselines_2026-10-21.md)。

如果 runner 中斷或未留下開始收據，先依原工作契約核對進度／checkpoint／來源。
保存核對結果後執行下列命令，再用同一 task 和 run 名稱啟動相容的恢復指令：

```bash
stockagent-agent run-reconcile EXACT_RUN_ID \
  --note '已核對原工作狀態，依收據從指定進度恢復' \
  --evidence artifacts/EXACT_RECOVERY_RECEIPT.json
```

核對入口會確認原 runner、child/session 和 supervisor 已結束，才允許同名重跑；
重跑前再次查程序狀態。原 run 保持 `interrupted`、不捏造 exit code 或成功狀態。
無法取得 tmux/systemd 證據時仍拒絕。排隊後若工作流程程式改變，命令不執行，
回傳 exit 78；重新確認版本後再啟動。

此入口適用會等待完成的前景命令。`manage_gpu_jobs.py start` 這類自行 detach 的
入口直接照原 GPU job 工作流程使用；不要把它包進短命 systemd unit，避免 manager
結束時 systemd 回收其背景子程序。GPU 指派、DDP、資料準備、resume、輸出目錄
仍由既有配置及訓練契約管理。

systemd run 使用本次開機的 transient unit、`Restart=no`，不自動重送有副作用的工作。
root 使用 system manager，其餘使用 user manager；user manager 的登入後存活與
linger 要依節點另驗。重開機後由 task/run 收據接手，依原來源／checkpoint 契約恢復。
常駐服務仍使用 repo 既有正式 unit／timer。

tmux 使用獨立 `stockagent-agent` socket 與帶 checkout 指紋的 session，準備
`work`、`logs`、`status` 三個 shell，不改使用者全域 tmux 設定。`session` 回傳 attach
指令；它會補回準備未完成的視窗。tmux 保留斷線後的程序與終端，主機／WSL
關閉後需另行恢復。Python shell 已 source 當前 checkout 的 runtime。

儲存傳輸端的重複診斷可使用本機獨立 SSH profile，從已登錄的 rclone policy 產生。
目前訓練節點與技能稽核的身分取自[訓練監控](#每日技能與手冊稽核)，兩者可分別換機。

```bash
source scripts/runtime_env.sh
run_fintech_python scripts/prepare_agent_ssh_profile.py
ssh -F /etc/stockagent/agent-ssh.conf stockagent-vast 'uname -s'
```

端點變更或重開機後重新 prepare；沿用 identity／known-hosts，連線閒置 60 秒後
關閉，不改全域 SSH 設定。Herdr 已可作為按需互動介面；目前 repo runtime
仍由 Bash 執行。zsh／mosh 的相容性、遠端 UDP 條件與完整實測見
[終端工具比較及使用方式](agent_terminal_tools_2026-10-07.md)。

通過驗收後以當次非空結果文件完成任務：

```bash
stockagent-agent task update repair-example --state complete \
  --next '本次範圍已交付' --evidence artifacts/EXACT_ACCEPTANCE.json
```

每個 run 名稱的最新結果須成功，或有下列已驗證的失敗處置；舊失敗收據保留。
完成時必須重新讀取非空證據，
記錄 SHA 與檔案 metadata，拒絕讀取途中變更的文件。超過 16 MiB 的大型 artifact
使用其小型 manifest／receipt 指向。這是工程任務的完成宣告；命令 exit 0 不替代
資料完整性、策略結果、訓練 artifact gate 或實際部署的驗收。

修正後的驗收用了不同 run 名稱，或候選正確被拒絕時，可追加明確的工程處置：

```bash
stockagent-agent task resolve-run repair-example ORIGINAL_FAILED_RUN \
  --outcome superseded --verified-by LATER_SUCCESSFUL_RUN \
  --note '修正原失敗原因，後續驗收已通過；原結果保留' \
  --evidence artifacts/EXACT_REPLACEMENT_ACCEPTANCE.json
```

`expected-rejection` 必須提供同 task 的後續成功診斷 run，以及綁定判準的 JSON：

```json
{
  "state": "accepted_expected_rejection",
  "task_id": "repair-example",
  "run_id": "ORIGINAL_FAILED_RUN",
  "verified_by": "LATER_SUCCESSFUL_DIAGNOSTIC_RUN",
  "criterion": "主鍵不一致時必須拒絕相容宣告；原 artifact 不升版"
}
```

處置僅追加至 active task，不能覆寫既有處置；原 run 的 failed、exit code 和 log
不變。處置綁定原 run／log、同 task 後續成功 run 及當次 evidence 的 SHA，結案
時重新校驗；任一變更或新的未處置失敗仍拒絕完成。queued、running、interrupted、
cancelled 或結果未知的 run 不能用此入口略過。這只解決工程任務的候選／替代關係，
不會清除來源缺口、SLO 失敗、研究不相容或正式部署的驗收要求。

## 修改隔離與資源

獨立實驗使用 Git worktree，記下 Git/config/source release 與獨立 output root。
新 worktree 不自動包含目前 dirty work，只帶入該任務需要的精確差異；資料沿用
既有 catalog／release 按需取用，避免複製整個資料樹。
啟動器辨認目前 StockAgent checkout；也可用 `STOCKAGENT_REPO_ROOT` 明確指定。
舊 checkout 若沒有本工作流程檔案會明確失敗，不能悄悄操作另一份 checkout。

獨立讀取可以並行；修改同一檔案、SQLite writer、GPU owner 與輸出目錄仍需協調。
沿用 `manage_gpu_jobs.py`、既有 provider limiter／鎖及 OCR owner，按量測設定並行數。
資源證據沿用 [`track_service_runtime_trends.py`](../scripts/track_service_runtime_trends.py)，
Dashboard 行為沿用 Chromium/CDP 稽核，Windows TEJ 沿用既有橋接與輸出核對。

需要查看長 Python 工作的實際 stack 時，本機另已安裝獨立 uv tool `py-spy 0.4.2`，
不加入 fintech／CUDA runtime。先從 run receipt 與當前程序核對真正的 Python worker
PID（shell child 可能仍只是 bash），再執行 `py-spy dump --pid PID --json` 保存 stack。
這個命令短暫暫停目標；本次完整回歸 dump 耗時 0.092 秒，確認正在執行 compiled
overnight 梯度測試。`--nonblocking` 的一次實測遇到讀取 thread/code object 的
`Bad address`，不把這種取樣失敗當作工作崩潰。重新安裝可用
`uv tool install py-spy==0.4.2`，並確認 uv tool bin 已在當前 PATH。
實際證據見 [架構續作報告](architecture_readiness_repair_2026-10-03.md)。

操作收據位於 `artifacts/operations/agent-workflow/`，由 repo 的既有 artifacts ignore
規則排除。收據目錄／檔案使用私人權限；不要把含私密 argv 的任務收據公開。
本機工具與流程的驗收見 [`agent_workflow_setup_2026-10-02.md`](agent_workflow_setup_2026-10-02.md)。
