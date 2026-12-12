# Vast.ai 新機模板：先驗機，再交付訓練工作

`StockAgent Worker Probe v1` 可用同一組啟動設定測試不同機器。它用官方預裝
PyTorch 做小型 CUDA 實算，先排除壞機或不相容的節點。**模板沒有正式訓練依賴、
資料、checkpoint 或帳號憑證，也不接管既有 Syncthing。**

## 第一次：儲存到 My Templates

在 penguin 的 StockAgent checkout 執行：

```bash
source scripts/runtime_env.sh
run_fintech_python deploy/vast/render_worker_template.py
```

複製輸出中的整段 Shell 腳本。到 [Vast Templates](https://cloud.vast.ai/templates/)
選 **New**，填下列欄位；不要沿用其他模板的安裝腳本或公開埠。

| 欄位 | 值 |
| --- | --- |
| Template Name | `StockAgent Worker Probe v1` |
| Image Path:Tag | `vastai/pytorch:2.11.0-cu128-cuda-12.9-mini-py312-2026-11-20` |
| Launch Mode | **SSH only**（Interactive shell server），可用時選 Direct SSH |
| On-start Script | 上一步輸出的完整腳本；不需 `PROVISIONING_SCRIPT` URL |
| Ports / Environment | 不新增埠或變數；SSH 由 Vast 設定，不開 Jupyter 或 Syncthing GUI |
| Visibility | **Private** |

點 **Create** 即可儲存，不必租機。SSH 公鑰在 Vast 的 Keys 管理，或綁到指定
實例；私鑰留在 penguin／你的 SSH client。不要把 `.env`、API token、SSH 私鑰或
Syncthing 憑證貼進模板。參見 [Vast 建立模板](https://docs.vast.ai/guides/templates/creating-templates)、
[啟動欄位](https://docs.vast.ai/guides/templates/template-settings)及
[SSH 連線](https://docs.vast.ai/guides/instances/connect/ssh)。

### 選機與容量

- 此 profile 是 **Linux x86-64**。映像的 toolkit 是 12.9，PyTorch wheel 是
  cu128；選 GPU 支援此 wheel、host driver 支援該映像與任務 runtime 的機器。
  RTX 50 系列可用 Blackwell 支援的 cu128 wheel；此證明不延伸到原訓練的 CUDA
  13 或其他 native extensions。見 [PyTorch](https://pytorch.org/blog/pytorch-2-7/)及
  [NVIDIA driver 對應表](https://docs.nvidia.com/cuda/archive/12.9.1/cuda-toolkit-release-notes/index.html#cuda-driver)。
- 單純驗機用預設 1 張與 1 GiB **剩餘**空間底線；腳本會另外核對供應商配置及
  `nvidia-smi` 能看到的 GPU 數，不把少卡當單卡成功。正式任務要按配置選 GPU
  數、VRAM、磁碟與 RAM。磁碟估算包含已展開的映像／runtime、資料、重建工作集、
  輸出、暫存與原流程的預留量；不能從 1 GiB 的 smoke gate 推斷能搬工作。
  例如需 2 張、128 GiB 剩餘空間的模板候選可以這樣產生；這不是所有任務的固定規格：

  ```bash
  run_fintech_python deploy/vast/render_worker_template.py --min-gpus 2 --min-free-gib 128
  ```

- 映像有日期標籤，不使用 `latest` 或 Automatic；所選 [registry tag metadata](https://hub.docker.com/v2/repositories/vastai/pytorch/tags/2.11.0-cu128-cuda-12.9-mini-py312-2026-11-20)
  中的 amd64 manifest digest 記在 [模板設定](../deploy/vast/worker-template.json)及
  渲染腳本的註解。這是 registry 核對紀錄，不表示 Vast 的 tag 欄位強制採用 digest。
  重要換機前核對當前 tag/子 manifest；有差異不原地覆寫已保存的模板版本。
  冷機仍可能拉取約 6.48 GB（AMD64 壓縮映像）；測量時區分 host 已快取和首次下載。

將同一段腳本另存為本機 `.sh`（不放進 Git），可用渲染器的 `--output NEW_PATH`，
已存在的目標不會覆寫。不要直接貼尚有 `@...@` 佔位符的 `.sh.in`。

## 每次：新機確認與測試

1. 從 My Templates 選已儲存的版本，由你選機與租用。等容器啟動，使用該筆
   實例頁提供的 SSH 主機、使用者與 port；不用沿用舊機 IP。以可信管道核對這一台
   的 SSH host key，再接收，主機金鑰不符時停下。只驗機不用 `-L 8080`。
2. 看啟動輸出中的 `[stockagent-vast] probe log:`，或登入後查：

   ```bash
   ls -lt /var/lib/stockagent-vast-worker/preflight.*.log
   ```

   讀這次啟動／測試的指定 log，確認 JSON 的 `state` 是 `image_compute_passed`、
   `cuda.cuda_compute_verified` 是 `true`、主機與時間對得上，且該次 probe `exit=0`。
   舊的成功 log、Instance `Running`、SSH 成功、NVML 列卡都不等於本次通過。
   自動 hook 會留下逐次紀錄，probe 失敗不要求 Vast 停掉 SSH 來阻斷排障。
3. 若啟動沒跑到腳本，或要重新驗機：在 **penguin** 以已核對的 SSH endpoint
   及主機金鑰，將同一腳本送到選定的新機執行。此命令不傳資料或安裝套件；
   `--check` 回傳 probe 的失敗碼，無效或逾時不可進到交付：

   ```bash
   (
     set -o pipefail
     source scripts/runtime_env.sh
     run_fintech_python deploy/vast/render_worker_template.py --min-gpus 2 |
       ssh -T -o BatchMode=yes -o StrictHostKeyChecking=yes -p SSH_PORT SSH_USER@SSH_HOST 'bash -s -- --check'
   )
   ```

   以此次使用的 identity 選項（例如 `-i ~/.ssh/KEY -o IdentitiesOnly=yes`）連線；
   不要在未知主機上停用 host-key 檢查。上例的 `2` 按所租／所選任務修改。
   `CONTAINER_ID` 在 SSH 環境若未提供會出現 unknown/null，不拿舊 log 補造身分。

probe 的 CUDA 檢查使用原 `check_environment.py` 的相同函式，對每張 CUDA 卡
配置、執行 kernel、同步並核對結果。另檢查 `/workspace` 所在檔案系統剩餘空間，
不證明是永久卷或全路徑容量足夠。單次實算只接受**這個映像當下可算**，沒有驗
長時間穩定性、NCCL 跨卡通訊或完整訓練環境。選定新測試機後再分開跑持續負載，
記錄實際時間、GPU 錯誤與計算中斷，不自動啟動正式任務。

若 Vast 在 `runc`／NVIDIA `prestart hook` 就出現 NVML `unknown error`，
這個腳本還沒機會執行。保留錯誤、instance ID，請 host／Vast 查 GPU、driver
及容器 GPU 注入；不要靠重建金鑰、裝宿主機 driver、CPU fallback 或 Destroy
假裝已解決。見 [NVIDIA Toolkit 排障](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/troubleshooting.html#containers-losing-access-to-gpus-with-error-failed-to-initialize-nvml-unknown-error)。

## 通過後：只交付本次工作需要的內容

- **只測新機：** 不交付正式資料或 optimizer checkpoint。可先核對空閒卡，再做
  有界、獨立的雙卡或長時間計算驗證；正式 launcher 不接到 On-start。
- **新訓練：** 依 [固定程式／runtime 發布](packaging_and_runtime_releases.md)
  交付經驗證的 code release、config 與角色環境。當次資料依[按需取用契約](packed_dataset_storage.md)
  固定 release；既有 index-only/SFTP owner 保持不變，新節點另外登錄，
  不複製 Syncthing 身分。完成登錄後，在遠端固定程式根使用
  `bash scripts/run_data_cache.sh use DATASET --snapshot-id EXACT_RELEASE_ID --ttl-days 7`。
  只交付本次需要且獲准上傳的來源；Panel、tensor 與 cache 由[原建置入口](remote_build_workflow.md)
  在當期遠端生成。正式啟動前在選定的 training runtime 再跑：

  ```bash
  source scripts/runtime_env.sh
  run_fintech_python scripts/check_environment.py --require-cuda --strict \
    --minimum-cuda-devices N --expected-runtime-lock /path/to/selected-runtime-lock.json
  ```

- **既有訓練續跑：** 沿[救援流程](vast_training_rescue_2026-10-13.md)固定原 code、
  runtime、來源與 optimizer checkpoint，再登錄你選的目的地並確認舊 worker 的
  停止／fence。Probe PyTorch 不取代原 runtime；新機推進 checkpoint 且回傳後
  才算續跑完成。不要用 `package_for_vast.sh` 把整份工作目錄、舊 cache 或環境
  憑證重新複製；也不要把模板當作可跨主機的磁碟快照。

這版省掉**驗機時**重打包 Python、傳工作目錄與手動逐項核對。真正遷移時間另外
測「映像拉取／首次 SSH、探測、精確傳輸、重建、第一個新 checkpoint 回存」，不能
用本機渲染或模擬測試的時間當作 Vast 換機耗時。
