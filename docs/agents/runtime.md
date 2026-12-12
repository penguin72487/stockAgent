# Runtime and verification

Use for environment, Windows supervision, test selection, or GPU job setup. Commands below are examples for the affected surface, not a requirement to run the full suite for documentation edits.

## Agent workflow

For multi-step implementation/operations, start with `stockagent-agent status`
and a task record. Update its next action and evidence at milestones; resume the
same task after interruption. Use `status --architecture` only when the task needs
the full configuration inventory. Read a task-relevant summary of status rather
than loading every task's Git baseline and run history into context; the filtered
example in the workflow document preserves access to the full records.
Small text edits do not require this setup.

The launcher sources the canonical runtime. Long foreground commands may use
its tmux/systemd supervision; GPU jobs, training acceptance, source receipts and
production services keep their existing owners. Run success alone does not prove
their acceptance. Installation, commands and recovery boundaries are documented
in [Agent workflow](../agent_workflow.md).

Optional terminal tools and the enrolled-endpoint SSH multiplexing profile are
documented in [Measured terminal tools](../agent_terminal_tools_2026-10-07.md).
The current runtime executes through Bash; interactive frontends keep the same
task/run receipts and formal service owners.

Vast training rescue has a Penguin preservation timer and a destination
Supervisor guardian, not another training executor. Its original runtime
capsule stays on guarded D; short SSH bootstrap keys expire/revoke, while
ongoing run-scoped control keys cannot execute shell commands. Old GPU loss is
not Stop proof; lease/generation fencing and strict target CUDA are separate
acceptance boundaries. See [Vast training rescue](../vast_training_rescue_2026-10-13.md).

The live, queue and history dashboard collectors can share the enrolled SSH
connection managed by [the observer transport unit](../../deploy/systemd/stockagent-training-observer-transport.service.in).
Its private client profile uses `ControlMaster no` and
`ControlPath /run/stockagent-training-observer-transport/connection`. An
enrolled Vast relay can use the same instance host key, and each observer
command checks the container ID. Check the remote job ID and the timestamps of
both the node sample and the trainer update when diagnosing a stale page.

The isolated cross-node engineering role is documented in
[Control workflow](../control_plane_workflow.md). Its PostgreSQL and Mamba Python role
are independent of acquisition, CUDA and intraday services. Penguin's registered
code-release verification now has its own canonical timer and exact-work claims;
boot readiness includes fresh semantic receipts and the last service outcome.

The DuckLake/Temporal role uses `scripts/run_lakehouse_control.sh` for the owner
namespace and private Mamba runtime. Its `exec_fintech_python` uses canonical
discovery and replaces the shell so systemd supervises Python. The worker wants
the server without a stop-propagating `Requires`/`After` chain; disconnects
reconnect/retry instead of cascading shutdown. Activities heartbeat every 10
seconds with a 60-second lease, and prepared publication/copy/retirement journals
survive interruption. Source replication and transport GC have independent
owners. Readiness requires fresh paired NAS guards, both running workflows and
loaded-code identity. Process crash acceptance does not prove physical cold
boot. See [measured recovery](../ducklake_temporal_replication_2026-10-05.md).
The one-shot catalog export observer uses its own hash-pinned Temporal 1.37
packages on the existing Python interpreter. Install them with
`scripts/install_lakehouse_services.py --catalog-observer-only --apply`.
This confines the short-lived native client shutdown fix to the read-only
observer. [Temporal 1.37 release notes](https://github.com/temporalio/sdk-python/releases/tag/1.37.0)
The hardened OpenBB observer builds its disposable shard-ownership SQLite
index in admitted tmpfs. The measured 7.5-million-task archive used 1.51 GiB.
The production index has a 4-GiB page limit, with E scratch available through
the original capacity guard. The catalog inputs and task database stay in
their original locations.
Runtime discovery
recognizes a venv's `pyvenv.cfg` before resolving its Python symlink to the base
interpreter, so an explicitly selected legacy role keeps its own dependency set.
New engineering roles use Miniforge/mamba declarations plus platform-specific
explicit locks; create fresh prefixes and retain native runtime before/after
proof. Setup and measured engine trials are in
[Technology trials](../architecture_technology_trials_2026-10-03.md).

## Workspace And Environment

Penguin's 2026-10-27 resource policy follows the user's explicit request to
finish work sooner without CPU, I/O or memory ceilings. The reusable systemd
drop-ins are
[`stockagent-unrestricted-service-resources.conf.in`](../../deploy/systemd/stockagent-unrestricted-service-resources.conf.in)
and
[`stockagent-unrestricted-slice-resources.conf.in`](../../deploy/systemd/stockagent-unrestricted-slice-resources.conf.in).
The local installation uses `stockagent-.service.d/zz-unrestricted-resources.conf`,
`stockagent-.slice.d/zz-unrestricted-resources.conf` and
`stockagent.slice.d/zz-unrestricted-resources.conf` below `/etc/systemd/system`;
the enrolled PostgreSQL 18 control instance has the equivalent named drop-in.
They reset CPU quota, memory high/max/swap max, task/CPU-set restrictions and
I/O bandwidth/IOPS limits. Earlier unit templates' finite budgets are historical
defaults overridden by this explicit local policy. Relative scheduler weights
are separate from ceilings. Reload systemd after installation and independently
read effective service **and ancestor** cgroup files; a file in the repository
does not prove adoption. See the measured scope, natural owner continuity and
remaining work in [the CPU/disk report](../cpu_disk_load_2026-10-25.md).

- Repo root contains `AGENTS.md`, `train.py` and `scripts/`; this file is under
  `docs/agents/`. Resolve the current checkout root, for example with
  `git rev-parse --show-toplevel`; its absolute path differs across machines.
- Preferred Python runtime is the `fintech` Conda/Mamba environment, whose absolute
  path differs across machines. Source `scripts/runtime_env.sh` and use
  `run_fintech_python`; `FINTECH_ENV_PATH` or `PYTHON_BIN` may override discovery.
- For a direct `.py` invocation whose resolved file is under this checkout's
  `scripts/`, the runtime puts this checkout first in the child `PYTHONPATH` while
  retaining caller entries. It resolves symlinks and remembers the checkout even
  after `cd`; it does not change the parent shell's `PYTHONPATH`. Module/`-c` invocations and
  scripts outside the checkout keep their existing import environment. The exec
  variant applies the same direct-script rule before replacing its shell.
- Do not assume `python` exists on PATH or hard-code one user's home directory.
  Run `run_fintech_python scripts/check_environment.py --require-cuda --strict` before expensive jobs.
- CUDA is expected for training. If CUDA is unavailable and `runner.require_cuda` is true, do not silently fall back to CPU.
- For vastai1T TW day-trade training performance work, the acceptance baseline is
  two-GPU DistributedDataParallel with the resolved formal global batch and a
  complete fold lifecycle. Single-GPU runs may diagnose correctness only. Treat
  epoch 1 as compiler warm-up; compare steady epoch 3+ maximum-rank wall time,
  and require the selected experiment's numerical/accounting and complete-artifact
  acceptance. Semantic-preserving changes retain their equality oracle; explicitly
  selected numerical/optimizer experiments follow
  [the performance contract](performance.md#numerical-and-optimizer-experiments).
- The 428-feature all-observed fold11 dataset with exact physical FIFO exceeded
  a 32 GiB card's workspace when its 14.72 GiB FP32 panel was kept on each
  GPU. The measured v4 experiment keeps train/eval panels in host memory;
  six consecutive two-GPU epochs used at most 18.8 GiB on GPU 0 and added no
  new Dynamo graphs after epoch 1, with identical v3 train/val/test scalars
  through epoch 5. This is a dataset/hardware observation, not a universal
  cache policy. See `docs/tw_public_all_observed_v8_ofat_fold11_data_contract.md`.
- Use `rg` / `rg --files` for search.
- Use `apply_patch` for manual file edits.
- Do not revert user changes or unrelated dirty files.
- Do not use destructive git commands such as `git reset --hard` or `git checkout --` unless the user explicitly asks.
- For the Windows public Caddy supervisor, verify the actual `wsl.exe` child
  exit code as well as gateway health.  On this host, a quoted distribution
  name inside `ProcessStartInfo.Arguments` returned `WSL_E_DISTRO_NOT_FOUND`
  even though the already-running gateway stayed healthy; use the validated
  unquoted safe-name path.  Measure child `StartTime` to `ExitTime` separately
  from the supervisor's polling/observation lag.  A warm WSL child success is
  not a Windows cold-boot recovery proof.

## Testing And Verification

Boot recovery uses the existing Windows S4U supervisor and named systemd owners.
The foreground WSL holder is independent of gateway dispatch; systemd services
alone do not keep WSL alive. After a supervisor relaunch, reuse the existing
holder only when its Windows owner, WSL executable, launch arguments and
process creation time match. This prevents a surviving holder from creating a
second long-lived client during the next scheduled start. Install bounded retry and the automatic observer
with `scripts/install_boot_recovery_policies.py`; current evidence and limits are
in [Boot recovery](../all_services_boot_recovery_2026-10-05.md).
For the boot observer, use `scripts/run_boot_recovery_audit.sh`: it runs the whole
check in PID 1's mount namespace. WSL interactive sessions may expose a different
DrvFs view; a check in another namespace cannot establish the caller's storage
readiness. The observer preserves market/source/settlement blockers and never
restarts or liquidates a trading process to manufacture a ready status.

`bash scripts/run_boot_recovery_audit.sh --service-health --windows --local-http --json`
inventories current WSL units, their triggers and printed diagnoses alongside
selected canonical business receipts and C/E/D capacity. `--runtime-only`
skips the installed unit-file and auxiliary schedule catalogs and reads extra
exit properties only for failed or named readiness owners. It does not reuse
cached install state. `--census PATH` reads a pre-existing capacity
census without traversing data directories. Empty or stale evidence, access-
restricted routes, and a stopped Wazuh distribution are distinct from observed
success. The check does not change units, start a stopped distribution, access
providers, send orders, or clean files; exit 75 indicates issues or missing
evidence. StockAgentData's distro state is separate from its E ext4 mount.

For provider E aliases after a reboot, compare PID 1's mount namespace before
treating an interactive C placeholder as missing source data. A late successful
parent mount must enqueue the original enabled FinMind collectors as well as
its retained child mounts: `Restart=on-failure` does not retry a start cancelled
by a failed mount dependency. Keep the original provider placement proof,
UUID, capacity and owner checks; never initialize a replacement queue in that
placeholder. See the [reboot and acquisition readback](../finmind_incremental_workspaces_2026-11-11.md).

Before systemd creates bind destinations for a model alias inside the E
workspace, require the enrolled E mount to finish. The model bytes can still
come from the fixed C service bundle. The Discord Gateway shares the trading
unit's enrolled read-only binding because both artifact maintenance and the
deadline observer enter the Gateway's mount namespace. A failed E mount must
keep its C-content guard and retry with backoff. A successful E mount requeues
the enabled alias readers. Start the priority minute alias before the whole-source boot handoff
to sequence acquisition of their shared lock. Exit 75 marks a temporary wait
and preserves the original journal.

Shell entrypoints that initialize WSL native I/O use
`ensure_enrolled_wsl_identity` from the existing runtime wrapper. Sourcing
`runtime_env.sh` selects Python but deliberately does not bootstrap Windows.
The registered daily/intraday/features/backfill entrypoint performs that explicit
initialization before its capacity gate, credentials or provider requests.
Missing enrollment defers with exit 75; capacity denial keeps its original code
and reserve. Never treat virtual ext4 headroom as physical backing admission.
Direct Python capacity admission can resolve the same existing authority
enrollment itself; it never guesses a default distribution.
The shared native byte adapter uses the existing absolute PowerShell executable
for both its empty-batch bridge probe and file launch. It must not depend on a
login Windows PATH; trusted socket/marker validation and per-call environment
isolation still precede every admitted operation.

Use focused tests after small changes, then broader tests when training/model/loss code changes.

For acceptance while other work edits tests or frontend assets, a frozen code
release alone is insufficient. The existing `service_code_release` probe owner
can freeze Git-visible test/public-asset roots with `freeze_probe_inputs` and
mount them read-only via `run_in_namespace(..., verification_inputs=receipt)`.
The capsule has an independent full-file fingerprint, is checked before/after
the probe, and is never added to native service mounts or model code identity.
Keep code and verification dependency closures compatible; a fixed capsule does
not excuse missing dependencies. `include_files=(...)` can select an explicit
Git-visible dependency closure within the declared roots when unrelated work
changes other tests. Include conftest/imported fixtures/assets actually used;
selected-member changes still reject capture. The mounted root has only those
members, so a missing dependency fails instead of reading the mutable tree.
See [the measured boundary and preserved
failures](../tw_opening_latency_stages_2026-10-14.md#round-21-驗收版本邊界與保留失敗).

Common commands:

```bash
source scripts/runtime_env.sh
run_fintech_python -m py_compile \
  stockagent/config.py \
  stockagent/training/trainer.py \
  stockagent/training/loss.py \
  stockagent/backtest/simulator.py

run_fintech_python -m pytest -q -s test
```

Known repo quirk:

- Prefer `run_fintech_python -m pytest -q -s test` for the formal test suite to
  keep collection scoped to the maintained test directory.

Model-specific tests:

```bash
source scripts/runtime_env.sh
run_fintech_python -m pytest -q -s \
  test/test_low_rank_market_transformer_portfolio.py \
  test/test_explainability_smoke.py
```

Loss/backtest consistency tests:

```bash
source scripts/runtime_env.sh
run_fintech_python -m pytest -q -s \
  test/test_backtest_tensor_consistency.py \
  test/test_pure_rank_loss.py
```
