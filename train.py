from __future__ import annotations

import argparse
import atexit
import inspect
import json
import os
import random
import signal
import subprocess
import sys
import time
from contextlib import ExitStack, contextmanager
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Mapping, Sequence

import numpy as np

# Set allocator policy before torch can initialize CUDA. Expandable segments
# reduce fragmentation across compiled DDP train/eval phases.
if "PYTORCH_CUDA_ALLOC_CONF" not in os.environ:
    os.environ["PYTORCH_CUDA_ALLOC_CONF"] = os.environ.get("PYTORCH_ALLOC_CONF", "expandable_segments:True")
os.environ.setdefault("PYTORCH_ALLOC_CONF", os.environ["PYTORCH_CUDA_ALLOC_CONF"])
import torch

from stockagent.config import external_panel_data_kwargs, load_config
from stockagent.runtime_env import normalize_cuda_env


def _attach_configured_stock_context_futures_panel(panel, config):
    """Use the same receipt-bound account attachment for every train entry."""
    if config.trading.tw_futures_account_calendar_contract is None:
        from stockagent.data.tw_stock_context_futures_portfolio import (
            attach_configured_stock_context_futures_portfolio,
        )
        return attach_configured_stock_context_futures_portfolio(panel, config)

    from stockagent.data.panel import slice_panel_start, slice_panel_end
    from stockagent.data.tw_futures_account_attachment import attach_configured_futures_account_calendar
    from stockagent.data.tw_futures_decision_clock import clock_contract_from_manifest

    clock_path = Path(config.trading.tw_futures_portfolio_entry_clock_path)
    clock = json.loads(clock_path.with_name("manifest.json").read_text())
    clock_contract_from_manifest(clock, config.trading.tw_futures_portfolio_decision_time)
    panel = slice_panel_end(panel, clock["end_date"])
    source_panel = panel
    panel = slice_panel_start(panel, clock["start_date"])
    feature_contract = getattr(config.trading, "tw_futures_feature_history_contract", None)
    if feature_contract is not None:
        from dataclasses import replace
        from stockagent.data.futures_feature_history import CONTRACT, bind_futures_feature_history
        from stockagent.training.dataset import execution_feature_lag

        if feature_contract != CONTRACT:
            raise ValueError("unsupported futures feature history contract")
        history = bind_futures_feature_history(
            source_panel, panel, lookback=config.training.lookback,
            feature_lag=execution_feature_lag(config.trading.execution_mode),
        )
        panel = replace(panel, feature_history=history)
        first_end = history.prefix_rows - execution_feature_lag(config.trading.execution_mode)
        first_start = first_end - int(config.training.lookback) + 1
        print(
            f"[futures-feature-history] prefix_sessions={history.prefix_rows}; "
            f"first_decision={panel.dates[0]}; "
            f"first_window={history.dates[first_start]}..{history.dates[first_end]}; "
            f"decision_sessions={len(panel.dates)}",
            flush=True,
        )
    if prepared_root := os.environ.get("STOCKAGENT_DATED_FUTURES_SNAPSHOT"):
        from stockagent.data.tw_futures_account_snapshot import attach_futures_account_snapshot

        try:
            cached = attach_futures_account_snapshot(
                panel, config, Path(prepared_root), os.environ["STOCKAGENT_DATED_FUTURES_SNAPSHOT_SHA256"],
            )
        except (OSError, ValueError, KeyError, TypeError) as exc:
            print(f"[futures-account] prepared arrays rejected; rebuilding from checked sources ({exc})",
                  flush=True)
        else:
            print(f"[futures-account] verified prepared arrays: {prepared_root}", flush=True)
            return cached
    return attach_configured_futures_account_calendar(panel, config)


# Every subprocess started by the training entrypoint is placed in its own
# session.  This process remains the one terminal-facing supervisor and owns
# the exact invocation tree until every rank/compiler/helper has exited. Without
# this boundary, KeyboardInterrupt can unwind a subprocess.run() caller while
# torchrun or an Inductor worker is still draining in the shared terminal
# process group.
_ACTIVE_CHILD_PROCESS: subprocess.Popen[object] | None = None
_ACTIVE_CHILD_SHUTTING_DOWN = False
_TERMINATION_SIGNAL: int | None = None
_ACTIVE_OUTPUT_DIR: Path | None = None
_MATERIALIZED_DATASET_HOLDS: dict[Path, int] = {}


def _release_materialized_dataset_holds() -> None:
    """Release persistent cache references owned by this launcher."""

    for target, descriptor in list(_MATERIALIZED_DATASET_HOLDS.items()):
        try:
            os.close(descriptor)
        except OSError:
            pass
        _MATERIALIZED_DATASET_HOLDS.pop(target, None)


atexit.register(_release_materialized_dataset_holds)


def _child_shutdown_timeout(name: str, default: float) -> float:
    raw = os.environ.get(name, str(default))
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a non-negative number") from exc
    if value < 0.0:
        raise ValueError(f"{name} must be a non-negative number")
    return value


def _child_process_group_exists(process: subprocess.Popen[object]) -> bool:
    try:
        os.killpg(process.pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # A group created by this process should remain signalable.  Fail
        # closed if an unusual runtime changes credentials underneath us.
        return True
    return True


def _owned_child_process_ids(process: subprocess.Popen[object]) -> set[int]:
    """Find descendants by the per-invocation run id inherited through exec."""

    result = set()
    if process.poll() is None:
        result.add(int(process.pid))
    run_id = os.environ.get("STOCKAGENT_RUN_ID")
    if not run_id:
        return result
    marker = f"STOCKAGENT_RUN_ID={run_id}".encode()
    # Nested supervisors intentionally inherit the same invocation id.  Never
    # signal an ancestor that happens to carry it: doing so could bounce a
    # child's Ctrl+C back into the terminal-facing parent process group.
    ancestors = set()
    ancestor = os.getppid()
    while ancestor > 1 and ancestor not in ancestors:
        ancestors.add(ancestor)
        try:
            stat_fields = (Path("/proc") / str(ancestor) / "stat").read_text(
                encoding="utf-8"
            ).rsplit(")", 1)[1].split()
            ancestor = int(stat_fields[1])
        except (OSError, ValueError, IndexError):
            break
    proc_root = Path("/proc")
    try:
        entries = tuple(proc_root.iterdir())
    except OSError:
        return result
    for entry in entries:
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid == os.getpid() or pid in ancestors:
            continue
        try:
            environment = (entry / "environ").read_bytes().split(b"\0")
        except OSError:
            continue
        if marker in environment:
            result.add(pid)
    return result


def _owned_child_tree_exists(process: subprocess.Popen[object]) -> bool:
    return bool(_owned_child_process_ids(process)) or _child_process_group_exists(
        process
    )


def _signal_owned_child_tree(
    process: subprocess.Popen[object], signum: int
) -> None:
    """Signal torchrun plus rank/compiler groups carrying this run identity."""

    own_group = os.getpgrp()
    groups = {int(process.pid)}
    individual = set()
    for pid in _owned_child_process_ids(process):
        try:
            group = os.getpgid(pid)
        except ProcessLookupError:
            continue
        if group == own_group:
            individual.add(pid)
        else:
            groups.add(group)
    for group in sorted(groups):
        try:
            os.killpg(group, int(signum))
        except ProcessLookupError:
            continue
    for pid in sorted(individual):
        try:
            os.kill(pid, int(signum))
        except ProcessLookupError:
            continue


def _wait_owned_child_tree(
    process: subprocess.Popen[object], timeout: float
) -> bool:
    deadline = time.monotonic() + max(0.0, float(timeout))
    while _owned_child_tree_exists(process):
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.05)
    # Reap the direct launcher even if its /proc entry vanished from the run-id
    # scan first. Popen.wait is immediate after poll reports completion.
    try:
        process.wait(timeout=0.0)
    except subprocess.TimeoutExpired:
        return False
    return True


def _reap_owned_child_tree(
    process: subprocess.Popen[object], *, initial_signal: int
) -> None:
    """Bounded INT -> TERM -> KILL shutdown for one exact invocation tree."""

    global _ACTIVE_CHILD_SHUTTING_DOWN
    _ACTIVE_CHILD_SHUTTING_DOWN = True
    stages = (
        (
            int(initial_signal),
            _child_shutdown_timeout(
                "STOCKAGENT_CHILD_SHUTDOWN_GRACE_SECONDS", 15.0
            ),
        ),
        (
            signal.SIGTERM,
            _child_shutdown_timeout(
                "STOCKAGENT_CHILD_SHUTDOWN_TERM_SECONDS", 5.0
            ),
        ),
    )
    try:
        for signum, timeout in stages:
            if not _owned_child_tree_exists(process):
                break
            _signal_owned_child_tree(process, signum)
            if _wait_owned_child_tree(process, timeout):
                break
        if _owned_child_tree_exists(process):
            print(
                "[runtime] child process tree did not drain; sending SIGKILL "
                f"root_pid={process.pid}",
                flush=True,
            )
            _signal_owned_child_tree(process, signal.SIGKILL)
        if not _wait_owned_child_tree(process, 5.0):
            # The session was already killed.  A remaining un-reapable leader
            # is a kernel/provider fault and must stay visible to the caller.
            raise RuntimeError(
                "owned training process tree could not be reaped: "
                f"root_pid={process.pid} remaining="
                f"{sorted(_owned_child_process_ids(process))}"
            )
    finally:
        _ACTIVE_CHILD_SHUTTING_DOWN = False


def _run_managed_subprocess(
    command: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    cwd: str | Path | None = None,
) -> subprocess.CompletedProcess[object]:
    """Run and completely reap one isolated training process tree."""

    global _ACTIVE_CHILD_PROCESS, _TERMINATION_SIGNAL
    if _ACTIVE_CHILD_PROCESS is not None:
        raise RuntimeError("only one managed training child may run at a time")
    process: subprocess.Popen[object] = subprocess.Popen(
        list(command),
        env=None if env is None else dict(env),
        cwd=cwd,
        start_new_session=True,
    )
    _ACTIVE_CHILD_PROCESS = process
    try:
        returncode = process.wait()
        # A launcher is not complete while any descendant in its owned session
        # remains alive.  This catches helpers that outlive a successful or
        # failed torchrun leader without touching unrelated machine jobs.
        if _owned_child_tree_exists(process):
            _reap_owned_child_tree(process, initial_signal=signal.SIGTERM)
        return subprocess.CompletedProcess(list(command), returncode)
    except BaseException:
        requested = _TERMINATION_SIGNAL
        if _owned_child_tree_exists(process):
            _reap_owned_child_tree(
                process,
                initial_signal=(signal.SIGINT if requested is None else requested),
            )
        if requested is not None:
            _mark_active_training_interrupted(requested)
        raise
    finally:
        _ACTIVE_CHILD_PROCESS = None
        _TERMINATION_SIGNAL = None


def _mark_active_training_interrupted(signum: int) -> None:
    """Replace a stale running receipt after the owned process tree is gone."""

    root = _ACTIVE_OUTPUT_DIR
    if root is None:
        return
    path = root / "progress.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict) or payload.get("state") != "running":
            return
        payload["state"] = "failed"
        payload["phase"] = "failed"
        payload["message"] = "training interrupted; safe to resume"
        payload["failure"] = {
            "type": "KeyboardInterrupt" if int(signum) == signal.SIGINT else "TerminationSignal",
            "message": f"received signal {int(signum)}; owned child process tree reaped",
        }
        payload["interrupted"] = True
        payload["updated_at"] = datetime.now(timezone.utc).isoformat()
        temporary = path.with_name(f".{path.name}.interrupt-{os.getpid()}.tmp")
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, ensure_ascii=False)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except (OSError, ValueError, TypeError):
        # Signal cleanup must never hide the original exit status.  A child
        # that reached its lifecycle handler already wrote the richer receipt.
        return


class _StartupTimingRecorder:
    """Record the launcher-to-trainer critical path on rank 0.

    The root monotonic timestamp is inherited through the torchrun relaunch, so
    DDP launcher/process startup is visible instead of disappearing at exec().
    Records are buffered until the configured output directory is known.
    """

    def __init__(self) -> None:
        process_started_ns = time.monotonic_ns()
        root_started_raw = os.environ.get("STOCKAGENT_ROOT_LAUNCH_MONOTONIC_NS")
        if root_started_raw is None:
            root_started_ns = process_started_ns
            os.environ["STOCKAGENT_ROOT_LAUNCH_MONOTONIC_NS"] = str(root_started_ns)
            os.environ.setdefault(
                "STOCKAGENT_RUN_ID",
                f"{int(time.time())}-{os.getpid()}",
            )
        else:
            try:
                root_started_ns = int(root_started_raw)
            except ValueError:
                root_started_ns = process_started_ns
        self.root_started_ns = root_started_ns
        self.previous_ns = process_started_ns
        self.path: Path | None = None
        self.pending: list[dict[str, object]] = []
        if process_started_ns > root_started_ns:
            self._record(
                "ddp_launcher_and_child_process_start",
                elapsed_s=(process_started_ns - root_started_ns) / 1e9,
                cumulative_s=(process_started_ns - root_started_ns) / 1e9,
            )

    @staticmethod
    def _is_rank0() -> bool:
        return int(os.environ.get("RANK", "0")) == 0

    def _record(
        self,
        stage: str,
        *,
        elapsed_s: float,
        cumulative_s: float,
        **details: object,
    ) -> None:
        payload: dict[str, object] = {
            "run_id": os.environ.get("STOCKAGENT_RUN_ID", "unknown"),
            "stage": str(stage),
            "elapsed_s": float(elapsed_s),
            "cumulative_s": float(cumulative_s),
            "rank": int(os.environ.get("RANK", "0")),
            "world_size": int(os.environ.get("WORLD_SIZE", "1")),
            **details,
        }
        if self.path is None:
            self.pending.append(payload)
            return
        self._write(payload)

    def _write(self, payload: Mapping[str, object]) -> None:
        if not self._is_rank0() or self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(dict(payload), ensure_ascii=False, default=str) + "\n")
        print(
            f"[startup timing] stage={payload['stage']} "
            f"elapsed={float(payload['elapsed_s']):.3f}s "
            f"cumulative={float(payload['cumulative_s']):.3f}s",
            flush=True,
        )

    def bind(self, path: Path) -> None:
        self.path = path
        pending, self.pending = self.pending, []
        for payload in pending:
            self._write(payload)

    def checkpoint(self, stage: str, **details: object) -> float:
        now_ns = time.monotonic_ns()
        elapsed_s = (now_ns - self.previous_ns) / 1e9
        cumulative_s = (now_ns - self.root_started_ns) / 1e9
        self.previous_ns = now_ns
        self._record(
            stage,
            elapsed_s=elapsed_s,
            cumulative_s=cumulative_s,
            **details,
        )
        return elapsed_s


def _normalize_multi_gpu_strategy(value: object) -> str:
    strategy = str(value or "auto").strip().lower().replace("-", "_")
    aliases = {
        "": "none",
        "0": "none",
        "false": "none",
        "off": "none",
        "no": "none",
        "single": "none",
        "single_gpu": "none",
        "ddp": "distributed_data_parallel",
        "distributed": "distributed_data_parallel",
        "torch_ddp": "distributed_data_parallel",
    }
    return aliases.get(strategy, strategy)


def _resolve_multi_gpu_strategy(value: object) -> str:
    """Resolve auto from the GPUs made visible by the process launcher."""
    strategy = _normalize_multi_gpu_strategy(value)
    if strategy == "auto":
        return "distributed_data_parallel" if torch.cuda.device_count() > 1 else "none"
    return strategy


def _maybe_relaunch_for_ddp(config, args: argparse.Namespace) -> None:
    # One inference account replay and artifact publisher, regardless of training DDP.
    mode = getattr(args, "mode", None) or getattr(config.runner, "mode", "train")
    if mode == "infer":
        return
    strategy = _resolve_multi_gpu_strategy(getattr(config.training, "multi_gpu_strategy", "auto"))
    if args.multi_gpu_strategy is not None:
        strategy = _resolve_multi_gpu_strategy(args.multi_gpu_strategy)
    if strategy != "distributed_data_parallel":
        return
    isolate_train_folds = (
        args.isolate_train_folds
        if args.isolate_train_folds is not None
        else bool(getattr(config.runner, "isolate_train_folds", False))
    )
    # Keep the orchestration parent outside torchrun.  It launches one fresh
    # child per fold, and each child receives --no-isolate-train-folds so this
    # same function relaunches that child under within-fold DDP.  Starting the
    # outer process under torchrun would make two rank parents race to launch
    # children while also retaining CUDA contexts across fold boundaries.
    if (
        isolate_train_folds
        and os.environ.get(_FOLD_ISOLATION_CHILD_ENV) != "1"
        and int(os.environ.get("WORLD_SIZE", "1")) == 1
    ):
        return
    if int(os.environ.get("WORLD_SIZE", "1")) > 1 or os.environ.get("STOCKAGENT_DDP_LAUNCHED") == "1":
        return
    if not torch.cuda.is_available():
        raise RuntimeError("training.multi_gpu_strategy=distributed_data_parallel requires CUDA")

    visible_count = int(torch.cuda.device_count())
    device_ids = list(range(visible_count))
    if len(device_ids) < 2:
        raise RuntimeError(
            "training.multi_gpu_strategy=distributed_data_parallel needs at least two visible CUDA devices; "
            f"resolved device_ids={device_ids}, cuda_device_count={visible_count}"
        )

    env = os.environ.copy()
    env["STOCKAGENT_DDP_LAUNCHED"] = "1"
    env.setdefault("CUDA_VISIBLE_DEVICES", ",".join(str(device_id) for device_id in device_ids))
    world_size = len(device_ids)
    configured_cpu_threads = _resolve_cpu_thread_count(
        args.cpu_threads if args.cpu_threads is not None else getattr(config.environment, "cpu_threads", None)
    )
    resolved_cpu_threads = _resolve_process_thread_count(
        configured_cpu_threads,
        inherited_names=("STOCKAGENT_CPU_THREADS", "OMP_NUM_THREADS"),
        local_world_size=world_size,
        environ=env,
    )
    env["STOCKAGENT_CPU_THREADS"] = str(resolved_cpu_threads)
    configured_compile_threads = _resolve_cpu_thread_count(
        args.torch_compile_threads
        if args.torch_compile_threads is not None
        else getattr(config.environment, "torch_compile_threads", None)
    )
    resolved_compile_threads = _resolve_process_thread_count(
        configured_compile_threads,
        inherited_names=(
            "STOCKAGENT_TORCH_COMPILE_THREADS",
            "TORCHINDUCTOR_COMPILE_THREADS",
        ),
        local_world_size=world_size,
        environ=env,
        fallback=resolved_cpu_threads,
    )
    env["STOCKAGENT_TORCH_COMPILE_THREADS"] = str(resolved_compile_threads)
    for env_name in (
        "OMP_NUM_THREADS",
        "MKL_NUM_THREADS",
        "OPENBLAS_NUM_THREADS",
        "NUMEXPR_NUM_THREADS",
    ):
        env[env_name] = str(resolved_cpu_threads)
    # Panel loading parallelizes across symbol files via panel_load_workers.
    # Keep Polars/Rayon inner pools small unless explicitly overridden, otherwise
    # DDP can multiply into workers * inner_threads * ranks.
    polars_threads = env.get("STOCKAGENT_POLARS_THREADS", "1")
    env["POLARS_MAX_THREADS"] = polars_threads
    env["RAYON_NUM_THREADS"] = polars_threads
    env["TORCHINDUCTOR_COMPILE_THREADS"] = str(resolved_compile_threads)

    cmd = [
        sys.executable,
        "-m",
        "torch.distributed.run",
        "--standalone",
        "--nproc_per_node",
        str(world_size),
        *sys.argv,
    ]
    print(
        "[ddp] relaunching under torchrun "
        f"world_size={world_size} device_ids={device_ids} "
        f"cmd={' '.join(cmd)}",
        flush=True,
    )
    completed = _run_managed_subprocess(cmd, env=env)
    raise SystemExit(int(completed.returncode))


def _resolve_cpu_thread_count(raw: object | None) -> int | None:
    if raw is None:
        return None
    value = str(raw).strip().lower()
    if value in {"", "0", "auto", "none", "off", "false"}:
        return None
    threads = int(value)
    if threads < 1:
        raise ValueError(f"CPU thread count must be >= 1, got {threads}")
    return threads


def _available_cpu_count() -> int:
    """Return this process's affinity-aware CPU capacity."""
    get_affinity = getattr(os, "sched_getaffinity", None)
    if callable(get_affinity):
        try:
            return max(1, len(get_affinity(0)))
        except (OSError, TypeError):
            pass
    return max(1, int(os.cpu_count() or 1))


def _local_world_size(active_strategy: str | None = None) -> int:
    if active_strategy is not None and active_strategy != "distributed_data_parallel":
        return 1
    raw = os.environ.get("LOCAL_WORLD_SIZE", os.environ.get("WORLD_SIZE", "1"))
    try:
        return max(1, int(raw))
    except (TypeError, ValueError):
        return 1


def _parse_cpu_affinity(value: str) -> set[int]:
    cpus: set[int] = set()
    for token in str(value).split(","):
        part = token.strip()
        if not part:
            continue
        if "-" in part:
            first_text, last_text = part.split("-", 1)
            first, last = int(first_text), int(last_text)
            if first < 0 or last < first:
                raise ValueError(f"invalid CPU affinity range: {part!r}")
            cpus.update(range(first, last + 1))
        else:
            cpu = int(part)
            if cpu < 0:
                raise ValueError(f"invalid CPU affinity index: {part!r}")
            cpus.add(cpu)
    if not cpus:
        raise ValueError("CPU affinity set must not be empty")
    return cpus


def _configure_local_rank_cpu_affinity(active_strategy: str) -> None:
    """Optionally bind each local DDP rank to its GPU-adjacent CPU set.

    The semicolon-separated environment contract keeps topology-specific CPU
    numbers out of portable market configs.  Example for two local ranks:
    ``STOCKAGENT_DDP_CPU_AFFINITY='0-15;16-31'``.
    """

    raw = os.environ.get("STOCKAGENT_DDP_CPU_AFFINITY", "").strip()
    if not raw or active_strategy != "distributed_data_parallel":
        return
    local_rank_text = os.environ.get("LOCAL_RANK")
    if local_rank_text is None:
        return
    local_rank = int(local_rank_text)
    rank_specs = [part.strip() for part in raw.split(";")]
    local_world_size = _local_world_size(active_strategy)
    if len(rank_specs) != local_world_size:
        raise ValueError(
            "STOCKAGENT_DDP_CPU_AFFINITY must contain one CPU set per local rank: "
            f"sets={len(rank_specs)} local_world_size={local_world_size}"
        )
    if local_rank < 0 or local_rank >= len(rank_specs):
        raise ValueError(
            f"LOCAL_RANK={local_rank} has no configured CPU affinity set"
        )
    requested = _parse_cpu_affinity(rank_specs[local_rank])
    available = set(os.sched_getaffinity(0))
    unavailable = sorted(requested - available)
    if unavailable:
        raise ValueError(
            "DDP CPU affinity requests unavailable CPUs: "
            + ",".join(str(cpu) for cpu in unavailable)
        )
    os.sched_setaffinity(0, requested)
    print(
        "[runtime] ddp_cpu_affinity "
        f"local_rank={local_rank} cpus={rank_specs[local_rank]} "
        f"count={len(requested)}",
        flush=True,
    )


def _resolve_process_thread_count(
    configured_total: int | None,
    *,
    inherited_names: Sequence[str],
    local_world_size: int,
    environ: Mapping[str, str] | None = None,
    fallback: int | None = None,
) -> int:
    """Resolve one rank's thread budget without multiplying host-wide pools.

    Explicit config/CLI values are host-wide budgets and are divided across
    local ranks. Inherited OMP/Inductor values are already process-local
    contracts, so they are preserved. With neither, CPU affinity is divided by
    LOCAL_WORLD_SIZE (not global WORLD_SIZE, which is wrong on multi-node jobs).
    """
    ranks = max(1, int(local_world_size))
    if configured_total is not None:
        return max(1, int(configured_total) // ranks)

    source = os.environ if environ is None else environ
    for name in inherited_names:
        raw = source.get(name)
        if raw is None:
            continue
        resolved = _resolve_cpu_thread_count(raw)
        if resolved is not None:
            return resolved

    if fallback is not None:
        return max(1, int(fallback))
    return max(1, _available_cpu_count() // ranks)


def _clamp_thread_count_to_affinity(threads: int) -> int:
    """Never oversubscribe a rank after topology-specific affinity binding."""
    return max(1, min(int(threads), _available_cpu_count()))


def _configure_cpu_parallelism(
    *,
    cpu_threads: int | None,
    compile_threads: int | None,
    local_world_size: int = 1,
) -> None:
    resolved_cpu_threads = _resolve_process_thread_count(
        cpu_threads,
        inherited_names=("STOCKAGENT_CPU_THREADS", "OMP_NUM_THREADS"),
        local_world_size=local_world_size,
    )
    resolved_cpu_threads = _clamp_thread_count_to_affinity(resolved_cpu_threads)
    os.environ["STOCKAGENT_CPU_THREADS"] = str(resolved_cpu_threads)

    for env_name in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
        os.environ[env_name] = str(resolved_cpu_threads)

    raw_polars_threads = os.environ.get("STOCKAGENT_POLARS_THREADS")
    resolved_polars_threads = _resolve_cpu_thread_count(raw_polars_threads) if raw_polars_threads else 1
    # Panel loading already parallelizes across symbol parquet files. Keep
    # Polars/Rayon single-threaded per file to avoid 128 outer workers each
    # spawning a full inner CPU pool.
    os.environ["POLARS_MAX_THREADS"] = str(resolved_polars_threads)
    os.environ["RAYON_NUM_THREADS"] = str(resolved_polars_threads)

    # Numba's first OpenMP launch initializes the shared runtime to its own
    # host-wide default and can overwrite PyTorch's intra-op thread count.
    # Initialize/mask it before restoring this rank's resolved Torch budget.
    # Respect an explicitly smaller NUMBA_NUM_THREADS maximum as well.
    try:
        import numba
    except ImportError:
        pass
    else:
        numba.set_num_threads(
            min(resolved_cpu_threads, int(numba.config.NUMBA_NUM_THREADS))
        )
    torch.set_num_threads(resolved_cpu_threads)
    try:
        torch.set_num_interop_threads(resolved_cpu_threads)
    except RuntimeError:
        # Inter-op threads can only be set before parallel work starts.
        pass

    resolved_compile_threads = _resolve_process_thread_count(
        compile_threads,
        inherited_names=(
            "STOCKAGENT_TORCH_COMPILE_THREADS",
            "TORCHINDUCTOR_COMPILE_THREADS",
        ),
        local_world_size=local_world_size,
        fallback=resolved_cpu_threads,
    )
    os.environ["STOCKAGENT_TORCH_COMPILE_THREADS"] = str(resolved_compile_threads)
    os.environ["TORCHINDUCTOR_COMPILE_THREADS"] = str(resolved_compile_threads)
    try:
        import torch._inductor.config as inductor_config  # type: ignore

        inductor_config.compile_threads = int(resolved_compile_threads)
    except Exception:
        pass
    print(
        "[runtime] cpu_parallelism "
        f"torch_threads={torch.get_num_threads()} "
        f"interop_threads={torch.get_num_interop_threads()} "
        f"inductor_compile_threads={os.environ.get('TORCHINDUCTOR_COMPILE_THREADS')} "
        f"polars_threads={os.environ.get('POLARS_MAX_THREADS')} "
        f"rayon_threads={os.environ.get('RAYON_NUM_THREADS')}"
    )


def _install_graceful_termination_handlers() -> None:
    """Forward terminal signals and let Python/torchrun clean every worker."""

    def _handle_termination(signum, _frame) -> None:
        global _TERMINATION_SIGNAL
        _TERMINATION_SIGNAL = int(signum)
        child = _ACTIVE_CHILD_PROCESS
        if child is not None:
            # First Ctrl+C asks torchrun/ranks to unwind through Python and
            # atexit. A second Ctrl+C during the bounded grace period forces
            # the exact owned process tree down immediately.
            forwarded = signal.SIGKILL if _ACTIVE_CHILD_SHUTTING_DOWN else signum
            _signal_owned_child_tree(child, forwarded)
            if _ACTIVE_CHILD_SHUTTING_DOWN:
                return
        print(
            f"[runtime] received signal {signum}; exiting through atexit so "
            "TorchInductor/DDP workers are cleaned up",
            flush=True,
        )
        raise SystemExit(128 + int(signum))

    replaceable = {signal.SIG_DFL, None, signal.default_int_handler}
    for signum in (signal.SIGTERM, signal.SIGINT):
        if signal.getsignal(signum) in replaceable:
            signal.signal(signum, _handle_termination)


def _configure_cuda_runtime(*, cudnn_benchmark: bool = True, use_tensor_cores: bool = True) -> None:
    normalize_cuda_env()
    if not torch.cuda.is_available():
        return
    torch.set_float32_matmul_precision("high" if use_tensor_cores else "highest")
    torch.backends.cuda.matmul.allow_tf32 = bool(use_tensor_cores)
    torch.backends.cudnn.allow_tf32 = bool(use_tensor_cores)
    torch.backends.cudnn.benchmark = bool(cudnn_benchmark)
    torch.backends.cudnn.deterministic = False
    for attr in (
        "allow_fp16_reduced_precision_reduction",
        "allow_bf16_reduced_precision_reduction",
    ):
        if hasattr(torch.backends.cuda.matmul, attr):
            setattr(torch.backends.cuda.matmul, attr, True)
    # Prefer fused attention kernels when available.
    if hasattr(torch.backends, "cuda") and hasattr(torch.backends.cuda, "enable_flash_sdp"):
        torch.backends.cuda.enable_flash_sdp(True)
    if hasattr(torch.backends, "cuda") and hasattr(torch.backends.cuda, "enable_mem_efficient_sdp"):
        torch.backends.cuda.enable_mem_efficient_sdp(True)
    if hasattr(torch.backends, "cuda") and hasattr(torch.backends.cuda, "enable_math_sdp"):
        torch.backends.cuda.enable_math_sdp(True)


def _distributed_ready() -> bool:
    return torch.distributed.is_available() and torch.distributed.is_initialized()


def _distributed_rank() -> int:
    if _distributed_ready():
        return int(torch.distributed.get_rank())
    return int(os.environ.get("RANK", "0"))


def _distributed_world_size() -> int:
    if _distributed_ready():
        return int(torch.distributed.get_world_size())
    return int(os.environ.get("WORLD_SIZE", "1"))


def _destroy_distributed_at_exit() -> None:
    if _distributed_ready():
        torch.distributed.destroy_process_group()


def _maybe_init_distributed_for_panel(active_strategy: str, config) -> None:
    if active_strategy != "distributed_data_parallel":
        return
    if int(os.environ.get("WORLD_SIZE", "1")) <= 1:
        return
    if _distributed_ready():
        return
    device_name = str(getattr(config.environment, "device", "cpu")).strip().lower()
    backend = "nccl" if device_name == "cuda" and torch.cuda.is_available() else "gloo"
    if backend == "nccl":
        local_rank = int(os.environ.get("LOCAL_RANK", "0"))
        if local_rank < 0 or local_rank >= torch.cuda.device_count():
            raise RuntimeError(
                f"LOCAL_RANK={local_rank} is unavailable; "
                f"visible CUDA device_count={torch.cuda.device_count()}"
            )
        torch.cuda.set_device(local_rank)
    torch.distributed.init_process_group(backend=backend)
    atexit.register(_destroy_distributed_at_exit)


def _build_panel_kwargs(config) -> dict:
    if (
        str(config.trading.execution_mode) == "tw_day_trade"
        and config.data.day_trade_minute_execution_root is not None
    ):
        from stockagent.data.tw_day_trade_execution import (
            discover_day_trade_minute_execution_source,
        )

        discover_day_trade_minute_execution_source(config.data.day_trade_minute_execution_root)
    if config.data.crypto_exchange_scope:
        from stockagent.data.crypto_exchange_scope import validate_crypto_exchange_scope

        validate_crypto_exchange_scope(
            config.data,
            repo_root=Path(__file__).resolve().parent,
            check_schema=True,
        )
    return {
        "benchmark_name": config.data.benchmark_name,
        "usd_only_trading_pairs": config.data.usd_only_trading_pairs,
        "tradable_mode": config.data.tradable_mode,
        "trading_volume_policy": config.data.trading_volume_policy,
        "security_filter": config.data.security_filter,
        "strict_no_fallback": config.training.strict_no_fallback,
        "panel_backend": config.data.panel_backend,
        "panel_load_workers": config.data.panel_load_workers,
        "panel_cache_root": config.data.panel_cache_root or None,
        **external_panel_data_kwargs(config.data),
        "feature_include": config.data.feature_include,
        "feature_exclude": config.data.feature_exclude,
        "feature_zero_fill": config.data.feature_zero_fill,
        "feature_availability_indicators": config.data.feature_availability_indicators,
        "feature_shift_next_session": config.data.feature_shift_next_session,
        "panel_start_date": config.data.panel_start_date,
    }


def _preflight_day_trade_carry_abi(config, *, materialization_year: int | None = None) -> None:
    """Reject a mixed physical-source implementation before loading a panel.

    A pinned service can run a workspace-root entrypoint outside the pinned
    package directories.  Validate the actual imported builder and config,
    rather than assuming their versions match or silently defaulting a fee.
    This check is scoped to the code path that will consume both interfaces.
    """
    if (str(config.trading.execution_mode) != "tw_day_trade"
            or config.data.day_trade_minute_execution_root is None
            or not config.trading.tw_day_trade_unlimited_margin_conversion):
        return

    from stockagent.data.tw_day_trade_carry_source import build_prepared_day_trade_carry_source

    required = {
        "panel", "minute_root", "public_feature_path", "cache_dir", "allow_daily_proxy",
        "daily_proxy_price_policy", "corporate_action_mode", "subscription_right_policy",
        "entry_remainder_policy", "terminal_liquidation_unlimited_capacity",
        "short_limit_up_penalty_rate", "sparse_event_slots",
    }
    if materialization_year is not None:
        required.add("materialization_year")
    parameters = inspect.signature(build_prepared_day_trade_carry_source).parameters
    keyword_kinds = {inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY}
    missing_parameters = sorted(
        name for name in required
        if name not in parameters or parameters[name].kind not in keyword_kinds
    )
    required_config = {
        "data": {"day_trade_minute_execution_root", "day_trade_minute_execution_cache_dir",
                 "day_trade_minute_execution_allow_daily_proxy", "day_trade_minute_execution_daily_proxy_price_policy"},
        "trading": {"tw_corporate_action_mode", "tw_day_trade_subscription_right_policy",
                    "tw_day_trade_entry_remainder_policy", "tw_day_trade_terminal_liquidation_unlimited_capacity",
                    "tw_day_trade_short_limit_up_penalty_rate"},
        "training": {"day_trade_sparse_events", "day_trade_sparse_event_slots"},
    }
    missing_config = sorted(
        f"{section}.{name}" for section, names in required_config.items() for name in names
        if not hasattr(getattr(config, section, None), name)
    )
    if missing_parameters or missing_config:
        raise RuntimeError(
            "day-trade physical source ABI mismatch: train.py and the loaded config/source "
            "must belong to a compatible verified release; "
            f"missing builder keywords={missing_parameters}, missing config fields={missing_config}. "
            "No fee or accounting value was defaulted."
        )


def _day_trade_physical_source_path(config, *, mode: str):
    """Localize inference inputs without rewriting the trained data schema."""
    override = getattr(config.data, "day_trade_inference_public_feature_path", None)
    if override and (mode != "infer"
            or str(config.trading.execution_mode) != "tw_day_trade"
            or not config.trading.tw_day_trade_unlimited_margin_conversion):
        raise ValueError("day_trade_inference_public_feature_path is for physical-FIFO inference only; training/resume is forbidden")
    return (override or config.data.day_trade_physical_public_feature_path
            or config.data.tw_public_feature_path)


@contextmanager
def _panel_input_read_guard(config, *, mode: str):
    """One source generation through panel, tape and physical preparation.

    Release before model inference/evaluation. A real producer defers the
    reader nonblockingly; immutable sources retain their normal hash checks.
    """
    physical_path = _day_trade_physical_source_path(config, mode=mode)
    with ExitStack() as sources:
        if mode == "infer" and str(config.trading.execution_mode) == "tw_day_trade":
            from stockagent.live.tw_public_source_guard import live_tw_public_source_read_guard

            roots = [Path(config.data.parquet_root)]
            if config.trading.tw_day_trade_unlimited_margin_conversion:
                physical_parent = Path(physical_path).resolve().parent
                if physical_parent.parent != roots[0].resolve().parent:
                    roots.append(physical_parent)
            # A stable lock order also covers research panels using a separate
            # physical archive, without creating another producer/lock owner.
            lease_error = None
            try:
                for root in sorted(set(roots), key=str):
                    sources.enter_context(live_tw_public_source_read_guard(root))
            except Exception as exc:
                lease_error = exc
            if _distributed_ready() and _distributed_world_size() > 1:
                _raise_if_distributed_phase_failed("inference_public_source_read_guard", lease_error)
            elif lease_error is not None:
                raise lease_error
        yield physical_path


def _build_panel_rank_coordinated(build_panel, config, active_strategy: str, *, inference: bool = False,
                                  optional_history_panel_cache: bool = False):
    kwargs = _build_panel_kwargs(config)
    if optional_history_panel_cache:
        if (not inference or active_strategy != "none" or _distributed_world_size() != 1
                or str(config.trading.execution_mode) != "tw_day_trade"):
            raise ValueError("an optional history panel cache requires single-process TW day-trade inference")
        # The original builder still checks its sources, validates the panel,
        # and attempts a guarded cache write. Only its disposable copy is optional.
        kwargs["allow_cache_write_deferred"] = True
    def attach_features(panel):
        financial = getattr(getattr(config, "training", None), "financial_transformer", None)
        if getattr(financial, "adaptive_market_manifest_path", None):
            from stockagent.data.adaptive_market import attach_panel
            return attach_panel(panel, config)
        if (getattr(financial,"futures_one_lot_manifest_path",None)
                or getattr(financial,"futures_margin_price_manifest_path",None)):
            from stockagent.data.futures_one_lot_value import calendar_only_panel
            return calendar_only_panel(panel)
        manifest = getattr(config.data, "factorized_feature_manifest", "")
        if manifest:
            manifest = Path(manifest).resolve(strict=True)
            if inference:
                projection = json.loads(manifest.read_text())
                receipt = projection.get("paper_inference")
                if receipt is not None:
                    if (not isinstance(receipt, dict)
                            or receipt.get("contract") != "factorized_paper_projection_lag1_v1"
                            or receipt.get("status") != "verified"
                            or receipt.get("raw_source_publication") is not False):
                        raise ValueError("factorized paper inference projection receipt is missing")
                    # A live source may add securities after training. Apply
                    # the same ordered model-universe projection as live/prep
                    # before attachment, not after its strict axis check. Do
                    # not use the live-tail date adapter for full inference.
                    if projection.get("dates") != [str(day)[:10] for day in panel.dates]:
                        raise ValueError("factorized full inference requires the complete executable calendar")
                    from stockagent.training.checkpoint_contract import subset_panel_symbols

                    panel = subset_panel_symbols(panel, projection["symbols"], allow_missing_masked=True)
            from stockagent.data.factorized_panel import attach_factorized_features
            panel = attach_factorized_features(panel, manifest,
                transfer_mode=config.data.factorized_transfer_mode,
                host_cache_bytes=getattr(config.data, "factorized_host_cache_bytes", None),
                execution_mode=str(config.trading.execution_mode))
        return panel
    if active_strategy != "distributed_data_parallel" or _distributed_world_size() <= 1:
        return attach_features(build_panel(config.data.parquet_root, **kwargs))

    rank = _distributed_rank()
    world_size = _distributed_world_size()
    panel = None
    rank0_error: Exception | None = None
    if rank == 0:
        print(
            f"[panel-ddp] rank0 builds or loads panel cache first; "
            f"{world_size - 1} rank(s) wait to avoid duplicate materialization",
            flush=True,
        )
        try:
            panel = attach_features(build_panel(config.data.parquet_root, **kwargs))
            if panel is None:
                raise RuntimeError("rank0 panel builder returned None")
        except Exception as exc:  # synchronize failure before any rank advances
            rank0_error = exc

    _raise_if_distributed_phase_failed("rank0_build", rank0_error)

    worker_error: Exception | None = None
    if rank != 0:
        print(f"[panel-ddp] rank{rank} loading panel after rank0 cache barrier", flush=True)
        try:
            panel = attach_features(build_panel(config.data.parquet_root, **kwargs))
            if panel is None:
                raise RuntimeError(f"rank{rank} panel loader returned None")
        except Exception as exc:  # every rank reports before the shared decision
            worker_error = exc

    _raise_if_distributed_phase_failed("worker_cache_load", worker_error)
    if panel is None:  # defensive: synchronized phases should make this unreachable
        raise RuntimeError(f"DDP panel build produced no panel on rank {rank}")
    return panel


def _raise_if_distributed_phase_failed(phase: str, local_error: Exception | None) -> None:
    """Make every rank take the same error branch after a coordinated phase."""
    if not _distributed_ready() or _distributed_world_size() <= 1:
        if local_error is not None:
            raise RuntimeError(
                f"DDP panel phase {phase!r} failed: "
                f"{type(local_error).__name__}: {local_error}"
            ) from local_error
        return

    local_status = {
        "rank": int(_distributed_rank()),
        "phase": str(phase),
        "ok": local_error is None,
        "error": (
            None
            if local_error is None
            else f"{type(local_error).__name__}: {local_error}"
        ),
    }
    statuses: list[dict | None] = [None] * _distributed_world_size()
    torch.distributed.all_gather_object(statuses, local_status)
    failures = sorted(
        (status for status in statuses if status is not None and not bool(status.get("ok"))),
        key=lambda status: int(status.get("rank", -1)),
    )
    if not failures:
        return
    details = "; ".join(
        f"rank{int(status.get('rank', -1))}: {status.get('error', 'unknown error')}"
        for status in failures
    )
    message = f"DDP panel phase {phase!r} failed consistently across ranks ({details})"
    if local_error is not None:
        raise RuntimeError(message) from local_error
    raise RuntimeError(message)


def _set_global_seed(seed: int) -> None:
    seed = int(seed)
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)


def _rank_seed(base_seed: int, rank: int) -> int:
    # NumPy's legacy global RNG requires a 32-bit seed. The mapping remains
    # stable across hosts and gives each DDP rank a distinct stochastic stream.
    return (int(base_seed) + int(rank)) % (2**32)


def _set_rank_local_seed(base_seed: int, active_strategy: str) -> int:
    rank = (
        _distributed_rank()
        if active_strategy == "distributed_data_parallel" and _distributed_ready()
        else 0
    )
    resolved = _rank_seed(base_seed, rank)
    _set_global_seed(resolved)
    print(
        f"[runtime] rng_seed base={int(base_seed)} rank={rank} resolved={resolved}",
        flush=True,
    )
    return resolved


_FOLD_ISOLATION_CHILD_ENV = "STOCKAGENT_FOLD_ISOLATION_CHILD"


def _iter_config_string_values(value: object):
    """Yield strings from a loaded config without assuming one schema shape."""

    if isinstance(value, str):
        yield value
        return
    if isinstance(value, Mapping):
        for child in value.values():
            yield from _iter_config_string_values(child)
        return
    if isinstance(value, (list, tuple, set)):
        for child in value:
            yield from _iter_config_string_values(child)
        return
    fields = getattr(value, "__dataclass_fields__", None)
    if fields is not None:
        for name in fields:
            yield from _iter_config_string_values(getattr(value, name))


def _configured_materialized_snapshots(
    config: object,
) -> tuple[tuple[Path, str, str, Path], ...]:
    """Find exact packed releases referenced by absolute config paths."""

    materialized_root = Path(
        os.environ.get(
            "STOCKAGENT_MATERIALIZED_ROOT",
            "/srv/stockagent-packed-materialized",
        )
    ).expanduser()
    if not materialized_root.is_absolute():
        materialized_root = Path.cwd() / materialized_root
    materialized_root = materialized_root.resolve(strict=False)
    found: dict[tuple[str, str], Path] = {}
    for raw in _iter_config_string_values(config):
        candidate = Path(raw).expanduser()
        if not candidate.is_absolute():
            continue
        candidate = candidate.resolve(strict=False)
        try:
            relative = candidate.relative_to(materialized_root)
        except ValueError:
            continue
        if len(relative.parts) < 2:
            continue
        dataset, snapshot_id = relative.parts[:2]
        # The mutable ``current`` symlink is intentionally not accepted here:
        # reproducible training must name one immutable release.
        if dataset in {"current", ".cache-state", "pins"}:
            continue
        if not snapshot_id.startswith(f"{dataset}-"):
            continue
        found[(dataset, snapshot_id)] = (
            materialized_root / dataset / snapshot_id
        )
    return tuple(
        (materialized_root, dataset, snapshot_id, found[(dataset, snapshot_id)])
        for dataset, snapshot_id in sorted(found)
    )


def _materialized_snapshot_ready_path(
    materialized_root: Path,
    dataset: str,
    snapshot_id: str,
) -> Path:
    return materialized_root / dataset / f".{snapshot_id}.READY.json"


def _restore_materialized_snapshot(
    *,
    dataset: str,
    snapshot_id: str,
) -> None:
    script = Path(__file__).resolve().parent / "scripts" / "run_data_cache.sh"
    command = [
        "bash",
        str(script),
        "use",
        dataset,
        "--snapshot-id",
        snapshot_id,
        "--ttl-days",
        "7",
    ]
    print(
        "[data-cache] restoring exact materialized release before training: "
        f"dataset={dataset} snapshot={snapshot_id}",
        flush=True,
    )
    completed = subprocess.run(
        command,
        cwd=Path(__file__).resolve().parent,
        env=os.environ.copy(),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if completed.returncode == 0:
        return
    detail = (completed.stderr or completed.stdout or "").strip()
    if len(detail) > 4000:
        detail = detail[-4000:]
    raise RuntimeError(
        "failed to restore exact materialized training release: "
        f"dataset={dataset} snapshot={snapshot_id} "
        f"returncode={completed.returncode}; {detail}"
    )


def _hold_configured_materialized_snapshots(config: object) -> None:
    """Keep exact input releases visible to lease GC for the whole run.

    Training often serves epochs from derived panel/minute caches and therefore
    may not otherwise retain an open file below its immutable source release.
    A directory descriptor expresses that real dependency to the existing
    ``/proc`` lease monitor, including while isolated fold children run.
    """

    for materialized_root, dataset, snapshot_id, target in (
        _configured_materialized_snapshots(config)
    ):
        if target in _MATERIALIZED_DATASET_HOLDS:
            continue
        ready = _materialized_snapshot_ready_path(
            materialized_root, dataset, snapshot_id
        )
        if not target.is_dir() or target.is_symlink() or not ready.is_file():
            _restore_materialized_snapshot(
                dataset=dataset,
                snapshot_id=snapshot_id,
            )
        if not target.is_dir() or target.is_symlink() or not ready.is_file():
            raise RuntimeError(
                "exact materialized training release is unavailable after restore: "
                f"target={target} ready={ready}"
            )
        descriptor = os.open(
            target,
            os.O_RDONLY | getattr(os, "O_DIRECTORY", 0),
        )
        _MATERIALIZED_DATASET_HOLDS[target] = descriptor
        print(
            "[data-cache] holding exact release for active training lifecycle: "
            f"dataset={dataset} snapshot={snapshot_id}",
            flush=True,
        )


def _isolated_fold_command(
    argv: Sequence[str],
    *,
    fold_id: int,
) -> list[str]:
    """Build one canonical train.py invocation restricted to one fold."""

    return [
        sys.executable,
        str(Path(__file__).resolve()),
        *argv,
        "--start-fold",
        str(int(fold_id)),
        "--max-folds",
        "1",
        "--no-post-train-infer",
        "--no-isolate-train-folds",
    ]


def _isolated_inference_command(argv: Sequence[str]) -> list[str]:
    """Build a fresh-process post-training inference invocation."""

    return [
        sys.executable,
        str(Path(__file__).resolve()),
        *argv,
        "--mode",
        "infer",
        "--multi-gpu-strategy",
        "none",
        "--no-post-train-infer",
        "--no-isolate-train-folds",
    ]


def _isolated_child_environment() -> dict[str, str]:
    child_env = os.environ.copy()
    child_env[_FOLD_ISOLATION_CHILD_ENV] = "1"
    return child_env


def _run_isolated_train_fold_processes(
    folds: Sequence[object],
    *,
    argv: Sequence[str],
    output_dir: str | Path | None = None,
) -> None:
    """Run selected folds sequentially with a fresh CUDA process per fold."""

    child_env = _isolated_child_environment()
    total = len(folds)
    for index, fold in enumerate(folds, start=1):
        fold_id = int(getattr(fold, "fold_id"))
        print(
            f"[runner] isolated train fold {index}/{total}: fold={fold_id}",
            flush=True,
        )
        failure_before = _isolated_futures_failure_receipts(output_dir)
        completed = _run_managed_subprocess(
            _isolated_fold_command(argv, fold_id=fold_id),
            env=child_env,
        )
        if completed.returncode != 0:
            details = _isolated_futures_failure_detail(output_dir, failure_before)
            message = (
                "isolated train.py child failed: "
                f"fold={fold_id} returncode={completed.returncode}{details}"
            )
            _mark_isolated_fold_failed(
                output_dir,
                fold_id=fold_id,
                returncode=int(completed.returncode),
                message=message,
            )
            raise RuntimeError(message)
        print(
            f"[runner] isolated train fold complete: fold={fold_id}",
            flush=True,
        )


def _mark_isolated_fold_failed(
    output_dir: str | Path | None,
    *,
    fold_id: int,
    returncode: int,
    message: str,
) -> None:
    """Replace a stale running receipt after an isolated child failure."""

    if output_dir is None:
        return
    path = Path(output_dir) / "progress.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            payload = {}
    except (OSError, ValueError, TypeError):
        payload = {}
    payload.update(
        {
            "state": "failed",
            "phase": "failed",
            "message": "isolated fold failed; completed folds are safe to resume",
            "fold_id": int(fold_id),
            "failure": {
                "type": "IsolatedFoldChildError",
                "message": str(message),
                "returncode": int(returncode),
            },
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.fold-failure-{os.getpid()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, ensure_ascii=False)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def _isolated_futures_failure_receipts(output_dir):
    """Capture only this runner's small structured failure receipts."""
    if output_dir is None:
        return {}
    result = {}
    for path in Path(output_dir).glob('futures_data_failure_rank*.json'):
        try:
            info = path.stat()
            if info.st_size <= 1024 * 1024:
                result[str(path)] = (info.st_mtime_ns, info.st_ino, path.read_bytes())
        except OSError:
            continue
    return result


def _isolated_futures_failure_detail(output_dir, before):
    """Keep the actual data error visible after torchrun's generic footer."""
    for name, snapshot in sorted(_isolated_futures_failure_receipts(output_dir).items()):
        if before.get(name) == snapshot:
            continue
        try:
            receipt = json.loads(snapshot[2])
            if receipt.get('status') != 'data_invalid':
                continue
            evidence = receipt['evidence']
            reason = evidence.get('reason')
            positions = [p for p in evidence.get('positions', []) if p.get('held_quantity')]
            if reason == 'unresolved_corporate_contract_transition':
                positions = [p for p in positions if p.get('unsupported_corporate_transition')]
            elif reason == 'held_minute_source_missing':
                positions = [p for p in positions if not p.get('minute_source_verified')]
            identifiers = sorted({str(p.get('held_physical_contract') or p.get('tape_physical_contract')) for p in positions})
            return (f"; root_cause={reason} date={evidence.get('date')}"
                    f" scope={evidence.get('scope')} contracts={','.join(identifiers[:8])}"
                    f"; evidence={name}")
        except (ValueError, KeyError, TypeError, AttributeError):
            continue
    return ''


def _run_isolated_post_train_inference(*, argv: Sequence[str]) -> None:
    print(
        "[post-train] running inference+plot pass in a fresh process after "
        "all isolated folds completed...",
        flush=True,
    )
    completed = _run_managed_subprocess(
        _isolated_inference_command(argv),
        env=_isolated_child_environment(),
    )
    if completed.returncode != 0:
        raise RuntimeError(
            "isolated train.py inference child failed: "
            f"returncode={completed.returncode}"
        )


def _should_isolate_selected_folds(
    *,
    mode: str,
    isolate_train_folds: bool,
    folds: Sequence[object],
) -> bool:
    """Keep even a single selected fold behind the fresh-process boundary.

    The DDP launcher deliberately stays out of the orchestration parent when
    fold isolation is enabled.  Therefore a one-fold smoke/profile run must
    still launch an isolated child; otherwise the parent reaches the DDP
    trainer without the RANK/WORLD_SIZE environment that torchrun owns.
    """

    return (
        str(mode) == "train"
        and bool(isolate_train_folds)
        and len(folds) > 0
        and os.environ.get(_FOLD_ISOLATION_CHILD_ENV) != "1"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Train the stockAgent baseline model")
    parser.add_argument("--config", default="configs/markets/tw.yaml", help="Path to experiment config")
    parser.add_argument(
        "--check-data-only", action="store_true",
        help="Build and validate the configured exact panel/execution sources, then exit before model or optimizer work.",
    )
    parser.add_argument("--output-dir", default=None, help="Directory for training outputs (override config.runner.output_dir)")
    parser.add_argument(
        "--mode",
        choices=("train", "infer"),
        default=None,
        help="Execution mode (override config.runner.mode): train model or run pure inference",
    )
    parser.add_argument(
        "--resume",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override config.runner.resume for fold checkpoint resume behavior",
    )
    parser.add_argument(
        "--retrain-completed-folds",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="When resuming, ignore completed fold markers but still load checkpoints.",
    )
    parser.add_argument(
        "--post-train-infer",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override config.runner.post_train_infer after training",
    )
    parser.add_argument(
        "--isolate-train-folds",
        action=argparse.BooleanOptionalAction,
        default=None,
        help=(
            "Run each selected fold in a fresh train.py process while retaining "
            "the canonical trainer and shared checkpoint/output directory."
        ),
    )
    parser.add_argument(
        "--profile-timing",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Print detailed timing breakdowns for train/val/test stages",
    )
    parser.add_argument(
        "--debug-timing-sync",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Synchronize CUDA at train iteration boundaries to diagnose async timing attribution.",
    )
    parser.add_argument(
        "--start-fold",
        type=int,
        default=None,
        help="Start from this fold id (inclusive), e.g. --start-fold 7",
    )
    parser.add_argument("--max-folds", type=int, default=None, help="Run at most this many folds after --start-fold filtering.")
    parser.add_argument("--optional-history-panel-cache", action="store_true",
                        help="Allow a completed single-process TW yearly inference panel to remain in RAM if cache admission is denied.")
    parser.add_argument("--inference-year", type=int, default=None,
                        help="Rebuild only this owned test calendar year; retain prior feature context and validation evidence.")
    parser.add_argument(
        "--fold-order", choices=("ascending", "descending"), default="ascending",
        help="Processing order after start/max selection; descending requires independent fold initialization.",
    )
    parser.add_argument("--epochs", type=int, default=None, help="Override training.epochs for benchmark/smoke runs.")
    parser.add_argument(
        "--early-stopping-no-improve-ratio",
        type=float,
        default=None,
        help=(
            "Override training.early_stopping_no_improve_ratio; use 0 for a "
            "bounded benchmark or a formal run that must execute every epoch."
        ),
    )
    parser.add_argument("--seed", type=int, default=None, help="Override training.seed for PyTorch/NumPy/Python RNGs.")
    parser.add_argument(
        "--cpu-threads",
        type=int,
        default=None,
        help=(
            "Set a host-wide PyTorch/BLAS thread budget (divided across local DDP ranks). "
            "Default: inherited OMP_NUM_THREADS, otherwise CPU affinity/local rank count."
        ),
    )
    parser.add_argument(
        "--torch-compile-threads",
        type=int,
        default=None,
        help=(
            "Set a host-wide TorchInductor compile-thread budget (divided across local DDP ranks). "
            "Default: inherited Inductor setting, otherwise the per-rank CPU budget."
        ),
    )
    parser.add_argument(
        "--torch-compile-mode",
        type=str,
        default=None,
        help=(
            "Override training.torch_compile_mode, for example "
            "reduce-overhead or max-autotune-no-cudagraphs."
        ),
    )
    parser.add_argument(
        "--cudnn-benchmark",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override environment.cudnn_benchmark.",
    )
    parser.add_argument(
        "--multi-gpu-strategy",
        choices=("auto", "none", "distributed_data_parallel", "ddp"),
        default=None,
        help="Override training.multi_gpu_strategy for efficiency A/B runs.",
    )
    parser.add_argument("--batch-size-train", type=int, default=None, help="Override training.batch_size_train.")
    parser.add_argument("--batch-size-eval", type=int, default=None, help="Override training.batch_size_eval.")
    parser.add_argument(
        "--transformer-temporal-pooling",
        choices=("attention", "last", "mean"),
        default=None,
        help="Override transformer_base_portfolio.temporal_pooling for an A/B run.",
    )
    parser.add_argument(
        "--transformer-d-model",
        type=int,
        default=None,
        help="Override transformer_base_portfolio.d_model for a capacity A/B run.",
    )
    parser.add_argument(
        "--transformer-temporal-query-mode",
        choices=("full_then_last", "last_only"),
        default=None,
        help=(
            "Override transformer_base_portfolio.temporal_query_mode for an A/B run."
        ),
    )
    parser.add_argument(
        "--cache-train-tensors-on-gpu",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.cache_train_tensors_on_gpu.",
    )
    parser.add_argument(
        "--cache-eval-tensors-on-gpu",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.cache_eval_tensors_on_gpu.",
    )
    parser.add_argument(
        "--explain-after-each-fold",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.explain_after_each_fold.",
    )
    parser.add_argument("--explain-max-rows", type=int, default=None, help="Override training.explain_max_rows.")
    parser.add_argument("--explain-ig-steps", type=int, default=None, help="Override training.explain_ig_steps.")
    parser.add_argument("--explain-ig-batch-size", type=int, default=None, help="Override training.explain_ig_batch_size.")
    parser.add_argument(
        "--explain-perturb",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.explain_perturb.",
    )
    parser.add_argument(
        "--explain-perturb-batch-size",
        type=int,
        default=None,
        help="Override training.explain_perturb_batch_size.",
    )
    parser.add_argument(
        "--explain-perturb-max-auto-batch-size",
        type=int,
        default=None,
        help="Override training.explain_perturb_max_auto_batch_size.",
    )
    parser.add_argument(
        "--explain-perturb-max-input-elements",
        type=int,
        default=None,
        help="Override training.explain_perturb_max_input_elements.",
    )
    parser.add_argument(
        "--explain-umap",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.explain_umap_enabled.",
    )
    parser.add_argument("--explain-umap-max-points", type=int, default=None, help="Override training.explain_umap_max_points.")
    parser.add_argument(
        "--explain-umap-max-projections",
        type=int,
        default=None,
        help="Override training.explain_umap_max_projections; 0 means no projection-count limit.",
    )
    parser.add_argument(
        "--explain-write-plots",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.explain_write_plots.",
    )
    parser.add_argument(
        "--explain-standard-plots",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.explain_standard_plots.",
    )
    parser.add_argument(
        "--save-daily-weights-csv",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Compatibility alias for training.save_daily_weights_table.",
    )
    parser.add_argument(
        "--save-integer-share-heavy-csv",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Compatibility alias for writing integer daily weights and holdings detail tables.",
    )
    parser.add_argument(
        "--save-daily-weights-table",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.save_daily_weights_table.",
    )
    parser.add_argument(
        "--save-integer-share-detail-tables",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.save_integer_share_daily_weights_table and save_integer_share_holdings_table.",
    )
    parser.add_argument(
        "--table-output-format",
        choices=("csv", "parquet"),
        default=None,
        help="Override training.table_output_format for large fold detail tables.",
    )
    parser.add_argument(
        "--backtest-artifact-compression",
        choices=("none", "compressed"),
        default=None,
        help="Override training.backtest_artifact_compression for .npz backtest artifacts.",
    )
    parser.add_argument(
        "--defer-epoch-curve-plot-until-end",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.defer_epoch_curve_plot_until_end.",
    )
    parser.add_argument(
        "--minute-decision-chunk-rows",
        type=int,
        default=None,
        help=(
            "Override training.minute_decision_chunk_rows for tw_minute "
            "capacity and throughput measurements."
        ),
    )
    parser.add_argument(
        "--minute-eval-decision-chunk-rows",
        type=int,
        default=None,
        help=(
            "Override training.minute_eval_decision_chunk_rows for tw_minute "
            "evaluation capacity measurements."
        ),
    )
    parser.add_argument(
        "--postprocess-benchmark-after-fold",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.postprocess_benchmark_after_fold.",
    )
    parser.add_argument(
        "--postprocess-benchmark-after-best-val",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.postprocess_benchmark_after_best_val.",
    )
    parser.add_argument(
        "--eval-backtest-chunk-rows",
        type=int,
        default=None,
        help="Override training.eval_backtest_chunk_rows.",
    )
    parser.add_argument(
        "--eval-backtest-chunk-rows-auto",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.eval_backtest_chunk_rows_auto.",
    )
    parser.add_argument(
        "--eval-backtest-compile",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Compile eval/test backtest scans. Model and loss compile are controlled separately.",
    )
    parser.add_argument(
        "--backtest-autotune",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.backtest_autotune.",
    )
    parser.add_argument(
        "--backtest-compile",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.backtest_compile.",
    )
    parser.add_argument(
        "--backtest-compile-stateful",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.backtest_compile_stateful.",
    )
    parser.add_argument(
        "--backtest-compile-dynamic",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Override training.backtest_compile_dynamic.",
    )
    return parser.parse_args()


def _build_requested_walk_forward_folds(dates, config, *, checkpoint=None, requested_fold=None):
    """Restore inference identity before attempting to construct training folds.

    A deployment can retain validation/test context without retaining its old
    training rows.  The checkpoint owns that fold's years and fitted state;
    insufficient rows to *train* another fold must not reject valid inference.
    All other calendar/config errors, including missing validation, still fail.
    """
    from stockagent.data.walkforward import (
        build_checkpoint_inference_fold,
        build_expanding_year_folds,
        year_boundary_offset_sessions,
    )

    offset = year_boundary_offset_sessions(config)
    restored = None
    if checkpoint is not None:
        restored = build_checkpoint_inference_fold(
            dates, checkpoint, year_boundary_offset_sessions=offset,
        )
        if requested_fold is None or restored.fold_id != int(requested_fold):
            raise ValueError(
                "requested inference fold does not match checkpoint metadata: "
                f"requested={requested_fold} saved={restored.fold_id}"
            )
    try:
        folds = build_expanding_year_folds(
            dates=dates,
            min_train_years=config.walk_forward.min_train_years,
            val_years=config.walk_forward.val_years,
            require_future_test_year=config.walk_forward.require_future_test_year,
            split_start_year=config.walk_forward.split_start_year,
            year_boundary_offset_sessions=offset,
        )
    except ValueError as exc:
        # This is the canonical builder's sole empty-result error.  Do not
        # convert malformed calendars or split settings to an inference pass.
        if restored is None or str(exc) != "No valid walk-forward folds could be constructed":
            raise
        folds = []
    if restored is not None:
        folds = sorted(
            [fold for fold in folds if fold.fold_id != restored.fold_id] + [restored],
            key=lambda fold: fold.fold_id,
        )
    return folds


def _order_training_folds(folds, *, order, warm_start_from_previous_fold=False):
    """Change scheduling only; never carry later-fold weights into earlier data."""
    if order not in {"ascending", "descending"}:
        raise ValueError("fold order must be ascending or descending")
    if order == "descending" and warm_start_from_previous_fold:
        raise ValueError("descending fold order cannot warm-start from a later fold")
    return sorted(folds, key=lambda fold: fold.fold_id, reverse=order == "descending")


def _preflight_futures_margin_source(config) -> None:
    if config.trading.tw_futures_portfolio_capital_basis != "initial_margin":
        return
    prepared_root = os.environ.get("STOCKAGENT_DATED_FUTURES_SNAPSHOT")
    if prepared_root and config.trading.execution_mode == "tw_stock_context_futures_portfolio":
        from stockagent.data.tw_futures_account_snapshot import verify_futures_snapshot_margin_sources

        try:
            verify_futures_snapshot_margin_sources(
                config, Path(prepared_root), os.environ["STOCKAGENT_DATED_FUTURES_SNAPSHOT_SHA256"],
            )
        except (OSError, ValueError, KeyError, TypeError) as exc:
            print(f"[futures-margin preflight] revalidating source ({exc})", flush=True)
        else:
            print("[futures-margin preflight] verified prepared source inventory", flush=True)
            return
    from stockagent.data.tw_futures_margin import validate_margin_rule_source

    try:
        validate_margin_rule_source(
            config.trading.tw_futures_portfolio_margin_rules_path,
            config.trading.tw_futures_portfolio_data_path,
        )
    except (FileNotFoundError, ValueError) as exc:
        raise SystemExit(f"[futures-margin preflight] {exc}") from exc


def main() -> None:
    global _ACTIVE_OUTPUT_DIR
    startup_timing = _StartupTimingRecorder()
    args = parse_args()
    os.environ["STOCKAGENT_CONFIG_PATH"] = str(Path(args.config).resolve())
    config = load_config(args.config)
    _order_training_folds([], order=args.fold_order,
        warm_start_from_previous_fold=config.training.warm_start_from_previous_fold)
    mode = args.mode if args.mode is not None else config.runner.mode
    if args.inference_year is not None and (
            mode != "infer" or config.trading.execution_mode != "tw_day_trade"):
        raise ValueError("inference-year is restricted to fresh-split TW day-trade inference")
    # Fail before cold restores, large panel allocation or a trainer launch.
    if args.optional_history_panel_cache and args.inference_year is None:
        raise ValueError("optional history panel cache requires an explicit inference-year")
    _day_trade_physical_source_path(config, mode=mode)
    _preflight_day_trade_carry_abi(config, materialization_year=args.inference_year)
    _preflight_futures_margin_source(config)
    if (config.trading.execution_mode == "tw_stock_context_futures_portfolio"
            and config.trading.tw_futures_portfolio_holding_policy == "intraday"):
        from stockagent.data.tw_all_futures_intraday import validate_all_futures_intraday_data
        try:
            validate_all_futures_intraday_data(
                config.trading.tw_futures_portfolio_data_path,
                config.trading.tw_futures_portfolio_minute_data_path,
                participation=config.trading.max_volume_participation,
                start_date=config.data.panel_start_date,
            )
        except (FileNotFoundError, ValueError) as exc:
            raise SystemExit(f"[futures-minute preflight] {exc}") from exc
    configured_output_dir = getattr(config.runner, "output_dir", None)
    _ACTIVE_OUTPUT_DIR = (
        None
        if configured_output_dir is None
        else Path(configured_output_dir).resolve()
    )
    # The outer launcher must own SIGINT before it starts an isolated fold or
    # the torchrun supervisor.  Rank processes install the same handler after
    # relaunch and unwind their own DDP/Inductor resources through atexit.
    _install_graceful_termination_handlers()
    # Only the launcher owns durable cache references. Under torchrun, the
    # supervising parent already holds them while every rank is alive.
    if int(os.environ.get("WORLD_SIZE", "1")) == 1:
        _hold_configured_materialized_snapshots(config)
    if config.trading.execution_mode == "tw_stock_futures_day_trade_0845_minute":
        from stockagent.data.tw_stock_futures_minute import (
            preflight_futures_minute_training, validate_futures_minute_data,
        )

        try:
            minute_receipt = preflight_futures_minute_training(config, config_path=args.config)
            if args.check_data_only:
                from stockagent.data.panel import build_panel
                from stockagent.data.tw_stock_futures_day_trade import attach_stock_futures_day_trade_daily

                panel = build_panel(config.data.parquet_root, **_build_panel_kwargs(config))
                validate_futures_minute_data(
                    config.trading.tw_stock_futures_day_trade_minute_data_path,
                    daily_sha256=minute_receipt["source_daily_sha256"],
                    dates=np.asarray(panel.dates, dtype="datetime64[D]"),
                    daily_proxy_before=config.trading.tw_stock_futures_day_trade_daily_proxy_before,
                    participation=config.trading.max_volume_participation,
                    capacity_rounding=config.trading.tw_stock_futures_day_trade_minute_capacity_rounding,
                    quarantine_dates=config.trading.tw_stock_futures_day_trade_quarantine_dates,
                    quarantine_contract_days=config.trading.tw_stock_futures_day_trade_quarantine_contract_days,
                )
                # Match the actual training candidate check, including per-contract
                # source evidence; a dated manifest alone is not sufficient.
                attach_stock_futures_day_trade_daily(
                    panel, config.trading.tw_stock_futures_day_trade_data_path,
                    fee_per_contract_per_side_twd=config.trading.tw_stock_futures_day_trade_fee_twd,
                    integer_contracts=True,
                    max_volume_participation=config.trading.max_volume_participation,
                    minute_data_path=config.trading.tw_stock_futures_day_trade_minute_data_path,
                    minute_capacity_rounding=config.trading.tw_stock_futures_day_trade_minute_capacity_rounding,
                    daily_proxy_before=config.trading.tw_stock_futures_day_trade_daily_proxy_before,
                    quarantine_dates=config.trading.tw_stock_futures_day_trade_quarantine_dates,
                    quarantine_contract_days=config.trading.tw_stock_futures_day_trade_quarantine_contract_days,
                    residual_policy=config.trading.tw_stock_futures_day_trade_residual_policy,
                    final_settlement_path=config.trading.tw_futures_portfolio_final_settlement_path,
                    carry_evidence_path=config.trading.tw_stock_futures_day_trade_carry_evidence_path,
                    corporate_action_path=config.trading.tw_stock_futures_day_trade_corporate_action_path,
                    corporate_transition_path=config.trading.tw_stock_futures_day_trade_corporate_transition_path,
                    quarantined_carry_policy=config.trading.tw_stock_futures_day_trade_quarantined_carry_policy,
                )
                print(
                    f"[futures-minute preflight] verified {len(panel.dates)} panel sessions "
                    f"({panel.dates[0]}..{panel.dates[-1]}); explicit quarantined decision dates="
                    f"{config.trading.tw_stock_futures_day_trade_quarantine_dates}; explicit quarantined contract-days="
                    f"{config.trading.tw_stock_futures_day_trade_quarantine_contract_days}; no training started.",
                    flush=True,
                )
                return
        except (OSError, ValueError) as exc:
            raise SystemExit(str(exc)) from exc
    if not args.check_data_only:
        _maybe_relaunch_for_ddp(config, args)
    # Opt-in in-process diagnostics work in containers without ptrace/perf.
    # Trace only the canonical worker, never the waiting torchrun supervisor.
    trace_interval = os.environ.get("STOCKAGENT_TRAINING_STACK_INTERVAL_SECONDS")
    if trace_interval:
        import faulthandler

        interval = float(trace_interval)
        if not np.isfinite(interval) or interval < 1.0:
            raise ValueError("training stack interval must be finite and >= 1 second")
        faulthandler.dump_traceback_later(interval, repeat=True)
        atexit.register(faulthandler.cancel_dump_traceback_later)
    config_strategy = _resolve_multi_gpu_strategy(getattr(config.training, "multi_gpu_strategy", "auto"))
    cli_strategy = _resolve_multi_gpu_strategy(args.multi_gpu_strategy) if args.multi_gpu_strategy is not None else None
    active_strategy = "none" if args.check_data_only else (cli_strategy or config_strategy)
    _configure_local_rank_cpu_affinity(active_strategy)
    configured_cpu_threads = args.cpu_threads if args.cpu_threads is not None else config.environment.cpu_threads
    compile_threads = (
        args.torch_compile_threads
        if args.torch_compile_threads is not None
        else config.environment.torch_compile_threads
    )
    _configure_cpu_parallelism(
        cpu_threads=configured_cpu_threads,
        compile_threads=compile_threads,
        local_world_size=_local_world_size(active_strategy),
    )

    from stockagent.data.panel import build_panel
    from stockagent.data.walkforward import (
        validate_walk_forward_year_contract,
        year_boundary_offset_sessions, year_period_contract,
    )
    from stockagent.training.trainer import (
        _checkpoint_manifest,
        _finalize_isolated_training_lifecycle,
        _load_checkpoint,
        _load_completed_fold_result,
        _refresh_walkforward_artifacts,
        _validate_annual_day_trade_training_boundaries,
        run_inference,
        run_training,
    )

    startup_timing.checkpoint(
        "arguments_config_and_runtime_imports",
        config_path=str(Path(args.config).resolve()),
        active_strategy=str(active_strategy),
    )

    if args.seed is not None:
        config.training.seed = int(args.seed)
    if args.check_data_only:
        # Data acceptance is intentionally one process.  The resolved training
        # strategy remains in the YAML and is exercised by the bounded DDP
        # integration gate, but must not make a read-only preflight relaunch.
        pass
    elif args.multi_gpu_strategy is not None:
        config.training.multi_gpu_strategy = _resolve_multi_gpu_strategy(args.multi_gpu_strategy)
    else:
        # Downstream trainer code consumes the concrete runtime strategy.
        config.training.multi_gpu_strategy = active_strategy
    if args.cudnn_benchmark is not None:
        config.environment.cudnn_benchmark = bool(args.cudnn_benchmark)
    if args.torch_compile_mode is not None:
        config.training.torch_compile_mode = str(args.torch_compile_mode)
    if args.batch_size_train is not None:
        if args.batch_size_train < 1:
            raise ValueError(f"--batch-size-train must be >= 1, got {args.batch_size_train}")
        config.training.batch_size_train = int(args.batch_size_train)
    if args.batch_size_eval is not None:
        if args.batch_size_eval < 1:
            raise ValueError(f"--batch-size-eval must be >= 1, got {args.batch_size_eval}")
        config.training.batch_size_eval = int(args.batch_size_eval)
    if args.transformer_temporal_pooling is not None:
        config.training.transformer_base_portfolio.temporal_pooling = str(
            args.transformer_temporal_pooling
        )
    if args.transformer_d_model is not None:
        if args.transformer_d_model < 1:
            raise ValueError(
                f"--transformer-d-model must be >= 1, got {args.transformer_d_model}"
            )
        config.training.transformer_base_portfolio.d_model = int(
            args.transformer_d_model
        )
    if args.transformer_temporal_query_mode is not None:
        config.training.transformer_base_portfolio.temporal_query_mode = str(
            args.transformer_temporal_query_mode
        )
    if args.cache_train_tensors_on_gpu is not None:
        config.training.cache_train_tensors_on_gpu = bool(args.cache_train_tensors_on_gpu)
    if args.cache_eval_tensors_on_gpu is not None:
        config.training.cache_eval_tensors_on_gpu = bool(args.cache_eval_tensors_on_gpu)
    if args.epochs is not None:
        if args.epochs < 1:
            raise ValueError(f"--epochs must be >= 1, got {args.epochs}")
        config.training.epochs = int(args.epochs)
    if args.early_stopping_no_improve_ratio is not None:
        if args.early_stopping_no_improve_ratio < 0.0:
            raise ValueError(
                "--early-stopping-no-improve-ratio must be >= 0, got "
                f"{args.early_stopping_no_improve_ratio}"
            )
        config.training.early_stopping_no_improve_ratio = float(
            args.early_stopping_no_improve_ratio
        )
    if args.debug_timing_sync is not None:
        config.training.debug_timing_sync = bool(args.debug_timing_sync)
    if args.explain_after_each_fold is not None:
        config.training.explain_after_each_fold = bool(args.explain_after_each_fold)
    if args.explain_max_rows is not None:
        config.training.explain_max_rows = max(1, int(args.explain_max_rows))
    if args.explain_ig_steps is not None:
        config.training.explain_ig_steps = max(0, int(args.explain_ig_steps))
    if args.explain_ig_batch_size is not None:
        config.training.explain_ig_batch_size = max(0, int(args.explain_ig_batch_size))
    if args.explain_perturb is not None:
        config.training.explain_perturb = bool(args.explain_perturb)
    if args.explain_perturb_batch_size is not None:
        config.training.explain_perturb_batch_size = max(0, int(args.explain_perturb_batch_size))
    if args.explain_perturb_max_auto_batch_size is not None:
        config.training.explain_perturb_max_auto_batch_size = max(1, int(args.explain_perturb_max_auto_batch_size))
    if args.explain_perturb_max_input_elements is not None:
        config.training.explain_perturb_max_input_elements = max(1, int(args.explain_perturb_max_input_elements))
    if args.explain_umap is not None:
        config.training.explain_umap_enabled = bool(args.explain_umap)
    if args.explain_umap_max_points is not None:
        config.training.explain_umap_max_points = max(0, int(args.explain_umap_max_points))
    if args.explain_umap_max_projections is not None:
        config.training.explain_umap_max_projections = max(0, int(args.explain_umap_max_projections))
    if args.explain_write_plots is not None:
        config.training.explain_write_plots = bool(args.explain_write_plots)
    if args.explain_standard_plots is not None:
        config.training.explain_standard_plots = bool(args.explain_standard_plots)
    if args.save_daily_weights_csv is not None:
        config.training.save_daily_weights_table = bool(args.save_daily_weights_csv)
    if args.save_integer_share_heavy_csv is not None:
        config.training.save_integer_share_daily_weights_table = bool(args.save_integer_share_heavy_csv)
        config.training.save_integer_share_holdings_table = bool(args.save_integer_share_heavy_csv)
    if args.save_daily_weights_table is not None:
        config.training.save_daily_weights_table = bool(args.save_daily_weights_table)
    if args.save_integer_share_detail_tables is not None:
        config.training.save_integer_share_daily_weights_table = bool(args.save_integer_share_detail_tables)
        config.training.save_integer_share_holdings_table = bool(args.save_integer_share_detail_tables)
    if args.table_output_format is not None:
        config.training.table_output_format = str(args.table_output_format)
    if args.backtest_artifact_compression is not None:
        config.training.backtest_artifact_compression = str(args.backtest_artifact_compression)
    if args.defer_epoch_curve_plot_until_end is not None:
        config.training.defer_epoch_curve_plot_until_end = bool(args.defer_epoch_curve_plot_until_end)
    if args.minute_decision_chunk_rows is not None:
        if args.minute_decision_chunk_rows < 1:
            raise ValueError(
                "--minute-decision-chunk-rows must be >= 1, got "
                f"{args.minute_decision_chunk_rows}"
            )
        config.training.minute_decision_chunk_rows = int(
            args.minute_decision_chunk_rows
        )
    if args.minute_eval_decision_chunk_rows is not None:
        if args.minute_eval_decision_chunk_rows < 1:
            raise ValueError(
                "--minute-eval-decision-chunk-rows must be >= 1, got "
                f"{args.minute_eval_decision_chunk_rows}"
            )
        config.training.minute_eval_decision_chunk_rows = int(
            args.minute_eval_decision_chunk_rows
        )
    if args.postprocess_benchmark_after_fold is not None:
        config.training.postprocess_benchmark_after_fold = bool(args.postprocess_benchmark_after_fold)
    if args.postprocess_benchmark_after_best_val is not None:
        config.training.postprocess_benchmark_after_best_val = bool(args.postprocess_benchmark_after_best_val)
    if args.eval_backtest_chunk_rows is not None:
        config.training.eval_backtest_chunk_rows = max(1, int(args.eval_backtest_chunk_rows))
    if args.eval_backtest_chunk_rows_auto is not None:
        config.training.eval_backtest_chunk_rows_auto = bool(args.eval_backtest_chunk_rows_auto)
    if args.eval_backtest_compile is not None:
        config.training.eval_backtest_compile = bool(args.eval_backtest_compile)
        os.environ["STOCKAGENT_EVAL_BACKTEST_COMPILE"] = "1" if bool(args.eval_backtest_compile) else "0"
    if args.backtest_autotune is not None:
        config.training.backtest_autotune = bool(args.backtest_autotune)
    if args.backtest_compile is not None:
        config.training.backtest_compile = bool(args.backtest_compile)
    if args.backtest_compile_stateful is not None:
        config.training.backtest_compile_stateful = bool(args.backtest_compile_stateful)
    if args.backtest_compile_dynamic is not None:
        config.training.backtest_compile_dynamic = bool(args.backtest_compile_dynamic)
    _configure_cuda_runtime(cudnn_benchmark=bool(config.environment.cudnn_benchmark),
        use_tensor_cores=bool(config.environment.use_tensor_cores))
    _maybe_init_distributed_for_panel(active_strategy, config)
    # DDP model parameters are synchronized by the DDP constructor later, but
    # rank-local dropout/augmentation streams must not be identical. Seed only
    # after process-group initialization so rank is authoritative.
    _set_rank_local_seed(int(config.training.seed), active_strategy)

    # Keep runtime switches consistent with YAML config.
    os.environ["STOCKAGENT_BACKTEST_AUTOTUNE"] = "1" if config.training.backtest_autotune else "0"
    os.environ["STOCKAGENT_BACKTEST_COMPILE"] = "1" if config.training.backtest_compile else "0"
    os.environ["STOCKAGENT_BACKTEST_VERBOSE"] = "1" if config.training.backtest_verbose else "0"
    os.environ["STOCKAGENT_STRICT_NO_FALLBACK"] = "1" if config.training.strict_no_fallback else "0"
    os.environ["STOCKAGENT_BACKTEST_CHECKPOINT_CHUNK_ROWS"] = str(config.training.backtest_checkpoint_chunk_rows)
    os.environ["STOCKAGENT_AUTO_TORCH_COMPILE_SHARPE"] = "1" if config.training.auto_torch_compile_sharpe else "0"
    if config.training.compile_loss is not None:
        os.environ["STOCKAGENT_COMPILE_LOSS"] = "1" if config.training.compile_loss else "0"

    output_dir = args.output_dir if args.output_dir is not None else config.runner.output_dir
    startup_timing.bind(Path(output_dir) / "startup_timing.jsonl")
    startup_timing.checkpoint(
        "config_overrides_cuda_and_ddp_init",
        cuda_available=bool(torch.cuda.is_available()),
        cuda_device_count=int(torch.cuda.device_count()),
    )
    resume = args.resume if args.resume is not None else config.runner.resume
    if args.retrain_completed_folds is not None:
        os.environ["STOCKAGENT_RETRAIN_COMPLETED_FOLDS"] = "1" if bool(args.retrain_completed_folds) else "0"
    post_train_infer = args.post_train_infer if args.post_train_infer is not None else config.runner.post_train_infer
    isolate_train_folds = (
        args.isolate_train_folds
        if args.isolate_train_folds is not None
        else config.runner.isolate_train_folds
    )
    start_fold = args.start_fold if args.start_fold is not None else config.runner.start_fold

    if config.runner.require_cuda and not torch.cuda.is_available():
        raise RuntimeError(
            "CUDA is required by config (runner.require_cuda=true), "
            "but torch.cuda.is_available() is False. "
            "Please run on a GPU-enabled environment."
        )
    if config.environment.device == "cuda" and not torch.cuda.is_available():
        if config.training.strict_no_fallback:
            raise RuntimeError(
                "CUDA is unavailable while environment.device='cuda'; "
                "strict_no_fallback=true so CPU fallback is disabled."
            )
        config.environment.device = "cpu"
        print("[runner] CUDA unavailable; falling back to CPU because runner.require_cuda=false")

    from stockagent.training.mode_adapter import (
        dispatch_specialized_training_mode,
    )

    if dispatch_specialized_training_mode(
        config,
        output_dir=output_dir,
        mode=mode,
        resume=bool(resume),
        start_fold=start_fold,
        max_folds=args.max_folds,
        active_strategy=str(active_strategy),
        isolate_train_folds=bool(isolate_train_folds),
        startup_checkpoint=startup_timing.checkpoint,
    ):
        return

    with _panel_input_read_guard(config, mode=mode) as physical_public_feature_path:
        panel = _build_panel_rank_coordinated(build_panel, config, active_strategy, inference=mode == "infer",
                                              optional_history_panel_cache=args.optional_history_panel_cache)
        if (str(config.trading.execution_mode) == "tw_stock_context_futures_portfolio"
                and config.trading.tw_futures_portfolio_benchmark_mode == "tx_front_rolling_1x_gross"):
            from stockagent.data.panel import slice_panel_end
            from stockagent.data.tw_futures_benchmark import (
                tx_front_benchmark_source_end, resolve_tx_benchmark_path,
            )

            panel = slice_panel_end(
                panel,
                tx_front_benchmark_source_end(resolve_tx_benchmark_path(config.trading)),
            )
        if str(config.trading.execution_mode) == "tw_futures_portfolio_day":
            from stockagent.data.tw_futures_portfolio_daily import (
                attach_futures_portfolio_daily,
            )

            panel = attach_futures_portfolio_daily(
                panel,
                config.trading.tw_futures_portfolio_data_path,
                fee_per_side_twd_by_group={
                    "large": config.trading.tw_futures_portfolio_fee_large_twd,
                    "standard": config.trading.tw_futures_portfolio_fee_standard_twd,
                    "stock": config.trading.tw_futures_portfolio_fee_stock_twd,
                    "micro": config.trading.tw_futures_portfolio_fee_micro_twd,
                },
            )
        if str(config.trading.execution_mode) == "tw_stock_context_futures_portfolio":
            panel = _attach_configured_stock_context_futures_panel(panel, config)
            if (
                _distributed_rank() == 0
                and config.data.tw_futures_expiry_settlement_valuation
            ):
                futures_daily = panel.stock_context_futures_portfolio_daily
                if futures_daily is None:
                    raise RuntimeError("all-futures expiry sidecar was not attached")
                print(
                    "[all-futures expiry] official_final_settlement="
                    f"{futures_daily.expiry_final_settlement_path} "
                    "quarantined_incomplete_physical_contracts="
                    f"{futures_daily.expiry_settlement_quarantined_physical_contracts}",
                    flush=True,
                )
        if str(config.trading.execution_mode) in {
            "tw_stock_futures_day_trade",
            "tw_stock_futures_day_trade_0900",
            "tw_stock_futures_day_trade_0900_integer",
            "tw_stock_futures_day_trade_0845_minute",
        }:
            from stockagent.data.tw_stock_futures_day_trade import (
                attach_stock_futures_day_trade_daily,
            )

            panel = attach_stock_futures_day_trade_daily(
                panel,
                config.trading.tw_stock_futures_day_trade_data_path,
                fee_per_contract_per_side_twd=(
                    config.trading.tw_stock_futures_day_trade_fee_twd
                ),
                entry_price_source=(
                    config.trading.tw_stock_futures_day_trade_0900_entry_source
                    if str(config.trading.execution_mode)
                    in {
                        "tw_stock_futures_day_trade_0900",
                        "tw_stock_futures_day_trade_0900_integer",
                    }
                    else "daily_session_open"
                ),
                entry_0900_data_path=(
                    config.trading.tw_stock_futures_day_trade_0900_data_path
                    if str(config.trading.execution_mode)
                    == "tw_stock_futures_day_trade_0900"
                    and str(
                        config.trading.tw_stock_futures_day_trade_0900_entry_source
                    ).strip().lower()
                    == "post_0900_trade_sidecar"
                    else None
                ),
                integer_contracts=(
                    str(config.trading.execution_mode)
                    in {"tw_stock_futures_day_trade_0900_integer", "tw_stock_futures_day_trade_0845_minute"}
                ),
                minute_data_path=(
                    config.trading.tw_stock_futures_day_trade_minute_data_path
                    if config.trading.execution_mode == "tw_stock_futures_day_trade_0845_minute"
                    else None
                ),
                max_volume_participation=(
                    config.trading.max_volume_participation
                ),
                minute_capacity_rounding=config.trading.tw_stock_futures_day_trade_minute_capacity_rounding,
                daily_proxy_before=config.trading.tw_stock_futures_day_trade_daily_proxy_before,
                quarantine_dates=config.trading.tw_stock_futures_day_trade_quarantine_dates,
                quarantine_contract_days=config.trading.tw_stock_futures_day_trade_quarantine_contract_days,
                residual_policy=config.trading.tw_stock_futures_day_trade_residual_policy,
                carry_evidence_path=config.trading.tw_stock_futures_day_trade_carry_evidence_path,
                corporate_action_path=config.trading.tw_stock_futures_day_trade_corporate_action_path,
                corporate_transition_path=config.trading.tw_stock_futures_day_trade_corporate_transition_path,
                quarantined_carry_policy=config.trading.tw_stock_futures_day_trade_quarantined_carry_policy,
                final_settlement_path=config.trading.tw_futures_portfolio_final_settlement_path,
            )
            if config.trading.tw_stock_futures_day_trade_residual_policy == "carry" and _distributed_rank() == 0:
                from downloader.artifact_io import atomic_write_json
                atomic_write_json(Path(output_dir) / "futures_carry_physical_contracts.json",
                                  panel.stock_futures_day_trade_daily.carry_metadata)
        if (
            str(config.trading.execution_mode) == "tw_day_trade"
            and config.data.day_trade_minute_execution_root is not None
        ):
            from stockagent.data.tw_day_trade_execution import (
                load_tw_day_trade_execution_tape,
            )

            if panel.open_prices is None:
                raise RuntimeError(
                    "daily minute-execution loss requires official panel open prices"
                )
            if panel.daily_volumes is None:
                raise RuntimeError(
                    "hybrid daily/minute execution loss requires daily share volume "
                    "for the pre-minute-data uniform-minute 50% participation cap"
                )
            def _load_execution_tape():
                return load_tw_day_trade_execution_tape(
                    config.data.day_trade_minute_execution_root,
                    panel_dates=panel.dates,
                    panel_symbols=panel.symbols,
                    official_open_prices=panel.open_prices,
                    official_close_prices=panel.close_prices,
                    daily_volume_shares=panel.daily_volumes,
                    cache_dir=config.data.day_trade_minute_execution_cache_dir,
                    allow_daily_proxy=(
                        config.data.day_trade_minute_execution_allow_daily_proxy
                    ),
                    daily_proxy_price_policy=config.data.day_trade_minute_execution_daily_proxy_price_policy,
                    policy=config.data.day_trade_minute_execution_policy,
                    **({"materialization_year": args.inference_year} if args.inference_year is not None else {}),
                )

            if _distributed_ready() and _distributed_world_size() > 1:
                tape_error = None
                if _distributed_rank() == 0:
                    try:
                        panel.day_trade_minute_execution = _load_execution_tape()
                    except Exception as exc:
                        tape_error = exc
                _raise_if_distributed_phase_failed(
                    "rank0_day_trade_execution_tape", tape_error
                )
                if _distributed_rank() != 0:
                    try:
                        panel.day_trade_minute_execution = _load_execution_tape()
                    except Exception as exc:
                        tape_error = exc
                _raise_if_distributed_phase_failed(
                    "worker_day_trade_execution_tape", tape_error
                )
            else:
                panel.day_trade_minute_execution = _load_execution_tape()
            if config.trading.tw_day_trade_unlimited_margin_conversion:
                from stockagent.data.tw_day_trade_carry_source import (
                    build_prepared_day_trade_carry_source,
                )

                def _load_physical_source():
                    return build_prepared_day_trade_carry_source(
                        panel=panel,
                        minute_root=config.data.day_trade_minute_execution_root,
                        public_feature_path=physical_public_feature_path,
                        cache_dir=config.data.day_trade_minute_execution_cache_dir,
                        allow_daily_proxy=(
                            config.data.day_trade_minute_execution_allow_daily_proxy
                        ),
                        daily_proxy_price_policy=(
                            config.data.day_trade_minute_execution_daily_proxy_price_policy
                        ),
                        corporate_action_mode=config.trading.tw_corporate_action_mode,
                        subscription_right_policy=(
                            config.trading.tw_day_trade_subscription_right_policy
                        ),
                        entry_remainder_policy=config.trading.tw_day_trade_entry_remainder_policy,
                        terminal_liquidation_unlimited_capacity=(
                            config.trading.tw_day_trade_terminal_liquidation_unlimited_capacity
                        ),
                        short_limit_up_penalty_rate=(
                            config.trading.tw_day_trade_short_limit_up_penalty_rate
                        ),
                        sparse_event_slots=(
                            config.training.day_trade_sparse_event_slots
                            if config.training.day_trade_sparse_events
                            else None
                        ),
                        **({"materialization_year": args.inference_year} if args.inference_year is not None else {}),
                    )

                if _distributed_ready() and _distributed_world_size() > 1:
                    source_error = None
                    if _distributed_rank() == 0:
                        try:
                            panel.day_trade_carry_source = _load_physical_source()
                        except Exception as exc:
                            source_error = exc
                    _raise_if_distributed_phase_failed(
                        "rank0_day_trade_physical_source", source_error
                    )
                    if _distributed_rank() != 0:
                        try:
                            panel.day_trade_carry_source = _load_physical_source()
                        except Exception as exc:
                            source_error = exc
                    _raise_if_distributed_phase_failed(
                        "worker_day_trade_physical_source", source_error
                    )
                else:
                    panel.day_trade_carry_source = _load_physical_source()
    if str(config.trading.execution_mode) in {
        "tw_index_futures_day",
        "tw_index_derivatives_day",
    }:
        from stockagent.data.tw_index_futures import (
            build_causal_taifex_futures_model_context,
            load_taifex_index_futures_day_session,
        )

        panel.index_futures_day_session = load_taifex_index_futures_day_session(
            config.trading.tw_index_futures_data_path,
            panel_dates=panel.dates,
        )
        panel.index_futures_reference_product = (
            config.trading.tw_index_futures_reference_product
        )
        if str(config.trading.execution_mode) == "tw_index_futures_day":
            from stockagent.backtest.tw_index_futures import (
                FuturesCostSchedule,
                build_tw_index_futures_day_execution_tensor,
            )
            from stockagent.data.tw_all_futures import (
                load_taifex_all_futures_afterhours_context,
                load_taifex_all_futures_front_context,
            )

            total_fees = tuple(
                float(value)
                for value in config.trading.tw_index_futures_total_fee_per_side_twd
            )
            exchange_fees = tuple(
                float(value)
                for value in config.trading.tw_index_futures_exchange_and_clearing_fee_per_side_twd
            )
            schedule = FuturesCostSchedule(
                tax_rate=float(
                    config.trading.tw_index_futures_sell_transaction_tax_rate
                ),
                exchange_and_clearing_fee_per_side_twd=exchange_fees,
                broker_fee_per_side_twd=tuple(
                    total - exchange
                    for total, exchange in zip(
                        total_fees, exchange_fees, strict=True
                    )
                ),
                slippage_points_per_side=tuple(
                    float(value)
                    for value in config.trading.tw_index_futures_slippage_points_per_side
                ),
                basket_fee_penalty=float(
                    config.trading.tw_index_futures_basket_fee_penalty
                ),
            )
            all_features, all_mask, all_symbols = (
                load_taifex_all_futures_front_context(
                    config.trading.tw_index_futures_all_products_context_path,
                    panel_dates=panel.dates,
                )
            )
            context_feature_blocks = [all_features]
            context_mask_blocks = [all_mask]
            afterhours_context_path = (
                config.trading.tw_index_futures_all_products_afterhours_context_path
            )
            context_symbols = (
                [f"DAY:{symbol}" for symbol in all_symbols]
                if afterhours_context_path is not None
                else list(all_symbols)
            )
            if afterhours_context_path is not None:
                night_features, night_mask, night_symbols = (
                    load_taifex_all_futures_afterhours_context(
                        afterhours_context_path,
                        panel_dates=panel.dates,
                    )
                )
                context_feature_blocks.append(night_features)
                context_mask_blocks.append(night_mask)
                context_symbols.extend(
                    f"NIGHT:{symbol}" for symbol in night_symbols
                )
            index_features, index_mask = build_causal_taifex_futures_model_context(
                panel.index_futures_day_session
            )
            context_feature_blocks.append(index_features)
            context_mask_blocks.append(index_mask)
            panel.index_futures_candidate_features = np.concatenate(
                context_feature_blocks, axis=1
            )
            panel.index_futures_candidate_mask = np.concatenate(
                context_mask_blocks, axis=1
            )
            panel.index_futures_context_symbols = tuple(context_symbols) + tuple(
                panel.index_futures_day_session.tenor_action_symbols()
            )
            panel.index_futures_execution_returns = (
                build_tw_index_futures_day_execution_tensor(
                    panel.index_futures_day_session,
                    cost_schedule=schedule,
                )
            )
        if str(config.trading.execution_mode) == "tw_index_derivatives_day":
            from stockagent.data.tw_index_options_daily import (
                combine_taifex_option_chains,
                load_taifex_option_full_chain,
            )
            from stockagent.data.tw_index_derivatives_day import (
                TAIFEX_INDEX_DERIVATIVE_ACTION_COUNT_V4,
                build_causal_derivative_day_candidates,
                load_taiex_opening_index,
            )

            panel.index_options_monthly_day_session = (
                load_taifex_option_full_chain(
                    config.trading.tw_index_options_monthly_data_path,
                    expected_series_scope="monthly",
                    panel_dates=panel.dates,
                )
            )
            panel.index_options_weekly_day_session = (
                load_taifex_option_full_chain(
                    config.trading.tw_index_options_weekly_data_path,
                    expected_series_scope="weekly",
                    panel_dates=panel.dates,
                )
            )
            panel.index_options_chain_day_session = combine_taifex_option_chains(
                panel.index_options_monthly_day_session,
                panel.index_options_weekly_day_session,
            )
            option_costs = {
                "fixed_fee_per_contract_per_side_twd": (
                    config.trading.tw_index_derivatives_day_option_fixed_fee_per_contract_per_side_twd
                ),
                "transaction_tax_rate": (
                    config.trading.tw_index_derivatives_day_option_transaction_tax_rate
                ),
                "slippage_points_per_side": (
                    config.trading.tw_index_derivatives_day_option_slippage_points_per_side
                ),
            }
            allow_option_short = bool(
                config.trading.tw_index_derivatives_day_allow_option_short
            )
            taiex_opening_index = (
                load_taiex_opening_index(
                    config.trading.tw_index_derivatives_day_underlying_index_path,
                    panel_dates=panel.dates,
                )
                if allow_option_short
                else None
            )
            panel.index_derivatives_day_candidates = (
                build_causal_derivative_day_candidates(
                    panel.index_futures_day_session,
                    panel.index_options_chain_day_session,
                    reference_product=(
                        config.trading.tw_index_futures_reference_product
                    ),
                    allow_option_short=allow_option_short,
                    option_risk_margin_a_twd=float(
                        config.trading.tw_index_derivatives_day_option_risk_margin_a_twd
                    ),
                    option_risk_margin_b_twd=float(
                        config.trading.tw_index_derivatives_day_option_risk_margin_b_twd
                    ),
                    option_margin_schedule_as_of=str(
                        config.trading.tw_index_derivatives_day_option_margin_schedule_as_of
                    ),
                    underlying_index_open_prices=taiex_opening_index,
                    option_margin_underlying_source=(
                        "official_twse_taiex_opening_index:"
                        f"{config.trading.tw_index_derivatives_day_underlying_index_path}"
                    ),
                    **option_costs,
                )
            )
            panel.index_derivatives_candidate_features = (
                panel.index_derivatives_day_candidates.option_candidate_features
            )
            panel.index_derivatives_candidate_mask = (
                panel.index_derivatives_day_candidates.candidate_mask()
            )
            panel.index_derivatives_simple_returns = (
                panel.index_derivatives_day_candidates.simple_returns()
            )
            if panel.index_derivatives_simple_returns.shape[1] != (
                TAIFEX_INDEX_DERIVATIVE_ACTION_COUNT_V4
            ):
                raise RuntimeError("relative-tenor derivative action width mismatch")
        reference_valid = panel.index_futures_day_session.reference_tradable_mask(
            panel.index_futures_reference_product
        )
        benchmark_valid = (
            panel.index_futures_day_session.reference_rolling_buy_hold_tradable_mask(
                panel.index_futures_reference_product
            )
        )
        benchmark_rolls = (
            panel.index_futures_day_session.reference_front_month_roll_mask(
                panel.index_futures_reference_product
            )
        )
        print(
            "[runner] attached TAIFEX TX/MTX/TMF day-session executor data: "
            f"valid_intraday_rows={int(reference_valid.sum())}/{panel.num_dates}, "
            f"valid_rolling_benchmark_rows={int(benchmark_valid.sum())}/"
            f"{panel.num_dates}, rolls={int(benchmark_rolls.sum())}",
            flush=True,
        )
        if str(config.trading.execution_mode) == "tw_index_futures_day":
            causal_mask = np.asarray(
                panel.index_futures_candidate_mask, dtype=bool
            )
            execution_rows = np.isfinite(
                np.asarray(panel.index_futures_execution_returns)[..., 0]
            )
            print(
                "[runner] attached joint stock+futures model context: "
                f"all_root_inputs={len(panel.index_futures_context_symbols) - 18}, "
                f"total_futures_tokens={len(panel.index_futures_context_symbols)}, "
                "executable_actions=TX/MTX/TMF x E1..E6=18, "
                f"max_causal_tokens={int(causal_mask.sum(axis=1).max())}, "
                f"max_executable_contracts={int(execution_rows.sum(axis=1).max())}",
                flush=True,
            )
        if str(config.trading.execution_mode) == "tw_index_derivatives_day":
            candidates = panel.index_derivatives_day_candidates
            option_visible = np.asarray(candidates.option_candidate_mask, dtype=bool)
            option_valid = np.isfinite(candidates.option_simple_returns)
            print(
                "[runner] attached causal relative-tenor derivative panel: "
                f"futures_tenors=6, option_capacity={option_valid.shape[1]}, "
                f"option_max_candidates={int(option_visible.sum(axis=1).max())}, "
                f"option_max_executable={int(option_valid.sum(axis=1).max())}; "
                "prices are official first/last daily trades, not simultaneous quotes",
                flush=True,
            )
    startup_timing.checkpoint(
        "panel_build_or_cache_load",
        rows=int(panel.num_dates),
        symbols=int(panel.num_symbols),
        features=int(len(panel.feature_names)),
    )
    validate_walk_forward_year_contract(
        panel.dates,
        expected_first_year=config.walk_forward.expected_first_year,
        require_contiguous_years=config.walk_forward.require_contiguous_years,
    )
    checkpoint = None
    if mode == "infer" and start_fold is not None:
        checkpoint_path = Path(output_dir) / f"fold_{int(start_fold):02d}" / "checkpoint_best.pt"
        if checkpoint_path.exists():
            checkpoint = _load_checkpoint(checkpoint_path)
    all_folds = _build_requested_walk_forward_folds(
        panel.dates, config, checkpoint=checkpoint, requested_fold=start_fold,
    )
    if year_boundary_offset_sessions(config) and _distributed_rank() == 0:
        from downloader.artifact_io import atomic_write_json
        boundary_proof = year_period_contract(panel.dates, year_boundary_offset_sessions(config))
        atomic_write_json(Path(output_dir) / 'walkforward_period_boundaries.json', boundary_proof)
        for boundary_fold in all_folds:
            if start_fold is None or boundary_fold.fold_id >= int(start_fold):
                print(f"[annual boundary] fold={boundary_fold.fold_id} offset_sessions={boundary_proof['offset_sessions']} "
                      f"train={panel.dates[boundary_fold.train_indices[0]]}..{panel.dates[boundary_fold.train_indices[-1]]} "
                      f"val={panel.dates[boundary_fold.val_indices[0]]}..{panel.dates[boundary_fold.val_indices[-1]]} "
                      f"test={panel.dates[boundary_fold.test_indices[0]]}..{panel.dates[boundary_fold.test_indices[-1]]}", flush=True)
    if checkpoint is not None:
        checkpoint_fold = next(fold for fold in all_folds if fold.fold_id == int(start_fold))
        print(
            "[runner] restored checkpoint-defined inference fold "
            f"fold={checkpoint_fold.fold_id} "
            f"train={checkpoint_fold.train_years[0]}-{checkpoint_fold.train_years[-1]} "
            f"val={checkpoint_fold.val_years} test={checkpoint_fold.test_years}",
            flush=True,
        )
    startup_timing.checkpoint(
        "walk_forward_validation_and_fold_build",
        folds=int(len(all_folds)),
    )
    folds = list(all_folds)
    if start_fold is not None:
        if start_fold < 1:
            raise ValueError(f"start_fold must be >= 1, got {start_fold}")
        total_folds = len(folds)
        folds = [fold for fold in folds if fold.fold_id >= start_fold]
        if not folds:
            raise ValueError(
                f"start_fold={start_fold} is out of range (total folds: {total_folds})"
            )
        print(
            f"[runner] start_fold={start_fold}: selected {len(folds)}/{total_folds} folds"
        )
    if args.max_folds is not None:
        if args.max_folds < 1:
            raise ValueError(f"--max-folds must be >= 1, got {args.max_folds}")
        original_count = len(folds)
        folds = folds[: int(args.max_folds)]
        print(f"[runner] max_folds={args.max_folds}: selected {len(folds)}/{original_count} folds")
    folds = _order_training_folds(folds, order=args.fold_order,
        warm_start_from_previous_fold=config.training.warm_start_from_previous_fold)
    print(f"[runner] fold_order={args.fold_order}: {[fold.fold_id for fold in folds]}")
    startup_timing.checkpoint(
        "fold_filtering_and_trainer_handoff",
        selected_folds=int(len(folds)),
        fold_order=args.fold_order,
        selected_fold_ids=[fold.fold_id for fold in folds],
        mode=str(mode),
        resume=bool(resume),
    )
    annual_boundary_report = (
        _validate_annual_day_trade_training_boundaries(panel, folds, config)
        if str(mode).strip().lower() == "train"
        else None
    )
    if annual_boundary_report is not None:
        covered_years = sum(
            len(group["years"])
            for group in annual_boundary_report["groups"]
        )
        print(
            "[annual episodes] preflight verified lookback as context only; "
            f"complete_calendar_year_accounts={covered_years}",
            flush=True,
        )
    if args.check_data_only:
        from stockagent.training.trainer import _validate_tx_account_report_plan

        _validate_tx_account_report_plan(panel, folds, config)
        source = getattr(panel, "day_trade_carry_source", None)
        source_payload = (
            None
            if source is None
            else {
                "release_id": str(source.release_id),
                "sessions": int(len(source)),
                "symbols": int(len(source.universe)),
                "audit_receipt": source.audit_receipt,
            }
        )
        print(
            "[data preflight] accepted exact configured sources; "
            f"panel_sessions={panel.num_dates} panel_symbols={panel.num_symbols} "
            f"panel_features={len(panel.feature_names)} folds={len(folds)} "
            f"physical_carry={json.dumps(source_payload, sort_keys=True)}; "
            "no model, optimizer, checkpoint, or fold-completion marker was started.",
            flush=True,
        )
        return
    isolate_this_run = _should_isolate_selected_folds(
        mode=str(mode),
        isolate_train_folds=bool(isolate_train_folds),
        folds=folds,
    )
    if mode == "infer":
        panel.inference_year = args.inference_year
        results = run_inference(
            panel,
            folds,
            config,
            output_dir,
            deployment_folds=all_folds,
            **({"inference_year": args.inference_year} if args.inference_year is not None else {}),
        )
    elif isolate_this_run:
        print(
            "[runner] fold process isolation enabled: each selected fold will "
            "use the same train.py/run_training path in a fresh CUDA process",
            flush=True,
        )
        experiment_manifest = _checkpoint_manifest(panel, config)
        completed_before_launch: dict[int, object] = {}
        if (
            resume
            and os.environ.get("STOCKAGENT_RETRAIN_COMPLETED_FOLDS", "0") != "1"
        ):
            for fold in folds:
                completed = _load_completed_fold_result(
                    Path(output_dir),
                    int(fold.fold_id),
                    expected_manifest=experiment_manifest,
                    expected_fold=fold,
                )
                if completed is not None:
                    completed_before_launch[int(fold.fold_id)] = completed
        pending_folds = [
            fold
            for fold in folds
            if int(fold.fold_id) not in completed_before_launch
        ]
        if completed_before_launch:
            print(
                "[runner] isolated resume preflight: skipping "
                f"{len(completed_before_launch)} contract-compatible completed "
                f"fold(s); launching {len(pending_folds)} pending fold(s)",
                flush=True,
            )
        # Run one child at a time and publish the cumulative root-level
        # walk-forward report immediately after each successful fold. Loading
        # every currently complete fold is required here: an isolated child is
        # deliberately restricted to one fold and cannot construct a stitched
        # Fold 1..N deployment report by itself.
        for pending_fold in pending_folds:
            _run_isolated_train_fold_processes(
                (pending_fold,),
                argv=sys.argv[1:],
                output_dir=output_dir,
            )
            partial_results = []
            for selected_fold in folds:
                completed = _load_completed_fold_result(
                    Path(output_dir),
                    int(selected_fold.fold_id),
                    expected_manifest=experiment_manifest,
                    expected_fold=selected_fold,
                )
                if completed is not None:
                    partial_results.append(completed)
            if not partial_results:
                raise RuntimeError(
                    "isolated fold child exited successfully without any "
                    "contract-compatible completed fold artifacts"
                )
            _refresh_walkforward_artifacts(
                Path(output_dir),
                partial_results,
                panel=panel,
                config=config,
            )
            print(
                "[runner] cumulative walk-forward plots refreshed after "
                f"fold={int(pending_fold.fold_id)} "
                f"completed_folds={len(partial_results)}",
                flush=True,
            )
        if post_train_infer:
            _run_isolated_post_train_inference(argv=sys.argv[1:])
        results = []
        for fold in folds:
            completed = _load_completed_fold_result(
                Path(output_dir),
                int(fold.fold_id),
                expected_manifest=experiment_manifest,
                expected_fold=fold,
            )
            if completed is None:
                raise RuntimeError(
                    "isolated fold child exited successfully without complete "
                    f"artifacts: fold={int(fold.fold_id)}"
                )
            results.append(completed)
        # Rebuild once more from the final authoritative result set before
        # lifecycle completion. Per-fold cumulative refreshes above guarantee
        # that the same plots are already available while training is running.
        _refresh_walkforward_artifacts(
            Path(output_dir),
            results,
            panel=panel,
            config=config,
        )
        _finalize_isolated_training_lifecycle(
            panel,
            folds,
            config,
            Path(output_dir),
            results,
        )
    else:
        results = run_training(
            panel,
            folds,
            config,
            output_dir,
            resume=resume,
            profile_timing=args.profile_timing,
            deployment_folds=all_folds,
        )
        if post_train_infer:
            post_train_dist_ready = (
                torch.distributed.is_available()
                and torch.distributed.is_initialized()
            )
            post_train_is_rank0 = (
                not post_train_dist_ready
                or int(torch.distributed.get_rank()) == 0
            )
            post_train_wait_group = (
                torch.distributed.new_group(
                    backend="gloo",
                    timeout=timedelta(hours=24),
                )
                if post_train_dist_ready
                else None
            )
            if post_train_is_rank0:
                print("[post-train] running inference+plot pass on saved models...")
                results = run_inference(
                    panel,
                    folds,
                    config,
                    output_dir,
                    deployment_folds=all_folds,
                )
            if post_train_dist_ready:
                # Every rank must remain alive until rank 0 finishes the
                # one-copy artifact pass. Use a CPU group because slow XFS
                # artifact writes must not occupy a GPU or trip NCCL's
                # collective watchdog.
                torch.distributed.barrier(group=post_train_wait_group)
                torch.distributed.destroy_process_group(post_train_wait_group)

    dist_ready = torch.distributed.is_available() and torch.distributed.is_initialized()
    is_rank0 = (not dist_ready) or int(torch.distributed.get_rank()) == 0
    if is_rank0:
        summary_path = Path(output_dir) / "summary.json"
        summary_path.parent.mkdir(parents=True, exist_ok=True)
        with summary_path.open("w", encoding="utf-8") as handle:
            json.dump([asdict(result) for result in results], handle, indent=2)

        for result in results:
            reporting_leverage = float(config.trading.reporting_leverage)
            canonical_sharpe = float(result.test_metrics.get("sharpe", 0.0))
            canonical_sortino = float(result.test_metrics.get("sortino", 0.0))
            print(
                json.dumps(
                    {
                        "fold_id": result.fold_id,
                        "train_years": result.train_years,
                        "val_years": result.val_years,
                        "test_years": result.test_years,
                        "best_val_loss": result.best_val_loss,
                        "reporting_leverage_multiplier": reporting_leverage,
                        "canonical_sharpe": canonical_sharpe,
                        "canonical_sortino": canonical_sortino,
                        "test_metrics": result.test_metrics,
                    },
                    ensure_ascii=False,
                )
            )
    if dist_ready:
        torch.distributed.destroy_process_group()


def _run_entrypoint() -> None:
    from stockagent.live.tw_public_source_guard import TWPublicSourceUpdatePending
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred

    try:
        main()
    except (TWPublicSourceUpdatePending, CapacityDeferred) as exc:
        # A pinned service may still be running the preceding source guard.
        # Its ordinary traceback remains valid until both sides are admitted.
        try:
            from stockagent.live.tw_public_source_guard import report_maintenance_pending_to_parent
        except ImportError:
            pass
        else:
            report_maintenance_pending_to_parent(exc)
        raise


if __name__ == "__main__":
    _run_entrypoint()
