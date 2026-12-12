"""Read-only inventory of live StockAgent trainers and their lifecycle reports."""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import hashlib
import os
from pathlib import Path
import re

from stockagent.live.training_monitor import (
    EXPERIMENT_KEY, PHASES, _epoch_tail, _file_token, _integer, _mapping, _number, _read_json, _timestamp,
    _with_final_replay_progress, dataset_version, live_key_for_path, read_epoch_curve, training_experiment_key,
)


SNAPSHOT_PATH = Path("/var/lib/stockagent-training-monitor/live.json")
CONTRACT = "stockagent_live_training_v1"
LOSS_CONTRACT = "stockagent_live_training_loss_v1"
REFRESH_SECONDS = 10
NODE_STALE_SECONDS = 3 * REFRESH_SECONDS + 5
PROGRESS_STALE_SECONDS = 120
NODE_ID = re.compile(r"[A-Za-z0-9_-]{1,40}")
JOB_ID = re.compile(r"[0-9a-f]{24}")
CURVE_REVISION = re.compile(r"[0-9a-f]{64}")
MAX_CURVE_BYTES = 32 * 1024**2
MAX_EPOCHS = 100_000
_PYTHON = re.compile(r"python(?:[23](?:\.\d+)?)?")
_TORCH_MODULES = {"torch.distributed.run", "torch.distributed.launch"}
_DISPLAY_TEXT = re.compile(r"[\w .()×+\-]{1,140}")
_GROUP = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,125}")
_WORK_UNITS = {"window", "batch", "session", "day", "row", "epoch", "sample", "event", "step", "bar"}


def _display(value):
    return value if isinstance(value, str) and _DISPLAY_TEXT.fullmatch(value) else None


def _option(args, name):
    value = None
    for i, arg in enumerate(args):
        if arg == name and i + 1 < len(args):
            value = args[i + 1]
        elif arg.startswith(name + "="):
            value = arg.split("=", 1)[1]
    return value


def _trainer_argv(argv):
    """Recognize an entry point, without treating a shell command as a worker."""
    if not argv:
        return None
    program = Path(argv[0]).name
    launch = program == "torchrun"
    args = iter(argv[1:])
    if _PYTHON.fullmatch(program):
        for token in args:
            if token == "-m":
                module = next(args, "")
                if module == "train":
                    return "train.py", list(args), False
                if module not in _TORCH_MODULES:
                    return None
                launch = True
                break
            if token in {"-W", "-X"}:
                next(args, None)
                continue
            if re.fullmatch(r"-(?:[uBEOsIP]+|[WX].+)", token):
                continue
            return (token, list(args), False) if Path(token).name == "train.py" else None
    if launch:
        for token in args:
            if not token.startswith("-") and Path(token).name == "train.py":
                return token, list(args), True
    return None


@dataclass(frozen=True)
class Process:
    pid: int
    parent: int
    ticks: int
    state: str


@dataclass(frozen=True)
class Trainer:
    process: Process
    cwd: Path
    config: Path
    output: str | None
    launcher: bool

    @property
    def invocation(self):
        output = (self.cwd / self.output).absolute() if self.output else None
        return self.cwd, self.config, output


def _process(path):
    try:
        fields = (path / "stat").read_text().rsplit(") ", 1)[1].split()
        return Process(int(path.name), int(fields[1]), int(fields[19]), fields[0])
    except (OSError, IndexError, ValueError):
        return None


def _trainer(path, process, known_sources):
    try:
        with (path / "cmdline").open("rb") as stream:
            raw = stream.read(64 * 1024 + 1)
        if not raw.endswith(b"\0") or len(raw) > 64 * 1024:
            return None
        command = _trainer_argv([os.fsdecode(arg) for arg in raw[:-1].split(b"\0")])
        if command is None or not _PYTHON.fullmatch(Path(os.readlink(path / "exe")).name):
            return None
        entry, args, launcher = command
        if "--check-data-only" in args or _option(args, "--mode") == "infer":
            return None
        cwd = Path(os.readlink(path / "cwd"))
        if not cwd.is_absolute():
            return None
        source = (cwd / entry).resolve()
        if source not in known_sources:
            known_sources[source] = (source.is_file() and (source.parent / "stockagent/config.py").is_file()
                                     and (source.parent / "stockagent/training/lifecycle.py").is_file())
        if not known_sources[source]:
            return None
        config = cwd / (_option(args, "--config") or "configs/markets/tw.yaml")
        return Trainer(process, cwd, config, _option(args, "--output-dir"), launcher), _option(args, "--mode")
    except (OSError, ValueError, RuntimeError):
        return None


def _groups(processes, trainers):
    groups = defaultdict(list)
    for pid, trainer in trainers.items():
        leader = pid
        parent = trainer.process.parent
        while parent in processes and processes[parent].ticks <= trainer.process.ticks:
            if parent in trainers and trainers[parent].invocation == trainer.invocation:
                leader = parent
            parent = processes[parent].parent
        groups[leader].append(trainer)
    return groups


def _market(mode, data):
    if mode in {"tw_day_trade", "tw_minute"}:
        return "tw-day-trade"
    if mode == "tw_overnight":
        return "tw-overnight"
    if mode == "tw_index_derivatives_day":
        return "tw-futures-options"
    if mode.startswith("tw_index_options_"):
        return "tw-options"
    if mode == "tw_index_derivatives_tick" or (mode.startswith("tw_") and "futures" in mode):
        return "tw-futures"
    if mode == "tw_cash":
        return "tw-cash"
    root_parts = set()
    for value in (data.get("parquet_root"), data.get("minute_parquet_root")):
        if isinstance(value, str):
            root_parts.update(Path(value).parts)
    if (mode.startswith("crypto_") or data.get("crypto_exchange_scope")
            or root_parts & {"data_crypto", "data_okx", "data_bybit", "data_binance", "data_coinbase"}):
        return "crypto"
    if root_parts & {"us_stocks", "us_etfs", "data_us", "data_us_public"}:
        return "us-equity"
    if root_parts & {"data_tw_public", "data_tw_stocks", "data_tw"}:
        return "tw-cash"
    return "other"


def _run_progress(root, started, now):
    """Old progress from the same output directory cannot attest to this run."""
    progress = _with_final_replay_progress(root, _read_json(root / "progress.json", limit=1024**2))
    reported_start = _timestamp(progress.get("started_at"))
    updated = _timestamp(progress.get("updated_at"))
    if (progress.get("schema_version") != 1 or progress.get("run_mode") != "train" or not reported_start or not updated
            or datetime.fromisoformat(reported_start).timestamp() < started - 2
            or not datetime.fromisoformat(reported_start) <= datetime.fromisoformat(updated) <= now + timedelta(seconds=2)):
        return {}, None, {}, None
    group = _mapping(progress.get("group")).get("name")
    path = root / group / "epoch_curve.jsonl" if isinstance(group, str) and _GROUP.fullmatch(group) else None
    curve = _epoch_tail(path) if path else {}
    curve_epoch = _integer(curve.get("epoch"))
    epoch = _integer(_mapping(progress.get("epoch")).get("current"))
    if curve_epoch is None or epoch is None or curve_epoch > epoch:
        curve = {}
    return progress, updated, curve, path


def _run_root(trainer, config):
    output = trainer.output or _mapping(config.get("runner")).get("output_dir", "artifacts")
    return trainer.cwd / output if isinstance(output, str) and output else None


def _project(leader, workers, config, root, shared_root, identity, now, repo, known_curves):
    process = leader.process
    boot, boot_id, ticks = identity
    started = boot + process.ticks / ticks
    job_id = hashlib.sha256(f"{boot_id}:{process.pid}:{process.ticks}".encode()).hexdigest()[:24]
    progress, updated, curve, curve_path = (
        _run_progress(root, started, now) if root and not shared_root else ({}, None, {}, None)
    )
    phase = progress.get("phase")
    phase = phase if isinstance(phase, str) and phase in PHASES else "setup"
    state = "starting"
    if all(worker.process.state in {"T", "t"} for worker in workers or [leader]):
        state = "paused"
    elif shared_root:
        state = "shared_output"
    elif updated:
        if phase in {"failed", "complete"}:
            state = phase
        elif (now - datetime.fromisoformat(updated)).total_seconds() > PROGRESS_STALE_SECONDS:
            state = "pending"
        else:
            state = "running"

    fold, epoch, work = (_mapping(progress.get(field)) for field in ("fold", "epoch", "work"))
    completed = fold.get("completed_ids")
    selected = fold.get("selected_ids")
    fold_ids = sorted({x for x in completed if _integer(x) is not None}) if isinstance(completed, list) else []
    if isinstance(selected, list):
        fold_ids = sorted(set(fold_ids).intersection({x for x in selected if _integer(x) is not None}))
    step_total = _integer(work.get("total"))
    step_done = _integer(work.get("completed"))
    unit = work.get("unit")
    metrics = _mapping(progress.get("metrics"))
    loss = _number(metrics.get("val_mean"))
    detail = None
    if root and not shared_root:
        try:
            location = root.relative_to(repo / "artifacts")
            detail = live_key_for_path(location)
        except ValueError:
            location = None
    else:
        location = None
    execution = _display(progress.get("execution_mode")) or _display(_mapping(config.get("trading")).get("execution_mode"))
    model = _display(progress.get("model_name")) or _display(_mapping(config.get("training")).get("model_name"))
    name = _display(config.get("experiment_name"))
    job = {
        "id": job_id,
        "name": name or _display(leader.config.stem) or "StockAgent 訓練",
        "market": _market(execution or "", _mapping(config.get("data"))),
        "execution_mode": execution, "model": model, "state": state, "phase": phase,
        "started_at": datetime.fromtimestamp(started, UTC).isoformat(), "updated_at": updated,
        "workers": len(workers), "detail": detail,
        "fold": {"id": _integer(fold.get("id")), "done": len(fold_ids), "total": _integer(fold.get("total"))},
        "epoch": {"current": _integer(epoch.get("current")), "total": _integer(epoch.get("total"))},
        "work": {"done": step_done if step_total and step_done is not None and step_done <= step_total else None,
                 "total": step_total, "unit": unit if isinstance(unit, str) and unit in _WORK_UNITS else None},
        "validation_loss": loss if loss is not None else _number(curve.get("val_mean")),
        "no_improve": _integer(curve.get("no_improve")),
    }
    if location is not None and progress:
        manifest = _read_json(root / "run_manifest.json", limit=8 * 1024**2)
        start = _timestamp(manifest.get("started_at"))
        if manifest.get("run_mode") == "train" and start == _timestamp(progress.get("started_at")):
            identity = training_experiment_key(location, start)
            if identity:
                job.update(experiment=identity, dataset=dataset_version(manifest))
    if known_curves is not None and curve_path is not None and job["fold"]["id"] is not None:
        token = _file_token(curve_path)
        if token:
            revision = hashlib.sha256(repr((job_id, job["fold"]["id"], progress["started_at"], str(curve_path), token)).encode()).hexdigest()
            job["curve_revision"] = revision
            if known_curves.get(job_id) != revision:
                loss, scopes = read_epoch_curve(curve_path, max_epochs=MAX_EPOCHS, identity=token)
                job["curve_update"] = {"revision": revision, "loss": loss, "test_curve_scopes": scopes}
    return job


def collect_live_trainers(repo, *, proc_root=Path("/proc"), now=None, config_loader=None, known_curves=None):
    """Start from processes, then open only the matching small lifecycle files."""
    from yaml import YAMLError

    if config_loader is None:
        from stockagent.config import _load_raw_config

        # Resolve the same inheritance as the runner. The observer needs only
        # metadata and can follow trainers pinned to a different config schema.
        config_loader = _load_raw_config
    now = now if now is not None else datetime.now(UTC)
    boot = next(int(line.split()[1]) for line in (proc_root / "stat").read_text().splitlines() if line.startswith("btime "))
    boot_id = (proc_root / "sys/kernel/random/boot_id").read_text().strip()
    ticks = os.sysconf("SC_CLK_TCK")
    processes, trainers, overrides, sources = {}, {}, {}, {}
    for path in proc_root.iterdir():
        if not path.name.isdecimal():
            continue
        process = _process(path)
        if process is None or process.state in {"Z", "X", "x"}:
            continue
        processes[process.pid] = process
        candidate = _trainer(path, process, sources)
        if candidate is not None:
            trainers[process.pid], overrides[process.pid] = candidate

    candidates, configs = [], {}
    for pid, group in _groups(processes, trainers).items():
        leader = trainers[pid]
        launcher_ids = {member.process.pid for member in group if member.launcher}
        workers = [member for member in group if not member.launcher and member.process.parent in launcher_ids]
        if not launcher_ids:
            # The direct trainer can own subprocesses for isolated folds or
            # data loaders. A non-distributed invocation is still one worker.
            workers = [leader]
        if leader.config not in configs:
            try:
                configs[leader.config] = _mapping(config_loader(leader.config))
            except (OSError, ValueError, KeyError, TypeError, RecursionError, YAMLError):
                configs[leader.config] = {}
        config = configs[leader.config]
        if (overrides[pid] or _mapping(config.get("runner")).get("mode") or "train") != "train":
            continue
        root = _run_root(leader, config)
        try:
            canonical = root.resolve() if root else None
        except (OSError, RuntimeError):
            root = canonical = None
        candidates.append((leader, workers, config, root, canonical))

    root_counts = Counter(candidate[4] for candidate in candidates if candidate[4] is not None)
    jobs = []
    for leader, workers, config, root, canonical in candidates:
        job = _project(leader, workers, config, root, root_counts[canonical] > 1, (boot, boot_id, ticks), now, repo,
                       known_curves)
        pid = leader.process.pid
        current = _process(proc_root / str(pid))
        if current is not None and current.ticks == leader.process.ticks and current.state not in {"Z", "X", "x"}:
            jobs.append(job)
    return sorted(jobs, key=lambda job: (job["market"], job["name"], job["id"]))


def _snapshot(path, now):
    document = _read_json(SNAPSHOT_PATH if path is None else path, limit=1024**2)
    now = now if now is not None else datetime.now(UTC)
    nodes = document.get("nodes", []) if document.get("contract") == CONTRACT else []
    result = []
    for node in nodes if isinstance(nodes, list) else ():
        if not isinstance(node, dict) or not NODE_ID.fullmatch(str(node.get("node", ""))):
            continue
        observed = _timestamp(node.get("observed_at"))
        checked = _timestamp(node.get("checked_at"))
        if not observed:
            state = "unavailable"
        elif node.get("source_state") != "ok":
            state = "unreachable"
        elif (now - datetime.fromisoformat(observed)).total_seconds() > NODE_STALE_SECONDS:
            state = "stale"
        else:
            state = "fresh"
        jobs = node.get("jobs")
        result.append({"node": node["node"], "state": state, "observed_at": observed,
                       "checked_at": checked, "jobs": jobs if isinstance(jobs, list) else []})
    return result


def _public_job(job):
    return {key: value for key, value in job.items() if key not in {"curve_revision", "curve_update"}}


def read_training_live_snapshot(path=None, *, now=None):
    nodes = [{**node, "jobs": [_public_job(job) for job in node["jobs"] if isinstance(job, dict)]}
             for node in _snapshot(path, now)]
    return {"contract": CONTRACT, "refresh_seconds": REFRESH_SECONDS, "nodes": nodes}


def curve_file(path, node, job_id, revision):
    if not NODE_ID.fullmatch(node) or not JOB_ID.fullmatch(job_id) or not CURVE_REVISION.fullmatch(revision):
        raise ValueError("invalid training curve identity")
    return path.with_suffix(".curves") / f"{node}.{job_id}.{revision}.json"


def observed_experiment_file(path, experiment):
    if not EXPERIMENT_KEY.fullmatch(experiment):
        raise ValueError("invalid observed experiment identity")
    return path.with_suffix(".experiments") / f"{experiment}.json"


def observed_fold_file(path, experiment, fold):
    if type(fold) is not int or not 0 <= fold <= 999:
        raise ValueError("invalid observed fold number")
    return observed_experiment_file(path, experiment).with_name(f"{experiment}.{fold:03d}.curve.json")


def observed_job_file(path, node, job_id):
    if not NODE_ID.fullmatch(node) or not JOB_ID.fullmatch(job_id):
        raise ValueError("invalid observed job identity")
    return path.with_suffix(".jobs") / f"{node}.{job_id}.json"


def project_job_loss(path, host, job, *, observed_path=None):
    revision = job.get("curve_revision")
    stored = {}
    if isinstance(revision, str) and CURVE_REVISION.fullmatch(revision):
        source = observed_path if observed_path is not None else curve_file(path, host["node"], job["id"], revision)
        stored = _read_json(source, limit=MAX_CURVE_BYTES)
    ready = bool(stored and stored.get("revision") == revision)
    return {"contract": LOSS_CONTRACT, "node": host["node"], "feed_state": host["state"],
            "observed_at": host["observed_at"], "job": _public_job(job),
            "revision": revision if ready else None, "loss": stored.get("loss") if ready else None,
            "test_curve_scopes": stored.get("test_curve_scopes", []) if ready else []}


def read_training_live_loss(*, node=None, job_id=None, run=None, fold=None, experiment=None, path=None, now=None):
    """Expose a verified projection by observed job or unique legacy run binding."""
    path = SNAPSHOT_PATH if path is None else path
    matches = [(host, job) for host in _snapshot(path, now) for job in host["jobs"]
               if isinstance(job, dict) and (experiment is None or job.get("experiment") == experiment)
               and (host["node"] == node and job.get("id") == job_id if run is None
                    else job.get("detail") == run and _mapping(job.get("fold")).get("id") == fold)]
    return project_job_loss(path, *matches[0]) if len(matches) == 1 else None
