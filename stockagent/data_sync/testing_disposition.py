"""Lightweight user testing dispositions shared by storage control roles."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import stat

from stockagent.data_sync.desync_snapshots import SnapshotError, _safe_relative_path


def identity(value: dict) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def real(path: Path) -> Path:
    path = path.absolute()
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise SnapshotError("testing disposition path is redirected")
    return path


CONTRACT = "explicit-testing-artifact-discard-v1"
PREPARATION_CONTRACT = "explicit-local-preparation-benchmark-discard-v1"
LOCAL_TESTING_CONTRACT = "explicit-local-testing-artifact-discard-v1"
D_WORKFLOW_TESTING_CONTRACT = "explicit-d-workflow-testing-copy-discard-v1"
WORKSPACE_TESTING_CONTRACT = "explicit-e-workspace-testing-copy-discard-v1"
LOCAL_COPY_CONTRACTS = frozenset({LOCAL_TESTING_CONTRACT, D_WORKFLOW_TESTING_CONTRACT,WORKSPACE_TESTING_CONTRACT})
WORKSPACE_BENCHMARKS = frozenset({'incremental_remaining_20261114T083406Z',
    'incremental_membership_20261114T0357','performance_upgrade_20261114'})
WORKSPACE_BENCHMARKS = WORKSPACE_BENCHMARKS | frozenset({
    'performance_kernel_round2_20261114T0855',
    'incremental-bootstrap-final-20261115',
    'incremental-costs-20261115-full-observer-heap',
    'incremental-costs-20261115-monitor-complete',
    'incremental-costs-20261115-monitor-repaired',
    # Reviewed failed synthetic trial; keep its independent compact archive
    # before submitting a disposition. Native rollback and the seed are separate.
    'incremental-costs-20261115-native-qualified',
    'incremental-costs-20261115-openbb',
    'incremental-costs-20261115-openbb-release',
    'incremental-costs-20261115-openbb-repaired',
    'incremental-costs-20261115-writer',
    'incremental-finmind-writer-20261115',
    'incremental-monitor-batched-cold-20261115',
    'incremental-openbb-sec-final-20261115',
    'incremental-openbb-sec-smoke-20261115',
    'incremental-openbb-sec-smoke2-20261115',
    'incremental-openbb-sec-smoke3-20261115',
    'incremental-runtime-cold-qualified-20261115',
    'incremental_runtime_20261114T145823Z',
    'incremental_runtime_20261114T145823Z-coldfinal',
    'incremental_runtime_20261114T145823Z-final',
    'incremental_runtime_20261114T145823Z-r1',
    'obseg-20261115',
    'obseg-20261115-r1',
    'obseg-smoke-20261115',
    'performance_kernel_followup_20261115',
})
# These parents also contain native rollback indexes. Only their completed
# synthetic trial children are disposable; the parent and rollback stay out.
WORKSPACE_BENCHMARK_SUBTREES = frozenset({
    'performance_cleanup_20261115/maps_flow',
    'performance_batch_recovery_20261115/response_cache',
    'performance_batch_recovery_20261115/openbb_key_lookup',
    'performance_batch_recovery_20261115/full_flow',
    'performance_batch_recovery_20261115/openbb_key_lookup_retry',
})
_MONITOR_CAPTURE = re.compile(
    r'(?:storage-monitor-[a-z0-9-]+-20261108-v[12]|'
    r'(?:backup-wait|provider-exception|provider-retained)-browser-20261103-v[12]|'
    r'storage-browser-20261103-live-v6|'
    r'storage-browser-(?:final-postclose|postclose|provider-e)-20261103-(?:v1|final)|'
    r'(?:storage-source-handoff|storage-maintenance|workspace-(?:minute|source)-staging)-browser-20261104(?:-v(?:[1-9]|10))?|'
    r'(?:d-cold-e-handoff|source-local)-browser-20261106-v[12])')
_VERIFICATION_MONITOR_CAPTURE = re.compile(
    r'storage-monitor-20261107(?:-D-admission|-capacity-blockers|-census-priority|-final|'
    r'-history-progress|-index-generations|-orphan-attribution|-priority-install|'
    r'-reboot-resume|-sealed-stage|-streamed-inventory)?')
_MONITOR_IMAGE = re.compile(r'(?:native-operations|WSL-progress|storage|operations|dataset-layout)-(?:390|1440)\.png')
D_WORKFLOW_TESTING_ROOT = Path('/srv/stockagent-d-volume/.stockagent-workflow-speed-20261021/artifacts')
DEFAULT_POLICY = Path(__file__).resolve().parents[2] / "configs/data_sync/testing_artifact_disposition_20261007_v2.json"


def load_policy(path: Path) -> dict:
    value = json.loads(real(path).read_bytes())
    body = {k: v for k, v in value.items() if k != "identity_sha256"}
    local_preparation = value.get("contract") == PREPARATION_CONTRACT
    local_testing = value.get("contract") == LOCAL_TESTING_CONTRACT
    d_workflow_testing = value.get("contract") == D_WORKFLOW_TESTING_CONTRACT
    workspace_testing = value.get("contract") == WORKSPACE_TESTING_CONTRACT
    if (set(body) != {"contract", "authority_node_id", "origin_node_id", "authorization", "decision", "targets"}
            or value.get("contract") not in {CONTRACT, PREPARATION_CONTRACT, *LOCAL_COPY_CONTRACTS}
            or value.get("authority_node_id") != "penguin"
            or value.get("origin_node_id") != ("penguin" if local_preparation or local_testing or d_workflow_testing or workspace_testing else "vastai1T")
            or value.get("decision") != "discard_without_preservation"
            or not isinstance(value.get("authorization"), str) or not value["authorization"].strip()
            or value.get("identity_sha256") != identity(body)
            or not isinstance(value.get("targets"), list) or not value["targets"]):
        raise SnapshotError("invalid explicit testing-artifact disposition")
    seen, ancestors = set(), set()
    for row in value["targets"]:
        allowed_bases = ({"workspace-benchmark", "workspace-monitor-capture"} if workspace_testing else {"preparation-benchmark"} if local_preparation else
                         {"d-workflow-benchmark"} if d_workflow_testing else
                         {"artifact"} if local_testing else {"artifact", "engineering"})
        if set(row) != {"base", "relative", "kind", "reason"} or row["base"] not in allowed_bases:
            raise SnapshotError("invalid exact testing target")
        relative = _safe_relative_path(row["relative"], "testing discard target")
        if row["kind"] not in {"directory", "file"} or row["reason"] not in {"smoke-test", "benchmark", "validation-test"}:
            raise SnapshotError("unreviewed testing target type")
        if row['base']=='workspace-benchmark':
            reviewed = (len(relative.parts)==1 and relative.name in WORKSPACE_BENCHMARKS
                        or relative.as_posix() in WORKSPACE_BENCHMARK_SUBTREES)
            if not reviewed or row['kind']!='directory' or row['reason']!='benchmark':
                raise SnapshotError('E benchmark disposition requires an exact reviewed completed trial')
        elif row['base'] == 'workspace-monitor-capture':
            reviewed = (len(relative.parts) == 1 and _MONITOR_CAPTURE.fullmatch(relative.name)
                        or len(relative.parts) == 2 and relative.parts[0] == 'verification'
                        and _VERIFICATION_MONITOR_CAPTURE.fullmatch(relative.name))
            if not reviewed or row['kind'] != 'directory' or row['reason'] != 'validation-test':
                raise SnapshotError('E monitor disposition requires a reviewed closed browser trial')
        elif row["base"] == "d-workflow-benchmark":
            # Only individual disposable trial measurements in the identified
            # older workflow-speed workspace; never D's cold CAS or receipts.
            trial = (len(relative.parts) >= 3 and relative.parts[0] == "benchmarks"
                     and relative.parts[1] in {"round20", "round31", "round37", "round69", "round78", "round89"}
                     and re.fullmatch(r"(?:full_)?trial_[0-9]+_(?:baseline|candidate)", relative.parts[2]) is not None)
            old_trial = (len(relative.parts) == 4 and relative.parts[:2] in {
                ("benchmarks", "round25"), ("benchmarks", "round27")}
                and relative.parts[2] == "trials" and re.fullmatch(r"[AB][1-8]", relative.parts[3]) is not None)
            exact_file = trial and len(relative.parts) == 4 and relative.parts[3] == "reported_metrics.csv" and row['kind'] == 'file'
            if relative.parts[:2] == ('benchmarks', 'round142'):
                # The reviewed cohort has eight completed trials. Only the
                # repeated CSVs have the independent, fixed round78 donor.
                exact_file = (len(relative.parts) == 4 and row['kind'] == 'file'
                              and relative.parts[3] == 'reported_metrics.csv'
                              and relative.parts[2] in {
                                  'full_trial_0_baseline', 'full_trial_1_candidate', 'full_trial_2_candidate',
                                  'full_trial_3_baseline', 'full_trial_4_candidate', 'full_trial_5_baseline',
                                  'full_trial_6_baseline', 'full_trial_7_candidate'})
            exact_directory = ((trial and len(relative.parts) == 3) or old_trial) and row['kind'] == 'directory'
            if not (row["reason"] == "benchmark" and (exact_file or exact_directory)):
                raise SnapshotError("D workflow disposition requires an exact reviewed trial copy")
        elif row["base"] == "preparation-benchmark":
            # Exact, reviewed children only. This is not authorization to retire
            # a data root, preparation namespace, or any cold publication.
            if (len(relative.parts) < 4 or not relative.parts[0].startswith("data_")
                    or relative.parts[0] == "data_" or relative.parts[1] != "preparation_sources"
                    or row["reason"] not in {"benchmark", "validation-test"}):
                raise SnapshotError("preparation discard must name an individual benchmark output")
        elif row["base"] == "artifact":
            if len(relative.parts) < 2 or relative.parts[0] not in {"smoke", "markets", "operations", "ablations", "cache", "benchmarks"}:
                raise SnapshotError("testing discard cannot target an artifact namespace")
            if local_testing and (relative.parts[0] not in {"benchmarks", "operations"}
                                  or row["reason"] not in {"benchmark", "validation-test"}):
                raise SnapshotError("local testing discard requires an exact reviewed performance artifact")
        elif (len(relative.parts) < 3 or not relative.parts[0].startswith(
                ("stockagent-remote-build-measurement-", "stockagent-control-pilot-")) or row["kind"] != "file"):
            raise SnapshotError("engineering discard must name an individual measurement file")
        key = (row["base"], relative)
        parents = tuple(relative.parents)
        if (key in seen or key in ancestors
                or any((row["base"], parent) in seen for parent in parents)):
            raise SnapshotError("duplicate or overlapping testing targets")
        seen.add(key)
        ancestors.update((row["base"], parent) for parent in parents)
    return value


def target_path(policy: dict, target: dict, *, repo_root: Path, engineering_root: Path) -> Path:
    """Resolve both policy kinds into the common guarded discard lifecycle."""
    if target not in policy["targets"]:
        raise SnapshotError("testing target is outside the exact disposition")
    if policy["contract"] == PREPARATION_CONTRACT and target["base"] == "preparation-benchmark":
        base = repo_root
    elif policy["contract"] == D_WORKFLOW_TESTING_CONTRACT and target["base"] == "d-workflow-benchmark":
        base = D_WORKFLOW_TESTING_ROOT
    elif policy['contract']==WORKSPACE_TESTING_CONTRACT and target['base'] in {'workspace-benchmark', 'workspace-monitor-capture'}:
        from stockagent.data_sync import workspace_volume
        config=workspace_volume.configuration()
        workspace_volume.check(c=config)
        base = Path(config['mount_point'])
        if target['base'] == 'workspace-benchmark':
            base /= 'benchmarks'
        elif PurePosixPath(target['relative']).parts[0] != 'verification':
            base /= 'verify'
    elif policy["contract"] in {CONTRACT, LOCAL_TESTING_CONTRACT} and target["base"] in {"artifact", "engineering"}:
        base = repo_root / "artifacts" if target["base"] == "artifact" else engineering_root
    else:
        raise SnapshotError("testing target base disagrees with its disposition")
    source = real(base / _safe_relative_path(target["relative"], "testing discard target"))
    if target['base'] == 'workspace-monitor-capture' and source.exists():
        receipt = real(source/'browser_acceptance.json')
        info = receipt.lstat()
        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= 128*1024:
            raise SnapshotError('monitor capture lacks its bounded browser acceptance')
        value = json.loads(receipt.read_bytes())
        if (value.get('state') != 'passed' or value.get('renderer_profile') != 'cpu-2d'
                or value.get('provider_calls') != 0 or not value.get('cases')
                or any(path != receipt and (not _MONITOR_IMAGE.fullmatch(path.name)
                       or not stat.S_ISREG(path.lstat().st_mode)) for path in source.iterdir())):
            raise SnapshotError('monitor capture has unfamiliar or unverified material')
    return source


def artifact_roots(policy: dict) -> set[str]:
    return {r["relative"] for r in policy["targets"] if r["base"] == "artifact"}


def discarded_root(relative: str, policy: dict) -> bool:
    path = PurePosixPath(relative)
    return any(path == PurePosixPath(root) or PurePosixPath(root) in path.parents
               for root in artifact_roots(policy))


def manifest_discarded(manifest: dict, policy: dict) -> bool:
    if policy["contract"] in LOCAL_COPY_CONTRACTS:
        # Local work-copy disposal grants no D/NAS deletion or recovery waiver.
        return False
    meta = manifest.get("metadata", {})
    if meta.get("origin_node_id") not in {None, "vastai1T"}:
        return False
    name = meta.get("source_relative_root", meta.get("artifact_relative_root"))
    return isinstance(name, str) and discarded_root(name, policy)
