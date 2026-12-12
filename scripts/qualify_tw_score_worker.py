"""Qualify or adopt a two-member overlay for the offline score worker only.

No trading, dashboard or Discord unit is stopped or restarted. The next normal
worker invocation owns the GPU preflight, compute window and exclusive lease.
"""
from __future__ import annotations

import argparse
from datetime import datetime, time
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_bytes
from stockagent.live.day_trade_maintenance import control_lease
from stockagent.live.score_attribution_store import digest_file, read_object, write_private_json
from stockagent.live.service_code_release import freeze_probe_inputs, freeze_source, run_in_namespace, verify_frozen_source

UNIT = "stockagent-tw-score-attribution.service"
OPS = ROOT / "artifacts/operations"
MEMBERS = ("scripts/run_tw_score_attribution.py", "stockagent/live/score_attribution_worker.py")
CASES = ("test/test_score_attribution.py", "test/test_score_reference_inputs.py", "test/test_tw_signal_versions.py")
TEST_MEMBERS = CASES + ("test/conftest.py", "test/test_factorized_panel.py", "test/test_factorized_live_inference.py")
PROTECTED = ("stockagent-tw-day-trade-simulation.service", "stockagent-tw-overnight-simulation.service",
             "stockagent-public-dashboards.service", "stockagent-discord-bot.service")
MODEL_ID = ("from stockagent.live.completed_inference_cache import loaded_implementation_identity as c;"
            "from stockagent.live.score_attribution_capture import _code_fingerprint as f;print(f(c()))")
ZONE = ZoneInfo("Asia/Taipei")


def ctl(*args):
    return subprocess.check_output(["systemctl", *args], text=True, timeout=35).strip()


def active_base():
    env = shlex.split(ctl("show", UNIT, "-p", "Environment", "--value"))
    base, = (Path(v.partition("=")[2]) for v in env if v.startswith("STOCKAGENT_SERVICE_CODE_RELEASE="))
    if base.resolve(strict=True) != base or base.parent.parent != OPS / "service_code_releases":
        raise ValueError("unexpected active research release")
    return base


def model_id(release):
    probe = run_in_namespace(release, ROOT, ["-B", "-c", MODEL_ID], mount_role="public", timeout=65)
    probe.check_returncode()
    identity = probe.stdout.strip().splitlines()[-1]
    if len(identity) != 64 or any(c not in "0123456789abcdef" for c in identity):
        raise ValueError("invalid scoring fingerprint")
    return identity


def qualify(out):
    if out.exists():
        raise FileExistsError("preserve prior qualification evidence")
    base = active_base()
    release = freeze_source(ROOT, base.parent.parent, base_receipt=base, include_sources=MEMBERS)
    checks = freeze_probe_inputs(ROOT, roots=("test",), include_files=TEST_MEMBERS)
    # Numerical CPU fixtures test the publication and replay contracts. The
    # independent production GPU proof remains on the original native worker.
    tests = run_in_namespace(release, ROOT, ["-B", "-m", "pytest", "-q", "--tb=short", "-p", "no:cacheprovider",
        "-k", "not cuda and not reader_rejects and not progress_is_not_an_independent", *CASES],
        verification_inputs=checks, mount_role="public", timeout=210)
    print(tests.stdout[-2000:] + tests.stderr[-600:], flush=True)
    tests.check_returncode()
    scorer = model_id(base)
    if model_id(release) != scorer:
        raise ValueError("offline change modified the native scoring closure")
    write_private_json(out, {"contract": "offline_score_worker_release_v1", "qualified_at": datetime.now(ZONE).isoformat(),
        "base": str(base), "release": str(release), "receipt_sha256": digest_file(release),
        "model_fingerprint": scorer, "members": {s: digest_file(release.parent/"source"/s) for s in MEMBERS},
        "test_inputs": str(checks), "test_summary": tests.stdout.strip().splitlines()[-1]})
    return {"status": "qualified_not_adopted", "receipt": str(out), "release": str(release)}


def adoption_window(now):
    local = now.astimezone(ZONE).time()
    return local < time(7, 29) or local >= time(14, 30)


def validate_overlay(base, release):
    initial = json.loads(base.read_bytes())["code"]
    reviewed = json.loads(release.read_bytes())
    overlay = reviewed["source_overlay"]
    a, b = initial["files"], reviewed["code"]["files"]
    changed = {k for k in set(a) | set(b) if a.get(k) != b.get(k)}
    if (set(a) != set(b) or not changed.issubset(MEMBERS) or
            overlay.get("contract") != "verified_base_explicit_source_overlay_v1" or
            overlay.get("base_receipt") != str(base) or overlay.get("base_source_sha256") != initial["source_sha256"]
            or tuple(overlay.get("included_sources", ())) != MEMBERS
            or overlay.get("unselected_workspace_changes_promoted") is not False):
        raise ValueError("candidate is not a scoped overlay of the qualified predecessor")


def adopt(out):
    approved = read_object(out, 8192)
    base, release = Path(approved["base"]), Path(approved["release"])
    if (approved.get("contract") != "offline_score_worker_release_v1" or
            base != active_base() or out.stat().st_uid != os.geteuid() or out.stat().st_mode & 0o077 or
            release.parent.parent != OPS / "service_code_releases" or release.resolve(strict=True) != release
            or approved["receipt_sha256"] != digest_file(release) or set(approved["members"]) != set(MEMBERS)):
        raise ValueError("invalid qualification receipt")
    verify_frozen_source(release, ROOT)
    validate_overlay(base, release)
    for member, sha in approved["members"].items():
        if digest_file(release.parent/"source"/member) != sha or digest_file(ROOT/member) != sha:
            raise ValueError("reviewed worker source changed")
    if not adoption_window(datetime.now(ZONE)):
        raise ValueError("cannot change worker inside the trading priority window")
    artifact = out.with_suffix(".adopted.json")
    unit = Path("/etc/systemd/system")/UNIT
    template = (ROOT/"deploy/systemd"/(UNIT+".in")).read_text().replace("@REPO_ROOT@", str(ROOT))
    old, new = (template.replace("@PRODUCER_RELEASE@", str(r.parent)).encode() for r in (base, release))
    with control_lease(owner="score-worker-only", timeout_seconds=5, path=OPS/"score-attribution-worker-deploy.lock"):
        if (artifact.exists() or active_base() != base or unit.resolve(strict=True) != unit or unit.read_bytes() != old
                or ctl("show", UNIT, "-p", "ActiveState", "--value") != "inactive"):
            raise RuntimeError("worker busy, already adopted, or predecessor changed; no action taken")
        with TemporaryDirectory(prefix="score-unit-") as tmp:
            candidate = Path(tmp)/UNIT
            atomic_write_bytes(candidate, new, mode=0o644)
            subprocess.run(["systemd-analyze", "verify", str(candidate)], check=True, timeout=30)
        def protected():
            return {u: ctl("show", u, "-p", "MainPID", "-p", "InvocationID") for u in PROTECTED}
        before = protected()
        try:
            atomic_write_bytes(unit, new, mode=0o644, durable=True)
            ctl("daemon-reload")
            binds = ctl("show", UNIT, "-p", "BindReadOnlyPaths", "--value")
            if (active_base() != release or str(release.parent/"source/stockagent") not in binds or
                    ctl("is-active", UNIT.replace(".service", ".timer")) != "active" or protected() != before):
                raise RuntimeError("scoped adoption readback failed")
            write_private_json(artifact, {"status": "adopted_waiting_for_native_worker", "release": str(release),
                "adopted_at": datetime.now(ZONE).isoformat(), "protected_owners": before,
                "trading_or_ledger_mutation": False})
        except BaseException:
            if unit.read_bytes() == new:
                atomic_write_bytes(unit, old, mode=0o644, durable=True)
                ctl("daemon-reload")
            raise
    return {"status": "adopted", "receipt": str(artifact)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("qualify", "adopt"))
    parser.add_argument("--evidence", required=True, type=Path)
    args = parser.parse_args()
    path = args.evidence.absolute()
    if (path.resolve() != path or path.parent.parent != OPS or path.parent.name == "service_code_releases" or
            not path.parent.is_dir() or path.parent.stat().st_uid != os.geteuid() or
            path.parent.stat().st_mode & 0o077 or path.suffix != ".json"):
        parser.error("evidence must be a private operations JSON path")
    print(json.dumps((qualify if args.action == "qualify" else adopt)(path)))


if __name__ == "__main__":
    main()
