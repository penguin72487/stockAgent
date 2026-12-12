"""Preconditions for the separately authorised, simulation-only engine cutover.

This module has no broker client and no ledger writer. The normal engine
controller still owns the stop, the startup hold and the independent readback.
"""
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import stat
import subprocess

from downloader.artifact_io import atomic_write_text
from scripts.settle_tw_day_trade_official_close import book_fingerprint
from stockagent.live.paper_journal import FILENAMES
from stockagent.live.service_code_release import ENGINE_DROP_IN, ENVIRONMENT

KEY = "STOCKAGENT_TW_STOCK_BROKER_FIRST_DAILY_FROM"
START = "2026-12-14"
POLICY = ENGINE_DROP_IN.with_name("46-broker-first-daily.conf")
COUNTS = {"nonflat_count": 458, "pending_orders": 98, "retained_terminal_orders": 2}
MONEY = ("cumulative_realized_net_pnl_twd", "open_net_liquidation_pnl_twd",
         "total_equity_twd", "cumulative_commission_rebate_accrued_twd")


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=False,
                                     separators=(",", ":")).encode()).hexdigest()


def private_record(directory, name, *, maximum=16 << 20):
    path = directory / name
    if (path.resolve(strict=True) != path or not stat.S_ISREG(path.lstat().st_mode)
            or not 0 < path.stat().st_size <= maximum):
        raise ValueError("invalid cutover input: " + name)
    return json.loads(path.read_bytes())


def mode_comparison(modes):
    return {k: {**{key: v.get(key) for key in MONEY},
                "positions": sum(bool(p["signed_shares"]) for p in v["positions"].values()),
                "orders_sha256": digest([v.get("pending_entry_orders"), v.get("pending_reduction_orders")])}
            for k, v in modes.items()}


def check_approved_state(baseline, state, plan, *, require_original_owner):
    if (baseline.get("contract") != "operator_approved_simulation_restart_financial_baseline_v1"
            or baseline.get("simulation_only") is not True or baseline.get("production_order_possible") is not False
            or baseline.get("ledger_integrity_ready") is not True
            or baseline.get("approved_counts") != COUNTS or set(state["modes"]) != set(baseline["modes"])
            or len(state["modes"]) != 8 or any(type(plan.get(k)) is not int or plan[k] != n for k, n in COUNTS.items())
            or (require_original_owner and (state.get("engine_run_id") != baseline.get("engine_run_id")
                or type(state.get("state_revision")) is not int or state["state_revision"] < baseline["state_revision"]))):
        raise ValueError("approved original owner, ledger revision or exact position/order counts differ")
    if book_fingerprint(state) != baseline.get("book_sha256") or baseline["book_sha256"] != baseline.get("previous_book_sha256"):
        raise ValueError("approved accounting fingerprint differs")
    actual = mode_comparison(state["modes"])
    for market, v in actual.items():
        if (any(type(v[k]) not in (int,float) or not math.isfinite(v[k]) for k in MONEY)
                or any(baseline["modes"][market].get(k) != n for k,n in v.items())):
            raise ValueError("approved pending order content, quantity, fees or P&L differ: " + market)
    return actual


def read_admission(directory, *, root, state, plan, fence, release):
    directory = Path(directory).absolute()
    if (directory.resolve(strict=True) != directory or not directory.is_relative_to(root / "artifacts/operations")
            or directory.stat().st_mode & 0o077):
        raise ValueError("cutover proofs must be under the private operations directory")
    base = private_record(directory, "operator-baseline.json")
    fresh = private_record(directory, "fresh-plan.json")
    recovered = private_record(directory, "working-restore.json")
    prefixes = private_record(directory, "full-prefix-preflight.json")
    if (fresh.get("status") != "planned" or fresh.get("engine_source_release") != str(release)
            or fresh.get("restart_requested") is not False or recovered.get("status") != "accepted"
            or recovered.get("complete_mode_values_verified") is not True
            or recovered.get("inventory_restored_exactly") is not True
            or recovered.get("simulation_only") is not True or recovered.get("production_order_possible") is not False
            or recovered.get("production_state_modified") is not False
            or prefixes.get("contract") != "six_complete_logical_prefixes_with_generation_v1"
            or set(prefixes.get("inputs", {})) != set(FILENAMES)
            or digest(base["journals"]) != digest(fence) or digest(prefixes["journals"]) != digest(fence)):
        raise ValueError("candidate restore, release or six-journal generation changed")
    actual = check_approved_state(base, state, plan, require_original_owner=True)
    exported = directory / "working-restore.state.json"
    restored = private_record(directory, exported.name, maximum=128 << 20)
    if hashlib.sha256(exported.read_bytes()).hexdigest() != recovered["state_export"]["sha256"]:
        raise ValueError("independent state export was changed")
    check_approved_state(base, restored, fresh["plan"], require_original_owner=False)
    for name, value in prefixes["inputs"].items():
        sha = value.get("sha256", "")
        if (not isinstance(sha,str) or len(sha)!=64 or any(c not in "0123456789abcdef" for c in sha)
                or type(value.get("size_bytes")) is not int or value["size_bytes"] != fence["files"][name][2]):
            raise ValueError("incomplete logical-byte prefix for " + name)
    for name in ("events.jsonl", "orders.jsonl", "fills.jsonl"):
        ref = base["prior_accepted_financial"][name]
        for val in (prefixes["inputs"][name], recovered["inputs"][name]):
            if any(val.get(k) != ref[k] for k in ("sha256", "size_bytes")):
                raise ValueError("original order, fill or event history differs: " + name)
    return {"contract":"eight_mode_daily_simulation_gated_cutover_v1", "not_before":START,
            "approved_counts":COUNTS, "approved_book_sha256":base["book_sha256"],
            "financial_modes_sha256":digest(actual), "prior_engine_run_id":base["engine_run_id"],
            "original_fills_sha256":base["prior_accepted_financial"]["fills.jsonl"]["sha256"],
            "preflight_only":True, "simulation_only":True, "production_order_possible":False}, prefixes["inputs"]


@contextmanager
def install_daily_policy(root, target=POLICY):
    source = root / "deploy/systemd/stockagent-tw-broker-first-daily.conf.in"
    body = source.read_text()
    active = [s.strip() for s in body.splitlines() if s.strip() and not s.lstrip().startswith("#")]
    if active != ["[Service]", f'Environment="{KEY}={START}"']:
        raise ValueError("unreviewed directives in simulation opt-in")
    if target.is_symlink() or (target.exists() and target.read_text() != body):
        raise ValueError("existing simulation opt-in is not the approved file")
    created = not target.exists()
    if created:
        atomic_write_text(target, body, durable=True)
    try:
        yield
    except BaseException:
        if created and target.read_text() == body:
            target.unlink()
            parent = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
            try: os.fsync(parent)
            finally: os.close(parent)
            subprocess.run(["systemctl","daemon-reload"], check=True, timeout=60)
        raise


def verify_policy_in_process(pid, release):
    # Never return or log a native process's other environment variables.
    rows = Path(f"/proc/{int(pid)}/environ").read_bytes().split(b"\0")
    def vals(key):
        prefix=key.encode()+b"="
        return [r[len(prefix):].decode() for r in rows if r.startswith(prefix)]
    if (vals(KEY) != [START] or vals(ENVIRONMENT) != [str(release)]
            or any(v.lower() not in {"", "false", "0", "no"} for v in vals("SJ_PRODUCTION"))):
        raise ValueError("native engine did not inherit the verified simulation policy and code pin")
    return {"simulation_eligible_from":START,"release":str(release),"native_pid":int(pid),
            "preopen_broker_reconciliation_required":True,"today_broker_admission_claimed":False}
