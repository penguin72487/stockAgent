#!/usr/bin/env python3
"""Plan a qualified paper-service reload; use --apply to actually restart.

Either owner may reload independently. Engine reloads require flat inventory
and no pending paper orders, normally off-session. Explicitly authorized
active-session recovery additionally requires the qualified startup hold;
opening protection and the financial/source acceptance gates remain intact.
An explicit off-session --preserve-open-inventory failure recovery uses a
distinct lease/hold, exact committed stop boundary, complete restore/prefix
proof and no model-input consumption; it is not a replay/strategy promotion.
An unchanged Discord owner need not reacquire evicted off-hours GPU models.
"""

from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager, nullcontext
from datetime import date, datetime, time as wall_time
import json
import math
from pathlib import Path
import subprocess
import sys
import time
from zoneinfo import ZoneInfo


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
from downloader.artifact_io import atomic_write_json
from stockagent.live.day_trade_maintenance import control_lease
from stockagent.live.tw_day_trade_service_sync import read_service_ack_pair

TAIPEI = ZoneInfo("Asia/Taipei")
STATE_PATH = REPO_ROOT / "artifacts/live/tw_day_trade_simulation/state.json"
RECEIPT_PATH = (
    REPO_ROOT / "artifacts/live/tw_day_trade_simulation/safe_reload_receipt.json"
)
SERVICES = (
    "stockagent-discord-bot.service",
    "stockagent-tw-day-trade-simulation.service",
)
BOT_STATUS = REPO_ROOT / "artifacts/discord_bot/service_status.json"
SYNC_PATH = STATE_PATH.parent / "service_sync.json"
PROTECTED_SERVICES = (
    SERVICES[1], "stockagent-tw-overnight-simulation.service",
    "stockagent-shioaji-taifex-bidask.service", "stockagent-shioaji-taifex-dashboard.service",
    "stockagent-public-dashboards.service", "stockagent-public-cloudflared.service",
)

READ_MODEL_MEMBERS = frozenset({"scripts/serve_tw_day_trade_dashboard.py",
                                "stockagent/live/tw_day_trade_dashboard.py"})
FINANCIAL_JOURNALS = ("events.jsonl", "orders.jsonl", "fills.jsonl")


def engine_read_model_scope(previous: Path | None, candidate: Path, *, repo_root=REPO_ROOT) -> dict:
    """Only a verified UI-only delta can use the narrower restart proof.

    This never qualifies a model/executor/config/quote change or an unknown
    original pin. Such reloads retain the existing full-journal byte proof.
    """
    result = {"contract": "verified_ui_only_restart_scope_v1", "eligible": False}
    if previous is None or not Path(previous).is_file() or not Path(candidate).is_file():
        return result
    from stockagent.live.service_code_release import verify_frozen_source
    verify_frozen_source(previous, repo_root)
    verify_frozen_source(candidate, repo_root)
    before = json.loads(Path(previous).read_bytes()).get("code", {}).get("files", {})
    after = json.loads(Path(candidate).read_bytes()).get("code", {}).get("files", {})
    changed = {name for name in before.keys() | after.keys() if before.get(name) != after.get(name)}
    result["changed_members"] = sorted(changed)
    if before and before.keys() == after.keys() and changed and changed <= READ_MODEL_MEMBERS:
        result.update(eligible=True, previous_release=str(previous), candidate_release=str(candidate),
                      all_signal_history_bytes_verified=False,
                      financial_journals=list(FINANCIAL_JOURNALS),
                      remaining_journals_proof="exact_file_and_immutable_head_generations_not_full_content_hash")
    return result


def journal_generation_fence(root: Path, names) -> dict:
    """Capture exact local file identities AND the canonical immutable heads."""
    from stockagent.live.paper_journal import layout_generations
    files = {}
    for name in names:
        info = (root / name).stat()
        files[name] = [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]
    return {"files": files, "immutable_layout": layout_generations(root, names=names)}


def verify_journal_generation_fence(root: Path, expected: dict) -> None:
    if journal_generation_fence(root, tuple(expected["files"])) != expected:
        raise RuntimeError("UI-only reload changed a protected journal generation")


def read_object(path):
    from stockagent.live.paper_mode_snapshot import read_paper_state
    # The running owner may atomically replace a large state between open and
    # readback. Retry only an OBSERVED parent generation change, never a child
    # checksum error, malformed receipt or unchanged-generation I/O failure.
    path = Path(path)
    deadline = None
    while True:
        info = path.stat()
        before = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        try:
            value = read_paper_state(path)
            break
        except OSError as exc:
            if deadline is None:
                deadline = time.monotonic() + 2.0
            info = path.stat()
            current = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
            remaining = deadline - time.monotonic()
            if current == before or remaining <= 0:
                raise
            print(f"[qualified-state-read] file={path.name} status=retry_observed_generation_change "
                  f"error_type={type(exc).__name__} elapsed_ms={(2.0-remaining)*1000:.3f}",
                  file=sys.stderr, flush=True)
            time.sleep(min(.01, remaining))
    if not isinstance(value, dict):
        raise ValueError(f"object receipt required: {path.name}")
    return value


def verify_engine_release_mode_specs(release, *, expected_capitals, repo_root=REPO_ROOT,
                                     require_controlled_startup=False, require_preserving_startup=False):
    """Load the real enabled configurations in the *candidate* code namespace.

    Source-manifest verification alone cannot show that a runner and its config
    schema are compatible. This isolated read-only probe starts no services and
    opens no paper ledger. A failed import, missing mode, configuration error or
    changed capital blocks the native restart before its drop-in is changed.
    """
    from stockagent.live.service_code_release import run_in_namespace

    if (not isinstance(expected_capitals, dict) or not expected_capitals
            or any(not isinstance(market, str) or not market
                   or isinstance(capital, bool) or not isinstance(capital, (int, float))
                   or not math.isfinite(capital) or capital <= 0
                   for market, capital in expected_capitals.items())):
        raise ValueError("candidate engine probe requires exact active market capitals")
    code = '''\
from pathlib import Path
import ast, inspect, json, sys
from scripts import run_tw_day_trade_simulation as runner
from scripts.run_tw_day_trade_simulation import _mode_specs
if sys.argv[3] in {"1", "2"}:
    helper = getattr(runner, "_await_controlled_flat_restart_admission", None)
    body = ast.parse(inspect.getsource(runner.main)).body[0].body
    hold = next((i for i,n in enumerate(body) if isinstance(n, ast.Expr)
                and isinstance(n.value, ast.Call) and isinstance(n.value.func, ast.Name)
                and n.value.func.id == "_await_controlled_flat_restart_admission"), None)
    loop = next((i for i,n in enumerate(body) if isinstance(n, ast.While)), None)
    if not callable(helper) or hold is None or loop is None or not hold < loop:
        raise ValueError("active-session recovery requires the qualified flat startup handshake")
    if sys.argv[3] == "2" and "qualified-paper-service-preserving-recovery" not in inspect.getsource(helper):
        raise ValueError("preserving recovery requires its explicit nonflat startup handshake")
kwargs = ({"promoted_research_state_dir": Path(sys.argv[2])}
          if "promoted_research_state_dir" in inspect.signature(_mode_specs).parameters else {})
specs, _, errors = _mode_specs(Path(sys.argv[1]), **kwargs)
rows = [{"market": spec.market, "capital": spec.initial_capital_twd} for spec in specs]
print("STOCKAGENT_ENGINE_MODE_PROBE=" + json.dumps({"modes": rows, "errors": errors}, allow_nan=False))
'''
    result = run_in_namespace(Path(release), Path(repo_root),
        ["-c", code, str(Path(repo_root) / "services/discord_bot/markets"), str(STATE_PATH.parent),
         "2" if require_preserving_startup else "1" if require_controlled_startup else "0"], timeout=90)
    prefix = "STOCKAGENT_ENGINE_MODE_PROBE="
    lines = [line[len(prefix):] for line in result.stdout.splitlines() if line.startswith(prefix)]
    if result.returncode != 0 or len(lines) != 1:
        raise ValueError("candidate engine mode probe failed before restart: "
                         + (result.stderr or result.stdout or f"exit {result.returncode}")[-1200:])
    try:
        payload = json.loads(lines[0])
        rows, errors = payload["modes"], payload["errors"]
        if not isinstance(rows, list) or not isinstance(errors, dict):
            raise ValueError("invalid probe schema")
        actual = {}
        for row in rows:
            market, capital = row["market"], row["capital"]
            if (not isinstance(market, str) or not market or market in actual
                    or isinstance(capital, bool) or not isinstance(capital, (int, float))
                    or not math.isfinite(capital) or capital <= 0):
                raise ValueError("invalid candidate market or capital")
            actual[market] = float(capital)
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("invalid candidate engine mode probe result") from exc
    expected = {market: float(capital) for market, capital in expected_capitals.items()}
    if errors or actual != expected:
        raise ValueError(f"candidate engine cannot load the exact active modes and capitals: "
                         f"errors={errors}, actual={actual}, expected={expected}")
    return {"contract": "candidate_engine_real_mode_spec_probe_v1", "status": "passed",
            "markets": actual, "services_started": 0, "ledger_opened": False,
            "native_readiness_claimed": False}


def fresh(receipt, field, now):
    value = datetime.fromisoformat(str(receipt.get(field, "")).replace("Z", "+00:00"))
    if value.tzinfo is None or not 0 <= (now - value).total_seconds() <= 10:
        raise ValueError(f"stale or future receipt: {field}")


def fresh_native_pair(bot, sync, now):
    """A closed idle engine heartbeats without fabricating a ledger commit."""
    fresh(bot, "updated_at", now)
    heartbeat_field = "heartbeat_at" if "heartbeat_at" in sync else "published_at"
    fresh(sync, heartbeat_field, now)
    commit = datetime.fromisoformat(str(sync.get("published_at", "")).replace("Z", "+00:00"))
    ack = datetime.fromisoformat(str(bot.get("engine_published_at", "")).replace("Z", "+00:00"))
    heartbeat = datetime.fromisoformat(str(sync[heartbeat_field]).replace("Z", "+00:00"))
    if commit.tzinfo is None or ack.tzinfo is None or not commit == ack <= heartbeat:
        raise ValueError("heartbeat must follow the exact acknowledged ledger commit")


def read_fresh_ack_pair(*, timeout_seconds=5.):
    """Observe freshness as well as exact ACK, without relaxing either gate.

    The idle owner throttles heartbeats. A read on its boundary may be stale
    by milliseconds; wait for a real new heartbeat, never enlarge its TTL or
    treat the old commit time as the current liveness clock.
    """
    deadline = time.perf_counter() + timeout_seconds
    last_error = "native owner pair is not coherently acknowledged"
    while True:
        sync, bot, ack = read_service_ack_pair(SYNC_PATH, BOT_STATUS,
            timeout_seconds=min(10., timeout_seconds, max(.05, deadline - time.perf_counter())))
        if ack.get("matched") is not True:
            # The canonical observer already exhausted its ACK budget.
            return sync, bot, ack
        if ack.get("matched") is True:
            try:
                fresh_native_pair(bot, sync, datetime.now(TAIPEI))
            except ValueError as exc:
                last_error = str(exc)
            else:
                return sync, bot, ack
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            raise ValueError(last_error)
        time.sleep(min(.05, remaining))


def code_drift_warmup(bot, enabled):
    """Only a complete same-run code-admission rejection is recoverable here."""
    warm = bot.get("startup_inference_warmup") or {}
    rows = warm.get("markets")
    return bool(
        bool(enabled) and len(enabled) == len(set(enabled))
        and warm.get("status") == "degraded" and warm.get("run_id") == bot.get("run_id")
        and warm.get("model_cache_resident_ready") is False
        and type(warm.get("ready_count")) is int and warm["ready_count"] == 0
        and type(warm.get("market_count")) is int and warm["market_count"] == len(enabled)
        and isinstance(rows, list) and len(rows) == len(enabled)
        and all(isinstance(row, dict) and row.get("status") == "failed"
                and row.get("error_type") == "LoadedImplementationChanged"
                and row.get("retryable") is True
                and isinstance(row.get("market"), str) for row in rows)
        and {row.get("market") for row in rows} == set(enabled))


def failed_cuda_run(bot, enabled):
    """Identify a completed, homogeneous native failure; this alone admits nothing."""
    from stockagent.live.completed_inference_cache import identity_digest
    warm = bot.get("startup_inference_warmup") or {}
    rows = warm.get("markets")
    if (not isinstance(enabled, list) or not enabled or len(enabled) != len(set(enabled))
            or not bot.get("run_id") or warm.get("run_id") != bot["run_id"] or warm.get("status") != "degraded"
            or warm.get("model_cache_resident_ready") is not False or type(warm.get("ready_count")) is not int
            or warm["ready_count"] != 0 or type(warm.get("market_count")) is not int
            or warm["market_count"] != len(enabled) or not isinstance(rows, list) or len(rows) != len(enabled)
            or not all(isinstance(row, dict) and isinstance(row.get("market"), str) and row.get("status") == "failed"
                       and row.get("error_type") == "AcceleratorError" and row.get("retryable") is True
                       and str(row.get("error") or "").partition("\n")[0] == "CUDA error: unknown error" for row in rows)
            or {row["market"] for row in rows} != set(enabled)):
        return None
    try:
        start, finish = (datetime.fromisoformat(warm[key]) for key in ("started_at", "completed_at"))
        if start.utcoffset() is None or finish.utcoffset() is None or finish < start:
            return None
    except (KeyError, TypeError, ValueError):
        return None
    return identity_digest([bot["run_id"],warm["completed_at"], sorted(enabled), rows])


def cuda_recovery_admitted(bot, enabled, *, proof, now):
    if not proof or not isinstance(proof, dict) or not proof.get("candidate") or not proof.get("device_uuid"):
        return False
    try:
        wall = now.astimezone(TAIPEI).time()
        measured = datetime.fromisoformat(proof["measured_at"])
        run = failed_cuda_run(bot, enabled)
        return bool(not (wall_time(7) <= wall < wall_time(13,40)) and run and proof.get("run") == run
                    and proof.get("verified") is True and measured.utcoffset() is not None
                    and datetime.fromisoformat(bot["startup_inference_warmup"]["completed_at"]) <= measured
                    and 0 <= (now - measured).total_seconds() <= 120)
    except (KeyError, TypeError, ValueError):
        return False


def probe_cuda_for_cutover(release, bot, enabled):
    """A new process in the reviewed Discord mount must actually allocate, compute and synchronize."""
    from stockagent.live.service_code_release import run_in_namespace
    clock = datetime.now(TAIPEI)
    failed = failed_cuda_run(bot, enabled)
    if not failed or wall_time(7) <= clock.time() < wall_time(13,40):
        raise ValueError("no completed off-session failed CUDA context to recover")
    script = """
import json,os,sys,torch
from pathlib import Path
from stockagent.live.service_code_release import verify_mounted_source
verify_mounted_source(Path(sys.argv[1]), Path.cwd(), os.getpid(), role='discord')
if torch.cuda.device_count()!=1: raise ValueError('expected a single native CUDA device')
p=torch.cuda.get_device_properties(0)
x=torch.arange(1,17,device='cuda:0',dtype=torch.float32).reshape(4,4)
y=x@x.T
torch.cuda.synchronize(0)
if float(y.sum().item())!=4704.0: raise ValueError('native CUDA result differs from exact oracle')
print(json.dumps({'verified':True,'device_uuid':str(p.uuid),'device':p.name}))
"""
    result = run_in_namespace(release, REPO_ROOT, ["-B","-c",script,str(release)], timeout=30,mount_role="discord")
    if result.returncode:
        raise ValueError("reviewed Discord process could not verify fresh native CUDA compute")
    proof = json.loads(result.stdout.strip().splitlines()[-1])
    proof.update(candidate=str(release),run=failed,measured_at=datetime.now(TAIPEI).isoformat())
    if not cuda_recovery_admitted(bot,enabled,proof=proof,now=datetime.now(TAIPEI)):
        raise ValueError("CUDA proof is not bound to this failed native owner")
    return proof


def source_contract_warmup(bot, enabled):
    """Admit code-only recovery from a proved source wait or old/new receipt bug.

    This does not claim data or GPU readiness. Every mode must have failed in
    the same native run for the same verified source-reader mismatch.
    """
    warm = bot.get("startup_inference_warmup") or {}
    rows = warm.get("markets")
    return bool(
        bool(enabled) and len(enabled) == len(set(enabled))
        and warm.get("status") == "degraded" and warm.get("run_id") == bot.get("run_id")
        and warm.get("model_cache_resident_ready") is False
        and type(warm.get("ready_count")) is int and warm["ready_count"] == 0
        and type(warm.get("market_count")) is int and warm["market_count"] == len(enabled)
        and isinstance(rows, list) and len(rows) == len(enabled)
        and all(isinstance(row, dict) and row.get("status") == "failed"
                and (row.get("error_type"), row.get("error")) in {
                    ("ValueError", "TW corporate-action reference row count does not match its receipt"),
                    ("ValueError", "TW corporate-action reference size does not match its receipt (375897 != 1657)"),
                    ("TWPublicSourceUpdatePending",
                     "台股官方來源正在更新相依資料，等待一致版本完成；尚未執行模型，不是資料已驗收。"),
                }
                and row.get("retryable") is True
                and isinstance(row.get("market"), str) for row in rows)
        and {row.get("market") for row in rows} == set(enabled))


def terminal_entry_price_rejection(order, mode, *, now):
    """A proven entry cancellation is terminal, not an active paper order."""
    if not isinstance(order, dict) or order.get("status") != "cancelled_entry_price_guard":
        return False
    from stockagent.live.tw_day_trade_simulation import (
        ENTRY_PRICE_GUARD_CONTRACT, ENTRY_PRICE_GUARD_REASONS, entry_price_guard_reason,
    )
    if (order.get("sizing_pending") is not False
            or type(order.get("remaining_shares")) is not int
            or order["remaining_shares"] < 0
            or order.get("entry_price_guard_contract") != ENTRY_PRICE_GUARD_CONTRACT):
        return False
    template = order.get("position")
    if (not isinstance(template, dict) or not template.get("signal_id")
            or template["signal_id"] != mode.get("signal_id")
            or not template.get("session_date")
            or template["session_date"] != mode.get("session_date")):
        return False
    reason = entry_price_guard_reason(
        side=template.get("side"), price=order.get("rejected_entry_price"),
        take_profit_price=template.get("take_profit_price"),
        stop_trigger_price=template.get("stop_trigger_price"),
    )
    if reason not in ENTRY_PRICE_GUARD_REASONS or reason != order.get("last_wait_reason"):
        return False
    try:
        cancelled = datetime.fromisoformat(str(order.get("cancelled_at")))
        quote_at = datetime.fromisoformat(str(order.get("last_quote_at")))
        return (cancelled.tzinfo is not None and quote_at.tzinfo is not None
                and quote_at <= cancelled <= now
                and cancelled.astimezone(TAIPEI).date().isoformat() == template["session_date"]
                and quote_at.astimezone(TAIPEI).date().isoformat() == template["session_date"])
    except (TypeError, ValueError):
        return False


def terminal_exit_priority_cancellation(order, mode, *, market, symbol, now):
    """Recognize the engine's settled, cancelled entry without erasing it.

    This status retains its unfilled quantity as audit evidence.  It is not an
    active order once the same committed session is flat and the engine has
    recorded its closing settlement. A newer post-close cache can advance
    signal_id; a retained order must still name an explicitly consumed signal.
    Unknown cancellations still block.
    """
    if not isinstance(order, dict) or order.get("status") != "cancelled_exit_priority":
        return False
    template = order.get("position")
    remaining = order.get("remaining_shares")
    consumed = mode.get("processed_signal_ids")
    known_consumed = (isinstance(consumed, list) and all(isinstance(value, str) for value in consumed)
                      and isinstance(template, dict) and bool(template.get("signal_id"))
                      and template["signal_id"] in consumed)
    # Readiness changes a fully settled prior session to waiting_09_00_signal
    # at the next day's midnight. The status change does not reactivate its
    # cancelled entries. Admit that later-day state only with the independent
    # zero-risk/evidence fields; a same-day waiting state remains ambiguous.
    try:
        previous_session = date.fromisoformat(str(mode.get("session_date"))) < now.astimezone(TAIPEI).date()
    except (TypeError, ValueError):
        previous_session = False
    overnight_flat = (mode.get("engine_status") == "waiting_09_00_signal" and previous_session and known_consumed
                      and mode.get("execution_evidence_complete") is True
                      and type(mode.get("pending_reduction_shares")) is int
                      and mode["pending_reduction_shares"] == 0
                      and type(mode.get("closing_auction_pending_count")) is int
                      and mode["closing_auction_pending_count"] == 0
                      and type(mode.get("unresolved_exit_count")) is int
                      and mode["unresolved_exit_count"] == 0
                      and isinstance(mode.get("positions"), dict)
                      and all(isinstance(position, dict)
                              and type(position.get("signed_shares")) is int
                              and position["signed_shares"] == 0
                              for position in mode["positions"].values()))
    if (not isinstance(template, dict) or type(remaining) is not int or remaining < 0
            or type(order.get("sizing_pending")) is not bool
            or type(mode.get("pending_entry_shares")) is not int
            or mode["pending_entry_shares"] != 0
            or (mode.get("engine_status") != "session_flat_after_exit" and not overnight_flat)
            or template.get("market") != market or template.get("symbol") != symbol
            or not mode.get("signal_id")
            or (template.get("signal_id") != mode["signal_id"] and not known_consumed)
            or not mode.get("session_date") or template.get("session_date") != mode["session_date"]):
        return False
    try:
        settled = datetime.fromisoformat(str(mode.get("closing_auction_settled_at")))
        local_settled = settled.astimezone(TAIPEI)
        return (settled.tzinfo is not None and settled <= now
                and local_settled.date().isoformat() == mode["session_date"]
                and local_settled.time().replace(tzinfo=None) >= wall_time(13, 30))
    except (TypeError, ValueError, OverflowError):
        return False


def terminal_retained_filled_entry(order, mode, *, market, symbol):
    """Prove a retained entry tranche is closed, not a pending execution.

    This is a liveness admission under the independently accepted ledger ACK;
    it does not upgrade provisional source coverage or claim a broker fill.
    """
    if (not isinstance(order, dict) or order.get("status") != "filled"
            or type(order.get("remaining_shares")) is not int
            or order["remaining_shares"] != 0 or order.get("sizing_pending") is not False):
        return False
    if any(type(mode.get(key)) is not int or mode[key] != 0 for key in (
            "pending_entry_shares", "pending_entry_source_count",
            "pending_reduction_shares", "closing_auction_pending_count",
            "unresolved_exit_count")):
        return False
    archived = order.get("position")
    if not isinstance(archived, dict):
        return False
    current = (mode.get("positions") or {}).get(archived.get("position_id"))
    consumed = mode.get("processed_signal_ids")
    if (not isinstance(current, dict) or not isinstance(consumed, list)
            or archived.get("symbol") != symbol or archived.get("market") != market
            or archived.get("session_date") != mode.get("session_date")
            or archived.get("signal_id") not in consumed
            or current.get("entry_order_id") != archived.get("entry_order_id")
            or current.get("symbol") != symbol or current.get("market") != market
            or current.get("session_date") != mode.get("session_date")
            or current.get("status") not in {"closed", "nontrade_book_settled"}
            or type(current.get("signed_shares")) is not int
            or current["signed_shares"] != 0
            or type(archived.get("filled_shares")) is not int
            or archived["filled_shares"] <= 0
            or type(current.get("filled_shares")) is not int
            or current["filled_shares"] < archived["filled_shares"]):
        return False
    return True


def inventory_order_counts(modes, *, now, events_path, allow_after_close_reload=False):
    """Read-only accounting census. Never grants authority to restart or trade."""
    nonflat, pending, terminal = 0, 0, 0
    for market, mode in modes.items():
        if not isinstance(mode, dict) or not isinstance(mode.get("positions"), dict):
            raise ValueError(f"malformed mode/positions: {market}")
        if (mode.get("entry_retry_pending_commit") or mode.get("research_terminal_pending_commit") is not None
                or mode.get("ledger_state_divergence")):
            raise ValueError(f"uncommitted or divergent ledger: {market}")
        for position in mode["positions"].values():
            if not isinstance(position, dict) or type(position.get("signed_shares")) is not int:
                raise ValueError(f"unknown position quantity: {market}")
            nonflat += bool(position["signed_shares"])
        # A prior completed session can retain cancelled quantities and
        # unchanged targets for audit. Reuse the stricter replay-owner proof:
        # flat inventory, complete settlement, zero pending counters, exact
        # consumed signal identity and matching immutable cancellation events.
        # A status label alone is never sufficient.
        terminal_prior = False
        if events_path is not None:
            from scripts.repair_tw_day_trade_flat_opening import _previous_terminal_orders_proven
            terminal_prior = _previous_terminal_orders_proven(
                mode, now.astimezone(TAIPEI).date(), events_path,
                completed_same_day_at=now, terminal_entry_validator=terminal_entry_price_rejection,
                promoted_replay_state_dir=events_path.parent,
                allow_after_close_reload=allow_after_close_reload,
            )
        for field in ("pending_entry_orders", "pending_reduction_orders"):
            orders = mode.get(field, {})
            if not isinstance(orders, dict):
                raise ValueError(f"malformed pending orders: {market}")
            if terminal_prior:
                terminal += len(orders)
                continue
            for symbol, order in orders.items():
                # A replay may retain an already-filled entry tranche for
                # audit even when later minute coverage is provisional. That
                # is not an active order: require the committed closed cohort,
                # exact consumed signal and zero pending counters, not merely
                # the order's status text. Source completeness remains false.
                if (field == "pending_entry_orders"
                        and terminal_retained_filled_entry(order, mode, market=market, symbol=symbol)):
                    terminal += 1
                    continue
                if events_path is not None:
                    # When the canonical journal is available, a label or a
                    # single-row shortcut must not override a failed complete
                    # settlement/cancellation proof for this mode.
                    pending += 1
                    continue
                # The canonical engine retains filled entries for recovery.
                # Do not delete them or confuse container length with work.
                # Explicit completed fills and proven TP/SL rejections are
                # terminal. Unknown cancellations/unsized orders still block.
                if (isinstance(order, dict) and order.get("status") == "filled"
                        and type(order.get("remaining_shares")) is int
                        and order["remaining_shares"] == 0
                        and order.get("sizing_pending") is False):
                    terminal += 1
                elif field == "pending_entry_orders" and terminal_entry_price_rejection(order, mode, now=now):
                    terminal += 1
                elif (field == "pending_entry_orders"
                      and terminal_exit_priority_cancellation(order, mode, market=market,
                                                              symbol=symbol, now=now)):
                    terminal += 1
                else:
                    pending += 1
    return nonflat, pending, terminal


def check_reload_clock(now, *, discord_only=False, active_session_recovery=False):
    """Recheck the existing session policy at each planned service interruption."""
    clock = now.astimezone(TAIPEI).time().replace(tzinfo=None)
    if wall_time(8, 59, 30) <= clock < wall_time(9, 1):
        raise ValueError("opening protection window forbids deliberate reload")
    if not discord_only and not active_session_recovery and wall_time(8, 30) <= clock < wall_time(13, 40):
        raise ValueError("engine reload requires off-session flat state")


def _require_discord_idle_receipt(bot):
    if not bot.get("discord_connected") or bot.get("core_health") != "ready":
        raise ValueError("Discord is not connected/ready; use failure recovery, not an idle cutover")
    opening, jobs, maintenance = (bot.get(name) for name in (
        "opening_input_dispatch", "interactive_signal_jobs", "background_maintenance"))
    if not all(isinstance(value, dict) for value in (opening, jobs, maintenance)):
        raise ValueError("native work-queue receipts required")
    counts = [opening.get("inflight_mode_count"), maintenance.get("running_count")]
    counts.extend(jobs.get(field) for field in (
        "active_count", "running_count", "queued_count", "waiting_source_count"))
    if any(type(value) is not int or value != 0 for value in counts):
        raise ValueError("Discord has active, pending or unknown work")
    if opening.get("scheduled_delivery_pending") is not False or opening.get("input_stages"):
        raise ValueError("opening inputs/delivery still pending")


def reload_plan(state, bot, sync, *, now, discord_only=False, engine_only=False, cuda_proof=None,
                code_admission_only=False, events_path: Path | None = None,
                active_session_recovery=False, preserve_open_inventory=False,
                stopped_source_proven=False):
    """Fail closed for unknown/malformed state; do not equate it to flat/idle."""
    if discord_only and engine_only:
        raise ValueError("select only one independent owner")
    if active_session_recovery and not engine_only:
        raise ValueError("active-session recovery requires the independent engine owner")
    if preserve_open_inventory and (not engine_only or active_session_recovery or code_admission_only):
        raise ValueError("preserving recovery requires only the off-session engine owner")
    # The live preserving plan, frozen stop boundary and stopped-source
    # recheck must use exactly the same journal proof as the Discord plan.
    # Never switch to the legacy status-only classifier if the file is absent.
    if preserve_open_inventory and events_path is None:
        events_path = STATE_PATH.with_name("events.jsonl")
    if code_admission_only and not discord_only:
        raise ValueError("code-only admission requires the independent Discord owner")
    if stopped_source_proven:
        if not preserve_open_inventory:
            raise ValueError("a stopped financial source is only valid for preserving recovery")
        fresh(bot, "updated_at", now)
    else:
        fresh_native_pair(bot, sync, now)
    if any(value.get("production_order_possible") is not False for value in (state, bot, sync)):
        raise ValueError("explicit paper-only receipts required")
    if sync.get("ledger_integrity_ready") is not True:
        raise ValueError("engine ledger integrity is not accepted")
    if (not isinstance(bot.get("run_id"), str) or not bot["run_id"]
            or not isinstance(sync.get("engine_run_id"), str) or not sync["engine_run_id"]
            or type(sync.get("state_revision")) is not int or sync["state_revision"] <= 0):
        raise ValueError("native owner identities and revision required")
    modes, enabled = state.get("modes"), state.get("enabled_markets")
    if (not isinstance(modes, dict) or not modes or not isinstance(enabled, list)
            or not enabled or not set(enabled).issubset(modes)):
        raise ValueError("complete enabled-mode state required")
    _require_discord_idle_receipt(bot)
    idle_warmup = {"ready", "disabled", "pending"} if discord_only else {"ready", "disabled"}
    warmup = bot.get("startup_inference_warmup") or {}
    # An engine-only cutover preserves this exact idle Discord owner. Its
    # scheduled cold preparation is not engine work or GPU readiness. Running,
    # unknown and different-run warmup still block; joint reload keeps its gate.
    unchanged_cold_bot = bool(engine_only and warmup.get("status") == "pending"
                              and warmup.get("run_id") == bot["run_id"])
    if (warmup.get("status") not in idle_warmup and not unchanged_cold_bot
            and not (code_admission_only and (code_drift_warmup(bot, enabled)
                                              or source_contract_warmup(bot, enabled)
                                              or (discord_only and cuda_recovery_admitted(bot,enabled,proof=cuda_proof,now=now))))):
        raise ValueError("startup inference warmup is not idle/ready")
    check_reload_clock(now, discord_only=discord_only, active_session_recovery=active_session_recovery)
    nonflat, pending, terminal = inventory_order_counts(
        modes, now=now, events_path=events_path,
        allow_after_close_reload=not (discord_only or active_session_recovery or preserve_open_inventory),
    )
    identities = {}
    for market, mode in modes.items():
        if market in enabled:
            signal = mode.get("signal_id")
            if (not signal or signal != (bot.get("mode_signal_ids") or {}).get(market)
                    or signal != ((sync.get("modes") or {}).get(market) or {}).get("signal_id")):
                raise ValueError(f"signal acknowledgement differs: {market}")
            identities[market] = signal
    if not discord_only and not preserve_open_inventory and (nonflat or pending):
        raise ValueError(f"engine is nonflat or has pending orders: {nonflat}/{pending}")
    broker_cutover = None
    if not discord_only and not preserve_open_inventory:
        from stockagent.live.tw_day_trade_broker_first import cutover_broker_first_proof

        broker_cutover = cutover_broker_first_proof(modes, events_path.parent if events_path is not None else None)
    if bot.get("engine_run_id") != sync.get("engine_run_id"):
        raise ValueError("Discord acknowledges another engine run")
    selected = SERVICES[:1] if discord_only else SERVICES[1:] if engine_only else SERVICES
    return {"services": list(selected),
            **({"code_admission_only": True} if code_admission_only else {}),
            "discord_only": discord_only, "engine_only": engine_only,
            "active_session_recovery": active_session_recovery,
            **({"preserve_open_inventory": True} if preserve_open_inventory else {}),
            **({"broker_first_terminal_proof": broker_cutover} if broker_cutover is not None else {}),
            "nonflat_count": nonflat, "pending_orders": pending,
            "retained_terminal_orders": terminal,
            "signal_ids": identities, "engine_run_id": sync["engine_run_id"],
            "engine_state_revision": sync["state_revision"],
            "previous_discord_run_id": bot["run_id"]}


def wait_for_discord_idle_cutover(read_state, read_pair, *, events_path: Path | None,
                                 timeout_seconds: float = 5.0, initial=None, cuda_proof=None):
    """Recheck an actual idle boundary after the expensive ledger hash.

    A fast opening retry may start during the prefix read.  Only a fresh,
    coherently acknowledged idle snapshot is accepted; no active job is
    cancelled, lock bypassed, or old observation reused.
    """
    deadline = time.monotonic() + timeout_seconds
    owners = None
    latest_revision = 0
    while True:
        read_needed = initial is None
        if read_needed:
            try:
                sync, bot, ack = read_pair()
            except ValueError as exc:
                # The compact reader has its own one-second sub-deadline.
                # Consume only the remaining cutover deadline and only for
                # a real past heartbeat on these two previously matched owners.
                if (str(exc) != "stale or future receipt: heartbeat_at" or owners is None
                        or time.monotonic() >= deadline):
                    raise
                hint = read_object(SYNC_PATH)
                peer = read_object(BOT_STATUS)
                stamp = datetime.fromisoformat(str(hint.get("heartbeat_at", "")))
                rev = hint.get("state_revision")
                if (stamp.tzinfo is None or stamp > datetime.now(TAIPEI)
                        or owners != (hint.get("engine_run_id"), peer.get("run_id"))
                        or peer.get("engine_run_id") != owners[0]
                        or type(rev) is not int or rev < latest_revision):
                    raise
                latest_revision = rev
                time.sleep(min(.05, max(0., deadline - time.monotonic())))
                if time.monotonic() >= deadline:
                    raise
                continue
        else:
            state, sync, bot, ack = initial
            initial = None
        observed = (sync.get("engine_run_id"), bot.get("run_id"))
        revision = sync.get("state_revision")
        if (owners is not None and observed != owners
                or not all(isinstance(item, str) and item for item in observed)
                or observed[0] != bot.get("engine_run_id")
                or type(revision) is not int or revision < max(latest_revision, 1)):
            raise ValueError("native owner pair changed before reload")
        if ack.get("matched") is not True:
            # A one-second observation can straddle the bot's one-second
            # heartbeat. Re-observe only the same confirmed owners, never
            # admit a lag or extend the original idle observation deadline.
            seen = bot.get("engine_state_revision")
            if (owners is not None and ack.get("stable_engine_pair") is True
                    and type(seen) is int and 0 < seen == revision - 1
                    and ack.get("revision_lag") == 1 and time.monotonic() < deadline):
                latest_revision = revision
                time.sleep(min(.05, max(0., deadline - time.monotonic())))
                continue
            raise ValueError("native owner pair changed before reload")
        owners, latest_revision = observed, revision
        try:
            if read_needed:
                # A compact busy hint may postpone a large state read, never
                # approve a cutover. Recheck all gates on the final snapshot.
                _require_discord_idle_receipt(bot)
                state = read_state()
                if (state.get("state_revision", revision) != revision
                        or state.get("engine_run_id", observed[0]) != observed[0]):
                    raise ValueError("state changed during current ACK read")
            plan = reload_plan(state, bot, sync, now=datetime.now(TAIPEI),
                               discord_only=True, code_admission_only=True,
                               events_path=events_path, cuda_proof=cuda_proof)
        except ValueError as exc:
            if (str(exc) not in {"Discord has active, pending or unknown work",
                                    "opening inputs/delivery still pending"}
                    or time.monotonic() >= deadline):
                raise
            time.sleep(min(.05, max(0., deadline - time.monotonic())))
            continue
        return state, sync, bot, plan


def owner(service):
    result = subprocess.run(["systemctl", "show", service, "-p", "ActiveState",
                             "-p", "MainPID", "-p", "InvocationID"],
                            check=True, capture_output=True, text=True, timeout=10)
    return dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)


def owner_snapshot(services):
    """Read the exact requested owners from one bounded systemd invocation."""
    names = tuple(dict.fromkeys(services))
    required = {"ActiveState", "MainPID", "InvocationID"}
    command = ["systemctl", "show", "--no-pager", "-p", "Id", "-p", "ActiveState",
               "-p", "MainPID", "-p", "InvocationID", *names]
    for attempt in range(2):
        try:
            response = subprocess.run(command, check=True, capture_output=True, text=True, timeout=10)
        except subprocess.TimeoutExpired:
            if attempt:
                raise
        else:
            break
    found = {}
    for block in response.stdout.strip().split("\n\n"):
        rows = [line.split("=", 1) for line in block.splitlines() if "=" in line]
        value = dict(rows)
        name = value.pop("Id", None)
        if name is None or name in found or len(rows) != len(value) + 1 or value.keys() != required:
            raise ValueError("systemd returned incomplete or duplicate owner evidence")
        found[name] = value
    if found.keys() != set(names):
        raise ValueError("systemd owner observation does not match the exact service set")
    return found


def admitted_bot_code(bot, expected_code, expected_entrypoint):
    admission = bot.get("live_implementation_admission")
    return (isinstance(admission, dict)
            and admission.get("code_sha256") == expected_code
            and admission.get("entrypoint_sha256") == expected_entrypoint)


def native_ready(bot, sync, plan, *, now, expected_code, expected_entrypoint):
    fresh_native_pair(bot, sync, now)
    warmup = bot.get("startup_inference_warmup") or {}
    warm_markets = warmup.get("markets") or []
    warm_names = [row.get("market") for row in warm_markets
                  if isinstance(row, dict) and row.get("status") == "ready"]
    engine_only = plan.get("engine_only", False)
    # Engine-only reload preserves the exact bot process. Historical warmup is
    # not GPU residency: the idle postclose owner may correctly have evicted it.
    # Never use this exemption when the bot itself was replaced.
    bot_owner_ready = (
        bot.get("run_id") == plan["previous_discord_run_id"] if engine_only else
        bot.get("run_id") != plan["previous_discord_run_id"]
        and warmup.get("status") == "ready" and warmup.get("run_id") == bot.get("run_id")
        and warmup.get("model_cache_resident_ready") is True
        and warmup.get("ready_count") == warmup.get("market_count") == len(plan["signal_ids"])
        and len(warm_names) == len(set(warm_names)) == len(plan["signal_ids"])
        and set(warm_names) == set(plan["signal_ids"])
    )
    if plan.get("code_admission_only"):
        # Explicitly separate loaded-code/ACK recovery from GPU readiness.
        # The native preparation clock still owns pending/running warmup.
        bot_owner_ready = (
            plan["discord_only"] and not engine_only
            and bot.get("run_id") != plan["previous_discord_run_id"]
            and warmup.get("run_id") == bot.get("run_id")
            and warmup.get("status") in {"pending", "running", "ready", "disabled"})
    bot_signals = bot.get("mode_signal_ids") or {}
    sync_modes = sync.get("modes") or {}
    expected_signals = plan["signal_ids"]
    if not isinstance(bot_signals, dict) or not isinstance(sync_modes, dict):
        return False
    if plan.get("code_admission_only"):
        # Discord-only code admission deliberately leaves the execution owner
        # writing. Require the same exact market scope and COHERENT latest
        # signals, not the pre-restart IDs from an older durable commit.
        enabled = sync.get("enabled_markets", list(sync_modes))
        if (not isinstance(enabled, list) or len(enabled) != len(expected_signals)
                or set(enabled) != set(bot_signals) or set(enabled) != set(expected_signals)
                or not all(isinstance(sync_modes.get(market), dict) for market in enabled)):
            return False
        expected_signals = {market: sync_modes[market].get("signal_id") for market in enabled}
    return bool(
        isinstance(bot.get("run_id"), str) and bool(bot["run_id"])
        and bot_owner_ready
        and bot.get("discord_connected") is True and bot.get("core_health") == "ready"
        and all(value.get("production_order_possible") is False for value in (bot, sync))
        and sync.get("ledger_integrity_ready") is True
        and bot.get("engine_run_id") == sync.get("engine_run_id")
        and (not plan["discord_only"] or sync.get("engine_run_id") == plan["engine_run_id"])
        and (plan["discord_only"] or sync.get("engine_run_id") != plan["engine_run_id"])
        and type(bot.get("engine_state_revision")) is int
        and bot["engine_state_revision"] == sync.get("state_revision")
        and (not plan["discord_only"] or bot["engine_state_revision"] >= plan["engine_state_revision"])
        and admitted_bot_code(bot, expected_code, expected_entrypoint)
        and all(bot_signals.get(market) == signal
                and (sync_modes.get(market) or {}).get("signal_id") == signal
                for market, signal in expected_signals.items())
    )


def _writer_observation():
    """MainPID can be a supervisor. Bind the writer PID to its kernel start time."""
    from stockagent.live.service_code_release import native_owner_pid

    pid = native_owner_pid(REPO_ROOT, role="engine")
    fields = Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()
    if len(fields) < 20 or len(fields[0]) != 1 or not fields[19].isdecimal():
        raise ValueError("unverified writer process identity")
    return (pid, int(fields[19])), fields[0]


def _resume_suspended_engine(service, before, writer):
    if owner(service) != before:
        return
    current, state = _writer_observation()
    if current != writer:
        raise RuntimeError("native writer changed during suspension")
    if state != "T":
        return
    if owner(service) != before:
        raise RuntimeError("engine changed before resume")
    subprocess.run(["systemctl", "kill", "--kill-whom=all", "--signal=SIGCONT", service], check=True, timeout=10)


@contextmanager
def committed_engine_boundary():
    """Suspend this service only at an exactly acknowledged durable boundary.

    Only resume the original invocation and writer if still suspended.
    Do not force executor or journal locks, or assume a timeout implies delivery.
    """
    from stockagent.live.tw_day_trade_service_sync import paper_journal_generations
    service = SERVICES[1]
    before = owner(service)
    main = before.get("MainPID")
    if (before.get("ActiveState") != "active" or not before.get("InvocationID")
            or not isinstance(main, str) or not main.isdecimal() or int(main) <= 0):
        raise ValueError("preserving recovery requires the original active engine")
    writer, state = _writer_observation()
    if state not in {"R", "S", "D"} or owner(service) != before:
        raise RuntimeError("owner changed or writer already suspended before freeze")
    # systemd 259 rejects stop jobs on freezer-frozen units. A verified group
    # SIGSTOP keeps the ordinary manager TERM/CONT stop path usable instead.
    check_reload_clock(datetime.now(TAIPEI))
    try:
        subprocess.run(["systemctl", "kill", "--kill-whom=all", "--signal=SIGSTOP", service], check=True, timeout=10)
        wait_for_stopped_engine()
        if owner(service) != before or _writer_observation() != (writer, "T"):
            raise RuntimeError("engine invocation changed before the committed freeze")
        state = read_object(STATE_PATH)
        sync, bot, ack = read_fresh_ack_pair(timeout_seconds=8.)
        plan = reload_plan(state, bot, sync, now=datetime.now(TAIPEI), engine_only=True,
                           preserve_open_inventory=True)
        if (ack.get("matched") is not True
                or state.get("state_revision") != sync.get("state_revision")
                or state.get("engine_run_id") != sync.get("engine_run_id")
                or paper_journal_generations(STATE_PATH.parent) != sync.get("journal_generations")):
            raise ValueError("frozen engine is not at an acknowledged journal/state boundary")
        from stockagent.live.paper_journal import FILENAMES
        fence = journal_generation_fence(STATE_PATH.parent, FILENAMES)
        yield state, bot, sync, plan, before, fence
    except BaseException as failure:
        # A manager timeout can follow actual signal delivery. Keep the primary
        # failure even if the independent cleanup cannot be confirmed.
        try:
            _resume_suspended_engine(service, before, writer)
        except Exception as cleanup:
            failure.add_note(f"engine resume unverified ({type(cleanup).__name__})")
        raise
    else:
        _resume_suspended_engine(service, before, writer)


def wait_for_stopped_engine(*, timeout_seconds=2.):
    """Prove the unique native journal writer is stopped, not merely signaled."""
    from stockagent.live.service_code_release import native_owner_pid
    pid = native_owner_pid(REPO_ROOT, role="engine")
    deadline = time.perf_counter() + timeout_seconds
    while True:
        fields = dict(line.split(":", 1) for line in Path(f"/proc/{pid}/status").read_text().splitlines() if ":" in line)
        # The writer must retain default TERM behavior. A handler/block could
        # resume financial code between SIGCONT and ordinary shutdown.
        if any(int(fields[key].strip(), 16) & (1 << 14) for key in ("SigCgt", "SigIgn", "SigBlk")):
            raise ValueError("native writer catches, ignores or blocks SIGTERM; ordinary stopped shutdown is not qualified")
        if fields["State"].strip().split()[0] in {"T", "t"}:
            return
        if time.perf_counter() >= deadline:
            raise TimeoutError("native journal writer did not enter stopped state")
        time.sleep(.01)


def wait_for_committed_engine_boundary(*, timeout_seconds=120.):
    """Wait read-only for a real commit; never freeze an in-flight writer."""
    from stockagent.live.tw_day_trade_service_sync import paper_journal_generations, paper_projection_generations
    deadline = time.perf_counter() + timeout_seconds
    while True:
        try:
            sync = read_object(SYNC_PATH)
            fresh(sync, "heartbeat_at" if "heartbeat_at" in sync else "published_at", datetime.now(TAIPEI))
            # Freeze the genuinely committed producer BEFORE waiting for the
            # Discord observer. Requiring its ACK here races the next append;
            # committed_engine_boundary waits for the exact ACK while stopped.
            if (sync.get("ledger_integrity_ready") is True
                    and paper_journal_generations(STATE_PATH.parent) == sync.get("journal_generations")
                    and paper_projection_generations(STATE_PATH.parent) == sync.get("projection_generations")):
                return
        except (OSError, ValueError):
            pass  # Unknown/racing bytes are never a stop authorization.
        if time.perf_counter() >= deadline:
            raise TimeoutError("original engine has not reached an exact committed boundary")
        time.sleep(.1)


@contextmanager
def preserving_recovery_failure_stop(receipt):
    """A failed post-start proof must stop before releasing the startup hold."""
    try:
        yield
    except BaseException:
        if ((receipt.get("restart_requested") or receipt.get("temporary_recovery_inhibit_removed"))
                and receipt.get("status") != "accepted_preserved_inventory"):
            subprocess.run(["systemctl", "stop", SERVICES[1]], check=True, timeout=30)
            receipt["new_engine_stopped_after_failed_acceptance"] = True
            if receipt.get("temporary_recovery_inhibit_removed"):
                from downloader.artifact_io import atomic_write_text
                atomic_write_text(RECOVERY_INHIBIT, RECOVERY_INHIBIT_TEXT)
                subprocess.run(["systemctl", "daemon-reload"], check=True, timeout=30)
        raise


RECOVERY_INHIBIT = Path("/run/systemd/system/stockagent-tw-day-trade-simulation.service.d/zzzz-controlled-recovery-inhibit.conf")
RECOVERY_INHIBIT_TEXT = """[Unit]
# Temporary 2026-11-13 authorized recovery: other Wants= edges must not
# resurrect the unqualified old executor while financial rows are reconciled.
# Remove this exact drop-in only inside the qualified recovery control lease.
ConditionPathExists=/run/stockagent-tw-day-trade-qualified-recovery-admitted
"""


@contextmanager
def stopped_reconciled_engine_boundary(path):
    """A stopped owner has a financial checkpoint, NOT a live heartbeat.

    An explicit, exact retained-row reconciliation receipt replaces only the
    impossible old-process freshness check. All source/mode/journal/ACK proofs
    and the new native startup hold remain mandatory.
    """
    import hashlib
    import os
    from stockagent.private_json import ledger_bytes, loads
    from stockagent.live.paper_mode_snapshot import _directory, _read_object
    from scripts.audit_tw_day_trade_restart import committed_financial_fence
    from stockagent.live.paper_journal import FILENAMES
    before = owner(SERVICES[1])
    if (before.get("ActiveState") != "inactive" or before.get("MainPID") != "0"
            or RECOVERY_INHIBIT.read_text() != RECOVERY_INHIBIT_TEXT
            or Path("/run/stockagent-tw-day-trade-qualified-recovery-admitted").exists()):
        raise ValueError("stopped recovery requires its exact temporary indirect-start inhibit")
    proof = read_object(path)
    root = STATE_PATH.parent
    if (proof.get("status") != "recognized_retained_rows_not_runtime_recovery"
            or Path(proof.get("state_dir") or "").resolve() != root.resolve()
            or proof.get("broker_orders") != 0 or proof.get("newly_appended_fills") != 0
            or proof.get("newly_appended_orders") != 0 or proof.get("native_runtime_resumed") is not False):
        raise ValueError("stopped source has no exact authorized retained-row recognition")
    fd = _directory(root)
    try:
        decision = loads(_read_object(fd, proof["financial_decision"], cache=False))
    finally:
        os.close(fd)
    if decision.get("id") != proof.get("commit_id") or not decision.get("observed"):
        raise ValueError("stopped source financial decision identity mismatch")
    state = read_object(STATE_PATH)
    if hashlib.sha256(ledger_bytes(state["modes"])).hexdigest() != proof.get("complete_mode_values_sha256"):
        raise ValueError("stopped source mode values changed after financial reconciliation")
    committed_financial_fence(root)
    deadline = time.perf_counter() + 30.
    while True:
        sync, bot, ack = read_service_ack_pair(SYNC_PATH, BOT_STATUS, timeout_seconds=1.)
        fresh(bot, "updated_at", datetime.now(TAIPEI))
        if ack.get("matched") is True:
            break
        if time.perf_counter() >= deadline:
            raise ValueError("stopped financial checkpoint has no coherent Discord ACK")
        time.sleep(.25)
    plan = reload_plan(state, bot, sync, now=datetime.now(TAIPEI), engine_only=True,
                       preserve_open_inventory=True, stopped_source_proven=True)
    fence = journal_generation_fence(root, FILENAMES)
    yield state, bot, sync, plan, before, fence
    if owner(SERVICES[1]).get("ActiveState") != "inactive":
        raise RuntimeError("an indirect owner started despite the temporary recovery inhibit")


_UNSPECIFIED_PRIOR = object()


def _previous_pin(role, *, expected=_UNSPECIFIED_PRIOR):
    """Save only the owner's validated, canonical control, never an unknown file."""
    from stockagent.live.service_code_release import configured_release, render_drop_in
    current = configured_release(REPO_ROOT, role=role)
    if expected is not _UNSPECIFIED_PRIOR and current != expected:
        raise RuntimeError("qualified prior unit pin changed")
    return render_drop_in(current, REPO_ROOT, role=role) if current is not None else None


def _install_pin(receipt, install, candidate, **options):
    role = options.get("role", "discord")
    key = "previous_engine_code_drop_in" if role == "engine" else "previous_code_drop_in"
    try:
        if _previous_pin(role) != receipt[key]:
            raise RuntimeError("unit pin changed before installation")
        return install(candidate, REPO_ROOT, **options)
    except Exception as error:
        prior = getattr(error, "unit_rollback_had_pin", None)
        checked = getattr(error, "unit_rollback_verified", None)
        if type(checked) is not bool or (checked and prior is not (receipt.get(key) is not None)):
            checked = None
        elif checked:
            # The owner may have observed a different prior pin. A present
            # file alone does not prove this controller's saved version.
            try:
                if _previous_pin(role) != receipt[key]:
                    checked = None
            except Exception:
                checked = None
        receipt["unit_pin_failure"] = {
            "role": role, "stage": "install",
            "unit_rollback_had_pin": prior if type(prior) is bool else None,
            "unit_rollback_verified": checked,
            "service_restore_verified": False,
        }
        raise


def _record_incomplete_pin(receipt):
    # An installed pin is not evidence that a later failure restored the old
    # configuration. The service or ledger may already have advanced.
    for key, role in (("parsed_engine_unit_code_configuration", "engine"),
                      ("parsed_unit_code_configuration", "discord")):
        if key in receipt:
            receipt.setdefault("unit_pin_failure", dict(
                role=role, stage="after_install", unit_rollback_had_pin=None,
                unit_rollback_verified=None, service_restore_verified=False))


_SIGNAL = "signals.jsonl"
_SIGNAL_PROOF = "immutable_signal_prefix_generation_v1"


def _signal_fence(all_journals):
    """Extract the journal and its enrolled immutable head, never a global timestamp."""
    head = "journal_heads/" + _SIGNAL
    return {"files": {_SIGNAL: all_journals["files"][_SIGNAL]},
            "immutable_layout": {k: all_journals["immutable_layout"][k]
                                 for k in (head + ".json", head + ".enrolled")}}


def _checked_signal_receipt(path, expected, fence):
    """The operator must supply a separately pinned, already accepted controller receipt."""
    import hashlib
    import os
    import stat
    from stockagent.live.paper_mode_snapshot import _generation
    if (not isinstance(expected, str) or len(expected) != 64
            or any(c not in "0123456789abcdef" for c in expected)):
        raise ValueError("signal receipt requires its independent SHA256")
    path = Path(path)
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    try:
        entry = os.fstat(fd)
        if not stat.S_ISREG(entry.st_mode) or not 0 < entry.st_size <= 16 * 1024**2:
            raise ValueError("invalid signal proof file")
        with os.fdopen(fd, "rb", closefd=False) as stream:
            raw = stream.read(entry.st_size + 1)
        if (len(raw) != entry.st_size or hashlib.sha256(raw).hexdigest() != expected
                or _generation(entry) != _generation(os.fstat(fd))
                or _generation(entry) != _generation(path.lstat())):
            raise ValueError("signal proof file changed")
    finally:
        os.close(fd)
    old = json.loads(raw)
    if (old.get("status") != "accepted_preserved_inventory"
            or old.get("inventory_restored_exactly") is not True
            or old.get("complete_mode_values_verified") is not True
            or old.get("engine_ack", {}).get("matched") is not True
            or _signal_fence(old["original_journal_generations"]) != fence):
        raise ValueError("not an accepted prior receipt for this signal generation")
    original = old["ledger_inputs"][_SIGNAL]
    verified = old["ledger_prefixes"][_SIGNAL]
    size = fence["files"][_SIGNAL][2]
    digest = original["sha256"]
    if (not isinstance(digest, str) or len(digest) != 64
            or any(c not in "0123456789abcdef" for c in digest)
            or original["size_bytes"] != size or verified["sha256"] != digest
            or verified["verified_prefix_bytes"] != size or verified["current_size_bytes"] != size):
        raise ValueError("inconsistent original and verified signal prefix")
    witness = old.get("verified_signal_objects")
    if "verified_signal_objects" in old and not isinstance(witness, dict):
        raise ValueError("invalid signal object witness")
    return digest, witness


def _signal_object_stamp(snapshot, *, verify_encoded=False):
    """Ordered identity over ALL CAS nodes and chunks, not just the mutable head.

    A legacy receipt did not capture object generations. Its one-time bridge
    must prove each encoded object's SHA against the accepted immutable lineage.
    No reconstitution of SHA256(raw) from chunk hashes is attempted.
    """
    import hashlib
    import os
    import stat
    from stockagent.live.paper_journal import _objects
    from stockagent.live.paper_mode_snapshot import _generation, _read_object
    digest = hashlib.sha256()
    encoded = 0
    with _objects(snapshot.path.parent) as directory:
        info = os.fstat(directory)
        identity = (info.st_dev, info.st_ino)
        digest.update(repr(identity).encode("ascii"))

        def member(sha, suffix, size=None):
            name = sha + suffix
            item = os.stat(name, dir_fd=directory, follow_symlinks=False)
            if not stat.S_ISREG(item.st_mode) or (size is not None and item.st_size != size):
                raise ValueError("invalid immutable signal object")
            digest.update(name.encode("ascii"))
            digest.update(repr(_generation(item)).encode("ascii"))

        for sha in snapshot.ancestors:
            member(sha, ".json")
        for chunk in snapshot.chunks:
            member(chunk["sha256"], ".zst", chunk["size_bytes"])
            if verify_encoded:
                ref = {k: chunk[k] for k in ("sha256", "size_bytes")}
                _read_object(directory, ref, cache=False, suffix=".zst")
                encoded += ref["size_bytes"]
        with _objects(snapshot.path.parent) as again:
            end = os.fstat(again)
            if identity != (end.st_dev, end.st_ino):
                raise OSError("signal object store was replaced")
    return {"contract": _SIGNAL_PROOF, "object_generations_sha256": digest.hexdigest(),
            "epoch": snapshot.epoch, "head_sha256": snapshot.head["sha256"],
            "size_bytes": snapshot.size, "sealed_prefix_bytes": snapshot.sealed_prefix_bytes,
            "node_count": len(snapshot.ancestors), "chunk_count": len(snapshot.chunks)}, encoded


class _SignalPrefix:
    """Prepare outside the outage. Recheck generations inside the unchanged startup hold."""
    def __init__(self, root, anchor=None, anchor_sha256=None):
        from stockagent.live.paper_journal import JournalSnapshot
        from scripts.audit_tw_day_trade_restart import prefix_sha256
        self.root = root
        self.path = root / _SIGNAL
        self.fence = _signal_fence(journal_generation_fence(root, (_SIGNAL,)))
        digest, prior = (None, None) if anchor is None else _checked_signal_receipt(
            anchor, anchor_sha256, self.fence)
        self.snapshot = JournalSnapshot(self.path)
        if (self.snapshot.covered_start != 0 or
                list(self.snapshot.generation) != self.fence["files"][_SIGNAL]):
            raise OSError("signal snapshot has incomplete byte coverage")
        self.witness, _ = _signal_object_stamp(self.snapshot)
        if prior is not None and self.witness != prior:
            raise OSError("prior verified immutable signal object generations changed")
        # Re-validate the content-bound metadata after the first stat walk.
        # A replacement between initial lineage decoding and the walk cannot
        # become an unverified baseline. No data chunks are decoded here.
        confirmed = JournalSnapshot(self.path)
        if (confirmed.pointer != self.snapshot.pointer or confirmed.chunks != self.snapshot.chunks
                or confirmed.ancestors != self.snapshot.ancestors):
            raise OSError("signal lineage changed during capture")
        self.encoded_bytes = 0
        if anchor is None:
            self.method = "cold_full_before_stop"
            digest = prefix_sha256(self.path, self.snapshot.size)
        elif prior is None:
            self.method = "accepted_raw_and_verified_encoded_before_stop"
            observed, self.encoded_bytes = _signal_object_stamp(self.snapshot, verify_encoded=True)
            if observed != self.witness:
                raise OSError("signal generation changed while checking legacy encoded payloads")
        else:
            self.method = "accepted_raw_and_unchanged_object_generations"
        self.digest = digest
        self.verify()

    def verify(self):
        verify_journal_generation_fence(self.root, self.fence)
        if _signal_object_stamp(self.snapshot)[0] != self.witness:
            raise OSError("verified immutable signal objects changed")
        verify_journal_generation_fence(self.root, self.fence)
        return {"verified_prefix_bytes": self.snapshot.size, "sha256": self.digest,
                "current_size_bytes": self.snapshot.size, "verification": _SIGNAL_PROOF,
                "redecoded_after_start": False}


def _preflight_signal_prefix(root, args):
    from stockagent.live.paper_journal import managed
    anchor = getattr(args, "verified_signal_receipt", None)
    pin = getattr(args, "verified_signal_receipt_sha256", None)
    if (anchor is None) != (pin is None):
        raise ValueError("both signal receipt and independent SHA256 are required")
    if not managed(root / _SIGNAL):
        if anchor is not None:
            raise ValueError("cannot reuse signal prefix proof for an unmanaged ledger")
        return None
    if anchor is not None and Path(anchor).resolve() == Path(args.output).resolve():
        raise ValueError("previous signal proof must be retained separately")
    return _SignalPrefix(root, anchor, pin)


def recover_preserving_engine(args, receipt):
    """Explicit off-session failure recovery, not strategy/replay promotion.

    This leaf shares the canonical controller, lease, source namespaces,
    restore audit, prefix proof and native ACK checks. It consumes no new model
    input, so source/GPU readiness remains an independently unresolved gate.
    """
    import hashlib
    from scripts.audit_tw_day_trade_restart import prefix_sha256, verify_prefix, mode_values
    from stockagent.live.paper_journal import FILENAMES
    from stockagent.live.completed_inference_cache import identity_digest
    from stockagent.live.service_code_release import (
        configured_release, verify_frozen_source, namespace_identity, frozen_generation,
        install_drop_in, verify_owner_namespace, native_owner_pid, run_in_namespace,
    )
    root = STATE_PATH.parent
    candidate = args.engine_source_release.absolute()
    approved = getattr(args, "daily_simulation_checkpoint", None)
    with control_lease(owner="qualified-paper-service-preserving-recovery",
                       timeout_seconds=args.control_wait_seconds), ExitStack() as changes, preserving_recovery_failure_stop(receipt):
        previous = configured_release(REPO_ROOT, role="engine")
        discord_release = configured_release(REPO_ROOT)
        if previous is None or discord_release is None:
            raise ValueError("preserving recovery requires both existing qualified code pins")
        if approved and (candidate == previous
                         or Path(json.loads(candidate.read_bytes())["source_overlay"]["base_receipt"]) != previous):
            raise ValueError("daily cutover requires the exact unpromoted engine successor")
        for release in (previous, discord_release, candidate):
            verify_frozen_source(release, REPO_ROOT)
        generations = {str(p): frozen_generation(p) for p in (previous, discord_release, candidate)}
        stopped_source = getattr(args, "stopped_source_reconciliation", None)
        if stopped_source:
            with stopped_reconciled_engine_boundary(stopped_source) as boundary:
                state, bot, sync, plan, _prior, _fence = boundary
            ack = {"matched": True, "scope": "stopped_committed_checkpoint_not_liveness"}
        else:
            sync, bot, ack = read_fresh_ack_pair(timeout_seconds=min(120., args.timeout_seconds))
            state = read_object(STATE_PATH)
            plan = reload_plan(state, bot, sync, now=datetime.now(TAIPEI), engine_only=True,
                               preserve_open_inventory=True)
        if ack.get("matched") is not True:
            raise ValueError("original engine commit has no coherent Discord ACK")
        namespace = namespace_identity(discord_release, REPO_ROOT)
        expected_code = identity_digest({"code": namespace["code"]})
        entrypoint = namespace["entrypoint"]["sha256"]
        if not admitted_bot_code(bot, expected_code, entrypoint):
            raise ValueError("preserving recovery cannot adopt different Discord code")
        capitals = {m: state["modes"][m].get("initial_capital_twd") for m in plan["signal_ids"]}
        receipt["candidate_engine_mode_probe"] = verify_engine_release_mode_specs(
            candidate, expected_capitals=capitals, require_controlled_startup=True,
            require_preserving_startup=True)
        receipt.update(status="planned", plan=plan, engine_source_release=str(candidate),
                       previous_engine_source_release=str(previous), source_read_admission_required=False,
                       data_or_gpu_readiness_claim=False, broker_orders=0, operator_ledger_writes=0)
        protected = tuple(name for name in (SERVICES[0], *PROTECTED_SERVICES) if name != SERVICES[1])
        before = {name: owner(name) for name in protected}
        receipt["protected_before"] = before
        prepared_inputs = None
        if approved:
            from scripts.tw_broker_daily_cutover import read_admission
            receipt["daily_simulation_admission"], prepared_inputs = read_admission(
                approved, root=REPO_ROOT, state=state, plan=plan, release=candidate,
                fence=journal_generation_fence(root, FILENAMES))
        if not args.apply:
            return
        # A regular preserving reload requires an exact prefix. Keep the
        # separate six-journal daily approval and its independent re-read intact.
        signal_prefix = None if approved else _preflight_signal_prefix(root, args)
        if signal_prefix is not None:
            receipt.update(verified_signal_objects=signal_prefix.witness,
                           signal_prefix_method=signal_prefix.method,
                           signal_anchor_sha256=getattr(args, "verified_signal_receipt_sha256", None),
                           signal_encoded_bytes_read_before_stop=signal_prefix.encoded_bytes)
        # Wait for a NEW genuinely fresh boundary after the read-only probe;
        # a stalled original owner is not made fresh by changing its TTL.
        if not stopped_source:
            wait_for_committed_engine_boundary(timeout_seconds=min(120., args.timeout_seconds))
        boundary_context = (stopped_reconciled_engine_boundary(stopped_source) if stopped_source
                            else committed_engine_boundary())
        with boundary_context as boundary:
            original, current_bot, original_sync, plan, selected_before, fence = boundary
            if approved:
                # Re-read all checks against the *actually frozen* commit.
                # A new order, valuation, journal head, or mismatching account
                # while the probe ran must abort before systemctl stop.
                actual, observed_inputs = read_admission(approved, root=REPO_ROOT,
                    state=original, plan=plan, release=candidate, fence=fence)
                if actual != receipt["daily_simulation_admission"] or observed_inputs != prepared_inputs:
                    raise ValueError("approved proof changed during engine preflight")
            if (plan["signal_ids"] != receipt["plan"]["signal_ids"]
                    or current_bot.get("run_id") != bot.get("run_id")
                    or before != {name: owner(name) for name in protected}
                    or {m: original["modes"][m].get("initial_capital_twd") for m in plan["signal_ids"]} != capitals):
                raise RuntimeError("qualified owners, signals or mode configuration changed before stop")
            if signal_prefix is not None:
                if _signal_fence(fence) != signal_prefix.fence:
                    raise OSError("signal generation changed before stopping the paper engine")
                signal_prefix.verify()
            # A complete standalone checkpoint is small; do not duplicate the
            # ~130 GiB append-only signals journal to preserve a recovery point.
            export = args.output.with_suffix(".original-state.json")
            if export.exists():
                raise FileExistsError("preserve the existing recovery checkpoint")
            atomic_write_json(export, original, durable=True)
            receipt.update(status="stopping_at_committed_boundary", plan=plan,
                           selected_before={SERVICES[1]: selected_before},
                           original_state={"path": str(export), "sha256": hashlib.sha256(export.read_bytes()).hexdigest()},
                           original_journal_generations=fence,
                           original_commit_revision=original_sync["state_revision"],
                           previous_engine_code_drop_in=_previous_pin("engine", expected=previous))
            atomic_write_json(args.output, receipt, durable=True)
            if not stopped_source:
                receipt["original_native_engine_code_namespace"] = verify_owner_namespace(
                    previous, REPO_ROOT, native_owner_pid(REPO_ROOT, role="engine"), role="engine")
                _previous_pin("engine", expected=previous)
                _previous_pin("discord", expected=discord_release)
                if (owner(SERVICES[1]) != selected_before
                        or before != {name: owner(name) for name in protected}):
                    raise RuntimeError("engine or protected owner changed before the planned stop")
                check_reload_clock(datetime.now(TAIPEI))
                subprocess.run(["systemctl", "stop", SERVICES[1]], check=True, timeout=30)
            else:
                receipt["stopped_financial_source_receipt"] = str(stopped_source)
                receipt["old_engine_liveness_claimed"] = False
            receipt["engine_stopped"] = True
        if owner(SERVICES[1]).get("ActiveState") != "inactive":
            raise RuntimeError("original engine did not stop normally")
        verify_journal_generation_fence(root, fence)
        if read_object(STATE_PATH) != original:
            raise RuntimeError("checkpoint changed while stopping the original engine")
        receipt["status"] = "auditing_stopped_checkpoint"
        atomic_write_json(args.output, receipt, durable=True)
        audit_path = args.output.with_suffix(".restore-audit.json")
        result = run_in_namespace(candidate, REPO_ROOT, ["-B", str(REPO_ROOT / "scripts/audit_tw_day_trade_restart.py"),
            "--state-dir", str(root), "--output", str(audit_path), "--full-mode-values", "--require-committed"],
            timeout=max(120, args.timeout_seconds) if approved else 120)
        receipt["restore_audit"] = {"returncode": result.returncode, "path": str(audit_path),
                                    "stdout_tail": result.stdout[-1600:], "stderr_tail": result.stderr[-1600:]}
        if (result.returncode != 0 or read_object(audit_path).get("complete_mode_values_verified") is not True
                or read_object(audit_path).get("committed_financial_boundary_verified") is not True):
            raise ValueError("candidate failed the independent complete-mode restore audit")
        inputs = {name: {"size_bytes": (root / name).stat().st_size} for name in FILENAMES}
        for name, row in inputs.items():
            if name == _SIGNAL and signal_prefix is not None:
                if row["size_bytes"] != signal_prefix.snapshot.size:
                    raise OSError("signal prefix size changed while stopping the owner")
                row["sha256"] = signal_prefix.digest
            elif prepared_inputs is None:
                row["sha256"] = prefix_sha256(root / name, row["size_bytes"])
            else:
                # All logical bytes were read before stopping the old owner.
                # Original physical identities and immutable heads still
                # match, and verify_prefix reads every byte again after start.
                if row["size_bytes"] != prepared_inputs[name]["size_bytes"]:
                    raise ValueError("verified logical prefix no longer matches stopped source")
                row["sha256"] = prepared_inputs[name]["sha256"]
        verify_journal_generation_fence(root, fence)
        if (owner(SERVICES[1]).get("ActiveState") != "inactive"
                or read_object(STATE_PATH) != original or before != {name: owner(name) for name in protected}
                or any(frozen_generation(Path(p)) != g for p, g in generations.items())):
            raise RuntimeError("protected state, code or owner changed during the stopped audit")
        receipt.update(status="starting_preserved_inventory", ledger_inputs=inputs)
        atomic_write_json(args.output, receipt, durable=True)
        if approved:
            from scripts.tw_broker_daily_cutover import install_daily_policy
            changes.enter_context(install_daily_policy(REPO_ROOT))
        receipt["parsed_engine_unit_code_configuration"] = _install_pin(receipt, install_drop_in, candidate, role="engine",
            expected_previous=previous, **({"verification_timeout_seconds": 120} if approved else {}))
        if stopped_source:
            if RECOVERY_INHIBIT.read_text() != RECOVERY_INHIBIT_TEXT:
                raise ValueError("temporary recovery inhibit changed before qualified start")
            RECOVERY_INHIBIT.unlink()
            receipt["temporary_recovery_inhibit_removed"] = True
            subprocess.run(["systemctl", "daemon-reload"], check=True, timeout=30)
        receipt["restart_requested"] = True
        atomic_write_json(args.output, receipt, durable=True)
        subprocess.run(["systemctl", "start", SERVICES[1]], check=True, timeout=65)
        deadline = time.monotonic() + args.timeout_seconds
        while True:
            try:
                sync, bot, ack = read_service_ack_pair(SYNC_PATH, BOT_STATUS, timeout_seconds=1.)
                ready = ack.get("matched") is True and native_ready(bot, sync, plan,
                    now=datetime.now(TAIPEI), expected_code=expected_code, expected_entrypoint=entrypoint)
            except (OSError, ValueError):
                ready = False
            if ready:
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("preserved engine has not reached the new native startup/ACK hold")
            time.sleep(.25)
        # Still under the qualified startup hold: no loop, model, quote,
        # rebalance, order or fill can run before ALL independent proofs finish.
        remaining = {k: v for k, v in inputs.items() if k != _SIGNAL or signal_prefix is None}
        prefixes = verify_prefix(root, {"inputs": remaining})
        if signal_prefix is not None:
            prefixes[_SIGNAL] = signal_prefix.verify()
        if prefixes.keys() != inputs.keys():
            raise RuntimeError("incomplete journal proof")
        receipt["ledger_prefixes"] = prefixes
        verify_journal_generation_fence(root, fence)
        if (mode_values(read_object(STATE_PATH)) != mode_values(original)
                or before != {name: owner(name) for name in protected}
                or any(frozen_generation(Path(p)) != g for p, g in generations.items())):
            raise RuntimeError("preserving startup changed complete inventory/orders/clocks or protected owners")
        sync, bot, ack = read_fresh_ack_pair()
        if ack.get("matched") is not True or not native_ready(bot, sync, plan,
                now=datetime.now(TAIPEI), expected_code=expected_code, expected_entrypoint=entrypoint):
            raise ValueError("native ACK changed during final complete prefix verification")
        receipt["native_engine_code_namespace"] = verify_owner_namespace(
            candidate, REPO_ROOT, native_owner_pid(REPO_ROOT, role="engine"), role="engine")
        if approved:
            from scripts.tw_broker_daily_cutover import verify_policy_in_process
            receipt["native_daily_policy"] = verify_policy_in_process(native_owner_pid(REPO_ROOT, role="engine"), candidate)
        receipt.update(status="accepted_preserved_inventory", inventory_restored_exactly=True,
                       complete_mode_values_verified=True, protected_after=before,
                       selected_after={SERVICES[1]: owner(SERVICES[1])}, engine_ack=ack,
                       engine_run_id=sync["engine_run_id"], engine_state_revision=sync["state_revision"],
                       native_readback_at=datetime.now(TAIPEI).isoformat(),
                       acceptance_scope="code_restore_complete_inventory_journals_gateway_ack_not_source_gpu_or_fills")
        atomic_write_json(args.output, receipt, durable=True)


def require_current_discord_overlay_base(release: Path, current: Path | None) -> None:
    """A scoped scheduled overlay cannot overwrite a newer Discord pin."""
    overlay = json.loads(release.read_bytes()).get("source_overlay")
    if (not isinstance(overlay, dict) or current is None
            or overlay.get("base_receipt") != str(current)
            or overlay.get("unselected_workspace_changes_promoted") is not False):
        raise ValueError("reviewed Discord source overlay no longer matches the installed base")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--discord-only", action="store_true")
    selection.add_argument("--engine-only", action="store_true")
    parser.add_argument("--apply", action="store_true", help="Otherwise inspect only; never restart")
    parser.add_argument("--daily-simulation-checkpoint", type=Path,
        help="Private, independently verified six-journal proof for the authorised 2026-12-14 simulation-only opt-in")
    parser.add_argument("--active-session-recovery", action="store_true",
                        help="Explicit operator-authorized ENGINE-only recovery; retains all flat, order, journal, model and ACK gates")
    parser.add_argument("--preserve-open-inventory", action="store_true",
                        help="Explicit authorized OFF-SESSION engine failure recovery; preserves all open paper positions and orders")
    parser.add_argument("--verified-signal-receipt", type=Path,
                        help="Accepted preserving receipt for the exact unchanged managed signal generation")
    parser.add_argument("--verified-signal-receipt-sha256",
                        help="Independently pinned digest of that accepted receipt")
    parser.add_argument("--stopped-source-reconciliation", type=Path,
                        help="Preserving recovery only: exact authorized retained-row recognition receipt for a stopped owner")
    parser.add_argument("--code-admission-only", action="store_true",
                        help="Discord only: accept fresh loaded code/ACK, NOT GPU warmup readiness")
    parser.add_argument("--source-release", type=Path,
                        help="Discord code-only admission: pin this verified read-only source namespace")
    parser.add_argument("--require-current-source-base", action="store_true",
                        help="Discord-only explicit overlay: refuse a different installed base under the control lease")
    parser.add_argument("--recover-failed-cuda-context", action="store_true",
                        help="Off-session Discord code-only recovery. Require identical completed CUDA failures and fresh candidate GPU compute.")
    parser.add_argument("--engine-source-release", type=Path,
                        help="Engine-only off-session flat reload: pin this verified source; never changes the Discord pin")
    parser.add_argument("--output", type=Path, default=RECEIPT_PATH)
    parser.add_argument("--timeout-seconds", type=float, default=240)
    parser.add_argument("--control-wait-seconds", type=float, default=0,
                        help="Bounded wait for the existing maintenance OS lease; never force unlock")
    args = parser.parse_args()
    if args.code_admission_only and not args.discord_only:
        parser.error("--code-admission-only requires --discord-only")
    if args.source_release and not (args.discord_only and args.code_admission_only):
        parser.error("--source-release requires --discord-only --code-admission-only")
    if args.require_current_source_base and not args.source_release:
        parser.error("--require-current-source-base requires an explicit --source-release")
    if args.recover_failed_cuda_context and not (args.discord_only and args.code_admission_only and args.source_release and args.require_current_source_base):
        parser.error("CUDA process recovery needs the pinned Discord-only code-admission workflow")
    if args.engine_source_release and not args.engine_only:
        parser.error("--engine-source-release requires --engine-only")
    if args.active_session_recovery and not (args.engine_only and args.engine_source_release):
        parser.error("--active-session-recovery requires --engine-only --engine-source-release")
    if args.preserve_open_inventory and not (args.engine_only and args.engine_source_release
                                            and not args.active_session_recovery):
        parser.error("--preserve-open-inventory requires only --engine-only --engine-source-release off-session")
    if args.verified_signal_receipt is not None or args.verified_signal_receipt_sha256 is not None:
        if (not args.preserve_open_inventory or args.daily_simulation_checkpoint
                or args.verified_signal_receipt is None or args.verified_signal_receipt_sha256 is None):
            parser.error("the pinned signal proof requires both inputs and regular preserving recovery")
    if args.stopped_source_reconciliation and not args.preserve_open_inventory:
        parser.error("--stopped-source-reconciliation requires --preserve-open-inventory")
    if args.daily_simulation_checkpoint and (not args.preserve_open_inventory or args.stopped_source_reconciliation):
        parser.error("--daily-simulation-checkpoint requires the original running, inventory-preserving engine")
    if not 1 <= args.timeout_seconds <= 600:
        parser.error("timeout-seconds must be between 1 and 600")
    if not 0 <= args.control_wait_seconds <= 120:
        parser.error("control-wait-seconds must be between 0 and 120")
    receipt = {"observed_at": datetime.now(TAIPEI).isoformat(), "status": "blocked",
               "broker_orders": 0, "operator_ledger_writes": 0, "restart_requested": False}
    control_started = time.perf_counter()
    if args.preserve_open_inventory:
        try:
            recover_preserving_engine(args, receipt)
        except Exception as exc:
            _record_incomplete_pin(receipt)
            receipt.update(status="failed_after_restart" if receipt["restart_requested"] else
                           "stopped_audit_failed" if receipt.get("engine_stopped") else "blocked",
                           error_type=type(exc).__name__, error=str(exc))
        receipt["finished_at"] = datetime.now(TAIPEI).isoformat()
        atomic_write_json(args.output, receipt, durable=True)
        print(json.dumps({k: v for k, v in receipt.items() if k not in {
            "ledger_inputs", "ledger_prefixes", "protected_before", "protected_after"}}, ensure_ascii=False), flush=True)
        return 0 if receipt["status"] in {"planned", "accepted_preserved_inventory"} else 75
    try:
        with control_lease(owner="qualified-paper-service-reload", timeout_seconds=args.control_wait_seconds):
            receipt["control_wait_ms"] = (time.perf_counter() - control_started) * 1000
            state = read_object(STATE_PATH)
            sync, bot, ack = read_fresh_ack_pair()
            if ack.get("matched") is not True:
                raise ValueError("native owner pair is not coherently acknowledged")
            def cuda_receipt(current_bot, current_state):
                if not args.recover_failed_cuda_context:
                    return {}
                gpu = probe_cuda_for_cutover(args.source_release.resolve(strict=True), current_bot,
                                            current_state.get("enabled_markets"))
                receipt.setdefault("independent_cuda_probes", []).append(gpu)
                return {"cuda_proof":gpu}
            verified_cuda = cuda_receipt(bot, state)
            if verified_cuda:
                # A new CUDA process can take longer than a native heartbeat.
                # Re-read the owner pair, never lengthen its freshness limit.
                state = read_object(STATE_PATH)
                sync, bot, ack = read_fresh_ack_pair()
                if ack.get("matched") is not True:
                    raise ValueError("native owner pair changed during independent CUDA compute")
            try:
                plan = reload_plan(state, bot, sync,
                                   now=datetime.now(TAIPEI), discord_only=args.discord_only,
                                   engine_only=args.engine_only, code_admission_only=args.code_admission_only, **verified_cuda,
                                   active_session_recovery=args.active_session_recovery,
                                   events_path=STATE_PATH.parent / "events.jsonl")
            except ValueError as exc:
                if (not args.discord_only or not args.code_admission_only
                        or str(exc) not in {"Discord has active, pending or unknown work",
                                            "opening inputs/delivery still pending"}):
                    raise
                # A source-stalled scheduler may have subsecond idle gaps. Do
                # not widen the admission rule or cancel a job; observe a new
                # coherent idle ACK before even planning the code-only cutover.
                state, sync, bot, plan = wait_for_discord_idle_cutover(
                    lambda: read_object(STATE_PATH),
                    lambda: read_fresh_ack_pair(timeout_seconds=1.),
                    events_path=STATE_PATH.parent / "events.jsonl",
                    timeout_seconds=min(30., args.timeout_seconds),
                    initial=(state, sync, bot, ack), **verified_cuda,
                )
                receipt["initial_idle_wait_verified"] = True
            protected = tuple(name for name in (SERVICES[0], *PROTECTED_SERVICES)
                              if name not in plan["services"])
            owner_scope = tuple(dict.fromkeys((*protected, *plan["services"])))
            observed_owners = owner_snapshot(owner_scope)
            before = {name: observed_owners[name] for name in protected}
            selected_before = {name: observed_owners[name] for name in plan["services"]}
            if any(value.get("ActiveState") != "active" for value in selected_before.values()):
                raise ValueError("requested owner is not active; refuse to enable a stopped role")
            receipt.update(plan=plan, protected_before=before, status="planned")
            from stockagent.live.service_code_release import (
                configured_release, verify_frozen_source, namespace_identity,
                frozen_generation, install_drop_in, verify_owner_namespace, native_owner_pid,
            )
            # An engine-only reload also compares the unchanged Discord owner
            # against its pinned source, never against development workspace.
            previous_discord = configured_release(REPO_ROOT)
            previous_engine = None if args.discord_only else configured_release(REPO_ROOT, role="engine")
            release_path = args.source_release or previous_discord
            if release_path is not None:
                release_path = release_path.absolute()
                receipt["source_release"] = verify_frozen_source(release_path, REPO_ROOT)
                if args.require_current_source_base:
                    require_current_discord_overlay_base(release_path, previous_discord)
            engine_release = None if args.discord_only else args.engine_source_release or previous_engine
            if engine_release is not None:
                engine_release = engine_release.absolute()
                receipt["engine_source_release"] = verify_frozen_source(engine_release, REPO_ROOT)
                if not args.engine_only:
                    raise ValueError("pinned engine reload requires the independent --engine-only workflow")
            if args.engine_source_release is not None:
                expected_capitals = {market: (state.get("modes") or {}).get(market, {}).get("initial_capital_twd")
                                     for market in plan["signal_ids"]}
                receipt["candidate_engine_mode_probe"] = verify_engine_release_mode_specs(
                    engine_release, expected_capitals=expected_capitals,
                    require_controlled_startup=args.active_session_recovery)
            read_model = (engine_read_model_scope(previous_engine, engine_release)
                          if args.engine_only and args.engine_source_release is not None else {"eligible": False})
            receipt["engine_read_model_scope"] = read_model
            if args.apply:
                from scripts.audit_tw_day_trade_restart import inventory, prefix_sha256, verify_prefix
                from stockagent.live.completed_inference_cache import implementation_identity, identity_digest, file_identity
                from stockagent.live.tw_public_source_guard import live_tw_public_source_read_guard
                from stockagent.live.market_config import load_market_config
                from stockagent.config import load_config
                if release_path is not None:
                    namespace = namespace_identity(release_path, REPO_ROOT)
                    code, entrypoint = namespace["code"], namespace["entrypoint"]
                    source_generation = frozen_generation(release_path)
                    def code_unchanged():
                        return frozen_generation(release_path) == source_generation
                else:
                    code = implementation_identity()
                    entrypoint = file_identity(REPO_ROOT / "services/discord_bot/bot.py")
                    def code_unchanged():
                        return (implementation_identity() == code
                                and file_identity(REPO_ROOT / "services/discord_bot/bot.py") == entrypoint)
                if engine_release is not None:
                    engine_namespace = namespace_identity(engine_release, REPO_ROOT, role="engine")
                    engine_code = engine_namespace["engine_code"]
                    engine_generation = frozen_generation(engine_release)
                else:
                    engine_code = [file_identity(REPO_ROOT / name) for name in (
                        "scripts/run_tw_day_trade_simulation.py", "stockagent/live/quote_provider.py",
                        "stockagent/live/tw_day_trade_simulation.py")]
                def engine_code_unchanged():
                    if engine_release is not None:
                        return frozen_generation(engine_release) == engine_generation
                    return all(file_identity(row["path"]) == row for row in engine_code)
                expected_code = identity_digest({"code": code})
                source_admission_required = not (
                    args.discord_only and args.code_admission_only and release_path is not None)
                source_guard = nullcontext()
                if source_admission_required:
                    cfg = load_market_config(REPO_ROOT / "services/discord_bot/markets"
                                             / (next(iter(plan["signal_ids"])) + ".yaml"))
                    config = load_config(cfg.config_path)
                    source_guard = live_tw_public_source_read_guard(config.data.parquet_root)
                receipt["source_read_admission_required"] = source_admission_required
                receipt["data_or_gpu_readiness_claim"] = not args.code_admission_only
                # A producer mid-commit is retryable, not a reason to kill it
                # or to warm from an unaccepted mixed reference generation.
                with source_guard:
                    # Reject an active source writer before reading large
                    # ledger prefixes. Keep the canonical control -> source
                    # lock order and all independent post-reload readbacks.
                    from stockagent.live.paper_journal import FILENAMES, audit_append_only_prefix, managed
                    if read_model["eligible"]:
                        receipt["previous_engine_namespace"] = verify_owner_namespace(
                            Path(read_model["previous_release"]), REPO_ROOT,
                            native_owner_pid(REPO_ROOT, role="engine"), role="engine")
                    journals = (FINANCIAL_JOURNALS if read_model["eligible"] else FILENAMES
                                if engine_release is not None else FINANCIAL_JOURNALS)
                    protected_journals = tuple(name for name in FILENAMES if name not in journals)
                    generation_fence = (journal_generation_fence(STATE_PATH.parent, protected_journals)
                                        if read_model["eligible"] else None)
                    append_safe = set()
                    inputs = {}
                    for name in journals:
                        path = STATE_PATH.parent / name
                        if args.discord_only and args.code_admission_only and managed(path):
                            inputs[name] = audit_append_only_prefix(path)
                            append_safe.add(name)
                        else:
                            size = path.stat().st_size
                            inputs[name] = {"size_bytes": size, "sha256": prefix_sha256(path, size)}
                    if generation_fence is not None:
                        verify_journal_generation_fence(STATE_PATH.parent, generation_fence)
                    if args.discord_only and args.code_admission_only:
                        current_state = read_object(STATE_PATH)
                        current_sync, current_bot, ack = read_fresh_ack_pair()
                        current_state, current_sync, current_bot, plan = wait_for_discord_idle_cutover(
                            lambda: read_object(STATE_PATH),
                            lambda: read_fresh_ack_pair(timeout_seconds=1.),
                            events_path=STATE_PATH.parent / "events.jsonl",
                            initial=None if args.recover_failed_cuda_context else (current_state, current_sync, current_bot, ack),
                            **cuda_receipt(current_bot,current_state))
                    else:
                        current_state = read_object(STATE_PATH)
                        current_sync, current_bot, ack = read_fresh_ack_pair()
                        if ack.get("matched") is not True:
                            raise ValueError("native owner pair changed before reload")
                        plan = reload_plan(current_state, current_bot, current_sync,
                                           now=datetime.now(TAIPEI), discord_only=args.discord_only,
                                           engine_only=args.engine_only, code_admission_only=args.code_admission_only,
                                           active_session_recovery=args.active_session_recovery,
                                           events_path=STATE_PATH.parent / "events.jsonl")
                    if args.engine_source_release is not None:
                        current_capitals = {market: (current_state.get("modes") or {}).get(market, {}).get("initial_capital_twd")
                                            for market in plan["signal_ids"]}
                        if verify_engine_release_mode_specs(engine_release, expected_capitals=current_capitals,
                                require_controlled_startup=args.active_session_recovery) != receipt["candidate_engine_mode_probe"]:
                            raise RuntimeError("candidate engine mode probe changed before restart")
                    if (code_drift_warmup(current_bot, plan["signal_ids"])
                            and admitted_bot_code(current_bot, expected_code, entrypoint["sha256"])):
                        raise ValueError("reported code drift does not match the current admitted implementation")
                    # An unchanged bot cannot adopt new code by restarting
                    # only the engine. Reject before disrupting either owner,
                    # rather than waiting for an impossible post-reload ACK.
                    if args.engine_only and not admitted_bot_code(
                            current_bot, expected_code, entrypoint["sha256"]):
                        raise ValueError("unchanged Discord code admission differs; engine-only reload cannot adopt it")
                    before_inventory = inventory(read_object(STATE_PATH))
                    if read_model["eligible"] and engine_read_model_scope(
                            configured_release(REPO_ROOT, role="engine"), engine_release) != read_model:
                        raise RuntimeError("UI-only source delta changed before restart")
                    if (not code_unchanged()
                            or not engine_code_unchanged()
                            or observed_owners != owner_snapshot(owner_scope)):
                        raise RuntimeError("qualified code or owner changed before reload")
                    _previous_pin("discord", expected=previous_discord)
                    if not args.discord_only:
                        _previous_pin("engine", expected=previous_engine)
                    if args.require_current_source_base:
                        require_current_discord_overlay_base(release_path, previous_discord)
                    check_reload_clock(datetime.now(TAIPEI), discord_only=args.discord_only,
                                       active_session_recovery=args.active_session_recovery)
                    receipt.update(status="reloading", plan=plan,
                                   ledger_inputs=inputs, expected_code_sha256=expected_code,
                                   expected_entrypoint_sha256=entrypoint["sha256"],
                                   engine_code=engine_code)
                    atomic_write_json(args.output, receipt)
                    if release_path is not None and not args.engine_only:
                        receipt["previous_code_drop_in"] = _previous_pin("discord", expected=previous_discord)
                        atomic_write_json(args.output, receipt)
                        receipt["parsed_unit_code_configuration"] = _install_pin(
                            receipt, install_drop_in, release_path, expected_previous=previous_discord)
                        receipt["code_drop_in_installed"] = True
                    if engine_release is not None:
                        receipt["previous_engine_code_drop_in"] = _previous_pin("engine", expected=previous_engine)
                        atomic_write_json(args.output, receipt)
                        receipt["parsed_engine_unit_code_configuration"] = _install_pin(
                            receipt, install_drop_in, engine_release, role="engine", expected_previous=previous_engine)
                        receipt["engine_code_drop_in_installed"] = True
                    # Record intent, then recheck every pending owner. A previous
                    # service in a joint reload may already have a new invocation.
                    atomic_write_json(args.output, {**receipt, "restart_requested": True})
                    for index, service in enumerate(plan["services"]):
                        pending_owners = (*protected, *plan["services"][index:])
                        if owner_snapshot(pending_owners) != {name: observed_owners[name] for name in pending_owners}:
                            raise RuntimeError("qualified owner changed during pin installation")
                        _previous_pin("discord", expected=previous_discord if args.engine_only else release_path)
                        if not args.discord_only:
                            _previous_pin("engine", expected=engine_release)
                        check_reload_clock(datetime.now(TAIPEI), discord_only=args.discord_only,
                                           active_session_recovery=args.active_session_recovery)
                        receipt["restart_requested"] = True
                        subprocess.run(["systemctl", "restart", service], check=True, timeout=65)
                deadline = time.monotonic() + args.timeout_seconds
                while True:
                    # Waiting for GPU warmup cannot repair a different code
                    # generation. Report the race immediately, retain this
                    # invocation and never enter an automatic restart loop.
                    if (not code_unchanged()
                            or not engine_code_unchanged()):
                        raise RuntimeError("qualified code changed during startup; wait for a stable generation before retrying reload")
                    try:
                        sync, bot, ack = read_service_ack_pair(SYNC_PATH, BOT_STATUS, timeout_seconds=1.)
                        accepted = native_ready(bot, sync, plan, now=datetime.now(TAIPEI),
                                                expected_code=expected_code, expected_entrypoint=entrypoint["sha256"]) and ack["matched"]
                        if accepted and args.code_admission_only:
                            from scripts.verify_discord_gpu_idle_runtime import command_sync_since_restart
                            journal = command_sync_since_restart()
                            accepted = (journal["commands_sync_or_deferred_observed"]
                                        and not journal["watchdog_or_fatal_observed"])
                            receipt["native_journal"] = journal
                    except (OSError, ValueError):
                        accepted = False
                    if accepted:
                        break
                    if time.monotonic() >= deadline:
                        raise TimeoutError("reload occurred, but native Gateway/warmup/code/ACK acceptance is incomplete")
                    time.sleep(.5)
                after_snapshot = owner_snapshot(owner_scope)
                after = {name: after_snapshot[name] for name in protected}
                if (before != after or not code_unchanged()
                        or not engine_code_unchanged()):
                    raise RuntimeError("protected owner or qualified code changed during reload")
                selected_after = {name: after_snapshot[name] for name in plan["services"]}
                if any(value.get("ActiveState") != "active" or value.get("MainPID") in {None, "0"}
                       or not value.get("InvocationID")
                       or value["InvocationID"] == selected_before[name].get("InvocationID")
                       for name, value in selected_after.items()):
                    raise RuntimeError("restarted service owner is not a new active invocation")
                prefixes = verify_prefix(STATE_PATH.parent, {
                    "inputs": {name: value for name, value in inputs.items() if name not in append_safe}})
                prefixes.update({name: audit_append_only_prefix(STATE_PATH.parent / name, inputs[name])
                                 for name in journals if name in append_safe})
                if generation_fence is not None:
                    verify_journal_generation_fence(STATE_PATH.parent, generation_fence)
                    receipt["protected_journal_generations"] = generation_fence
                # Prefix verification may legitimately outlive heartbeat TTL.
                # Re-observe the original coherent pair; never re-date the old
                # snapshot or restart again just because readback was slow.
                sync, bot, ack = read_fresh_ack_pair()
                if (ack.get("matched") is not True or not native_ready(
                        bot, sync, plan, now=datetime.now(TAIPEI), expected_code=expected_code,
                        expected_entrypoint=entrypoint["sha256"])
                        or after_snapshot != owner_snapshot(owner_scope)
                        or not code_unchanged()
                        or not engine_code_unchanged()):
                    raise RuntimeError("native readiness, code or owner changed during final readback")
                if not args.discord_only and inventory(read_object(STATE_PATH)) != before_inventory:
                    raise RuntimeError("engine reload changed persisted inventory, signals or accounting")
                if generation_fence is not None:
                    verify_journal_generation_fence(STATE_PATH.parent, generation_fence)
                if release_path is not None:
                    receipt["native_code_namespace"] = verify_owner_namespace(
                        release_path, REPO_ROOT, int(bot["run_id"].split("-", 1)[0]))
                if engine_release is not None:
                    receipt["native_engine_code_namespace"] = verify_owner_namespace(
                        engine_release, REPO_ROOT, native_owner_pid(REPO_ROOT, role="engine"), role="engine")
                receipt.update(status="accepted_code_admission_only" if args.code_admission_only else "accepted",
                               acceptance_scope="loaded_code_gateway_ack_not_gpu_readiness"
                               if args.code_admission_only else "engine_restart_inventory_code_gateway_ack_not_gpu_readiness"
                               if args.engine_only else "native_warmup_code_gateway_ack",
                               # Evidence describes the requested check, not a
                               # second liveness check on snapshots retained
                               # across potentially slow prefix verification.
                               gpu_warmup_verified=not (args.code_admission_only or args.engine_only),
                               protected_after=after, ledger_prefixes=prefixes,
                               selected_before=selected_before, selected_after=selected_after,
                               native_readback_at=datetime.now(TAIPEI).isoformat(),
                               engine_heartbeat_at=sync.get("heartbeat_at", sync.get("published_at")),
                               engine_ack={"state_revision": sync["state_revision"], **ack},
                               new_discord_run_id=bot["run_id"], native_warmup=bot["startup_inference_warmup"],
                               background_maintenance=bot.get("background_maintenance"),
                               inventory_restored_exactly=not args.discord_only,
                               engine_restarted=not args.discord_only)
    except Exception as exc:
        _record_incomplete_pin(receipt)
        receipt.setdefault("control_wait_ms", (time.perf_counter() - control_started) * 1000)
        receipt.update(status="failed_after_restart" if receipt["restart_requested"] else "blocked",
                       error_type=type(exc).__name__, error=str(exc))
    receipt["finished_at"] = datetime.now(TAIPEI).isoformat()
    atomic_write_json(args.output, receipt)
    print(json.dumps({key: value for key, value in receipt.items() if key not in {
        "native_warmup", "ledger_inputs", "ledger_prefixes", "protected_before", "protected_after"}},
        ensure_ascii=False), flush=True)
    return 0 if receipt["status"] in {"planned", "accepted", "accepted_code_admission_only"} else 75


if __name__ == "__main__":
    raise SystemExit(main())
