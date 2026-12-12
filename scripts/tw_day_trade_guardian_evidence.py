"""Small, read-only business proofs for the existing unattended guardian.

Never creates a broker connection, edits the paper book or starts a service.
The public API checks are independent of the original, pre-armed paint proof.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
import json
import math
from pathlib import Path
import re
import subprocess
from time import monotonic
from urllib.parse import urlencode
import zlib

from scripts.observe_tw_day_trade_signal_phases import OBSERVATION_WINDOWS, PUBLIC_URL, WINDOWS, public_http_availability
from scripts.tw_signal_phase_evidence import TAIPEI, through_clock


# These are public chart series identifiers (not broker instruments). Keep this
# lightweight: the timer and browser must not import the simulation engine.
PUBLIC_BENCHMARK_SERIES = ("benchmark_0050", "benchmark_2330", "benchmark_tx_continuous")
PUBLIC_READBACK_CONTRACT = "tw_public_latest_session_readback_v4"
PUBLIC_ROSTER_VIEWS = frozenset({"status", "published-signals", "live-snapshot"})
_SMALL_VIEW_LIMIT = 2 << 20
# Full open books and whole-roster previews are not paginated like details.
_FULL_VIEW_LIMIT = 16 << 20
# First trading day in the user's 08:00 observer rollout. This is a display
# validation schedule, not an earlier opening or model-production deadline.
ROLLOVER_GUARD_START = date(2026, 12, 4)


def publication_source_diagnostics(group, events, *, known, session_date, observed):
    """Describe the latest *attempt*, not permission to accept prices or source freshness."""
    def on_session(value):
        try:
            stamp = datetime.fromisoformat(value)
            return (stamp.utcoffset() is not None and stamp <= observed
                    and stamp.astimezone(TAIPEI).date().isoformat() == session_date)
        except (ValueError, TypeError, OverflowError):
            return False

    group_clock = group.get("completed_at_taipei")
    event_clock = events.get("updated_at_taipei")
    names = {}
    if on_session(group_clock):
        rows = group.get("failed_datasets")
        for row in rows if isinstance(rows, list) else ():
            if not isinstance(row, dict) or not isinstance(row.get("dataset"), str) or row["dataset"] not in known:
                continue
            # No provider exception text, URLs, raw bodies, or credentials are
            # copied into the health report. These categories are evidence.
            msg = str(row.get("message") or "")
            category = ("working_capacity_deferred" if msg == "provider_working_source_capacity_deferred"
                        else "connection_reset" if "ConnectionResetError" in msg
                        else "native_download_failed")
            names[row["dataset"]] = {"last_group_failure": category}
    if on_session(event_clock):
        for field, label in (("failed_probe_datasets", "probe_failed"),
                             ("blocking_unapplied_event_datasets", "publication_pending")):
            rows = events.get(field)
            for name in rows if isinstance(rows, list) else ():
                if isinstance(name, str) and name in known:
                    names.setdefault(name, {})[label] = True
        datasets = events.get("datasets")
        # The catalog and CSV are distinct requests. The legacy http_status
        # is the *last accepted* representation and can still say 304 on a
        # current TLS failure. Only expose bounded, same-session attempt facts.
        name = "mof_customs_trade"
        customs = datasets.get(name) if isinstance(datasets, dict) else None
        if isinstance(customs, dict) and names.get(name, {}).get("probe_failed"):
            leg = customs.get("last_probe_failed_leg")
            checked = customs.get("last_checked_at_taipei")
            if (customs.get("last_probe_status") == "failed" and isinstance(leg, dict)
                    and leg.get("stage") in ("catalog", "resource")
                    and leg.get("all_resources_verified") is False and on_session(checked)
                    and datetime.fromisoformat(checked) <= datetime.fromisoformat(event_clock)):
                attempt = {"stage": leg["stage"], "checked_at": checked}
                for key, code in (("request_http", customs.get("last_probe_http_status")),
                                  ("catalog_http", leg.get("catalog_http_status"))):
                    if type(code) is int and 100 <= code <= 599:
                        attempt[key] = code
                names[name]["customs_attempt"] = attempt
        if isinstance(datasets, dict) and on_session(group_clock):
            for name, reasons in names.items():
                state = datasets.get(name)
                if not isinstance(state, dict) or "last_group_failure" not in reasons:
                    continue
                stamp = state.get("last_applied_at_taipei")
                if (state.get("last_download_status") == "ok" and state.get("applied_version")
                        and state["applied_version"] == state.get("observed_version")
                        and on_session(stamp) and datetime.fromisoformat(group_clock)
                        < datetime.fromisoformat(stamp) <= datetime.fromisoformat(event_clock)):
                    reasons["subsequent_native_apply_at"] = stamp
    return {"last_group_at": group_clock if on_session(group_clock) else None,
            "event_observed_at": event_clock if on_session(event_clock) else None,
            "by_dataset": dict(sorted(names.items()))}


def visible_return(value):
    """An actual plotted zero counts; a missing, boolean or nonfinite value does not."""
    return type(value) is int or (type(value) is float and math.isfinite(value))


def flat_stock_check(day, series, *, read_close=None):
    """Independent smoke test, not a valuation oracle. Do not turn a real flat day into a defect.

    Only consult dated local TWSE originals after a full, constant plotted
    stock/ETF day. No price/volume fabrication, downloads or evidence pins.
    """
    selected = sorted(set(series) & {"benchmark_0050","benchmark_2330"})
    result = {"state":"no_constant_stock_curve", "conflicting":[], "unverified":[], "source_sha256":{}}
    if not selected:
        return result
    if read_close is None:
        from scripts.settle_tw_day_trade_official_close import official_closes
        def read_close(d):
            root = Path(__file__).resolve().parents[1] / "data_tw_public/raw"
            return official_closes(root, date.fromisoformat(d), exchanges=("twse",), pin_sources=False)[0]
    try:
        rows = read_close(day)
    except (OSError, TypeError, ValueError):
        rows = {}
    for name in selected:
        price = rows.get(name.removeprefix("benchmark_"), {})
        raw = price.get("official_row") or {}
        try:
            o,c,v = (Decimal(str(raw[k]).replace(",","").strip()) for k in ("開盤價","收盤價","成交股數"))
            if (not all(n.is_finite() and n > 0 for n in (o,c,v)) or v!=v.to_integral_value()
                    or price.get("price_date")!=day or not price.get("source_sha256")):
                raise ValueError("unverified official trade")
        except (KeyError, ValueError, TypeError, InvalidOperation):
            result["unverified"].append(name)
            continue
        result["source_sha256"][name]=price["source_sha256"]
        if o != c:
            result["conflicting"].append(name)
    result["state"]=("requires_minute_source_reconciliation" if result["conflicting"] else
                     "official_source_unverified" if result["unverified"] else "constant_not_contradicted_by_daily_endpoints")
    return result


def _scope_day(day):
    return isinstance(day, str) and len(day) == 10 and date.fromisoformat(day).isoformat() == day


def _clock(value):
    try:
        return through_clock(value)
    except (ValueError, TypeError, OverflowError):
        return None


def dashboard_function_inventory(report, *, discord_status, expected, observed):
    """Explain independent failures from this tick's existing observations. No I/O.

    A missing opening is a historical outcome, not a failed web server. A
    complete chart is valuation, not a position, fill or GPU-readiness proof.
    Unknown/idle scopes never turn into successful opening evidence.
    """
    def obj(v):
        return v if isinstance(v, dict) else {}
    def fresh(stamp, seconds):
        t = _clock(stamp)
        return t is not None and 0 <= (observed-t).total_seconds() <= seconds
    expected = set(expected)
    day = report.get("session_date")
    modes = report.get("expected_markets")
    scope_ok = (bool(expected) and isinstance(modes,list) and all(isinstance(x,str) for x in modes)
                and len(modes)==len(expected) and set(modes)==expected
                and report.get("simulation_only") is True and report.get("production_order_possible") is False
                and fresh(report.get("observed_at_taipei"),180))
    if not scope_ok:
        return {"contract":"tw_dashboard_function_inventory_v1","session_date":day,"state":"unverified_scope",
                "modes":{},"issues":[{"service":"guardian","state":"unverified_scope"}]}
    c = obj(report.get("components"))
    signals, ext = obj(c.get("session_signals")), obj(obj(c.get("public_dashboard")).get("external_readback"))
    captured = obj(signals.get("modes"))
    blocked = obj(obj(c.get("prior_session_inventory")).get("blocked_modes"))
    history = obj(obj(ext.get("routes")).get("history"))
    due = history.get("expected_minutes_through_cut")
    # The exchange display date can precede the scheduler date (weekends,
    # holidays, before rollover). Only the verified calendar may select it.
    display_day = obj(c.get("public_dashboard")).get("display_session_date", day)
    try:
        valid_display = _scope_day(display_day) and _scope_day(day) and display_day <= day
    except ValueError:
        valid_display = False
    grid_ok = (valid_display and ext.get("day")==display_day
               and history.get("ready") is True and history.get("http")==200
               and fresh(history.get("sampled_at"),360) and type(due) is int and 0 <= due <= 270
               and (display_day==day or due==270)
               and isinstance(history.get("observed_minutes_through_cut"),dict))
    def series(counts, k):
        if not grid_ok or not isinstance(counts,dict):
            return {"state":"unverified"}
        n = counts.get(k,0)  # the complete payload was inspected; no rows is a measured absence
        if type(n) is not int or not 0 <= n <= due:
            return {"state":"unverified"}
        return {"state":"not_due" if not due else "complete" if n==due else "missing", "observed":n,"due":due}
    phases = obj(c.get("scheduled_public_phases"))
    def phase(mode, raw):
        p = obj(raw)
        if p.get("state") in ("not_due","not_applicable","before_window","not_required","not_a_session"):
            return p["state"]
        missing, late = p.get("missing_modes"),p.get("late_modes")
        if not isinstance(missing,list) or not isinstance(late,list):
            return "unverified"
        if any(not isinstance(x,str) or x not in expected for x in [*missing,*late]):
            return "unverified"
        if mode in missing: return "missed_or_unverified"
        if mode in late: return "late"
        if (not missing and p.get("ready") is True and p.get("same_tab") is True
                and p.get("no_5xx_verified") is True and p.get("observed_modes")==len(expected)
                and p.get("expected_modes")==len(expected)): return "verified"
        return "unverified"
    results, issues = {}, []
    holds = obj(obj(c.get("public_dashboard")).get("last_observed_valuation_holds"))
    def issue(service, state, scope, markets=None):
        row={"service":service,"state":state,"scope":scope}
        if markets is not None: row["markets"]=sorted(markets)
        issues.append(row)
    for mode in sorted(expected):
        row=obj(captured.get(mode)); carry=obj(blocked.get(mode))
        if signals.get("session_date")!=day or signals.get("state")!="assessed":
            reg=signals.get("state") if signals.get("state") in ("waiting_for_open","not_applicable","observing") else "unverified"
        elif mode in (signals.get("noncausal_recovery_markets") or []): reg="replay_not_live"
        elif mode in (signals.get("missing_markets") or []): reg="missing"
        elif row.get("simulation_replay") is True: reg="replay_not_live"
        elif row.get("market")==mode and row.get("session_date")==day and row.get("signal_id"): reg="registered"
        else: reg="unverified"
        results[mode]={"original_opening":reg,"ledger_session":row.get("session_date"),
            "prior_inventory":({"session":carry.get("session_date"),"positions":carry.get("open_positions")} if carry else None),
            "minutes":series(history.get("observed_minutes_through_cut"),mode),
            "public_phases":{k:phase(mode,phases.get(k)) for k in ("preopen","futures_preopen","opening","close")}}
        hold = obj(holds.get(mode))
        if (results[mode]["minutes"]["state"] == "missing"
                and hold.get("session_date") == display_day
                and hold.get("state") == "waiting_subscription_election_evidence"
                and fresh(hold.get("observed_at"), 10800)):
            results[mode]["minutes"]["hold"] = hold["state"]
    for typ,service,scope in (("original_opening","signal-publisher","original_session"),("minutes","minute-curves","valuation_only")):
        for state in ("missing","replay_not_live","unverified"):
            affected=[m for m,row in results.items() if (row[typ]["state"] if typ=="minutes" else row[typ])==state]
            if affected: issue(service,state,scope,affected)
    if blocked: issue("paper-reconciliation","waiting_terminal_evidence","original_position_day",blocked)
    held = [m for m, result in results.items() if result["minutes"].get("hold")]
    if held:
        issue("corporate-action-reconciliation","waiting_subscription_election_evidence","valuation_only",held)
    for name,p in phases.items():
        if obj(p).get("ready") is False:
            issue("public-phase-observer",obj(p).get("state","unverified"),name,obj(p).get("missing_modes") or [])
    for key, label in (("source_events","official-source-observer"),("eligibility","eligibility"),
                       ("runtime_sync","engine-discord-ack"),("public_dashboard","public-reader"),
                       ("time_sync","scheduler-clock"),("minute_curve_source_trigger","minute-curve-trigger")):
        if key == "eligibility" and report.get("session_state") == "closed":
            continue
        if obj(c.get(key)).get("ready") is not True: issue(label,"not_verified",key)
    maint=obj(c.get("post_close_artifact_maintenance"))
    if maint.get("ready") is False: issue("discord-postclose",maint.get("status") or "not_verified","maintenance",
                                         maint.get("failed_markets") or [])
    warm=obj(discord_status.get("startup_inference_warmup"))
    native = (discord_status.get("run_id") and warm.get("run_id")==discord_status["run_id"]
              and fresh(discord_status.get("updated_at"),120))
    warm_state = warm.get("status") if native and isinstance(warm.get("status"),str) else "unverified"
    if warm_state=="ready":
        warm_rows=warm.get("markets")
        if (not isinstance(warm_rows,list) or len(warm_rows)!=len(expected)
                or not all(isinstance(v,dict) and isinstance(v.get("market"),str) and v.get("status")=="ready"
                           for v in warm_rows) or {v["market"] for v in warm_rows} != expected
                or type(warm.get("ready_count")) is not int or warm["ready_count"]!=len(expected)
                or warm.get("model_cache_resident_ready") is not True):
            warm_state="unverified"
    if warm_state not in ("ready","disabled"): issue("discord-warmup",warm_state,"native_process_not_execution")
    for unit,row in obj(c.get("services")).items():
        if obj(row).get("ActiveState")!="active": issue(unit,obj(row).get("ActiveState") or "unknown","systemd")
    disks=[name for name,disk in obj(c.get("disks")).items() if obj(disk).get("ready") is not True]
    if disks: issue("storage-capacity","below_reserve_or_unknown",",".join(sorted(disks)))
    benchmarks={key:series(history.get("benchmark_minutes_through_cut"),key) for key in sorted(PUBLIC_BENCHMARK_SERIES)}
    missing_bench=[k for k,v in benchmarks.items() if v["state"] in ("missing","unverified")]
    if missing_bench: issue("minute-curves","missing_or_unverified","benchmarks",missing_bench)
    # Reuse the registered, sanitized, current-session probe results. A source
    # failure is neither a global model failure nor evidence of a successful retry.
    diagnostics = obj(obj(c.get("public_0830")).get("source_diagnostics"))
    failed_probes = sorted(name for name, detail in obj(diagnostics.get("by_dataset")).items()
                           if isinstance(name, str) and obj(detail).get("probe_failed") is True
                           and fresh(diagnostics.get("event_observed_at"), 360))
    # Keep all other observed alarms too; adding a new guardian check must not
    # silently suppress it from a component-oriented consumer.
    return {"contract":"tw_dashboard_function_inventory_v1","state":"observed","session_date":day,"modes":results,
            "minute_session_date":display_day if valid_display else None,
            "benchmarks":benchmarks,"native_warmup":warm_state,"issues":issues,
            "observed_failed_probes": failed_probes,
            "source_failures":report.get("failures",[]), "source_warnings":report.get("warnings",[]),
            "broker_fill_inferred":False,"authorizes_repair_or_trading":False}


def _armed_phase_receipts(directory, day, phase, start):
    current = []
    unreadable = False
    try:
        paths = sorted((directory / day.isoformat()).glob(f"{phase}-*.json"))
        for path in paths:
            with path.open("rb") as stream:
                raw = stream.read(1_048_577)
            if len(raw) > 1_048_576:
                raise ValueError("phase receipt exceeds bound")
            proof = json.loads(raw)
            if not isinstance(proof, dict):
                raise ValueError("invalid phase receipt")
            if proof.get("sample_only") is True:
                continue
            if (proof.get("contract") != "native_public_tw_signal_phase_observation_v2"
                    or proof.get("session_date") != day.isoformat() or proof.get("phase") != phase
                    or proof.get("simulated") is not True or proof.get("broker_orders") is not False
                    or proof.get("sample_only") is not False):
                unreadable = True
                continue
            armed = _clock(proof.get("armed_at"))
            if armed and start - timedelta(minutes=2) <= armed < start:
                current.append((path, proof))
    except (OSError, ValueError, RecursionError):
        unreadable = True
    return current, unreadable


def _phase_http_evidence(proof):
    counts = proof.get("public_http_status_counts")
    if not (isinstance(counts, dict) and counts and all(isinstance(values, dict)
            and all(isinstance(code, str) and len(code) == 3 and code.isascii() and code.isdigit()
                    and type(n) is int and n >= 0 for code,n in values.items()) for values in counts.values())):
        return {"http_5xx": None, "no_5xx_verified": False}
    availability = public_http_availability(proof)
    return {"http_5xx": availability["http_5xx_count"], "no_5xx_verified": availability["no_5xx_verified"]}


def scheduled_rollover_evidence(directory: Path, *, observed: datetime, session_state: str, expected,
                                source_proofs=None) -> dict:
    """Validate a new display date with an old reference, never a new signal."""
    now = observed.astimezone(TAIPEI)
    day = now.date()
    start, due, end = (datetime.combine(day, t, TAIPEI) for t in OBSERVATION_WINDOWS["rollover"])
    result = {"ready": None, "state": "not_due", "display_deadline": due.isoformat(),
              "basis": "display_date_and_prior_close_references_not_new_signals"}
    if day < ROLLOVER_GUARD_START:
        return {**result, "state": "before_rollout"}
    if session_state != "open":
        return {**result, "state": "not_a_session" if session_state == "closed" else "calendar_unverified"}
    if now < start:
        return result
    current, unreadable = _armed_phase_receipts(directory, day, "rollover", start)
    if unreadable or len(current) != 1:
        return {**result, "ready": False if now >= due else None,
                "state": "unverified_receipt" if unreadable else "conflicting_arms" if current
                         else "missing_scheduled_arm" if now >= due else "waiting_for_receipt"}
    path, proof = current[0]
    if source_proofs is not None:
        source_proofs["rollover"] = proof
    result.update(receipt=path.name, **_phase_http_evidence(proof))
    final = _clock(proof.get("finished_at"))
    if final is None:
        return {**result, "state":"observing", "ready":False if now >= end + timedelta(seconds=30) else None}
    roster = proof.get("expected_modes")
    expected = set(expected)
    baseline = proof.get("baseline_before_phase")
    baseline = baseline if isinstance(baseline, dict) else {}
    prior = proof.get("prior_verified_display_session")
    try:
        previous_day = date.fromisoformat(prior)
    except (TypeError, ValueError):
        previous_day = day
    visible = _clock(proof.get("rollover_visible_at"))
    before = _clock(baseline.get("painted_at"))
    refs = proof.get("coherent_rollover_reference_readback")
    refs = refs if isinstance(refs, dict) else {}
    times = {}
    for market, item in refs.items():
        if market not in expected or not isinstance(item, dict):
            continue
        release, paint = _clock(item.get("published_at")), _clock(item.get("painted_at"))
        if (release and paint and release < start <= paint <= min(final, end)
                and item.get("price_data_date") == prior and item.get("key")
                and item.get("new_signal_at_rollover") is False):
            times[market] = (paint - start).total_seconds() * 1000
    missing = sorted(expected - times.keys())
    late = sorted(m for m, milliseconds in times.items() if milliseconds > (due - start).total_seconds() * 1000)
    same_tab = (proof.get("same_tab_update_verified") is True and proof.get("browser_loaded_before_phase") is True
                and type(proof.get("browser_navigations_after_load")) is int
                and proof["browser_navigations_after_load"] == 0 and before is not None and before < start
                and baseline.get("visible_date") == prior)
    filters = proof.get("latest_rollover_filter")
    filters = filters if isinstance(filters, dict) else {}
    verified = bool(expected and isinstance(roster, list) and all(isinstance(m, str) for m in roster)
        and sorted(roster) == sorted(expected) and set(refs) == expected and not missing and not late and same_tab
        and previous_day < day and visible is not None and start <= visible <= due <= end
        and filters.get("follow") is True and filters.get("start") == filters.get("end") == str(day)
        and _clock(proof.get("phase_start")) == start and _clock(proof.get("display_deadline")) == due
        and start <= final <= now and proof.get("status") == "complete" and result["no_5xx_verified"])
    return {**result, "ready":verified, "state":"complete" if verified else "missed_or_unverified",
            "same_tab":same_tab, "prior_reference_session":prior, "observed_modes":len(times),
            "expected_modes":len(expected), "missing_modes":missing, "late_modes":late,
            "rollover_to_mode_visible_ms":times}


def scheduled_phase_evidence(directory: Path, *, observed: datetime, session_state: str,
                             expected, source_proofs=None) -> dict:
    """Do not turn late re-runs, prior days, a sample or a missing timer into a pass."""
    now = observed.astimezone(TAIPEI)
    day = now.date()
    expected = set(expected)
    answers = {}
    for phase, (start_time, due_time, end_time) in WINDOWS.items():
        start, due, end = [datetime.combine(day, t, TAIPEI) for t in (start_time, due_time, end_time)]
        row = answers[phase] = {"ready": None, "state": "not_due", "display_deadline": due.isoformat()}
        if session_state != "open":
            row["state"] = "not_a_session" if session_state == "closed" else "calendar_unverified"
            continue
        if now < start:
            continue
        # Only the actual scheduled arm qualifies. An unrelated sample taken
        # hours later must neither override a real miss nor hide a real pass.
        current, unreadable = _armed_phase_receipts(directory, day, phase, start)
        if unreadable or len(current) != 1:
            row.update(state=("unverified_receipt" if unreadable else "conflicting_arms" if current
                              else "missing_scheduled_arm" if now >= due else "waiting_for_receipt"),
                       ready=False if now >= due else None)
            continue
        path, proof = current[0]
        if source_proofs is not None:
            source_proofs[phase] = proof
        names = proof.get("expected_modes")
        # Inclusive clock checks apply to the original observations, not to file mtime.
        if (not isinstance(names, list) or any(not isinstance(n, str) for n in names)
                or not expected or sorted(names) != sorted(expected)
                or _clock(proof.get("phase_start")) != start or _clock(proof.get("display_deadline")) != due):
            row.update(state="phase_or_roster_mismatch", ready=False)
            continue
        first = proof.get("first_per_mode")
        first = first if isinstance(first, dict) else {}
        painted = {}
        for mode, detail in first.items():
            if mode not in expected or not isinstance(detail, dict) or not detail.get("key"):
                continue
            pub, paint = _clock(detail.get("published_at")), _clock(detail.get("browser_painted_at"))
            if pub and paint and start <= pub <= paint <= min(now, end):
                painted[mode] = paint
        missing = sorted(expected - painted.keys())
        late = sorted(m for m, v in painted.items() if v > due)
        final = _clock(proof.get("finished_at"))
        timing = proof.get("mode_timings")
        reasons = {m: str(v.get("state"))[:90] for m, v in (timing or {}).items()
                   if m in missing and isinstance(v, dict)} if isinstance(timing, dict) else {}
        row.update(receipt=path.name, observed_modes=len(painted), expected_modes=len(expected),
                   missing_modes=missing, late_modes=late, missing_reasons=reasons)
        if not final:
            row.update(state="observing" if now < end + timedelta(seconds=30) else "observer_unfinished",
                       ready=False if now >= end + timedelta(seconds=30) or now >= due and missing else None)
            continue
        coherent = proof.get("coherent_seven_mode_readback")
        same_tab = (proof.get("same_tab_update_verified") is True
                    and proof.get("browser_loaded_before_phase") is True
                    and type(proof.get("browser_navigations_after_load")) is int
                    and proof["browser_navigations_after_load"] == 0
                    and isinstance(coherent, dict) and set(coherent) == expected)
        row.update(_phase_http_evidence(proof))
        if phase == "futures_preopen":
            cut = proof.get("physical_futures_cut")
            row["physical_cut_verified"] = (isinstance(cut,dict) and cut.get("contract")=="tw_stock_futures_opening_coverage_v1"
                    and cut.get("session")==day.isoformat() and cut.get("state")=="cut_observed"
                    and type(cut.get("verified_open_count")) is int and cut["verified_open_count"]>0)
        passed = (start <= final <= now and not missing and not late and same_tab
                  and proof.get("status") == "complete" and row.get("physical_cut_verified",True)
                  and row["no_5xx_verified"])
        row.update(state=("complete" if passed else "missed_or_unverified"),
                   same_tab=same_tab, ready=passed)
    return answers


def _public_summary(kind, obj, day, *, observed=None):
    if not isinstance(obj, dict) or obj.get("simulation_only") is not True or obj.get("production_order_possible") is not False:
        raise ValueError("paper_environment_unverified")
    rows = obj.get("rows")
    if kind == "notifications":
        revision, available = obj.get("execution_revision"), obj.get("execution_available")
        if (obj.get("contract") != "tw_signal_and_execution_notification_v1" or obj.get("session_date") != day
                or not re.fullmatch(r"[a-f0-9]{64}", str(obj.get("signal_revision") or ""))
                or type(available) is not bool
                or (available and not re.fullmatch(r"[a-f0-9]{64}", str(revision or "")))
                or (not available and revision is not None)):
            raise ValueError("notification_contract_unverified")
        return {"execution_hint_available": available, "history_hint_available": bool(obj.get("history_revision"))}
    if kind in PUBLIC_ROSTER_VIEWS:
        modes = obj.get("modes")
        if (not isinstance(modes, list) or not modes or any(not isinstance(m, dict)
                or not isinstance(m.get("market"), str) or not m["market"] for m in modes)):
            raise ValueError("mode_roster_unverified")
        roster = [m["market"] for m in modes]
        if len(roster) != len(set(roster)):
            raise ValueError("duplicate_market_mode")
        if kind != "live-snapshot" and obj.get("session_date") != day:
            raise ValueError("view_session_unverified")
        if kind == "status":
            if not isinstance(obj.get("ledger_integrity"), dict):
                raise ValueError("status_contract_unverified")
            return {"mode_roster": roster, "ledger_ready_reported": obj["ledger_integrity"].get("ready") is True}
        if not isinstance(rows, list) or any(not isinstance(r, dict) or r.get("market") not in roster for r in rows):
            raise ValueError("invalid_rows")
        if kind == "live-snapshot":
            if (obj.get("scope") != "committed_open_positions_only" or not _clock(obj.get("as_of"))
                    or type(obj.get("state_revision")) is not int or not obj.get("engine_generation")):
                raise ValueError("live_inventory_commit_unverified")
            return {"mode_roster": roster, "open_rows": len(rows), "revision": obj["state_revision"]}
        return {"mode_roster": roster, "published_rows": len(rows)}
    if kind == "history":
        axis, series = obj.get("minute_axis"), obj.get("minute_series")
        if (obj.get("start_date") != day or obj.get("end_date") != day or not obj.get("history_revision")
                or obj.get("curve_granularity") != "1m" or obj.get("history_encoding") != "minute_columns_v2"
                or not isinstance(axis, list) or not isinstance(series, list)
                or any(type(n) is not int for n in axis) or axis != sorted(set(axis))):
            raise ValueError("session_curve_unverified")
        open_minute = int(datetime.combine(date.fromisoformat(day),time(9),TAIPEI).timestamp() // 60)
        now = (observed or datetime.now(TAIPEI)).astimezone(TAIPEI)
        # Right-labelled 09:01..13:30. Allow the active minute and one publishing
        # minute in flight, but never certify a missing interior minute.
        needed = max(0, min(270, int(now.timestamp()//60) - open_minute - 1))
        required = set(range(open_minute+1, open_minute+needed+1))
        by_market, observed_due, benchmark_due, seen, constant = {}, {}, {}, set(), []
        for s in series:
            if not isinstance(s, dict) or s.get("series_type") not in {"strategy","benchmark"}:
                raise ValueError("invalid_series")
            idx = s.get("minute_indexes")
            if (not isinstance(idx, list) or any(type(n) is not int or not 0 <= n < len(axis) for n in idx)
                    or idx != sorted(set(idx)) or not isinstance(s.get("return_pct"), list)
                    or len(idx) != len(s["return_pct"]) or not isinstance(s.get("series_id"),str)
                    or not s["series_id"]):
                raise ValueError("invalid_minute_indexes")
            name = s["series_id"]
            if name in seen:
                raise ValueError("duplicate_minute_series")
            seen.add(name)
            finite_due = sum(axis[i] in required and visible_return(value)
                             for i, value in zip(idx, s["return_pct"]))
            if s["series_type"] == "strategy":
                by_market[name] = len(idx)
                observed_due[name] = finite_due
            else:
                benchmark_due[name] = finite_due
                if needed == finite_due == 270 and len({v for i,v in zip(idx,s["return_pct"]) if axis[i] in required}) == 1:
                    constant.append(name)
        return {"points": len(axis), "strategy_points": by_market, "history_revision": obj["history_revision"],
                "expected_minutes_through_cut":needed, "observed_minutes_through_cut":observed_due,
                "benchmark_minutes_through_cut":benchmark_due, "constant_full_benchmarks":sorted(constant)}
    if not isinstance(rows, list) or any(not isinstance(r, dict) for r in rows):
        raise ValueError("invalid_rows")
    if kind in {"signals", "positions"}:
        view = obj.get("paper_view")
        if (obj.get("start_date") != day or obj.get("end_date") != day
                or (kind == "signals" and obj.get("revision_scope") != "latest") or not isinstance(view, dict)
                or view.get("as_of_committed_version") is not True or not view.get("engine_generation")
                or type(obj.get("total")) is not int or obj["total"] < 0 or obj.get("offset") != 0
                or obj.get("returned") != len(rows) or len(rows) != min(1, obj["total"])
                or any(r.get("session_date") != day for r in rows)):
            raise ValueError("detail_scope_or_count_unverified")
        return {"returned": len(rows), "total": obj["total"], "revision": view.get("state_revision")}
    if (kind != "live-events" or obj.get("scope") != "recent_committed_events_only"
            or obj.get("as_of_committed_version") is not True or not _clock(obj.get("as_of"))
            or type(obj.get("state_revision")) is not int):
        raise ValueError("recent_commit_unverified")
    return {"returned": len(rows), "revision": obj["state_revision"], "as_of": obj["as_of"]}


def _view_body(body, encoding, limit):
    """Bound decoded bytes too, before JSON parsing. Do not accept a partial frame."""
    if encoding in (b"", b"identity"):
        if len(body) > limit:
            raise ValueError("decoded_view_too_large")
        return body
    if encoding != b"gzip":
        raise ValueError("unsupported_view_encoding")
    decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
    try:
        content = decoder.decompress(body, limit + 1)
    except zlib.error as exc:
        raise ValueError("invalid_view_gzip") from exc
    if len(content) > limit:
        raise ValueError("decoded_view_too_large")
    if not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
        raise ValueError("invalid_view_gzip")
    return content


def _one_view(kind, url, day):
    """Bound the *whole* read, not just each TCP read. No redirects, credentials or data writes."""
    since = monotonic()
    row = {"ready": False}
    limit = _FULL_VIEW_LIMIT if kind in {"live-snapshot", "published-signals"} else _SMALL_VIEW_LIMIT
    try:
        resp = subprocess.run(["curl", "--disable", "--silent", "--proto", "=https", "--max-time", "12",
            "--connect-timeout", "4", "--max-filesize", str(limit), "--header", "Accept-Encoding: gzip",
            "--write-out", "\n%{response_code}\t%header{x-stockagent-paper-view}\t%header{content-encoding}", url],
            capture_output=True, timeout=14, check=False)
        body, _, footer = resp.stdout.rpartition(b"\n")
        code, _, headers = footer.partition(b"\t")
        retained, _, encoding = headers.partition(b"\t")
        encoding = encoding.strip().lower()
        if code.isdigit():
            row["http"] = int(code)
        if resp.returncode == 63:
            row.update(reason="wire_view_too_large", transport=63, limit_bytes=limit)
        elif resp.returncode or row.get("http") != 200:
            row.update(reason="transport_or_http_failed", transport=resp.returncode)
        elif retained.strip().lower() == b"retained":
            row.update(reason="previous_committed_view", retained=True)
        else:
            row["wire_bytes"] = len(body)
            content = _view_body(body, encoding, limit)
            row.update(decoded_bytes=len(content), gzip=encoding == b"gzip")
            row.update(_public_summary(kind, json.loads(content), day), ready=True)
    except (OSError, subprocess.TimeoutExpired, ValueError, TypeError, RecursionError) as exc:
        # Never persist prices, response bodies, account details or arbitrary server errors.
        row["reason"] = (str(exc) if type(exc) is ValueError and len(exc.args) == 1
                         and str(exc).isascii() and str(exc).replace("_","").isalpha()
                         else type(exc).__name__)
    row["elapsed_ms"] = round((monotonic()-since)*1000, 1)
    return row


def public_readback(day: str, *, now: datetime, prior: dict, expected, fetch=_one_view, clock=None,
                    check_flat=flat_stock_check):
    """Read each public surface independently; only the failed surface retries next minute."""
    try:
        valid_day = _scope_day(day)
    except ValueError:
        valid_day = False
    if not valid_day:
        return {"ready": False, "state":"calendar_unverified", "sampled_at": None}
    expected = sorted(expected)
    dates = {"start_date": day, "end_date": day}
    scope = {**dates, "mode": "all", "offset": 0, "limit": 1}
    queries = {"notifications": "notifications", "published-signals": "published-signals", "status": "status",
        "signals": "signals?" + urlencode({**scope, "revision_scope": "latest", "hide_zero_targets": 1}),
        "positions": "positions?" + urlencode(scope), "live-snapshot": "live-snapshot", "live-events": "live-events",
        "history": "history?" + urlencode({**dates, "range": "all", "resolution": "1m", "encoding": "v2"})}
    previous = prior.get("routes") if (prior.get("contract") == PUBLIC_READBACK_CONTRACT
        and prior.get("day") == day and prior.get("expected_modes") == expected) else None
    previous = previous if isinstance(previous, dict) else {}
    routes, due_routes = {}, {}
    for kind, suffix in queries.items():
        old = previous.get(kind)
        sampled_at = _clock(old.get("sampled_at")) if isinstance(old, dict) else None
        if sampled_at and 0 <= (now - sampled_at).total_seconds() < (300 if old.get("ready") is True else 55):
            routes[kind] = {**old, "sampled_this_tick": False}
        else:
            due_routes[kind] = suffix

    def sample(kind, suffix):
        try:
            result = dict(fetch(kind, PUBLIC_URL + "api/" + suffix, day))
            if kind in PUBLIC_ROSTER_VIEWS and result.get("ready") is True and sorted(result.get("mode_roster") or []) != expected:
                result.update(ready=False, reason="registered_mode_roster_mismatch")
        except (OSError, ValueError, TypeError, RuntimeError) as exc:
            result = {"ready": False, "reason": type(exc).__name__}
        return {**result, "sampled_at": (clock() if clock else now).isoformat(), "sampled_this_tick": True}

    if not due_routes:
        return {**prior, "routes": routes, "sampled_this_tick": False}
    with ThreadPoolExecutor(max_workers=min(3, len(due_routes))) as pool:
        reads = {k: pool.submit(sample, k, suffix) for k, suffix in due_routes.items()}
        routes.update({k: read.result() for k, read in reads.items()})
    grid = {"ready":None, "basis":"visible_regular_minutes_not_source_valuation_or_fills"}
    hist = routes["history"]
    value_check = (prior.get("stock_benchmark_sanity", {"state":"not_due_or_unverified"})
                   if "history" not in due_routes else {"state":"not_due_or_unverified"})
    if hist.get("ready") and type(hist.get("expected_minutes_through_cut")) is int:
        due = hist["expected_minutes_through_cut"]
        counts = hist["observed_minutes_through_cut"]
        missing = {m:due - counts.get(m,0) for m in expected if counts.get(m,0) < due}
        benchmarks = hist.get("benchmark_minutes_through_cut", {})
        missing_benchmarks = {k:due - benchmarks.get(k,0) for k in PUBLIC_BENCHMARK_SERIES
                              if benchmarks.get(k,0) < due}
        grid.update(expected_per_mode=due, missing_by_mode=missing, missing_by_benchmark=missing_benchmarks,
                    ready=(not missing and not missing_benchmarks) if due else None)
        if "history" in due_routes and due == 270 and isinstance(hist.get("constant_full_benchmarks"),list):
            value_check = check_flat(day,hist["constant_full_benchmarks"])
    return {"contract":PUBLIC_READBACK_CONTRACT, "ready":all(r.get("ready") is True for r in routes.values()),
            "expected_modes":expected, "minute_grid":grid, "stock_benchmark_sanity":value_check,
            "sampled_at":(clock() if clock else now).isoformat(), "sampled_this_tick":True, "day":day,
            "boundary":"external_https_readable_selected_scope_not_browser_paint_or_all_modes_valued",
            "routes":routes}
