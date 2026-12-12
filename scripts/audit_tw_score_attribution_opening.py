#!/usr/bin/env python3
"""Read-only publication/capture/score join for one actual Taipei session.

The preopen arm records the native journal byte fence, not signals or model
inputs. Observation reads only this session's suffix. It never runs a model,
acquires a quote, reads the paper journals, or initiates a service change.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime
import hashlib
import json
import math
import os
from pathlib import Path
import re
from statistics import median, quantiles
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

from downloader.artifact_io import atomic_write_json
from stockagent.live.public_dashboards import public_paper_signal_key
from stockagent.live.score_attribution_store import (
    CAPTURE_CONTRACT, CONTRACT as ATTRIBUTION_CONTRACT, INPUT_LIMIT,
    attribution_root, read_object, revision_directory,
)


TAIPEI = ZoneInfo("Asia/Taipei")
NATIVE = Path("artifacts/live/tw_day_trade_simulation/opening_signal_latency.jsonl")
BASE_AUDIT = NATIVE.parent / "opening_audits"
CONTRACT = "tw_score_attribution_live_session_acceptance_v1"
SUFFIX_LIMIT = 512 * 1024**2
LINE_LIMIT = 64 * 1024**2
PUBLIC = "https://penguin72487.dpdns.org"
ID = re.compile(r"[a-zA-Z0-9_.:+-]{1,256}\Z")
LEGACY_INITIAL_ID = re.compile(r"[a-zA-Z0-9_.-]+-\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}-\d{6}-[a-f0-9]{6}\Z")


def valid_signal_id(signal, market, session, *, revision):
    if not isinstance(signal, str) or len(signal)>256 or not signal.startswith(market+"-"):
        return False
    if ID.fullmatch(signal):
        return True
    # Initial publication can retain the native naive local artifact spelling.
    # The independently offset-aware publication/gate clocks still determine
    # latency; never treat the embedded wall clock as a published timestamp.
    return bool(not revision and signal.startswith(f"{market}-{session} ") and LEGACY_INITIAL_ID.fullmatch(signal))


def stamp(value):
    try:
        result = datetime.fromisoformat(value)
        return result.astimezone(TAIPEI) if result.utcoffset() is not None else None
    except (ValueError, TypeError):
        return None


def milliseconds(end, start):
    return round((end - start).total_seconds() * 1000, 3)


def stat_id(stat):
    return [stat.st_dev, stat.st_ino]


def fence_hash(handle, offset):
    start = max(0, offset - 4096)
    handle.seek(start)
    return hashlib.sha256(handle.read(offset - start)).hexdigest()


def arm(repo, session, now):
    from stockagent.live.market_config import load_market_configs, resolved_live_output_dir
    from stockagent.live.market_status import verified_tw_stock_session_day

    gate = datetime.fromisoformat(session + "T09:00:00+08:00")
    if now.date().isoformat() != session or now >= gate:
        raise ValueError("arm requires the actual preopen Taipei date/time")
    configs = load_market_configs(repo / "services/discord_bot/markets")
    runtime = read_object(repo / "artifacts/discord_bot/state.json", 4 * 1024**2) if (repo / "artifacts/discord_bot/state.json").exists() else {}
    overrides = runtime.get("markets", {})
    modes = {m: cfg for m, cfg in configs.items() if cfg.day_trade_simulation_enabled
             and overrides.get(m, {}).get("enabled", cfg.enabled)}
    if len(modes) != 8:
        raise ValueError(f"expected the explicitly requested eight enabled modes, found {len(modes)}")
    calendars = {market: verified_tw_stock_session_day(gate.date(), cfg.holidays,
                 parquet_root=repo / (cfg.day_trade_rule_data_dir or "data_tw_public")) for market,cfg in modes.items()}
    if not all(row[0] for row in calendars.values()):
        raise ValueError("native mode calendar does not verify this session")
    with (repo / NATIVE).open("rb") as handle:
        obs = os.fstat(handle.fileno())
        offset = obs.st_size
        # A concurrent writer may have been observed in the middle of an
        # append. Drop back to its start, not to a fabricated line boundary.
        if offset:
            handle.seek(offset-1)
            if handle.read(1) != b"\n":
                raise ValueError("native append was in flight; re-arm after the full row commits")
        proof = {"id":stat_id(obs), "offset":offset, "boundary_sha256":fence_hash(handle,offset)}
    baseline = []
    for folder in sorted((repo / BASE_AUDIT).glob("20??-??-??"),reverse=True):
        if folder.name >= session:
            continue
        data = folder / "latest.json"
        try:
            previous = read_object(data, 96*1024**2)
            slo = previous["opening_publication_slo"]
            if (previous["session_date"] != folder.name or previous["scope_matches_preopen"] is not True
                    or set(slo["modes"]) != set(modes)
                    or slo["contract"] != "all_enabled_mode_immutable_publication_stages_v1"):
                continue
            baseline.append({"session_date": folder.name, "source": str(data.relative_to(repo)),
                "observed_at":previous["observed_at"], "all_modes_ms":slo["all_modes_published_from_open_ms"],
                "modes_ms":{m: row["published_from_open_ms"] for m, row in slo["modes"].items()}})
            if len(baseline) >= 2:
                break
        except (OSError, ValueError, TypeError, KeyError):
            continue
    return {"contract":CONTRACT, "session_date":session, "armed_at":now.isoformat(),
            "journal":proof, "calendars":calendars, "historical_same_clock_baseline":baseline,
            "modes":{market:str(resolved_live_output_dir(cfg)) for market,cfg in modes.items()}}


def publications(path, proof, session, modes, observed):
    gate = datetime.fromisoformat(session + "T09:00:00+08:00")
    accepted, conflicts, malformed, future = {}, set(), 0, 0
    with path.open("rb") as handle:
        obs = os.fstat(handle.fileno())
        start = proof["offset"]
        if stat_id(obs) != proof["id"] or not 0 <= start <= obs.st_size or fence_hash(handle,start) != proof["boundary_sha256"]:
            raise ValueError("publication journal changed generation after the preopen arm")
        if obs.st_size - start > SUFFIX_LIMIT:
            raise ValueError("publication suffix exceeds the bounded reader")
        handle.seek(start)
        while handle.tell() < obs.st_size:
            line = handle.readline(min(obs.st_size-handle.tell(), LINE_LIMIT+1))
            if len(line) > LINE_LIMIT:
                raise ValueError("publication journal row exceeds the bounded reader")
            if not line.endswith(b"\n"):
                # A bounded prefix can end in a concurrent append. Another
                # timed observation will see that row when it is durable.
                if handle.tell() != obs.st_size:
                    raise OSError("publication journal ended before pinned prefix")
                break
            try:
                row = json.loads(line)
                if not isinstance(row, dict):
                    raise ValueError("native row is not JSON object")
                if row.get("session_date") != session or row.get("market") not in modes:
                    continue
                revision = row.get("event") == "opening_signal_revision"
                if not revision and row.get("status") != "ready":
                    continue
                signal = row["signal_id"]
                at = stamp(row.get("artifact_published_at"))
                started = stamp(row.get("worker_started_at" if revision else "gate_at"))
                if (not valid_signal_id(signal,row["market"],session,revision=revision) or not at or not started
                        or not gate <= started <= at or (not revision and started != gate)):
                    raise ValueError("invalid native clock or identity")
                if at > observed:
                    future += 1
                    continue
                identity = row["market"], signal
                entry = {"kind":"revision" if revision else "initial", "signal_id":signal,
                    "published_at":at.isoformat(), "from_open_ms":milliseconds(at,gate),
                    "work_to_publication_ms":milliseconds(at,started),
                    "live_latency":row.get("live_latency") or {}}
                if identity in accepted and any(accepted[identity][k] != entry[k] for k in ("kind","published_at")):
                    conflicts.add(identity)
                accepted.setdefault(identity, entry)
            except (ValueError, KeyError, TypeError):
                malformed += 1
        if stat_id(os.fstat(handle.fileno())) != proof["id"] or stat_id(path.stat()) != proof["id"] or fence_hash(handle,start) != proof["boundary_sha256"]:
            raise OSError("publication fence changed during readback")
    for identity in conflicts:
        accepted.pop(identity,None)
    return accepted, {"malformed_native_rows":malformed,"conflicting_identities":len(conflicts),"future_rows":future}


def capture_status(directory, market, session, key, signal_id):
    from stockagent.live.score_verification import read_score_proof

    try:
        header = read_object(directory / "capture.json",8192)
    except FileNotFoundError:
        return "missing_original", "unverified", None
    want = {"contract":CAPTURE_CONTRACT,"market":market,"day":session,"key":key}
    if any(header.get(k) != value for k,value in want.items()):
        return "receipt_mismatch", "unverified", None
    if header.get("status") != "captured":
        return str(header.get("status") or "unavailable"), "unverified", None
    job = read_object(directory / "input.json",INPUT_LIMIT)
    digest = hashlib.sha256(json.dumps({k:v for k,v in job.items() if k != "receipt_id"},sort_keys=True,
        separators=(",",":"),allow_nan=False).encode()).hexdigest()
    if (any(job.get(k) != value for k,value in want.items()) or job.get("signal_id") != signal_id
            or job.get("phase") != "opening" or job.get("status") != "captured"
            or job.get("receipt_id") != digest or header.get("receipt_id") != digest
            or job.get("score_field") != header.get("score_field")):
        return "receipt_mismatch", "unverified", None
    def optional(filename, limit):
        try:
            return read_object(directory / filename,limit)
        except FileNotFoundError:
            return {}
    progress = optional("progress.json",8192)
    groups = optional("group_index.json",192*1024)
    matched = lambda record: all(record.get(k) == v for k,v in want.items() if k != "contract")
    proof=read_score_proof(directory.parents[3],job)
    if proof is not None:
        if proof["status"] != "verified":
            return "captured", proof["status"], job
        if (matched(groups) and groups.get("contract") == ATTRIBUTION_CONTRACT and groups.get("input_receipt") == digest
                and isinstance(groups.get("targets"), dict) and (directory / "group_projection.json").is_file()):
            return "captured", "exact_group_available", job
        if (matched(progress) and progress.get("status") == "waiting_baseline" and progress.get("input_receipt") == digest
                and progress.get("original_score_verified") is True and progress.get("maximum_score_error") == 0):
            return "captured", "exact_waiting_historical_baseline", job
        return "captured", "exact_original_score", job
    if matched(progress) and progress.get("status"):
        return "captured", "worker_" + str(progress["status"]), job
    return "captured", "awaiting_background", job


def summary_file(mode_root, signal, session):
    clock = signal.rsplit("-",2)[0] if "-" in signal else ""
    index = clock.find(session)
    local=clock[index:] if index>=0 else ""
    legacy=bool(LEGACY_INITIAL_ID.fullmatch(signal) and local.startswith(session+" "))
    day_path = local if stamp(local) or legacy else session
    for date_part in dict.fromkeys((day_path,session)):
        obj = mode_root / date_part / signal / "summary.json"
        if obj.is_file():
            return obj


def publication_lane(summary):
    from stockagent.live.signal_artifacts import signal_publication_pointer

    latency = summary.get("live_latency") or {}
    if "input_to_execution_pointer_ms" in latency and "input_to_reference_pointer_ms" not in latency:
        return "execution"
    if "input_to_reference_pointer_ms" in latency or signal_publication_pointer(summary) == "latest_reference.json":
        return "reference"
    return "unconfirmed"


def ms_summary(values):
    return {"count":len(values), "median":median(values) if values else None,
            "p95":round(quantiles(values,n=100,method="inclusive")[94],3) if len(values)>1 else None,
            "max":max(values) if values else None}


def observe(repo, scope, now):
    session, roster = scope["session_date"], scope["modes"]
    if scope["contract"] != CONTRACT or len(roster) != 8:
        raise ValueError("invalid eight-mode arm receipt")
    accepted, quality = publications(repo/NATIVE,scope["journal"],session,roster,now)
    from_open = {m:None for m in roster}
    results, all_samples, chart_samples = {}, [], []
    for market,path in roster.items():
        root = repo / path
        rows, mode_samples, reference_rows = [], [], []
        entries = sorted((e for (m,_),e in accepted.items() if m==market),key=lambda e:e["published_at"])
        for entry in entries:
            signal = entry["signal_id"]
            key = public_paper_signal_key({"market":market,"session_date":session,"signal_id":signal})
            directory = revision_directory(attribution_root(repo),market,session,key)
            try:
                capture, replay, job = capture_status(directory,market,session,key,signal)
            except (OSError, ValueError, TypeError, KeyError):
                capture,replay,job = "receipt_read_failed","unverified",None
            telemetry = entry["live_latency"].get("score_capture_enqueue")
            if (entry["kind"] == "initial" or not telemetry) and (src := summary_file(root,signal,session)):
                try:
                    original = read_object(src,8*1024**2)
                    if original.get("market") == market and original.get("signal_id") == signal:
                        if publication_lane(original) == "reference":
                            reference_rows.append({k: v for k, v in entry.items() if k != "live_latency"})
                            continue
                        telemetry = (original.get("live_latency") or {}).get("score_capture_enqueue")
                except (OSError, ValueError, TypeError):
                    pass
            elapsed = telemetry.get("post_pointer_wall_ms") if isinstance(telemetry,dict) else None
            if type(elapsed) in (float,int) and math.isfinite(elapsed) and elapsed >= 0:
                mode_samples.append(elapsed)
            else:
                elapsed = None
            if (job and replay=="exact_group_available" and not any(c["market"]==market for c in chart_samples)):
                for status in sorted(directory.glob("stock_*.status.json")):
                    try:
                        record = read_object(status,8192)
                        if (record.get("status")=="ready" and record.get("input_receipt")==job["receipt_id"]
                                and isinstance(record.get("symbol"),str)):
                            chart_samples.append({"market":market,"key":key,"symbol":record["symbol"]})
                            break
                    except (OSError,ValueError,TypeError):
                        continue
            rows.append({**{k:v for k,v in entry.items() if k!="live_latency"},"key":key,
                "capture_status":capture,"score_replay":replay,"capture_enqueue_ms":elapsed,
                "enqueue_admitted":telemetry.get("admitted") if isinstance(telemetry,dict) else None})
        first = next((row for row in rows if row["kind"]=="initial"),None)
        from_open[market] = first["from_open_ms"] if first else None
        head_state = "unavailable"
        try:
            head = read_object(root/"latest_signal.json",64*1024)
            head_at = stamp(head.get("artifact_published_at"))
            if head_at and head_at.date().isoformat()==session and head_at<=now:
                head_state = "joined" if (market,head.get("signal_id")) in accepted else "head_not_in_journal"
            else:
                head_state = "no_current_head_at_observation"
        except (OSError, ValueError, TypeError):
            pass
        all_samples.extend(mode_samples)
        results[market] = {"first_publication_from_0900_ms":from_open[market],"head_consistency":head_state,
            "published_versions":len(rows),"capture_states":dict(Counter(r["capture_status"] for r in rows)),
            "reference_only_attempts":reference_rows,
            "score_replay_states":dict(Counter(r["score_replay"] for r in rows)),
            "post_pointer_enqueue_ms":ms_summary(mode_samples),"versions":rows}
    data = [x for x in from_open.values() if x is not None]
    return {"contract":CONTRACT,"session_date":session,"observed_at":now.isoformat(),"quality":quality,
        "boundary":"native durable opening publications and revisions; no provider/browser/fill in latency",
        "comparison_limit":"historical daily differences include source and workload changes, not causal effects",
        "first_mode_from_0900_ms":min(data) if data else None,"all_eight_from_0900_ms":max(data) if len(data)==8 else None,
        "historical_same_clock_baseline":scope["historical_same_clock_baseline"],
        "post_pointer_enqueue_ms":ms_summary(all_samples),"modes":results,"real_chart_samples":chart_samples,
        "observer_touches_trade_state":False,"observer_runs_models":False}


def browser_checks(report, missing_day):
    from playwright.sync_api import sync_playwright

    output = {"anonymous_research_access":"unobserved","owner_missing_evidence":"unobserved","charts":[]}
    with sync_playwright() as browser:
        chrome = browser.chromium.launch(headless=True)
        page = chrome.new_page(viewport={"width":1366,"height":900})
        query = urlencode({"symbol":"2330","date":missing_day})
        try:
            denied=page.goto(PUBLIC+"/tw-day-trade/stock/?"+query,wait_until="domcontentloaded",timeout=16000)
            if not denied or denied.status!=403 or denied.json().get("error")!="access_denied":
                raise ValueError("public research did not deny at application boundary")
            output["anonymous_research_access"] = "denied"
        except Exception as exc:
            output["anonymous_research_access"] = "unverified_"+type(exc).__name__
        try:
            page.goto("http://127.0.0.1:8771/tw-day-trade/stock/?"+query,wait_until="domcontentloaded",timeout=16000)
            page.get_by_text("缺原版輸入證據",exact=False).first.wait_for(timeout=12000)
            output["owner_missing_evidence"] = "rendered"
        except Exception as exc:
            output["owner_missing_evidence"] = "unverified_"+type(exc).__name__
        for sample in report["real_chart_samples"]:
            query = urlencode({"symbol":sample["symbol"],"date":report["session_date"],"mode":sample["market"],"signal":sample["key"]})
            chart = {**sample,"waterfall":False,"heatmap":False}
            try:
                page.goto("http://127.0.0.1:8771/tw-day-trade/stock/?"+query,wait_until="domcontentloaded",timeout=16000)
                card = page.locator(".research-card[data-pinned='true'] .at-study")
                card.locator("summary").click(timeout=12000)
                card.locator(".at-figure svg rect").first.wait_for(timeout=10000)
                chart["waterfall"] = True
                card.locator(".at-heat svg rect").first.wait_for(timeout=10000)
                chart["heatmap"] = True
            except Exception as exc:
                chart["error_type"] = type(exc).__name__
            output["charts"].append(chart)
        chrome.close()
    output["chart_state"] = ("no_real_verified_heatmap_available" if not output["charts"] else
        "observed_samples" if all(row["waterfall"] and row["heatmap"] for row in output["charts"]) else "sample_checks_incomplete")
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session-date",type=date.fromisoformat,required=True)
    parser.add_argument("--scope",type=Path,required=True)
    parser.add_argument("--output",type=Path)
    parser.add_argument("--public-missing-date",type=date.fromisoformat,help="check anonymous denial and the owner's dated missing-evidence rendering")
    args = parser.parse_args()
    repo, now = Path(__file__).resolve().parents[1], datetime.now(TAIPEI)
    day = args.session_date.isoformat()
    if args.output is None:
        if args.scope.exists():
            raise FileExistsError("preserve the original preopen fence")
        atomic_write_json(args.scope,arm(repo,day,now),durable=True)
        return 0
    scope = json.loads(args.scope.read_bytes())
    if scope.get("session_date")!=day or args.output.exists() or now<datetime.fromisoformat(day+"T09:00:00+08:00"):
        raise ValueError("observation is not for this armed session or would replace a receipt")
    report = observe(repo,scope,now)
    if args.public_missing_date:
        try:
            report["browser"] = browser_checks(report,args.public_missing_date.isoformat())
        except Exception as exc:
            report["browser"] = {"status":"verification_incomplete","error_type":type(exc).__name__}
    atomic_write_json(args.output,report,durable=True)
    print(json.dumps({"session_date":day,"published_versions":sum(m["published_versions"] for m in report["modes"].values()),
                      "first_mode_from_0900_ms":report["first_mode_from_0900_ms"],"all_eight_from_0900_ms":report["all_eight_from_0900_ms"]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
