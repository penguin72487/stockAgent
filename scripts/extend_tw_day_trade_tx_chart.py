"""Adopt only the missing TX tail from the canonical replay. Never write a strategy ledger."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import nullcontext
from datetime import date, datetime, time, timedelta
import fcntl
import math
import os
import hashlib
import json
from pathlib import Path
import shutil
import tempfile

from downloader.artifact_io import atomic_write_json, sha256_file
from scripts import rebuild_tw_day_trade_benchmark_history as b
from stockagent.live.benchmark_history_projection import load_benchmark_projection, read_benchmark_history_payload, write_benchmark_projection
from stockagent.live.day_trade_maintenance import control_lease

TX = b.TX_CONTINUOUS_BENCHMARK_ID


def merge_tail(old, built, *, previous_sha):
    pin = built["provenance"]["retained_tx_prefix"]
    cutoff = pin["last_session_date"]
    if (any(p.get("simulation_only") is not True or p.get("production_order_possible") is not False for p in (old, built))
            or pin["sha256"] != previous_sha or old["start_date"] != built["start_date"] or old["end_date"] < cutoff
            or not cutoff < built["end_date"]):
        raise ValueError("candidate does not extend this exact historical origin and cutoff")
    original = [r for r in old["marks"] if r["benchmark_id"] == TX]
    prefix, tail = [], []
    for row in built["marks"]:
        if row["benchmark_id"] == TX:
            (prefix if row["session_date"] <= cutoff else tail).append(row)
    if (not original or max(r["session_date"] for r in original)!=cutoff or not tail
            or len(original) != pin["rows"] or len(prefix) != len(original)
            or any(b._compact_benchmark_mark(a) != c for a, c in zip(original, prefix, strict=True))
            or built["roll_history"][:len(old["roll_history"])] != old["roll_history"]):
        raise ValueError("TX prefix or roll evidence differs from original history")
    for field in ("entry_price", "entry_at", "initial_capital_twd", "capital_basis"):
        if old["origins"][TX][field] != built["origins"][TX][field]:
            raise ValueError("TX account origin differs")
    coverage = Counter(r["session_date"] for r in tail)
    if max(coverage) != built["end_date"] or any(n != b.TX_SESSION_MINUTES for n in coverage.values()):
        raise ValueError("incomplete TX tail")
    for row in tail:
        stamp = datetime.fromisoformat(row["minute"])
        previous, price = row["daily_return_previous_close"], row["last_mark_price"]
        if (stamp.date().isoformat() != row["session_date"] or stamp.utcoffset() != timedelta(hours=8)
                or not time(8,45) <= stamp.time() < time(13,45) or stamp.second or stamp.microsecond
                or row["maximum_leverage"] != 1 or row["capital_basis"] != b.TX_FULLY_COLLATERALIZED_CAPITAL_BASIS
                or previous <= 0 or price <= 0 or row["daily_return_previous_close_date"] >= row["session_date"]
                or not math.isclose(row["daily_return_pct"], (price/previous - 1)*100, abs_tol=1e-9)
                or row.get("roll_blocked_reason")):
            raise ValueError("invalid TX daily grid, collateral or return")
    if len({r["minute"] for r in tail}) != len(tail):
        raise ValueError("duplicate TX tail minute")
    marks = old["marks"] + tail  # keep every original row and every original field
    provenance = dict(old["provenance"])
    for key in ("tx_capture_manifests", "tx_history_receipts"):
        provenance[key] = dict(provenance.get(key, {})) | {d: v for d, v in built["provenance"][key].items() if d in coverage}
    return {**old, "end_date": max(old["end_date"],built["end_date"]), "created_at": built["created_at"], "marks": marks,
        "origins": {**old["origins"], TX: built["origins"][TX]}, "roll_history": built["roll_history"],
        "counts": {**old["counts"], "marks": len(marks), "tx_minute_marks": len(original)+len(tail),
                   "stock_marks": len(old["marks"])-len(original)},
        "provenance": {**provenance, "tx_only_extension": {"previous_sha256": previous_sha,
            "native_prefix": pin, "new_minutes": dict(sorted(coverage.items())),
            "tail_calendar_sha256": built["provenance"].get("tail_calendar_sha256"),
            "same_contract_previous_close_source": built["provenance"].get("tx_previous_close_source"),
            "settlement_source": built["provenance"].get("tx_final_settlement_source")
                or built["provenance"].get("tx_final_settlement_sha256"),
            "stock_rows_unchanged": True}}}


def _verified_tx_prefix(projection, read_session):
    """Use the checked prefix and official calendar, not dates in the strategy ledger."""
    prefix = sorted(date.fromisoformat(d) for d in projection.session_entries)
    if read_session is not None:
        # A priced equity session may be published while TX is still waiting.
        # The last date in a mixed head is not proof that TX advanced.
        while prefix:
            last = prefix[-1]
            clocks = [datetime.fromisoformat(r["minute"]) for r in read_session(last) if r["benchmark_id"]==TX]
            if clocks:
                opening = datetime.combine(last,time(8,45),b.TAIPEI)
                if (len(clocks)!=b.TX_SESSION_MINUTES or set(clocks)!=
                        {opening+timedelta(minutes=i) for i in range(b.TX_SESSION_MINUTES)}):
                    raise ValueError("partial or duplicate committed TX prefix grid")
                break
            prefix.pop()
    return prefix


def _tail_sessions(projection, day, calendar_root, *, read_session=None, prefix=None):
    from downloader.download_tw_public_data import _validated_taiex_session_dates
    if prefix is None:
        prefix = _verified_tx_prefix(projection, read_session)
    if not prefix or prefix[-1] >= day:
        raise ValueError("missing TX minute grid is not a strict prefix extension")
    sessions, digest = _validated_taiex_session_dates(calendar_root, prefix[-1], day)
    if prefix[-1] not in sessions or day not in sessions:
        raise ValueError("TX tail does not end on a confirmed comparison session")
    return prefix + sorted(d for d in sessions if prefix[-1] < d <= day), digest


def _load_tx_extension_scope(live, day, calendar_root):
    target = live / "benchmark_history.json"
    projection = load_benchmark_projection(state_dir=live, source_path=target, selected_sessions=())
    if projection is None:
        raise ValueError("no source-bound benchmark projection to extend")

    def read_session(selected):
        part = load_benchmark_projection(
            state_dir=live, source_path=target, selected_sessions=(str(selected),),
        )
        if part is None or part.source_sha256 != projection.source_sha256 or str(selected) not in part.marks_by_session:
            raise ValueError("benchmark tail source changed or shard unavailable")
        return part.marks

    prefix = _verified_tx_prefix(projection, read_session)
    sessions, calendar_sha = _tail_sessions(projection, day, calendar_root, prefix=prefix)
    return projection, sessions, len(prefix), calendar_sha, read_session


def pending_tx_extension_days(live, day, calendar_root):
    """Return only the official, not-yet-covered TX dates, in causal order."""
    _, sessions, prefix_length, _, _ = _load_tx_extension_scope(live, day, calendar_root)
    return sessions[prefix_length:]


def recover_completed_tx(*, live, observed, day, calendar_root, history_root, capture_root, writer):
    """Called under the original minute-curve lock. No new provider or paper-ledger writer."""
    from stockagent.data.parquet_lineage import ParquetLineage
    from stockagent.data_sync.cache_capacity import _admit_backing_volume, load_capacity_policy
    from stockagent.live.paper_mode_snapshot import read_paper_state

    live = live.resolve(strict=True)
    root = Path(__file__).resolve().parents[1]
    ops = root / "artifacts/operations/tw_day_trade_minute_curves"
    if not (live == (root/"artifacts/live/tw_day_trade_simulation").resolve()
            and os.path.samestat(os.fstat(writer.fileno()), (ops/"latest.lock").stat())):
        raise ValueError("TX recovery requires the canonical chart and its minute owner")
    now = observed.astimezone(b.TAIPEI)
    if now < datetime.combine(day,time(13,45),tzinfo=b.TAIPEI):
        raise ValueError("TX session has not closed")
    # Avoid parsing the archive to discover a known coordinator conflict. Release
    # this probe immediately; the real non-blocking CAS remains at publication.
    with control_lease() as availability:
        if not availability.get("acquired"):
            raise RuntimeError("paper service control is held by another coordinator before TX staging")
    target = live / "benchmark_history.json"
    projection, sessions, _, calendar_sha, read_session = _load_tx_extension_scope(live, day, calendar_root)
    args = b.build_parser().parse_args(["--state-dir",str(live),"--start-date",str(sessions[0]),
        "--end-date",str(day),"--resume-history",str(target),"--resume-history-sha256",projection.source_sha256,
        "--tx-history-root",str(history_root),"--fop-capture-root",str(capture_root)])
    policy = load_capacity_policy()
    required = 5 * projection.source_size + int(policy["minimum_free_bytes"])
    if shutil.disk_usage(live).free < required:
        raise OSError("insufficient guest space for rollback-safe TX chart extension")
    _admit_backing_volume(live, required)
    holder = ops / "tx_chart_recovery"
    holder.mkdir(exist_ok=True, mode=0o700)
    with tempfile.TemporaryDirectory(dir=holder, prefix=f"{day}-") as temp:
        stage = Path(temp)
        state = read_paper_state(live/"state.json")
        if state.get("simulation_only") is not True or state.get("production_order_possible") is not False:
            raise ValueError("unverified benchmark source environment")
        with ParquetLineage(args.tx_day_session_path) as close_lineage:
            built = b._replay_tx_tail(args, start=sessions[0], end=day, now=now, session_dates=sessions,
                current_session_unclosed=False, live_tx=state["benchmarks"][TX], origins={}, marks=[],
                provenance={"tail_calendar_sha256":calendar_sha,"tx_previous_close_source":close_lineage.identity})
        _, final_sha = _tail_sessions(projection, day, calendar_root,read_session=read_session)
        if final_sha != calendar_sha:
            raise ValueError("session calendar changed during TX chart recovery")
        native = stage/b.BENCHMARK_HISTORY_FILENAME
        b._atomic_json(native,built,compact=True)
        del built
        result = _adopt(argparse.Namespace(live=live, built=native, work=stage/"adoption", apply=True,
                        with_stock=False, fill_stock_tail=False), owner_writer=writer, rolling_parent=holder)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", required=True, type=Path)
    parser.add_argument("--built", required=True, type=Path)
    parser.add_argument("--work", required=True, type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--fill-stock-tail", action="store_true", help="Complete stock minutes only for the already verified TX extension")
    parser.add_argument("--with-stock", action="store_true", help="Publish verified TX and both stock grids in one handoff")
    args = parser.parse_args()
    return _adopt(args)


def _adopt(args, *, owner_writer=None, rolling_parent=None):
    root = Path(__file__).resolve().parents[1]
    live, work = args.live.resolve(strict=True), args.work.resolve()
    if live != (root/"artifacts/live/tw_day_trade_simulation").resolve() or not work.is_relative_to(root/"artifacts/operations"):
        raise ValueError("expected canonical day-trade benchmark and private operations directory")
    work.mkdir(mode=0o700, parents=True, exist_ok=False)
    target = live / "benchmark_history.json"
    previous_sha = sha256_file(target)
    built_sha = sha256_file(args.built)
    old = read_benchmark_history_payload(target)
    built = read_benchmark_history_payload(args.built)
    if args.with_stock and args.fill_stock_tail:
        raise ValueError("choose a new three-benchmark extension or backfill the already accepted stock tail")
    if args.with_stock:
        old = merge_tail(old,built,previous_sha=previous_sha)
        old["provenance"]["tx_only_extension"]["native_candidate_sha256"] = built_sha
    stock_extension = args.fill_stock_tail or args.with_stock
    if stock_extension:
        from scripts import rebuild_tw_day_trade_minute_curves as c
        link = old["provenance"]["tx_only_extension"]
        if link["native_candidate_sha256"] != built_sha or old["end_date"] != built["end_date"]:
            raise ValueError("stock endpoints and current TX extension have different source generations")
        days = sorted(link["new_minutes"])
        stock_ids = {"benchmark_0050":"0050","benchmark_2330":"2330"}
        if any(r["benchmark_id"] in stock_ids and r["session_date"] in days for r in old["marks"]):
            raise ValueError("stock extension must not overwrite an existing canonical mark")
        endpoints = [r for r in built["marks"] if r["benchmark_id"] in stock_ids and r["session_date"] in days]
        if len(endpoints) != len(days)*4 or len({(r["benchmark_id"], r["minute"]) for r in endpoints}) != len(endpoints):
            raise ValueError("independent official opening and closing anchors required for both stocks")
        for market in stock_ids:
            if any(old["origins"][market][key] != built["origins"][market][key] for key in
                   ("entry_at","entry_price","initial_capital_twd","capital_basis")):
                raise ValueError("stock benchmark origin differs from accepted chain")
        required = {symbol:set(days) for symbol in stock_ids.values()}
        store = c.MinutePriceStore(c.DEFAULT_LOCAL_MINUTE_ROOTS,c.DEFAULT_LOCAL_MINUTE_CACHE_ROOTS,
                                   require_receipts=True, finmind_root=root/"data_finmind/complement")
        store.prepare(required)
        if store.missing_pairs(required):
            raise ValueError("missing receipt-backed stock benchmark session")
        expanded, statistics = c.rebuild_benchmark_history({**built,"marks":endpoints},store,
            start=date.fromisoformat(days[0]),end=date.fromisoformat(days[-1]))
        added = expanded["marks"]
        open_evidence = {}
        for d in days:
            first = datetime.combine(date.fromisoformat(d),time(9),b.TAIPEI)
            want = [(first+timedelta(minutes=i)).isoformat(timespec="minutes") for i in range(271)]
            for key, symbol in stock_ids.items():
                rows = [r for r in added if r["session_date"] == d and r["benchmark_id"] == key]
                prices = store.prices(symbol,d)
                if [r["minute"] for r in rows] != want or not prices:
                    raise ValueError(f"stock benchmark grid/opening-minute price not verified: {symbol} {d}")
                last = rows[0]["last_mark_price"]  # dated prior close, not a future official opening print
                for row in rows[1:-1]:
                    fresh = row["minute"] in prices
                    if fresh:
                        last = prices[row["minute"]]
                    if row["last_mark_price"] != last or row["valuation_stale"] is not (not fresh):
                        raise ValueError(f"stock benchmark differs from observed/carried price: {symbol} {row['minute']}")
                open_evidence[f"{d}:{symbol}"] = "observed_1m_close" if want[1] in prices else "dated_prior_close_before_first_observed_minute"
        store.assert_sources_unchanged()
        payload = {**old,"marks":old["marks"]+added,"counts":{**old["counts"],"marks":len(old["marks"])+len(added),
            "stock_marks":old["counts"]["stock_marks"]+len(added)}, "provenance":{**old["provenance"],
            "stock_only_extension":{"previous_sha256":previous_sha,"source_sha256":built_sha,"dates":days,
                                    "stats":statistics,"source_coverage":store.coverage(required),
                                    "0901_sources":open_evidence}}}
    else:
        payload = merge_tail(old, built, previous_sha=previous_sha)
    del old, built
    payload["provenance"]["tx_only_extension"]["native_candidate_sha256"] = built_sha
    receipt = {"previous_sha256":previous_sha,"counts":payload["counts"],
               "new_minutes":payload["provenance"]["tx_only_extension"]["new_minutes"],
               "original_stock_rows_unchanged":True, "stock_rows_added":len(added) if stock_extension else 0}
    def check_source():
        if sha256_file(args.built) != built_sha:
            raise ValueError("native benchmark candidate changed")
    def check_readback(seen):
        if Counter(r["session_date"] for r in seen.marks if r["benchmark_id"] == TX) != receipt["new_minutes"]:
            raise ValueError("published TX minute projection differs")
        if stock_extension and Counter((r["session_date"],r["benchmark_id"]) for r in seen.marks
                if r["benchmark_id"] in stock_ids) != {(d,k):271 for d in days for k in stock_ids}:
            raise ValueError("published stock minute projection differs")
    return _publish_verified_chart(live,work,payload,receipt,check_source,check_readback,apply=args.apply,
                                   owner_writer=owner_writer,rolling_parent=rolling_parent)


def _publish_verified_chart(live,work,payload,receipt,check_source,check_readback,*,apply,owner_writer,rolling_parent):
    root, target = Path(__file__).resolve().parents[1], live/"benchmark_history.json"
    previous_sha = receipt["previous_sha256"]
    candidate = work / target.name
    b._atomic_json(candidate, payload, compact=True)
    wanted = sha256_file(candidate)
    receipt = {**receipt, "status":"candidate_verified", "candidate_sha256":wanted,
               "strategy_ledger_written":False, "broker_orders":0}
    result = work / "acceptance.json"
    atomic_write_json(result, receipt, durable=True)
    if not apply:
        return
    lock = root / "artifacts/operations/tw_day_trade_minute_curves/latest.lock"
    lock_scope = lock.open("a+") if owner_writer is None else nullcontext(owner_writer)
    with control_lease(owner="readonly-benchmark-chart-extension", timeout_seconds=20), lock_scope as writer:
        fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if sha256_file(target) != previous_sha:
            raise ValueError("source changed before benchmark chart adoption")
        check_source()
        # A failed switch must not lose its rollback when the temporary stage exits.
        backup = (work / "prior-benchmark-history.json" if rolling_parent is None else
                  rolling_parent / ("pending-prior-"+previous_sha+".json"))
        if rolling_parent is None or not backup.exists():
            with target.open("rb") as src, backup.open("xb") as dst:
                shutil.copyfileobj(src, dst, 8<<20); dst.flush(); os.fsync(dst.fileno())
        if sha256_file(backup) != previous_sha:
            raise ValueError("prior chart backup differs")
        def replace_with(source):
            with tempfile.NamedTemporaryFile(dir=live, prefix=".tx-chart-", delete=False) as dst, source.open("rb") as src:
                shutil.copyfileobj(src, dst, 8<<20); dst.flush(); os.fsync(dst.fileno())
            os.replace(dst.name, target)
            fd = os.open(live, os.O_DIRECTORY)
            try: os.fsync(fd)
            finally: os.close(fd)
        switched = False
        try:
            replace_with(candidate); switched = True
            if sha256_file(target) != wanted:
                raise ValueError("published TX chart bytes differ")
            projection = write_benchmark_projection(state_dir=live, source_path=target, source_sha256=wanted,
                origins=payload["origins"], marks=payload["marks"], created_at=payload["created_at"])
            from stockagent.live.benchmark_history_projection import load_benchmark_projection
            seen = load_benchmark_projection(state_dir=live, source_path=target, selected_sessions=receipt["new_minutes"])
            if seen is None or seen.source_sha256 != wanted:
                raise ValueError("published benchmark projection differs")
            check_readback(seen)
            check_source()
            accepted = {**receipt, "status":"canonical_benchmark_readback_verified",
                "backup":str(backup if rolling_parent is None else rolling_parent/"previous-benchmark-history.json"),
                "projection":projection}
            if rolling_parent is not None:
                # Keep one fully verified prior read model; today's source and receipts remain untouched.
                # A crash before replacing the rollback link leaves the predecessor in the work directory.
                os.replace(backup, rolling_parent/"previous-benchmark-history.json")
                backup = rolling_parent/"previous-benchmark-history.json"
                atomic_write_json(rolling_parent/(max(receipt["new_minutes"])+".json"), accepted, durable=True)
            atomic_write_json(result, accepted, durable=True)
            return accepted
        except BaseException:
            if switched:
                replace_with(backup)
                prior = read_benchmark_history_payload(target)
                write_benchmark_projection(state_dir=live, source_path=target, source_sha256=previous_sha,
                    origins=prior["origins"], marks=prior["marks"], created_at=prior["created_at"])
            raise


def _same_stock_projection(observed, expected):
    """Check actual dated values, stale flags and account values, not just timestamps."""
    from stockagent.live.benchmark_history_projection import _compact_session_rows
    ids = {item[0] for item in b.STOCK_BENCHMARKS}
    def ordered(rows):
        return sorted((dict(r) for r in rows if r.get("benchmark_id") in ids),
                      key=lambda x:(x["minute"],x["benchmark_id"]))
    return ordered(observed) == _compact_session_rows(ordered(expected))


STOCK_GRID_CENSUS = "closed_cash_benchmark_grid_and_dated_actions_v3"


def _stock_grid_complete(rows, day, benchmark_ids):
    """Structural display proof, independent of full-source price verification."""
    opening = datetime.combine(day, time(9), b.TAIPEI)
    wanted = {(opening + timedelta(minutes=i)).isoformat(timespec="minutes") for i in range(271)}
    seen = {key: set() for key in benchmark_ids}
    for row in rows:
        key = row.get("benchmark_id")
        if key not in seen:
            continue
        stamp = row.get("minute")
        if stamp not in wanted or stamp in seen[key] or row.get("session_date") != day.isoformat():
            return False
        for field in ("last_mark_price", "total_equity_twd", "return_pct"):
            value = row.get(field)
            if type(value) not in (int, float) or not math.isfinite(value) or (field != "return_pct" and value <= 0):
                return False
        seen[key].add(stamp)
    return all(clocks == wanted for clocks in seen.values())


def _stock_shard_identity(live, day, entry):
    from stockagent.live.benchmark_history_projection import PROJECTION_DIRECTORY
    from stat import S_ISREG
    digest = entry.get("sha256")
    count = entry.get("mark_count")
    if (not isinstance(digest, str) or len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest)
            or type(count) is not int or count < 0
            or entry.get("path") != f"shards/{day}/{digest}.json.gz"):
        raise ValueError(f"stock grid: invalid shard identity for {day}")
    shard = Path(live) / PROJECTION_DIRECTORY / entry["path"]
    st = shard.lstat()
    if not S_ISREG(st.st_mode) or shard.resolve(strict=True) != shard.absolute():
        raise ValueError(f"stock grid: noncanonical shard for {day}")
    return [digest, count, st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]


def _stock_action_scope(live, days, origins):
    """Changed/deleted ex-events invalidate their affected economic sessions, not just today's chart."""
    args = b.build_parser().parse_args(["--state-dir",str(live),"--start-date",str(min(days)),"--end-date",str(max(days))])
    engine = b._stock_action_engine(args.corporate_action_reference)
    result = {}
    for day in days:
        actions = {}
        for key, symbol, *_ in b.STOCK_BENCHMARKS:
            origin = origins[key]
            quantity = origin["initial_capital_twd"] / origin["entry_price"]
            factor, rows = b._required_stock_adjustment(engine,symbol=symbol,
                entry_at=datetime.fromisoformat(origin["entry_at"]),mark_date=day)
            if not math.isfinite(quantity) or quantity < 1 or not math.isclose(quantity,round(quantity),abs_tol=1e-8):
                raise ValueError("stock action census has no whole-share original account")
            actions[key] = (round(quantity),factor,rows)
        result[day] = actions
    def check_source():
        from stockagent.data.partitioned_parquet import resolve_source
        path = args.corporate_action_reference.resolve()
        st,summary = resolve_source(path).stat(),path.with_suffix(".summary.json").stat()
        signature = tuple(n for f in (st,summary) for n in (f.st_dev,f.st_ino,f.st_size,f.st_mtime_ns,f.st_ctime_ns))
        if signature != engine._corporate_action_cache_signature:
            raise ValueError("official stock action generation changed during census")
    return result, check_source


def _stock_actions_match(rows, day, actions):
    terminal = day.isoformat()+"T13:30+08:00"
    observed = {r["benchmark_id"]:r for r in rows if r.get("minute") == terminal}
    for key,(qty,factor,events) in actions.items():
        row = observed.get(key) or {}
        # Historical compact endpoints retain the cumulative economic proof
        # (factor, count and last event) rather than redundant event payloads.
        # Where the original full rows were retained, compare them as well.
        if (("applied_corporate_actions" in row and row["applied_corporate_actions"] != events)
                or row.get("corporate_action_count") != len(events)
                or row.get("last_corporate_action_date") != (events[-1]["date"] if events else None)
                or type(row.get("corporate_action_factor")) not in (float,int)
                or not math.isclose(row["corporate_action_factor"],factor,rel_tol=1e-12)
                or row.get("quantity") != qty
                or type(row.get("adjusted_quantity")) not in (int,float)
                or not math.isclose(row["adjusted_quantity"],qty*factor,rel_tol=1e-12)):
            return False
    return True


def stock_grid_backlog(live, through, calendar_root, cache_path):
    """Find interior holes, including days absent from the head, without decoding unchanged shards."""
    from downloader.download_tw_public_data import _validated_taiex_session_dates
    live = Path(live).resolve(strict=True)
    source = live / "benchmark_history.json"
    def load(days):
        return load_benchmark_projection(state_dir=live, source_path=source, selected_sessions=days)
    head = load(())
    if head is None:
        raise ValueError("no current source-bound benchmark head for stock census")
    keys = sorted(item[0] for item in b.STOCK_BENCHMARKS)
    # The model holds these shares from the preceding close; a replay's
    # recorded sessions alone cannot reveal an entirely absent first day.
    origins = [datetime.fromisoformat(head.origins[key]["entry_at"]) for key in keys]
    if (not origins or any(origin.utcoffset() != timedelta(hours=8) for origin in origins)
            or len({(origin.date(), origin.time() >= time(13,30)) for origin in origins}) != 1):
        raise ValueError("unverified common stock benchmark origin")
    start = origins[0].date() + timedelta(days=int(origins[0].time() >= time(13,30)))
    days, calendar_sha = _validated_taiex_session_dates(calendar_root, start, through)
    if through not in days:
        raise ValueError("stock grid census has no official terminal session")
    action_scope, check_actions = _stock_action_scope(live,days,head.origins)
    previous = {}
    def proof_sha(proofs):
        return hashlib.sha256(json.dumps([STOCK_GRID_CENSUS, keys, proofs], sort_keys=True,
                                          separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    try:
        if not cache_path.is_symlink() and cache_path.stat().st_size <= 2 << 20:
            saved = json.loads(cache_path.read_bytes())
            if (isinstance(saved, dict) and saved.get("contract") == STOCK_GRID_CENSUS
                    and saved.get("markets") == keys and isinstance(saved.get("days"),dict)
                    and saved.get("proof_sha256") == proof_sha(saved["days"])):
                previous = saved["days"]
    except (OSError, ValueError):
        pass  # disposable census, never a substitute for source bytes
    proofs, gaps, scanned = {}, [], 0
    for day in sorted(days):
        ds = day.isoformat()
        entry = head.session_entries.get(ds)
        if entry is None:
            gaps.append(ds)
            continue
        physical = _stock_shard_identity(live, ds, entry)
        action_key = hashlib.sha256(json.dumps(action_scope[day],sort_keys=True,separators=(",", ":"),
                                               allow_nan=False).encode()).hexdigest()
        ident = [*physical,action_key]
        prior = previous.get(ds)
        if isinstance(prior, dict) and prior.get("identity") == ident and type(prior.get("complete")) is bool:
            complete = prior["complete"]
        else:
            part = load((ds,))
            if (part is None or part.source_sha256 != head.source_sha256 or ds not in part.marks_by_session
                    or _stock_shard_identity(live, ds, part.session_entries[ds]) != physical):
                raise ValueError(f"stock grid source changed or is unreadable: {ds}")
            rows = part.marks_by_session[ds]
            complete = _stock_grid_complete(rows, day, keys) and _stock_actions_match(rows,day,action_scope[day])
            scanned += 1
        proofs[ds] = {"identity":ident, "complete":complete}
        if not complete:
            gaps.append(ds)
    after = load(())
    if after is None or after.source_sha256 != head.source_sha256 or after.session_entries != head.session_entries:
        raise ValueError("stock grid source changed during census")
    check_actions()
    cache_status = "unchanged"
    if proofs != previous:
        try:
            atomic_write_json(cache_path, {"contract":STOCK_GRID_CENSUS,"markets":keys,"days":proofs,
                                           "proof_sha256":proof_sha(proofs)}, durable=True)
            cache_status = "written"
        except OSError as exc:
            # This is a speed-up for the following cycle, never the current
            # source proof. Preserve the full verified result and retry later.
            cache_status = "not_written:" + type(exc).__name__
    return {"through":through.isoformat(),"calendar_sha256":calendar_sha,"checked_sessions":len(days),
            "decoded_shards":scanned,"missing_sessions":gaps, "source_sha256":head.source_sha256,
            "proof_cache":cache_status,
            "proof_scope":"published_grid_and_dated_official_corporate_actions_not_intraday_price_source_or_execution"}


def recover_completed_stocks(*, live, day, observed, writer, check_only=False):
    """Audit latest-session equity baselines against the original daily endpoints and minute collector."""
    from scripts import rebuild_tw_day_trade_minute_curves as c
    from stockagent.live.paper_mode_snapshot import read_paper_state
    from stockagent.data_sync.cache_capacity import _admit_backing_volume, load_capacity_policy
    root = Path(__file__).resolve().parents[1]
    ops = root/"artifacts/operations/tw_day_trade_minute_curves"
    live, sday = live.resolve(strict=True), str(day)
    if (live != (root/"artifacts/live/tw_day_trade_simulation").resolve()
            or not os.path.samestat(os.fstat(writer.fileno()), (ops/"latest.lock").stat())
            or observed.astimezone(b.TAIPEI) < datetime.combine(day,time(13,30),tzinfo=b.TAIPEI)):
        raise ValueError("stock recovery requires the closed day and its canonical chart owner")
    target = live/"benchmark_history.json"
    view = load_benchmark_projection(state_dir=live,source_path=target,selected_sessions=(sday,))
    if view is None or not view.session_entries:
        raise ValueError("stock benchmark source projection is unverified")
    start = date.fromisoformat(min(view.session_entries))
    args = b.build_parser().parse_args(["--state-dir",str(live),"--start-date",str(start),"--end-date",sday])
    ids = {market:symbol for market,symbol,*_ in b.STOCK_BENCHMARKS}
    inputs = [args.corporate_action_reference, args.corporate_action_reference.with_suffix(".summary.json"),
              *(args.stock_parquet_root/(s+"_features.parquet") for s in ids.values()),
              args.twse_daily_ohlcv_path,args.tpex_daily_ohlcv_path]
    def generations():
        from stockagent.data.partitioned_parquet import resolve_source
        versions=[]
        for logical in inputs:
            path=resolve_source(logical) if logical.suffix==".parquet" else logical
            if path.is_file():
                st=path.stat()
                versions.append((str(path),st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns))
            else:
                versions.append((str(path),None))
        return versions
    initial = generations()
    fees, fee_receipt, actions = b._stock_benchmark_inputs(args)
    state = read_paper_state(live/"state.json")
    if state.get("simulation_only") is not True or state.get("production_order_possible") is not False:
        raise ValueError("stock benchmark origin environment is unverified")
    origins, endpoints, provenance = {}, [], {"stock_files":{}}
    b._append_stock_endpoints(args,start=start,end=day,session_dates=[day],live_benchmarks=state["benchmarks"],
        current_session_unclosed=False,current_opens={},fee_schedule=fees,adjustment_engine=actions,
        provenance=provenance,origins=origins,marks=endpoints)
    for market in ids:
        if any(origins[market][k] != view.origins[market][k] for k in
               ("entry_at","entry_price","initial_capital_twd","capital_basis","total_return_contract")):
            raise ValueError("stock benchmark account origin differs")
    required = {s:{sday} for s in ids.values()}
    store = c.MinutePriceStore(c.DEFAULT_LOCAL_MINUTE_ROOTS,c.DEFAULT_LOCAL_MINUTE_CACHE_ROOTS,
                               require_receipts=True,finmind_root=root/"data_finmind/complement")
    store.prepare(required)
    if store.missing_pairs(required):
        raise ValueError("no verified minutes for a stock benchmark session")
    expanded, stats = c.rebuild_benchmark_history({"marks":endpoints},store,start=day,end=day)
    rows = expanded["marks"]
    prices = {s:store.prices(s,sday) for s in ids.values()}
    first = datetime.combine(day,time(9),b.TAIPEI)
    clocks = [(first + timedelta(minutes=i)).isoformat(timespec="minutes") for i in range(271)]
    evidence = {}
    for key,symbol in ids.items():
        stock = [r for r in rows if r["benchmark_id"]==key]
        if [r["minute"] for r in stock] != clocks or not prices[symbol]:
            raise ValueError(f"incomplete {symbol} source-backed stock grid")
        last = stock[0]["last_mark_price"]
        for row in stock[1:-1]:
            fresh = row["minute"] in prices[symbol]
            last = prices[symbol].get(row["minute"], last)
            if row["last_mark_price"] != last or row["valuation_stale"] is not (not fresh):
                raise ValueError(f"invalid {symbol} price/carry at {row['minute']}")
        daily_open = next(r["last_mark_price"] for r in endpoints if r["benchmark_id"]==key and r["minute"]==clocks[0])
        evidence[symbol] = {"official_open":daily_open,"opening_clock_valuation":stock[0]["last_mark_price"],
            "first_completed_observation":min(prices[symbol]),"official_close":stock[-1]["last_mark_price"],
            "observed_minutes":len(prices[symbol]),"carried_interiors":sum(bool(r["valuation_stale"]) for r in stock[1:-1]),
            "distinct_observed_prices":len(set(prices[symbol].values()))}
    def check_source():
        store.assert_sources_unchanged()
        if generations()!=initial:
            raise ValueError("dated corporate action or benchmark price source changed")
    check_source()
    binding = {"daily":provenance["stock_files"],"official_daily":{k:v for k,v in provenance.items() if "daily_ohlcv" in k},
               "corporate_actions":[b._sha256(p) for p in inputs[:2]],
               "minute_prices_sha256":hashlib.sha256(json.dumps(prices,sort_keys=True,separators=(",",":")).encode()).hexdigest(),
               "fee":fee_receipt,"source_coverage":store.coverage(required)}
    if _same_stock_projection(view.marks,rows):
        return {"status":"source_verified_existing_stock_grid","observed":evidence,"session_date":sday,
                "source_binding":binding, "strategy_ledger_written":False,"broker_orders":0}
    if check_only:
        return {"status":"source_verified_stock_projection_differs","observed":evidence,
                "session_date":sday,"source_binding":binding,"strategy_ledger_written":False,"broker_orders":0}
    with control_lease(timeout_seconds=10) as availability:
        if not availability.get("acquired"):
            raise RuntimeError("paper service control is held by another coordinator before stock staging")
    required_bytes = 4*view.source_size + int(load_capacity_policy()["minimum_free_bytes"])
    if shutil.disk_usage(live).free < required_bytes:
        raise OSError("insufficient guest space for rollback-safe stock chart extension")
    _admit_backing_volume(live, required_bytes)
    old = read_benchmark_history_payload(target)
    if old.get("simulation_only") is not True or old.get("production_order_possible") is not False:
        raise ValueError("stock extension requires the paper-only benchmark account")
    others = [r for r in old["marks"] if not (r["session_date"]==sday and r["benchmark_id"] in ids)]
    replaced = len(old["marks"])-len(others)
    provenance_out = dict(old["provenance"])
    previous_latest = provenance_out.get("latest_stock_curve") or {}
    if not previous_latest.get("day") or previous_latest["day"] <= sday:
        provenance_out["latest_stock_curve"] = {"day":sday,"previous_sha256":view.source_sha256,
                                                 "verified":evidence,"source_binding":binding}
    else:
        # A repair of an interior gap is not a rollback of the newest day's
        # source metadata. Detailed per-session pins live in its owner receipt.
        provenance_out["last_historical_stock_curve_repair"] = {
            "day":sday,"previous_sha256":view.source_sha256,"minute_prices_sha256":binding["minute_prices_sha256"]}
    payload = {**old,"end_date":max(old["end_date"],sday),"created_at":observed.isoformat(), "marks":others+rows,
        "counts":{**old["counts"],"marks":len(others)+len(rows),
                  "stock_marks":old["counts"]["stock_marks"]-replaced+len(rows)},
        "provenance":provenance_out}
    del old
    holder = ops / "stock_chart_recovery"
    holder.mkdir(mode=0o700,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=holder,prefix=sday+"-") as stage:
        def check_view(seen):
            if not _same_stock_projection(seen.marks,rows):
                raise ValueError("published stock projection differs from verified official endpoints/minute observations")
        return _publish_verified_chart(live,Path(stage),payload,
            {"previous_sha256":view.source_sha256,"new_minutes":{sday:271},"verified":evidence,
             "source_binding":binding,"replaced_stock_rows":replaced,"tx_unchanged":True,"stats":stats},
            check_source,check_view,apply=True,owner_writer=writer,rolling_parent=holder)


if __name__ == "__main__":
    main()
