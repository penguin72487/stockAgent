"""Read-only join of dated paper close plans, interrupted replays and the committed book.

This is a scope and input check, not a before-image, a new fill, or permission
to post a financial adjustment. Old plans and replay files remain immutable.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime
import json
import math
import os
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json
from scripts import prepare_finmind_tw_day_trade_repair_source as source
from scripts import repair_tw_day_trade_flat_opening as paper
from scripts import settle_tw_day_trade_official_close as close
from stockagent.live.tw_day_trade_service_sync import capture_committed_paper_inputs


def _positions(modes):
    result = []
    for market, mode in modes.items():
        for pid, p in mode["positions"].items():
            if not p.get("signed_shares"):
                continue
            entry = datetime.fromisoformat(p["entry_at"])
            if entry.utcoffset() is None or entry.astimezone(paper.TAIPEI).date().isoformat() != p["session_date"]:
                raise ValueError("open paper position lacks a matching original entry clock")
            result.append((p["session_date"], market, pid, p["symbol"], p["signed_shares"]))
    return sorted(result)


def partition(wanted, groups):
    """A count alone accepts a duplicate in place of a real share/side."""
    seen, identities = set(), set()
    for group in groups:
        for row in group:
            day, market, pid, symbol, shares = row
            if (not all(isinstance(s, str) and s for s in (day, market, pid, symbol))
                    or type(shares) is not int or not shares or (day, market, pid) in identities):
                raise ValueError("invalid or overlapping dated paper position")
            seen.add(row)
            identities.add((day,market,pid))
    if seen != set(wanted) or len(seen) != len(wanted):
        raise ValueError("missing, excess, wrong-date or wrong-quantity position")
    return len(seen)


def _require_live_d_match(live, fingerprint, fence, current, captured, restored_state):
    from scripts import prepare_tw_day_trade_d_adoption as adoption

    def members(value):
        return {name: (row["size"], row["sha256"])
                for name, row in value["broker_sqlite"]["members"].items()}

    # Revisions of projection-only heartbeats can advance. The financial
    # payload, all journal identities, and DB/WAL bytes cannot.
    reference = captured["fence"]
    if (captured["source"] != str(live.resolve(strict=True))
            or close.book_fingerprint(current) != fingerprint
            or adoption._mode_evidence(current) != adoption._mode_evidence(restored_state)
            or fence["journals"] != reference["journals"] or members(fence) != members(reference)):
        raise ValueError("current paper book or SQLite bytes differ from the independently restored D generation")


def partition_protected_closes(plans, retained_rights):
    """Keep all before-image rows in scope; partition only what the candidate may settle."""
    refs = tuple(retained_rights)
    if not refs:
        return list(plans)
    qualified, matched = [], []
    for plan in plans:
        items = [ref for ref in refs if isinstance(ref, dict) and
                 ref.get("entry_session_date") == plan["session_date"] and ref.get("market") in plan["markets"]]
        qualified.append(close.exclude_pending_rights(plan, items))
        matched.extend(items)
    if len(refs) != len(matched) or any(matched.count(x) != 1 for x in refs):
        raise ValueError("a protected-rights account was omitted or matched more than once")
    return qualified


def preview_closes(original, plans, minute_rows, *, recorded_at, retained_rights=()):
    """Exercise the canonical close accounting, never clone or replace live history."""
    by_mode = {}
    before = close.book_fingerprint(original)
    if any(plan["book_fingerprint"] != before or plan.get("unwritten_commit_aborts") for plan in plans):
        raise ValueError("projection-only preview requires original settled-commit evidence")
    plans = partition_protected_closes(plans, retained_rights)
    with tempfile.TemporaryDirectory(prefix="paper-close-economics-") as temp:
        candidate = Path(temp)
        atomic_write_json(candidate / "state.json", original)
        with (candidate / "marks.jsonl").open("w", encoding="utf-8") as marks:
            for _, row in sorted(minute_rows.items()):
                marks.write(json.dumps(row, allow_nan=False) + "\n")
        current = original
        for plan in plans:
            selected = plan["markets"]
            if (set(selected) & by_mode.keys() or
                    close.book_fingerprint({"modes": {k: current["modes"][k] for k in selected}})
                    != close.book_fingerprint({"modes": {k: original["modes"][k] for k in selected}})):
                raise ValueError("accounting preview changed an original or overlapping mode")
            result = close.reconcile_candidate(candidate, {**plan, "book_fingerprint": close.book_fingerprint(current)},
                                               recorded_at=recorded_at)
            expected_retained = plan.get("retained_pending_rights", [])
            protected_markets = {r["market"] for r in expected_retained}
            if (result["remaining_count"] != len(expected_retained)
                    or set(result["minute_endpoints"]["missing"]) != protected_markets
                    or result["minute_endpoints"]["regular_grid_minutes"] != dict.fromkeys(selected, 270)):
                raise ValueError("private close accounting does not balance or lacks the original minute grid")
            current = close._read_plan_state(candidate, capture=False)
            remaining = {(market, pid): p for market in selected
                         for pid, p in current["modes"][market]["positions"].items()
                         if p.get("signed_shares")}
            expected_remaining = {(r["market"], r["position_id"]):
                                  original["modes"][r["market"]]["positions"][r["position_id"]]
                                  for r in expected_retained}
            if remaining != expected_remaining:
                raise ValueError("candidate changed the identity, original fields or quantity of a protected lot")
            for m in protected_markets:
                receipt = current["modes"][m].get("manual_close_settlement") or {}
                if (result["ending_equity_twd"].get(m) is not None or not receipt.get("valuation_withheld")
                        or receipt.get("withheld_reason") != "subscription_election_unresolved"):
                    raise ValueError("candidate must withhold unverified protected-account performance")
            for market in selected:
                rows = [r for r in result["rows"] if r["market"] == market]
                expected = [e for e in plan["entries"] if e["market"] == market]
                if any(a != {k: b[k] for k in a} for a, b in zip(expected, rows, strict=True)):
                    raise ValueError("private close changed the original quantities, prices or evidence")
                held = [ref for ref in expected_retained if ref["market"] == market]
                by_mode[market] = {"original_positions": len(rows) + len(held),
                    "paper_settlements": len(rows),
                    "closing_net_pnl_delta_twd": math.fsum(r["net_pnl_twd"] for r in rows),
                    "exit_fee_and_tax_twd": math.fsum(r["exit_fee_and_tax_twd"] for r in rows),
                    "research_expense_twd": math.fsum(r.get("research_expense_twd", 0.) for r in rows),
                    "conversion_cost_reversed_twd": math.fsum(r["conversion_cost_reversed_twd"] for r in rows),
                    "remaining_positions": len(held), "protected_lots": held,
                    "performance_withheld": bool(held), "regular_minutes": 270,
                    "session_date": plan["session_date"]}
    return {"scope": "isolated_accounting_preview_not_a_replacement_ledger", "applied": False,
            "simulation_only": True, "broker_orders": 0, "modes": by_mode}


def split_close_plans(live, plans, *, selected, retained_rights):
    """Re-plan whole accounts; never filter a signed plan or settle part of a held account."""
    chosen = set(selected)
    enrolled = [m for p in plans for m in p["markets"]]
    held = {r["market"] for r in retained_rights}
    if (not chosen or not held or len(chosen) != len(selected) or len(set(enrolled)) != len(enrolled)
            or not chosen.isdisjoint(held) or chosen | held != set(enrolled)):
        raise ValueError("split needs the exact complement of the held accounts")
    partition_protected_closes(plans, retained_rights)
    close.require_enrolled_rights_retention(plans, retained_rights)
    result = []
    for prior in plans:
        scope = sorted(chosen.intersection(prior["markets"]))
        if not scope:
            continue
        if (prior.get("blocked") or prior.get("unwritten_commit_aborts") or prior.get("last_traded_price_for")
                or prior["contract"] not in (close.CONTRACT, close.PRIOR_RESEARCH_CONTRACT)):
            raise ValueError("only complete sourced official closes can be split")
        fresh = close.make_plan(live, Path(prior["raw_root"]), date.fromisoformat(prior["session_date"]),
                                markets=scope, research_residual_symbol=prior.get("research_residual_symbol"),
                                capture_planning_snapshot=True)
        entries = [row for row in prior["entries"] if row["market"] in scope]
        if (fresh["entries"] != entries or fresh["blocked"] or {r["market"] for r in entries} != set(scope)
                or any(fresh[k] != prior[k] for k in ("book_fingerprint","contract","sources","session_date"))
                or (prior["contract"] == close.PRIOR_RESEARCH_CONTRACT and not close._same_official_plan(prior, fresh))):
            raise ValueError("scoped plan differs from its reviewed original-day source")
        result.append(fresh)
    return result


def check(plans, replays, *, restored_from_d=None, accounting_preview=False, retained_rights=(),
          settle_markets=()):
    live = ROOT / "artifacts/live/tw_day_trade_simulation"
    operations = (ROOT/"artifacts/operations").resolve(strict=True)
    def owned(path):
        path = path.resolve(strict=True)
        if not path.is_relative_to(operations):
            raise ValueError("private operation receipts required")
        return path
    def snapshot():
        _, state, _ = capture_committed_paper_inputs(live)
        if state.get("simulation_only") is not True or state.get("production_order_possible") is not False:
            raise ValueError("expected committed simulation only")
        return state
    before_image = None
    if restored_from_d is not None:
        from scripts import prepare_tw_day_trade_d_adoption as adoption
        restore = owned(restored_from_d)
        if not restore.is_dir() or (info := restore.stat()).st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("D restore must be an owner-private operation directory")
        before_image = adoption.load_independent_before_image(restore)
    if accounting_preview and (before_image is None or replays):
        raise ValueError("accounting preview needs an independent D before-image of dated close plans only")
    if settle_markets and (not accounting_preview or not retained_rights):
        raise ValueError("a split requires the verified D image, exact rights and accounting preview")
    pinned, generations = {}, {}
    def signature(path):
        st = path.stat()
        return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns
    def verify(item):
        path = Path(item["path"]).resolve(strict=True)
        current = pinned.get(path)
        if current is None:
            generations[path] = signature(path)
            current = pinned[path] = source._pin(path)
        if (current["sha256"] != item["sha256"] or
                current["size_bytes"] != item.get("size_bytes", item.get("bytes"))):
            raise ValueError(f"source identity differs: {path}")
    state = snapshot()
    fingerprint = close.book_fingerprint(state)
    groups, accepted, markets, close_plans = [], [], set(), []
    def enroll(keys):
        if not keys or len(set(keys)) != len(keys) or markets.intersection(keys):
            raise ValueError("overlapping or missing strategy scope")
        markets.update(keys)
    for file in plans:
        file = owned(file)
        plan = json.loads(file.read_bytes())
        enroll(plan["markets"])
        if (plan["contract"] not in (close.CONTRACT, close.PRIOR_RESEARCH_CONTRACT)
                or plan.get("simulation_only") is not True or plan.get("production_order_possible") is not False
                or plan["book_fingerprint"] != fingerprint or plan["blocked_count"] or plan["blocked"]
                or len(plan["entries"]) != plan["settle_count"] or not plan["entries"]):
            raise ValueError("dated close plan no longer matches the book")
        for pin in plan["sources"]:
            verify(pin)
        rows = []
        day = plan["session_date"]
        for entry in plan["entries"]:
            if (not day == entry["entry_session_date"] == entry["price_date"] == entry["official_date"]
                    or entry["market"] not in plan["markets"] or not entry["price"] > 0):
                raise ValueError("paper closing date, scope or evidence differs")
            rows.append((day, entry["market"], entry["position_id"], entry["symbol"], entry["signed_shares"]))
        groups.append(rows)
        close_plans.append(plan)
        accepted.append({"file":source._pin(file),"kind":"original_day_paper_close_plan","day":day,
                         "markets":plan["markets"],"original_positions":len(rows)})
    for file in replays:
        file = owned(file)
        candidate = json.loads(file.read_bytes())
        proof = json.loads((file.parent/"sources.json").read_bytes())
        if (candidate["contract"] != "post_interruption_committed_targets_minute_replay_v1"
                or candidate.get("ledger_modified") is not False or candidate.get("original_fills_unchanged") is not True
                or candidate["broker_orders"] != 0 or paper._digest(proof) != candidate["source_proof_sha256"]):
            raise ValueError("not a source-bound interrupted paper candidate")
        for p in [proof["original_snapshot"], *proof["source_pins"]]:
            verify(p)
        original = json.loads(Path(proof["original_snapshot"]["path"]).read_bytes())
        day = candidate["session_date"]
        enroll(list(candidate["modes"]))
        for key, mode in candidate["modes"].items():
            grid = mode["day_grid"]
            if (mode["status"] != "validated_private_candidate" or mode["remaining_shares"] != 0
                    or original["session_date"] != day or original["modes"][key]["session_date"] != day
                    or paper._digest(state["modes"][key]) != proof["original_mode_sha256"][key]
                    or paper._digest(original["modes"][key]) != proof["original_mode_sha256"][key]
                    or mode["independent_retained_inventory_check"]["original_entries_unchanged"] is not True
                    or grid["points"] != 270 or grid["retained_prefix"] + grid["reconstructed_suffix"] != 270
                    or not mode["candidate_files"]):
                raise ValueError(f"interrupted account/grid no longer agrees: {key}")
            for pin in mode["candidate_files"]:
                if not Path(pin["path"]).resolve(strict=True).is_relative_to(file.parent/key/"candidate"):
                    raise ValueError("replay member is outside the selected account candidate")
                verify(pin)
            rows = _positions({key:original["modes"][key]})
            groups.append(rows)
            accepted.append({"file":source._pin(file),"kind":"original_minutes_paper_replay","day":day,
                             "markets":[key],"original_positions":len(rows),"grid":grid["points"]})
    count = partition(_positions(state["modes"]), groups)
    if retained_rights and replays:
        raise ValueError("protected-rights accounting cannot be mixed with retained signal replays")
    candidate_plans = partition_protected_closes(close_plans, retained_rights)
    if settle_markets:
        candidate_plans = split_close_plans(live, close_plans, selected=settle_markets,
                                           retained_rights=retained_rights)
        partition(_positions({m: state["modes"][m] for m in settle_markets}), [
            [(r["entry_session_date"], r["market"], r["position_id"], r["symbol"], r["signed_shares"])
             for r in p["entries"]] for p in candidate_plans])
    if any(signature(path) != generation for path,generation in generations.items()):
        raise RuntimeError("a previously checked source changed during the full scope verification")
    final = snapshot()
    if (close.book_fingerprint(final) != fingerprint or _positions(final["modes"]) != _positions(state["modes"])
            or any(paper._digest(final["modes"][key]) != paper._digest(state["modes"][key])
                   for entry in accepted if entry["kind"]=="original_minutes_paper_replay" for key in entry["markets"])):
        raise RuntimeError("paper account changed during candidate verification")
    paired = {}
    if before_image is not None:
        from scripts import audit_tw_day_trade_fixed_restore as fixed

        rows = {}
        def retain(day, market, minute, row):
            if minute in expected_minutes[day]:
                rows[(day, market, minute)] = row

        close_grid = {}
        if close_plans:
            close._verify_unrouted_batch(live, final, close_plans, canonical=True,
                                        recorded_at=datetime.now(paper.TAIPEI))
            scopes = {}
            for plan in close_plans:
                scopes.setdefault(plan["session_date"], set()).update(plan["markets"])
            expected_minutes = {day: close._regular_mark_grid(day) for day in scopes}
            counts = close.observed_close_minutes(live, scopes, retain_row=retain if accounting_preview else None)
            for day, markets_at_day in counts.items():
                regular = expected_minutes[day]
                end = max(regular)
                close_grid[day] = {market: {
                    "observed_regular_minutes": len(regular & observed),
                    "missing_interior_minutes": len(regular - (observed | {end})),
                    "endpoint_observed": end in observed,
                } for market, observed in sorted(markets_at_day.items())}
        proof, _, captured, restored_state = before_image
        fence, docs, _ = fixed.capture(live, freeze_broker=True)
        current = json.loads(docs["state.json"][2])
        _require_live_d_match(live, fingerprint, fence, current, captured, restored_state)
        paired = {"D_restore": proof["ref"], "live_revision": fence["state_revision"],
                  "live_financial_content_verified_against_D": True,
                  "unrouted_batch_verified": bool(close_plans), "source_minute_grid": close_grid}
        if accounting_preview:
            if any(m["observed_regular_minutes"] != 270 for day in close_grid.values() for m in day.values()):
                raise ValueError("do not preview a close against an incomplete original curve")
            paired["accounting_preview"] = preview_closes(restored_state,
                candidate_plans if settle_markets else close_plans, rows,
                recorded_at=datetime.now(paper.TAIPEI), retained_rights=() if settle_markets else retained_rights)
            if settle_markets:
                paired["split"] = {"selected": sorted(settle_markets), "plans": candidate_plans,
                    "excluded_accounts": {k: len(_positions({k:v})) for k,v in current["modes"].items()
                                          if k not in settle_markets}}
    return {"contract":"complete_retained_paper_repair_scope_v1","state":"inputs_and_scope_verified_only",
            "as_of":datetime.now(paper.TAIPEI).isoformat(),"positions":count,"markets":sorted(markets),
            "book_fingerprint":fingerprint,"verified_source_and_candidate_files":len(pinned),"plans":accepted,
            "can_apply":False,"ledger_modified":False,"broker_orders":0,
            **({"exact_retention": {
                "candidate_paper_settlements":sum(plan["settle_count"] for plan in candidate_plans),
                "protected_original_lots":list(retained_rights),
                "source_positions_including_protected":count,
                "unresolved_rights_do_not_authorize_return_or_settlement":True,
                "ordinary_unqualified_flat_batch_must_not_be_promoted":True,
            }} if retained_rights else {}), **paired}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, action="append", required=True)
    parser.add_argument("--replay", type=Path, action="append", default=[])
    parser.add_argument("--restored-from-d", type=Path,
                        help="Read-only rebind to this completed independent D/SQLite operation directory.")
    parser.add_argument("--accounting-preview", action="store_true", help="Compute fees and P&L in private scratch only.")
    parser.add_argument("--retain-rights", type=Path,
                        help="Owner-private JSON list of exact original positions with unresolved subscription elections; never settle them.")
    parser.add_argument("--settle-market", action="append", default=[],
                        help="Preview the complete complement of held markets, without modifying any account.")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    output = args.output.absolute()
    if (output.exists() or output.is_symlink() or output.resolve() != output
            or not output.parent.resolve(strict=True).is_relative_to(ROOT/"artifacts/operations")):
        parser.error("use a new private operation receipt")
    retained = []
    if args.retain_rights:
        path = args.retain_rights.absolute()
        if (path != path.resolve(strict=True) or not path.is_relative_to(ROOT/"artifacts/operations")
                or not path.is_file() or path.stat().st_uid != os.geteuid() or path.stat().st_mode & 0o077
                or path.stat().st_size > 65536):
            parser.error("use an existing small owner-private rights retention receipt")
        retained = json.loads(path.read_bytes())
        if not isinstance(retained, list) or not retained:
            parser.error("rights retention must name at least one exact original lot")
    atomic_write_json(output, check(args.plan, args.replay, restored_from_d=args.restored_from_d,
                                   accounting_preview=args.accounting_preview, retained_rights=retained,
                                   settle_markets=args.settle_market), durable=True, mode=0o600)
