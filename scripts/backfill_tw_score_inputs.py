#!/usr/bin/env python3
"""Backfill missing research snapshots from committed opening records, never the signal or ledger."""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import re
import sys

import numpy as np
import pyarrow.parquet as pq

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from stockagent.config import DAY_TRADE_OPEN_GAP_FEATURE
from stockagent.data.panel_cache import load_panel_cache_v2_manifest
from stockagent.live.score_attribution_capture import TAIPEI, _admit_vault_growth, _archive_base
from stockagent.live.score_attribution_store import (
    INPUT_LIMIT, attribution_root, digest_file, generation, read_object, revision_directory, write_private_json,
)
from stockagent.live.score_input_backfill import (
    CONTRACT, archive_member, completed_trade_fallback, manifest_path, read_manifest, reconstruct_gap, seal,
)
from stockagent.live.signal_artifacts import read_execution_weight_rows
from stockagent.live.tw_signal_versions import read_version, version_rows

COLUMNS = ("symbol", "tradable", "score", "model_input_price", "model_input_price_basis", "model_input_price_source_date")
FENCES = ("config_fingerprint", "checkpoint_fingerprint")
JOB_FIELDS = ("market", "code_sha256", "config_path", "checkpoint", "score_field", "resolved_config_sha256",
              "runtime", "symbols", "features", "shared_features")
_CACHE_WITNESSES = {}


def session_day(value):
    return date.fromisoformat(str(value)[:10]).isoformat()


@lru_cache(maxsize=16)
def signal_owner(repo, market):
    from stockagent.live.market_config import load_market_config, resolved_live_output_dir

    config = load_market_config(repo/"services/discord_bot/markets"/(market+".yaml"))
    return (repo/resolved_live_output_dir(config)).resolve()


def open_path(repo, publication):
    owner = signal_owner(repo, publication["market"])
    path = Path(publication["summary_path"])
    if not path.is_absolute() or path.parents[2].resolve() != owner or path.resolve() != path:
        raise ValueError("original publication not under its admitted owner")
    return path


def original_summary(path, publication):
    body = read_object(path, INPUT_LIMIT)
    if ((body.get("market"), body.get("signal_id")) != (publication["market"], publication["signal_id"])
            or session_day(body["asof_date"]) != publication["session"]
            or body.get("execution_mode") != "tw_day_trade" or body.get("counterfactual_official_open_session")
            or any(not body.get(key) for key in FENCES)):
        raise ValueError("invalid original opening publication")
    return body


def original_seed(repo, root, market, seed_day):
    for path in sorted((root/"revisions"/seed_day/market).glob("*/input.json")):
        try:
            job = read_object(path, INPUT_LIMIT)
            if job["phase"] != "opening" or job.get("retention"):
                continue
            body = dict(job)
            if body.pop("receipt_id") != seal(body):
                continue
            publication = read_version(root, market, seed_day, "opening", job["key"])
            summary = original_summary(open_path(repo, publication), publication)
            if publication["signal_id"] != job["signal_id"]:
                continue
            return job, {k:summary[k] for k in FENCES}
        except (OSError, KeyError, ValueError, TypeError):
            continue
    raise FileNotFoundError("no original opening seed for the aligned model")


def _cache_candidates(cache):
    for path in sorted((cache/"variants").glob("*.json")):
        try:
            meta = read_object(path, INPUT_LIMIT)
            features = json.loads((cache/meta["feature_names_file"]).read_bytes())
            dates = np.load(cache/meta["arrays"]["dates"]["file"], mmap_mode="r", allow_pickle=False)
            dates = [session_day(s) for s in dates]
            yield path, meta, features, dates
        except (OSError, TypeError, KeyError, ValueError):
            continue


def _sealed_panel(path, meta, arrays):
    files = [path, path.parents[1]/meta["symbols_file"], path.parents[1]/meta["feature_names_file"]]
    files.extend(path.parents[1]/meta["arrays"][name]["file"] for name in arrays)
    witnesses = tuple(generation(p) for p in files)
    key = str(path), tuple(arrays), witnesses
    if key not in _CACHE_WITNESSES:
        # A later compatible cache materialization is a reconstruction source,
        # not evidence that its historical row was available to the original job.
        fingerprints = {p.name:digest_file(p) for p in files}
        if tuple(generation(p) for p in files) != witnesses:
            raise ValueError("cache generation changed during reconstruction")
        _CACHE_WITNESSES[key] = fingerprints
    panel = load_panel_cache_v2_manifest(path, expected_generation=meta["generation"],
                                         expected_source_hash=meta["source_hash"])
    return panel, files, witnesses, _CACHE_WITNESSES[key]


def base_window(repo, root, seed, cutoff, *, factorized_seed=None):
    cache = repo/"service_data/cache/live_signal_panels/panel_cache_v2"
    width = len(seed["window_dates"])
    enc = factorized_seed or seed
    factorized = enc["window"]["kind"] == "factorized_members"
    matches = [(p, m, dates) for p, m, features, dates in _cache_candidates(cache)
               if cutoff in dates and dates.index(cutoff) + 1 >= width
               and (len(features)==6 if factorized else features==seed["features"])]
    for path, meta, panel_days in sorted(matches, key=lambda x: (x[2][-1] < cutoff, len(x[2]))):
        columns = ("dates","close_prices","daily_volumes","alive_mask")
        if not all(meta["arrays"].get(key) for key in columns):
            continue
        panel, files, fence, file_hashes = _sealed_panel(path, meta, columns if factorized else (*columns,"features"))
        source_symbols = {symbol:i for i,symbol in enumerate(panel["symbols"])}
        if len(source_symbols) != len(panel["symbols"]) or not set(seed["symbols"]) <= source_symbols.keys():
            continue
        through = panel_days.index(cutoff)+1
        wanted_days = panel_days[through-width:through]
        if sorted(set(wanted_days)) != wanted_days:
            continue
        order = [source_symbols[symbol] for symbol in seed["symbols"]]
        reference, fallback_days = completed_trade_fallback(panel["close_prices"],panel["daily_volumes"],
                                                            panel["alive_mask"],panel_days,order,through-1)
        if factorized:
            from stockagent.live.score_attribution_worker import _factorized_source_readset

            source = enc["window"]["factorized"]
            path_of_contract = root/"factorized"/(source+".json")
            contract = read_object(path_of_contract, INPUT_LIMIT)
            original = contract["manifest"]
            if (source != seal(contract) or enc["symbols"] != seed["symbols"] or enc["features"] != seed["features"]
                    or any(enc[k] != seed[k] for k in ("checkpoint","resolved_config_sha256","runtime"))):
                raise ValueError("factorized source or ordered axes differ")
            start = contract["date_offset"]
            factorized_days = original["dates"][start:]
            if cutoff not in factorized_days:
                raise ValueError("prior close not available in factorized source")
            end = factorized_days.index(cutoff)+1
            if factorized_days[end-width:end] != wanted_days:
                raise ValueError("factorized and dense calendar alignment differs")
            _factorized_source_readset(Path(contract["root"]), original, verify=True)
            window = {"kind":"factorized_members", "factorized":source, "rows":list(range(end-width,end)),
                      "symbol_indices":enc["window"]["symbol_indices"]}
            overlapping = len(set(wanted_days) & set(enc["window_dates"]))
        else:
            from stockagent.live.score_attribution_worker import _base

            source_window = seed["window"]["base"]
            original = _base(root, source_window)
            historical = {s:i for i,s in enumerate(seed["window_dates"])}
            block = np.empty((width,len(order),len(seed["features"])),dtype=np.float32)
            overlapping = 0
            for i,d in enumerate(wanted_days, start=0):
                if d in historical:
                    block[i] = original[historical[d]]
                    overlapping += 1
                else:
                    block[i] = panel["features"][through-width+i,order,:]
                    np.nan_to_num(block[i],copy=False,nan=0.,posinf=0.,neginf=0.)
            block.flags.writeable = False
            window = {"kind":"dense","base":_archive_base(root,block,admit=_admit_vault_growth)}
        if tuple(generation(p) for p in files) != fence:
            raise ValueError("panel source changed during reconstruction")
        return window, wanted_days, reference, {
            "source_cache_generation":meta["generation"],"source_manifest_path":str(path),
            "source_cache_files_sha256":file_hashes,"overlapping_seed_days":overlapping,
            "prior_trade_fallback_days":{symbol:day for symbol,day in zip(seed["symbols"],fallback_days,strict=True)
                                         if day is not None},
        }
    raise FileNotFoundError("no compatible historical panel with the required ordered axes")


def recorded_columns(path, publication, symbols, *, want_score=True):
    weights = path.with_name("execution_weights.json")
    source = path.with_name("target_weights.parquet")
    if (source.is_symlink() or weights.is_symlink() or source.stat().st_size > 16*1024**2
            or weights.stat().st_size > 16*1024**2):
        raise ValueError("invalid original weights member")
    fs = [path,weights,source]
    before = tuple(generation(p) for p in fs)
    rows = read_execution_weight_rows(weights, market=publication["market"], signal_id=publication["signal_id"])
    columns = pq.ParquetFile(source).read(columns=list(COLUMNS), use_threads=False).to_pydict()
    if (columns["symbol"] != symbols or [r["symbol"] for r in rows] != symbols
            or any(type(v) is not bool for v in columns["tradable"])
            or [r.get("tradable") for r in rows] != columns["tradable"]):
        raise ValueError("recorded published eligibility or ordered axes differ")
    if want_score and any(np.float32(a) != np.float32(b["score"]) for a,b,ok in
                          zip(columns["score"],rows,columns["tradable"],strict=True) if ok):
        raise ValueError("two original score witnesses disagree")
    parts = {"summary_sha256":digest_file(path),"execution_weights_sha256":digest_file(weights),
             "published_price_rows_sha256":digest_file(source)}
    if tuple(generation(p) for p in fs) != before:
        raise ValueError("original published weights changed during copy")
    return columns, parts


def estimate_overlay(columns, day, panel_close, *, observed_float32=False, log_clip=None):
    return reconstruct_gap(day=day, prices=columns["model_input_price"], bases=columns["model_input_price_basis"],
                           price_days=columns["model_input_price_source_date"], previous_close=panel_close,
                           observed_float32=observed_float32,log_clip=log_clip)


def overlay_witness(summary, column, gap):
    """The producer's exact Float32 column digest; not a full input/score proof."""
    proof = summary.get("opening_feature_pair_input") or {}
    want = proof.get("overlay")
    if proof.get("schema_version")!=1 or proof.get("column")!=column or not isinstance(want,str) or not re.fullmatch(r"[0-9a-f]{64}",want):
        return "not_recorded"
    actual = hashlib.sha256(gap.tobytes()).hexdigest()
    return "matched" if actual==want else "differs"


def prepare(repo, root, day, market, *, seed_day, replace=False):
    path = manifest_path(root, day, market)
    existing = read_manifest(path) if path.exists() else None
    if not replace and existing is not None:
        member = path.with_name(existing["member_sha256"]+".npz")
        if member.is_symlink() or digest_file(member) != existing["member_sha256"]:
            raise ValueError("previous reconstruction member changed")
        return {"status":"already_prepared","prepared":len(existing["revisions"])}
    rows = sorted(version_rows(root,market,day,"opening"),key=lambda x:(x["published_at"],x["key"]))
    missing = [row for row in rows if not (revision_directory(root,market,day,row["key"])/"input.json").is_file()]
    if not missing:
        return {"status":"no_missing_committed_versions","publications":len(rows),"prepared":0}
    seed, config = original_seed(repo,root,market,seed_day)
    artifacts = open_path(repo,missing[0])
    first = original_summary(artifacts,missing[0])
    cutoff = session_day(first["feature_cutoff_date"])
    if not cutoff < day:
        raise ValueError("the feature cutoff must precede the historical opening")
    later = None
    if seed["window"]["kind"]=="factorized_members" and cutoff > seed["window_dates"][-1]:
        later,_ = original_seed(repo,root,market,"2026-11-30")
    prepared, days, ref, source = base_window(repo,root,seed,cutoff,factorized_seed=later)
    estimate_count = len(missing)*len(seed["symbols"])*5  # uncompressed overlay + Boolean mask
    admission = _admit_vault_growth(root,estimate_count+64*1024**2)
    if admission.get("state") != "admitted":
        raise OSError("score reconstruction capacity not admitted")
    job = {k:seed[k] for k in JOB_FIELDS} | {"window":prepared,"window_dates":days,
                                              "gap_column":seed["features"].index(DAY_TRADE_OPEN_GAP_FEATURE)}
    # The archived producer uses raw FP64 quote division, the prior real
    # trade if its completed panel close is absent, and the legacy 0.5 clip.
    # Do not infer a price ABI from publication day or current workspace code.
    from stockagent.live.score_reference_inputs import _FIRST, _ROLLING, _READER_FIRST, _CAPTURE_RETRY
    if seed["code_sha256"] not in {_FIRST,_ROLLING,_READER_FIRST,_CAPTURE_RETRY}:
        raise ValueError("unreviewed historical producer price policy")
    observed_float32 = False
    fallback_mask=np.asarray([s in source["prior_trade_fallback_days"] for s in seed["symbols"]])
    revisions, rejected, overlays, masks = {}, {}, [], []
    for row in missing:
        key = row["key"]
        try:
            original = open_path(repo,row)
            summary = original_summary(original,row)
            if any(summary[k] != config[k] for k in FENCES) or session_day(summary["feature_cutoff_date"]) != cutoff:
                raise ValueError("original model fingerprint or feature cutoff changed")
            columns, parts = recorded_columns(original,row,seed["symbols"])
            gap, unres = estimate_overlay(columns,day,ref,observed_float32=observed_float32,log_clip=0.5)
            mask = np.asarray(columns["tradable"],dtype=bool)
            revisions[key] = {
                "signal_id":row["signal_id"],"published_at":row["published_at"],"summary_path":str(original),
                "row":len(overlays),"index":row["revision"],"unresolved_reference_count":int((unres & mask).sum()),
                "prior_trade_fallback_count":int((fallback_mask & mask & np.isfinite(np.asarray(
                    columns["model_input_price"],dtype=np.float64))).sum()),
                "overlay_witness":overlay_witness(summary,job["gap_column"],gap),
                "eligible_count":int(mask.sum()), **parts,
            }
            overlays.append(gap)
            masks.append(mask)
        except (OSError, ValueError, TypeError, KeyError, IndexError) as exc:
            rejected[key] = type(exc).__name__ + ": " + str(exc)[:160]
    if not revisions:
        return {"status":"no_reconstructable_versions","publications":len(rows),"rejected":dict(Counter(rejected.values()))}
    obj, size = archive_member(path.parent,np.stack(overlays),np.stack(masks))
    receipt = {"contract":CONTRACT,"seal_version":1,"phase":"opening","session":day,"market":market,
               "reconstructed_at":datetime.now(TAIPEI).isoformat(),"feature_cutoff":cutoff,"seed_receipt":seed["receipt_id"],
               "original_input_proven":False,"observed_price_float32":observed_float32,
               "opening_gap_policy":"archived_fp64_last_traded_reference_clip05_v2",
               "member_sha256":obj,"member_bytes":size,"job":job,"revisions":revisions,"rejected":rejected,**source}
    if existing is not None:
        receipt["supersedes_manifest_seal"] = existing["seal"]
        history = path.parent/"manifest_history"/(existing["seal"]+".json")
        if history.resolve()!=history:
            raise ValueError("redirected reconstruction history")
        if not history.exists():
            write_private_json(history,existing)
    write_private_json(path,receipt|{"seal":seal(receipt)})
    return {"status":"reconstructed","publications":len(rows),"prepared":len(revisions),"compressed_bytes":size,
            "overlay_witness":dict(Counter(i["overlay_witness"] for i in revisions.values())),
            "rejected":dict(Counter(rejected.values())),"modeled_prior_close_missing":sum(
                i["unresolved_reference_count"] for i in revisions.values())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", action="append", required=True, choices=("2026-11-25","2026-11-27","2026-11-30"))
    parser.add_argument("--market", action="append")
    parser.add_argument("--seed-day",default="2026-11-26")
    parser.add_argument("--replace", action="store_true", help="Only replaces the private reconstructed manifest")
    args = parser.parse_args()
    root = attribution_root(REPO)
    markets = args.market or sorted(p.stem for p in (root/"close_latest").glob("*.json"))
    failures = False
    for day in args.day:
        for market in markets:
            try:
                result=prepare(REPO,root,day,market,seed_day=args.seed_day,replace=args.replace)
            except (OSError, ValueError, TypeError, KeyError, RuntimeError) as exc:
                result={"status":"prepare_failed","reason":type(exc).__name__+": "+str(exc)[:200]}
                failures = True
            print(json.dumps({"session":day,"market":market,**result},ensure_ascii=False),flush=True)
    return int(failures)


if __name__ == "__main__":
    raise SystemExit(main())
