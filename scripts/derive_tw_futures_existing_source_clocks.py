#!/usr/bin/env python3
"""Apply a source-verified recovery delta to both strict futures decision clocks."""
from __future__ import annotations

import argparse
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys
import tempfile

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file
from stockagent.data.tw_futures_decision_clock import (
    ALL_TWD_CLOCK_DATASET,
    decision_clock_contract,
    validate_clock_source,
    validate_opening_reference_source,
)
from stockagent.data.polars_io import scan_parquet

RECOVERY_CONTRACT = "tw_futures_certified_existing_source_delta_v1"
KEYS = ["date", "physical_contract"]
AXIS = [*KEYS, "symbol"]
UNKNOWN = "unverified_execution_quarantined"


def repair_entries(entries: pl.DataFrame, certified: pl.DataFrame, positive: pl.DataFrame) -> pl.DataFrame:
    """Use positive prints in their own window. Only fully checked days can certify no fill."""
    certified = certified.select(KEYS)
    eligible = entries.filter(pl.col("status") == UNKNOWN).select(KEYS)
    if (certified.is_empty() or certified.null_count().row(0) != (0, 0)
            or certified.is_duplicated().any() or certified.join(eligible, on=KEYS, how="anti").height):
        raise ValueError("verified days must uniquely belong to the parent execution quarantine")
    if (positive.select(KEYS).is_duplicated().any()
            or positive.join(certified, on=KEYS, how="anti").height
            or positive.filter(
                pl.col("entry_quote").is_null() | ~pl.col("entry_quote").is_finite() | (pl.col("entry_quote") <= 0)
                | pl.col("entry_volume").is_null() | ~pl.col("entry_volume").is_finite()
                | (pl.col("entry_volume") <= 0) | (pl.col("entry_volume") != pl.col("entry_volume").floor())
            ).height):
        raise ValueError("window fills must be finite positive observations from unique verified days")
    patch = certified.join(positive.select(*KEYS, "entry_quote", "entry_volume"),
        on=KEYS, how="left", validate="1:1").select(*KEYS,
            pl.col("entry_quote").cast(entries.schema["entry_quote"]).alias("_quote"),
            pl.col("entry_volume").fill_null(0).cast(entries.schema["entry_volume"]).alias("_volume"),
            pl.when(pl.col("entry_quote").is_not_null()).then(pl.lit("observed_minute"))
            .otherwise(pl.lit("verified_no_window_trade")).alias("_status"))
    merged = entries.join(patch, on=KEYS, how="left", validate="1:1", maintain_order="left")
    return merged.with_columns(
        pl.when(pl.col("_status").is_not_null()).then(pl.col("_quote")).otherwise(pl.col("entry_quote"))
            .alias("entry_quote"),
        pl.coalesce("_volume", "entry_volume").alias("entry_volume"),
        pl.coalesce("_status", "status").alias("status"),
    ).select(entries.columns)


def clock_calendar_counts(daily: Path, entries: pl.DataFrame) -> tuple[int, int]:
    dates = entries.select("date").unique()
    calendar = scan_parquet(daily).filter(pl.col("date").is_between(dates["date"].min(), dates["date"].max()))
    calendar = calendar.select("date", "accounting_only_date").unique().collect()
    if (calendar.schema["accounting_only_date"] != pl.Boolean or calendar["accounting_only_date"].null_count()
            or calendar["date"].is_duplicated().any() or not dates.sort("date").equals(calendar.select("date").sort("date"))):
        raise ValueError("clock dates differ from the explicit financial account calendar")
    account_only = calendar.filter(pl.col("accounting_only_date")).select("date")
    if entries.filter(pl.col("status") != "daily_not_executable").join(account_only, on="date", how="semi").height:
        raise ValueError("account-only dates must have no clock orders")
    return calendar.height - account_only.height, account_only.height


def derive(*, parent: Path, daily: Path, rules: Path, plan: Path, plan_sha256: str,
           output: Path, report: Path) -> dict:
    """Materialize a new pair without replaying the unchanged, full-history raw book."""
    if output.exists() or output.is_symlink() or report.exists() or report.is_symlink():
        raise FileExistsError("use a fresh clock pair and readback path")
    raw = plan.read_bytes()
    if sha256(raw).hexdigest() != plan_sha256:
        raise ValueError("recovery plan differs from its independently supplied SHA-256")
    document = json.loads(raw)
    if (document.get("contract") != RECOVERY_CONTRACT
            or document.get("access_scope") != "public_or_existing_entitlement"
            or not document.get("upstream_evidence")):
        raise ValueError("expected reviewed public or already entitled futures source evidence")
    pins = {plan: plan_sha256}
    for item in [document["certified_days"], document["positive_windows"], *document["upstream_evidence"]]:
        path = Path(item["path"])
        if path in pins or not path.is_file() or path.is_symlink() or sha256_file(path) != item["sha256"]:
            raise ValueError("missing, duplicate or changed recovery evidence")
        pins[path] = item["sha256"]
    certified = pl.read_parquet(document["certified_days"]["path"])
    positive = pl.read_parquet(document["positive_windows"]["path"])
    clock_names = ("0845", "0900")
    for clock in clock_names:
        path = parent / clock / "manifest.json"
        expected_sha = document["parent_manifests_sha256"][clock]
        if sha256_file(path) != expected_sha:
            raise ValueError("recovery evidence belongs to a different parent clock")
        pins[path] = expected_sha
    lineage = {"contract": RECOVERY_CONTRACT, "plan_sha256": plan_sha256,
               "parent_manifests_sha256": document["parent_manifests_sha256"],
               "derivation_sha256": sha256_file(Path(__file__))}
    pair_id = sha256(json.dumps(lineage, sort_keys=True).encode()).hexdigest()
    output.parent.mkdir(parents=True, exist_ok=True)
    checks, first_axis, first_pair, first_window, first_quarantine = {}, None, None, None, None
    with tempfile.TemporaryDirectory(prefix=".verified-source-clock-", dir=output.parent) as scratch:
        staging = Path(scratch) / "pair"
        for clock in clock_names:
            decision = clock[:2] + ":" + clock[2:]
            origin = parent / clock
            entries, original = validate_clock_source(origin / "entries.parquet", daily_path=daily,
                rules_path=rules, decision_time=decision, existing_source_sha256=pins[origin / "manifest.json"])
            if original["dataset"] != ALL_TWD_CLOCK_DATASET or not original["clock"].get("quarantine_unknown_execution"):
                raise ValueError("verified clock delta needs a strict all-TWD parent with an exact quarantine")
            axis = entries.select(AXIS)
            window = original["clock"].get("window_minutes", 1)
            quarantine = original["execution_quarantine"]["sha256"]
            if first_axis is None:
                first_axis, first_pair, first_window, first_quarantine = axis, original["pair_identity"], window, quarantine
            elif (not axis.equals(first_axis) or original["pair_identity"] != first_pair
                    or window != first_window or quarantine != first_quarantine):
                raise ValueError("parent clocks have different dated physical axes, pair, windows or quarantine")
            _, reference = validate_opening_reference_source(origin / "opening_reference.parquet", daily_path=daily,
                decision_time=decision, entry_manifest=original)
            recovered = repair_entries(entries, certified, positive.filter(
                (pl.col("decision_time") == decision) & (pl.col("window_minutes") == window)))
            if not recovered.select(AXIS).equals(axis):
                raise ValueError("clock recovery changed the dated contract or decision-day axis")
            decision_days, account_days = clock_calendar_counts(daily, recovered)
            counts = dict(recovered.group_by("status").len().iter_rows())
            gaps = counts.get(UNKNOWN, 0)
            destination = staging / clock
            destination.mkdir(parents=True)
            path = destination / "entries.parquet"
            atomic_write_parquet(path, recovered)
            specs = original["entry_specifications"]["directory"]
            shutil.copytree(origin / specs, destination / specs)
            shutil.copyfile(origin / "opening_reference.parquet", destination / "opening_reference.parquet")
            atomic_write_json(destination / "opening_reference_manifest.json", {**reference, "pair_identity": pair_id})
            manifest = {**original, "pair_identity": pair_id, "entries_sha256": sha256_file(path), "counts": counts,
                        "clock": decision_clock_contract(decision, asset_scope="all_twd", window_minutes=window,
                                                         quarantine_unknown=bool(gaps)),
                        "opening_reference_sha256": reference["data_sha256"], "coverage_gaps": gaps,
                        "source_coverage_complete": not gaps, "verified_source_recovery": lineage}
            manifest.pop("execution_quarantine")
            if gaps:
                old = json.loads((origin / "execution_quarantine.json").read_bytes())
                remaining = {(str(day), name) for day, name in
                             recovered.filter(pl.col("status") == UNKNOWN).select(KEYS).iter_rows()}
                old["contract_days"] = [item for item in old["contract_days"]
                                        if (item["date"], item["physical_contract"]) in remaining]
                receipt = destination / "execution_quarantine.json"
                atomic_write_json(receipt, old)
                manifest["execution_quarantine"] = {"file": receipt.name, "sha256": sha256_file(receipt),
                                                    "contract_days": gaps}
            manifest_path = destination / "manifest.json"
            atomic_write_json(manifest_path, manifest)
            digest = sha256_file(manifest_path)
            validate_clock_source(path, daily_path=daily, rules_path=rules, decision_time=decision,
                                  existing_source_sha256=digest)
            validate_opening_reference_source(destination / "opening_reference.parquet", daily_path=daily,
                                               decision_time=decision, entry_manifest=manifest)
            checks[clock] = {"manifest_sha256": digest, "counts": counts,
                             "first_date": original["start_date"], "last_date": original["end_date"],
                             "decision_days": decision_days, "account_only_days": account_days,
                             "contract_days": axis.height,
                             "added_observed_windows": counts.get("observed_minute", 0) - original["counts"]["observed_minute"],
                             "quarantined_contract_days": gaps}
        if any(sha256_file(path) != digest for path, digest in pins.items()):
            raise ValueError("recovery evidence changed during publication")
        staging.rename(output)
    result = {"contract": RECOVERY_CONTRACT, "pair_identity": pair_id, "clock_root": str(output),
              "recovered_contract_days": certified.height, "clocks": checks,
              "opening_references": "retained_previously_validated_reference_features",
              "training_admitted": False, "recovery_inputs": {str(path): digest for path, digest in pins.items()}}
    atomic_write_json(report, result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("parent", "daily", "rules", "plan", "output", "report"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--plan-sha256", required=True)
    print(json.dumps(derive(**vars(parser.parse_args())), ensure_ascii=False))


if __name__ == "__main__":
    main()
