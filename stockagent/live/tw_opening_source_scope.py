"""Opening source dependencies of the *selected checkpoint*, not its family name.

A data collector's full roster is not a model ABI. Unknown axes, missing
evidence and an unrecognized model never grant a narrower admission.
"""
from __future__ import annotations

import csv
import hashlib
import json
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from zoneinfo import ZoneInfo

from stockagent.data.tw_public_source_receipts import event_monitor_age_seconds, matched_source_names

CUSTOMS_AXES = frozenset({
    "twpub_mof_export_log", "twpub_mof_import_log", "twpub_mof_trade_balance_asinh",
    *(f"{prefix}_mof_{value}_raw" for prefix in ("twpub", "twcad")
      for value in ("export", "import", "trade_balance")),
})
PRICE_ONLY_MODE = "tw_day_trade_multi_basis_22"
PROJECTED_MODES = frozenset(("tw_day_trade_factorized_scale_separated_cash", "tw_day_trade_unit_mgda",
                             "tw_day_trade_unit_mgda_2m_20261103", "tw_day_trade_unit_mgda_projection_l1"))
PRICE_AXES = tuple("""open_logret_1d max_logret_1d min_logret_1d close_logret_1d
trading_volume_logret_1d signed_vol body_ratio signed_body_ratio delta_body_ratio clv
clv_centered delta_clv upper_shadow lower_shadow shadow_imbalance
twpub_official_close_logret_1d twpub_official_trading_volume_log twpub_official_trading_value_log
twpub_official_trades_log twpub_official_turnover_ratio twpub_official_intraday_range
twpub_official_close_to_high twpub_official_close_to_low next_session_open_gap_logret""".split())
# These four are not inputs of the exact price/volume ABI above. This only
# scopes *collector* admission; whole book, execution rules, eligibility, panel
# integrity and point-in-time checks are never relaxed.
PRICE_UNUSED = frozenset(("mof_customs_trade", "taifex_daily_options",
                          "twse_api_exchangereport_twt84u", "twse_institutional_trades"))


def file_generation(path):
    st = Path(path).stat()
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


@lru_cache(maxsize=16)
def _axes(path, generation):
    import torch
    from stockagent.training.checkpoint_transport import decode_checkpoint_manifest

    raw = torch.load(path, weights_only=True, mmap=True, map_location="meta")
    contract = decode_checkpoint_manifest(raw)["experiment_manifest"]["contracts"]
    axes = contract["data"]["feature_names"]
    if (not isinstance(axes, list) or not axes or not all(isinstance(x, str) and x for x in axes)
            or axes != contract["model"]["feature_names"] or len(set(axes)) != len(axes)
            or len(axes) != contract["model"]["num_features"] or file_generation(path) != generation):
        raise ValueError("checkpoint input axes are unverified")
    return tuple(axes)


def checkpoint_dependencies(market, checkpoint):
    path = Path(checkpoint).resolve(strict=True)
    signature = file_generation(path)
    axes = _axes(path, signature)
    if file_generation(path) != signature:
        raise ValueError("checkpoint replaced during source admission")
    return {"market": market, "channels": len(axes), "checkpoint_generation": list(signature),
            "ordered_axes_sha256": hashlib.sha256(json.dumps(axes, separators=(",", ":")).encode()).hexdigest(),
            "customs_6053_axes": sorted(CUSTOMS_AXES.intersection(axes)),
            "unused_collector_sources": sorted(PRICE_UNUSED) if market == PRICE_ONLY_MODE and axes == PRICE_AXES else []}


def scoped_publication(publication, *, directory, live_root, roster, unused, session, prior, now):
    """Read the original per-run report; never promote shared metadata from it."""
    started = datetime.fromisoformat(publication["started_at_taipei"])
    finished = datetime.fromisoformat(publication["completed_at_taipei"])
    taipei = ZoneInfo("Asia/Taipei")
    if (not unused or not unused <= PRICE_UNUSED or not unused < roster
            or started.utcoffset() is None or finished.utcoffset() is None
            or started.astimezone(taipei).date().isoformat() != session or not started <= finished <= now
            or finished.astimezone(taipei).date().isoformat() != session
            or publication["phase"] != "preopen_all" or publication["download_end_date"] != prior
            or publication.get("status") not in {"ok", "failed"}
            or not live_root.samefile(publication["live_root"])
            or publication["selected_dataset_count"] != len(roster)
            or not matched_source_names(publication["selected_datasets"], roster)):
        raise ValueError("wrong or incomplete publication scope, root or clock")
    run = directory / "download_runs" / started.astimezone(taipei).strftime("%Y%m%dT%H%M%S%f")
    if run.resolve(strict=True) != Path(publication["download_metadata_dir"]).resolve(strict=True):
        raise ValueError("unbound download attempt")
    summary = json.loads((run / "download_summary.json").read_bytes())
    if (summary != publication["download_summary"] or summary["end_date"] != prior
            or summary["dataset_count"] != len(roster) or not live_root.samefile(summary["output_dir"])
            or Path(summary["run_metadata_dir"]).resolve(strict=True) != run.resolve(strict=True)):
        raise ValueError("download summary does not belong to this source attempt")
    with (run / "download_report.csv").open(newline="", encoding="utf-8-sig") as reader:
        rows = list(csv.DictReader(reader))
    if not matched_source_names([row["dataset"] for row in rows], roster):
        raise ValueError("missing or duplicate per-dataset evidence")
    failed = {r["dataset"] for r in rows if r["status"] == "failed"}
    if (not matched_source_names([r["dataset"] for r in publication["failed_datasets"]], failed)
            or summary["failed_count"] != len(failed) or not failed <= unused):
        raise ValueError("failure outside verified mode scope")
    for row in rows:
        if row["dataset"] not in unused and (row["status"] not in {"ok", "up_to_date"}
                or row["missing_dates_after"] != "0" or row["failed_dates"] != "0"
                or row["coverage_complete"].lower() not in {"", "true", "1"}
                or row["source_unavailable_dates"] != "0" or int(row["requested_dates"]) < 0
                or (int(row["requested_dates"]) > 0 and row["coverage_complete"].lower() not in {"true", "1"})
                or int(row["rows"]) <= 0 or not row["output_path"]):
            raise ValueError("required dataset not ready: " + row["dataset"])
    return finished


def scoped_event_versions(event, *, roster, unused, now):
    """Positive evidence for each required feed; never rewrite the global health state."""
    age = event_monitor_age_seconds(event, observed=now)
    rows = event["datasets"]
    if (not unused or not unused <= PRICE_UNUSED or not unused < roster
            or age is None or not 0 <= age <= 180
            or event["coverage_complete"] is not True or event["status"] not in {"ok", "degraded"}
            or set(rows) != roster or not matched_source_names([r["dataset"] for r in event["registry"]], roster)
            or any(type(event[key]) is not int or event[key] != len(roster) for key in
                   ("registered_dataset_count", "monitored_dataset_count", "observed_dataset_count"))):
        raise ValueError("incomplete or stale source observer")
    for prefix in ("failed_probe", "blocking_unapplied_event"):
        names = event[prefix + "_datasets"]
        if (not isinstance(names, list) or type(event[prefix + "_count"]) is not int
                or event[prefix + "_count"] != len(names) or not matched_source_names(names, set(names))
                or not set(names) <= unused):
            raise ValueError("source observer has an unaccounted " + prefix)
    versions = {}
    for name in sorted(roster - unused):
        row = rows[name]
        version = row.get("applied_version")
        if (row.get("dataset", name) != name or row.get("last_probe_status") != "ok"
                or not isinstance(version, str) or not version.strip() or row.get("observed_version") != version):
            raise ValueError("required source version is not verified: " + name)
        versions[name] = version
    return versions
