"""Reuse sealed derived arrays for an admitted fixed dated futures source."""
from __future__ import annotations

from dataclasses import asdict, fields, replace
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import tempfile

import numpy as np

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.data.tw_futures_account_calendar import build_futures_account_calendar
from stockagent.data.tw_stock_context_futures_portfolio import TaiwanStockContextFuturesPortfolioDaily


_CONTRACT = "dated_futures_array_snapshot_v1"
_FIELDS = {entry.name for entry in fields(TaiwanStockContextFuturesPortfolioDaily)}
_CORE = (
    "tw_futures_portfolio_data_path",
    "tw_futures_portfolio_margin_rules_path",
    "tw_futures_portfolio_entry_clock_path",
    "tw_futures_portfolio_opening_reference_path",
    "tw_futures_portfolio_final_settlement_path",
    "tw_futures_portfolio_benchmark_data_path",
    "tw_futures_flat_holiday_scope_path",
)
_REPORT_FIELDS = ("tw_futures_tx_account_report_plan_path", "tw_futures_tx_account_report_plan_sha256")


def _read_json(path):
    return json.loads(path.read_bytes())


def _signature(path):
    info = os.stat(path)
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"prepared futures input must be a regular file: {path}")
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def _source_members(config):
    trading = config.trading
    if (not trading.tw_futures_existing_source_clock_sha256
            or not trading.tw_futures_flat_holiday_scope_sha256
            or trading.tw_futures_portfolio_capital_basis != "initial_margin"
            or trading.tw_futures_portfolio_holding_policy != "carry"
            or trading.tw_futures_portfolio_benchmark_mode != "tx_front_rolling_1x_gross"):
        raise ValueError("prepared arrays require a sealed existing-source carrying release")
    daily, rules, entry, opening, final, benchmark, holiday = (
        Path(getattr(trading, key)).absolute() for key in _CORE
    )
    members = dict.fromkeys((daily, rules, entry, opening, final, benchmark, holiday))

    def manifest(path):
        members[path] = None
        return _read_json(path)

    def add(parent, name, *, absolute=False):
        raw = Path(name)
        if not raw.parts or ".." in raw.parts or (raw.is_absolute() and not absolute):
            raise ValueError("unsupported prepared futures source reference")
        members[parent / raw] = None

    manifest(daily.with_name("manifest.json"))
    clock = manifest(entry.with_name("manifest.json"))
    if item := clock.get("execution_quarantine"):
        add(entry.parent, item["file"])
    if item := clock.get("partial_observations"):
        for key in ("data_file", "manifest_file", "readback_file"):
            add(entry.parent, item[key])
    if item := clock.get("entry_specifications"):
        spec = entry.parent / item["directory"]
        manifest(spec / "manifest.json")
        add(spec, "specifications.parquet")
    manifest(opening.with_name("opening_reference_manifest.json"))
    margin = manifest(rules.with_name("manifest.json"))
    for item in margin["sources"]:
        add(rules.parent, item["path"])
    for key in ("position_research_policy", "valuation_research_policy"):
        if item := margin.get(key):
            add(rules.parent, item["path"])
            if key == "valuation_research_policy":
                policy = _read_json(rules.parent / item["path"])
                for parent in policy.get("accepted_policy_inputs", ()):
                    add(rules.parent, parent["path"])
    for item in manifest(final.with_name("manifest.json")).get("receipts", ()):
        add(final.parent, item["path"], absolute=True)
    holiday_outputs = manifest(holiday)["outputs"]
    for key in ("market_decision_segments", "excluded_account_days"):
        add(holiday.parent, holiday_outputs[key]["path"], absolute=True)
    # Capture these exact pathnames, including symlink targets and metadata.
    # A changed mount, replaced inode, modified bytes or receipt cannot hit.
    return sorted(os.fspath(path) for path in members)


def _identity(panel, config, *, archived_report=None):
    model = config.training.financial_transformer
    trading = asdict(config.trading)
    if trading.get("tw_futures_portfolio_integer_commission_contract") is None:
        trading.pop("tw_futures_portfolio_integer_commission_contract", None)
    if archived_report is not None:
        trading.update(zip(_REPORT_FIELDS, archived_report, strict=True))
    contract = {
        "trading": trading,
        "data": asdict(config.data),
        "lookback": config.training.lookback,
        "account_features": [model.futures_margin_amount_context, model.futures_causal_account_policy,
                             model.futures_beta_notional_cap is not None, model.futures_residual_signal_context],
        "dates": np.asarray(panel.dates, dtype="datetime64[D]").astype(str).tolist(),
        "symbols": list(panel.symbols),
    }
    basis = getattr(model, "futures_reference_return_basis", "prior_trade")
    if basis != "prior_trade":
        contract["opening_reference_return_basis"] = basis
    return hashlib.sha256(json.dumps(contract, sort_keys=True, default=str).encode()).hexdigest()


def _matches_identity(panel, config, expected):
    if _identity(panel, config) == expected:
        return True
    reference = os.environ.get("STOCKAGENT_FUTURES_SNAPSHOT_ARCHIVED_REPORT")
    if not reference:
        return False
    # Existing snapshots hashed the report plan with their physical inputs.
    # Restore just those two historical report fields for the identity check.
    archived = json.loads(reference)
    if not isinstance(archived, list) or len(archived) != 2:
        raise ValueError("invalid archived futures report reference")
    path, digest = archived
    if (path, digest) != (None, None) and (not isinstance(path, str) or not path
            or not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None):
        raise ValueError("invalid archived futures report reference")
    return _identity(panel, config, archived_report=archived) == expected


def build_futures_account_snapshot(panel, config, destination: Path) -> dict:
    """Materialize once through the full canonical admission and array builder."""
    from stockagent.data.tw_futures_account_attachment import attach_configured_futures_account_calendar

    destination = Path(destination).absolute()
    if destination.exists():
        raise FileExistsError(destination)
    paths = _source_members(config)
    signatures = [_signature(name) for name in paths]
    daily = attach_configured_futures_account_calendar(panel, config).stock_context_futures_portfolio_daily
    if paths != _source_members(config) or signatures != [_signature(name) for name in paths]:
        raise ValueError("a futures source input changed during snapshot build")
    calendar = daily.futures_account_calendar
    arrays = {"account_dates": calendar.dates, "account_only_mask": calendar.account_only_mask}
    metadata = {}
    for name in sorted(_FIELDS - {"futures_account_calendar"}):
        value = getattr(daily, name)
        if isinstance(value, np.ndarray):
            arrays[name] = value
        else:
            metadata[name] = value
    required = sum(a.nbytes for a in arrays.values())
    destination.parent.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(destination.parent).free < required + 12 * 1024**3:
        raise OSError("prepared futures snapshot exceeds available physical headroom")
    records = {}
    with tempfile.TemporaryDirectory(prefix=".futures-arrays-", dir=destination.parent) as root:
        interim = Path(root)
        for name, data in arrays.items():
            member = interim / f"{name}.npy"
            with member.open("xb") as stream:
                np.save(stream, data, allow_pickle=False)
                stream.flush()
                os.fsync(stream.fileno())
            member.chmod(0o444)
            records[name] = {"sha256": sha256_file(member), "size": member.stat().st_size,
                             "dtype": data.dtype.str, "shape": list(data.shape)}
        inventory = interim / "source-inventory.json"
        atomic_write_json(inventory, list(zip(paths, signatures, strict=True)))
        receipt = {
            "contract": _CONTRACT, "input_identity": _identity(panel, config),
            "sources_sha256": sha256_file(inventory), "source_files": len(paths),
            "calendar_fingerprint": calendar.fingerprint, "metadata": metadata, "arrays": records,
        }
        atomic_write_json(interim / "manifest.json", receipt)
        if destination.exists():
            raise FileExistsError(destination)
        os.rename(interim, destination)
    descriptor = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    return {"manifest_sha256": sha256_file(destination / "manifest.json"),
            "arrays_bytes": required, "source_files": len(paths)}


def _verify_source_inventory(root: Path, expected: str):
    root = Path(root).resolve(strict=True)
    manifest = root / "manifest.json"
    if manifest.is_symlink() or sha256_file(manifest) != expected:
        raise ValueError("prepared futures manifest changed")
    proof = _read_json(manifest)
    if proof["contract"] != _CONTRACT:
        raise ValueError("prepared futures snapshot contract changed")
    inventory = root / "source-inventory.json"
    if inventory.is_symlink() or sha256_file(inventory) != proof["sources_sha256"]:
        raise ValueError("prepared futures source inventory changed")
    members = _read_json(inventory)
    if len(members) != proof["source_files"] or any(_signature(path) != signature for path, signature in members):
        raise ValueError("prepared futures source files changed")
    return root, proof, members


def verify_futures_snapshot_margin_sources(config, root: Path, expected: str) -> None:
    """Reuse a full build's margin admission before allocating the stock panel."""
    configured_members = _source_members(config)
    _, _, members = _verify_source_inventory(root, expected)
    if configured_members != [name for name, _ in members]:
        raise ValueError("prepared futures source does not match configured margin dependencies")


def attach_futures_account_snapshot(panel, config, root: Path, expected: str):
    """Read independently verified mmap bytes and bind their original axes."""
    from stockagent.data.futures_feature_hierarchy import validate_axes
    validate_axes(panel,config)
    root, proof, _ = _verify_source_inventory(root, expected)
    if not _matches_identity(panel, config, proof["input_identity"]):
        raise ValueError("prepared futures scope differs from the requested data/model inputs")

    extras = {"account_dates", "account_only_mask"}
    metadata = proof["metadata"].copy()
    arrays = proof["arrays"]
    if set(metadata) & set(arrays) or set(metadata) | set(arrays) != (_FIELDS - {"futures_account_calendar"}) | extras:
        raise ValueError("prepared futures array schema changed")
    loaded = {}
    for name, item in arrays.items():
        member = root / f"{name}.npy"
        before = _signature(member)
        if member.is_symlink() or before[2] != item["size"] or sha256_file(member) != item["sha256"]:
            raise ValueError(f"prepared futures array changed: {name}")
        # The attachment and Torch pipeline can request writable ndarray
        # views. Copy-on-write confers no ability to rewrite the sealed file.
        mapped = np.load(member, mmap_mode="c", allow_pickle=False)
        if mapped.dtype.str != item["dtype"] or list(mapped.shape) != item["shape"] or _signature(member) != before:
            raise ValueError(f"prepared futures shape or file changed: {name}")
        loaded[name] = mapped
    calendar = build_futures_account_calendar(panel.dates, loaded.pop("account_dates"),
                                              loaded.pop("account_only_mask"))
    if (calendar.fingerprint != proof["calendar_fingerprint"]
            or not np.array_equal(loaded["dates"], calendar.decision_dates)):
        raise ValueError("prepared futures calendar changed")
    metadata["symbols"] = tuple(metadata["symbols"])
    daily = TaiwanStockContextFuturesPortfolioDaily(**metadata, **loaded, futures_account_calendar=calendar)
    attached = replace(panel, stock_context_futures_portfolio_daily=daily)
    from stockagent.data.tw_futures_issuer_route import verify_attached_route
    verify_attached_route(attached, config, snapshot_sha=expected)
    from stockagent.data.tw_futures_horizon import verify_attached_horizon
    verify_attached_horizon(attached, config, snapshot_sha=expected)
    from stockagent.data.futures_one_lot_value import verify_native_account
    verify_native_account(attached, config, snapshot_sha=expected)
    return attached
