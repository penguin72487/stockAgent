"""Bounded, footer-only inventory for the public data monitor.

This is an observation of stored Parquet rows, not an acquisition or
point-in-time availability receipt.  The 30-second status snapshot refreshes
only a bounded number of changed footers; HTTP requests only read the cache.
"""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, date, datetime
import fcntl
import fnmatch
import hashlib
import json
import os
from pathlib import Path
import random
import re
import sqlite3
import stat
import struct
import time
from typing import Any
from uuid import uuid4

from stockagent import private_json
from stockagent.live.data_monitor_record_codec import encode_record_cache
from stockagent.live.data_monitor_record_store import (
    SharedSchema, cache_file, read_record_cache, record_store_needs_migration, write_record_delta,
)


# Footer/cache row semantics remain v10 for already-running read-only readers.
# The new, independently versioned membership proof is an additive extension.
INVENTORY_VERSION = 10
DATASET_MEMBERSHIP_VERSION = 1
FAST_INDEX_VERSION = 5
_PARTITION_SUFFIX = ".manifest.json"
_PARTITION_SNAPSHOTS = ContextVar("inventory_partition_snapshots", default=None)
_SOURCE_EVENT_FRAME = ContextVar("inventory_source_event_frame", default=None)


def source_frame_binding(frame):
    if frame is None:
        return None
    return {key: frame.head[key] for key in ("policy", "implementation", "epoch", "owners", "rules")}


@contextmanager
def source_frame_scope(frame):
    token = _SOURCE_EVENT_FRAME.set(frame)
    try:
        yield
    finally:
        _SOURCE_EVENT_FRAME.reset(token)


def _observed_stat(path):
    frame = _SOURCE_EVENT_FRAME.get()
    if frame is None:
        return path.stat()
    from types import SimpleNamespace
    try:
        identity = frame.identity(path)
    except KeyError as error:
        raise FileNotFoundError(str(path)) from error
    return SimpleNamespace(st_dev=identity[0], st_ino=identity[1], st_size=identity[2],
                           st_mtime_ns=identity[3], st_ctime_ns=identity[4], _source_identity=identity)

# Native JSON produces ordinary dicts. Avoid the Python ABC instance-check on
# that common path, retaining exactly the original Mapping fallback otherwise.
# An annotation still uses Mapping; this tuple is runtime validation only.
_RUNTIME_MAPPING_TYPES = (dict, Mapping)
# The live reader still accepts only lists for footer vectors. The private
# rejected representation benchmark can patch this guard in its own process.
_COUNT_VECTOR_TYPE = list
FAST_INDEX_PREFLIGHT_HINTS = 512
DEFAULT_REFRESH_FILES = 4_096
DEFAULT_IDENTITY_REFRESH_FILES = 1_024
_DATE_COLUMNS = (
    "snapshot_ts_ns", "event_ts", "event_ts_utc", "ts", "event_date",
    "date", "trade_date", "trading_date", "settlement_date",
    "observation_date", "subject_date", "report_date_utc", "report_date_as_yyyy_mm_dd",
    "filing_date", "filed_date", "report_period_end", "period_end", "as_of_date",
    "published_on", "published_date", "published_at_taipei", "datetime", "timestamp", "time", "event_time",
    "observed_at_utc", "published_at_utc",
)
_DATE_PREFIX = re.compile(r"^\d{4}-\d{2}-\d{2}(?:[T ])?")
_SAFE_NAME = re.compile(r"^[A-Za-z0-9_\-]+$")
_CRYPTO_EXCHANGES = ("okx", "bybit", "binance")
_YAHOO_CLASSES = ("tw_stocks", "us_stocks", "crypto", "forex")


@dataclass
class InventorySnapshot:
    """One build's inputs, not a persistent cache or a freshness exemption.

    Record and feature projections share directory discovery and decoded JSON.
    Feature readers still stat each file before accepting its cached footer.
    """

    root: Path
    payload: Mapping[str, Any] | None = None
    selected: dict[str, list[Path]] | None = None
    previous_cache_signature: list[int] | None = None
    cache_signature: list[int] | None = None
    changed_dataset_ids: frozenset[str] | None = None
    verified_features: _VerifiedFeatures | None = None
    unchanged_selection: dict[str, str] | None = None
    previous_payload: Mapping[str, Any] | None = None
    changed_paths: frozenset[str] | None = None
    source_frame: Any = None
    record_frame: Any = None
    incremental_headers: bool = False
    finlab_receipts: Any = None

    def check_root(self, root: Path) -> None:
        if self.root.resolve() != root.resolve():
            raise ValueError("inventory snapshot belongs to another repository")


class SourceRevisionChanged(ValueError):
    """A projection cannot bind to the inventory generation being published."""


def require_coherent_feature_source(summary: Mapping[str, Any], expected_root: str | None) -> None:
    if expected_root is not None and (
        summary.get("source_observation_root") != expected_root
        or summary.get("source_observation_matches_cache") is not True
    ):
        raise SourceRevisionChanged("source identities changed before feature publication")


class _SourceObservation:
    """Actual stat/absence witnessed by one existing projection scan, not PIT."""

    def __init__(self) -> None:
        self.datasets: dict[str, Any] = {}
        self.matches_cache = True

    def start(self, dataset: str) -> None:
        digest = hashlib.blake2b(digest_size=16)
        digest.update(b"D" + dataset.encode("utf-8") + b"\0")
        self.datasets[dataset] = digest

    def observe(self, dataset: str, path: Path, source_stat: os.stat_result | None, *,
                entry: Mapping[str, Any] | None) -> list[int] | None:
        digest = self.datasets[dataset]
        digest.update(b"F" + os.fsencode(path) + b"\0")
        if source_stat is None:
            digest.update(b"?")
            self.matches_cache = False
        else:
            identity = _source_file_identity(path, source_stat)
            digest.update(b"I" + struct.pack("<QQQQQ", *identity[:5]))
            if len(identity) > 5:
                digest.update(b"P" + identity[5].encode())
                if identity[5] == "invalid_partition":
                    self.matches_cache = False
            if not isinstance(entry, _RUNTIME_MAPPING_TYPES) or entry.get("file_identity") != identity:
                self.matches_cache = False
            # Ordinary identity is a pure projection of this SAME stat result.
            # Let the adjacent cache guard use it without allocating it twice.
            # Partition identity also rechecks member files; keep that second
            # independent check, including resolve_source and source.verify.
            if len(identity) == 5:
                return identity
        return None

    def root(self) -> str:
        digest = hashlib.blake2b(digest_size=16)
        digest.update(b"source-observation-v1\0")
        for dataset, observed in sorted(self.datasets.items()):
            digest.update(b"D" + dataset.encode("utf-8") + b"\0" + observed.digest())
        return digest.hexdigest()

    def dataset_root(self, dataset: str) -> str:
        return self.datasets[dataset].hexdigest()


def _sorted_paths(paths) -> list[Path]:
    # Path.__lt__ repeatedly normalizes both operands; evaluate parts once.
    return sorted(paths, key=lambda path: path.parts)


def _feature_paths(directory: Path, *, files_only: bool = False) -> list[Path]:
    """List one flat feature directory without a per-entry Path glob object.

    Path.glob includes dotfiles and matching directories, so this keeps both
    behaviors. Footer validation still decides whether a selected path is
    usable; discovery must not silently change the source universe.
    """

    try:
        with os.scandir(directory) as entries:
            names = [
                entry.name for entry in entries
                if entry.name.endswith(("_features.parquet", "_features.parquet" + _PARTITION_SUFFIX,
                                        '_features.parquet.source.json'))
                and (not files_only or entry.is_file())
            ]
    except OSError:
        return []
    return _flat_logical_sources(directory, names)


def _flat_logical_sources(directory: Path, names) -> list[Path]:
    # All entries have the same parent. Resolve legacy/manifest aliases and
    # sort their filenames before allocating Path objects; a second full
    # Path.parts sort and str(Path) conversion add no membership information.
    chosen = {}
    for name in names:
        logical = name.removesuffix('.source.json').removesuffix(_PARTITION_SUFFIX)
        if (logical not in chosen or name.endswith('.source.json')
                or name.endswith(_PARTITION_SUFFIX) and not chosen[logical].endswith('.source.json')):
            chosen[logical] = name
    return [_working_monitor_source(directory/name) for name in sorted(chosen.values())]


def _working_monitor_source(path):
    return path


def _is_partition_source(path):
    from stockagent.data.partitioned_parquet import is_partition_manifest
    return path.name.endswith('.parquet.source.json') or is_partition_manifest(path)


def _logical_sources(paths):
    # Keep an ambiguous source visible as INVALID, not as an empty dataset or
    # two independently counted files. ParquetSource rejects both ABIs present.
    chosen = {}
    for path in paths:
        if any(part == '_working_incremental_v1' or part.endswith('.manifest.json.parts') for part in path.parts):
            continue
        logical = str(path).removesuffix('.source.json').removesuffix(_PARTITION_SUFFIX)
        if (logical not in chosen or path.name.endswith('.source.json')
                or path.name.endswith(_PARTITION_SUFFIX) and not chosen[logical].name.endswith('.source.json')):
            chosen[logical] = path
    return _sorted_paths(_working_monitor_source(path) for path in chosen.values())


def _pattern_sources(root, pattern):
    if not any(marker in pattern for marker in ("*", "?", "[")):
        path = root / pattern
        return _logical_sources(candidate for candidate in (path, Path(str(path) + _PARTITION_SUFFIX),
                                                            Path(str(path)+'.source.json'))
                                if candidate.is_file())
    parent = Path(pattern).parent
    if not Path(pattern).is_absolute() and not any(marker in str(parent) for marker in ("*", "?", "[")):
        # Flat patterns need no recursive glob or per-match Path.stat().
        # DirEntry retains the filesystem's file-type information; symlinks
        # still follow their target, exactly as Path.is_file() does below.
        directory = root / parent
        matches = re.compile(fnmatch.translate(Path(pattern).name + "*")).match
        try:
            with os.scandir(directory) as entries:
                names = [entry.name for entry in entries
                         if entry.name.endswith((".parquet", ".parquet" + _PARTITION_SUFFIX,'.parquet.source.json'))
                         and matches(entry.name) and entry.is_file()]
        except OSError:
            # Keep the original glob/error behavior on unusual filesystems.
            pass
        else:
            return _flat_logical_sources(directory, names)
    # One directory traversal, not one legacy scan plus another manifest scan.
    # Exact suffix filtering excludes temp files, summaries and parts directories.
    return _logical_sources(path for path in root.glob(pattern + "*")
                            if path.name.endswith((".parquet", ".parquet" + _PARTITION_SUFFIX,'.parquet.source.json')) and path.is_file())


@contextmanager
def _partition_snapshot_scope():
    if _PARTITION_SNAPSHOTS.get() is not None:
        yield
        return
    snapshots = {}
    token = _PARTITION_SNAPSHOTS.set(snapshots)
    try:
        yield
        for source in snapshots.values():
            source.verify()
    finally:
        _PARTITION_SNAPSHOTS.reset(token)


def _partition_snapshot(path, *, witness=None):
    from stockagent.data.partitioned_parquet import ParquetSource, resolve_source
    logical = path.with_name(path.name.removesuffix('.source.json')) if path.name.endswith('.parquet.source.json') else path
    resolve_source(logical)  # A stale legacy file appearing during a scan is invalid.
    snapshots = _PARTITION_SNAPSHOTS.get()
    key = str(path)
    if snapshots is not None and key in snapshots:
        source = snapshots[key]
        source.verify()
        return source
    source = ParquetSource(logical, _member_witness=witness)
    if snapshots is not None:
        snapshots[key] = source
    return source


def partition_fingerprint(source):
    proof = [source.byte_sha256, source.signatures]
    return hashlib.sha256(json.dumps(proof, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _source_file_identity(path, metadata, *, witness=None):
    captured = getattr(metadata, "_source_identity", None)
    if captured is not None:
        return captured
    identity = _file_identity(metadata)
    if not _is_partition_source(path):
        return identity
    try:
        source = _partition_snapshot(path, witness=witness)
        return [*identity, partition_fingerprint(source)]
    except (OSError, ValueError, RuntimeError, ImportError, KeyError, TypeError):
        return [*identity, "invalid_partition"]


def _valid_source_identity(identity):
    return (isinstance(identity, list) and len(identity) in (5, 6)
            and all(type(value) is int for value in identity[:5])
            and (len(identity) == 5 or isinstance(identity[5], str)
                 and re.fullmatch(r"[a-f0-9]{64}", identity[5]) is not None))

# Physical families are deliberately explicit.  Raw retries, alternate views,
# caches and SEC filing vintages must not be silently interpreted as unique
# market observations.  Families marked primary alone contribute to a group
# rollup; all families remain separately inspectable in the dashboard.
PHYSICAL_FAMILIES: dict[str, tuple[str, str, str, bool]] = {
    "finlab:downloaded-datasets": ("finlab-research", "FinLab 已下載原始寬表（非 PIT 訓練表）", "data_finlab/datasets/*.parquet", True),
    "tw-public:training-features": ("tw-public", "臺灣公開資料逐股訓練特徵", "data_tw_public/features/tw_public_stock_daily.parquet", False),
    "tw-public:stock-features": ("tw-public", "TWSE／TPEx 個股日資料特徵", "data_tw_public/stocks/*_features.parquet", False),
    "tw-public:shioaji-stock-features": ("tw-public", "永豐個股日資料特徵／補充來源", "data_tw_public/shioaji/stocks/*_features.parquet", False),
    "tw-futures:model-features": ("tw-futures", "臺灣期貨組合模型特徵", "data_tw_futures/taifex_portfolio_daily/model_features.parquet", False),
    "tw-futures:symbol-features": ("tw-futures", "臺灣期貨逐合約日資料特徵", "data_tw_futures/taifex_portfolio_daily/symbols/*_features.parquet", False),
    "tw-futures:model-features-v4": ("tw-futures", "臺灣期貨組合模型特徵 v4", "data_tw_futures/taifex_portfolio_daily_v4/model_features.parquet", False),
    "tw-futures:symbol-features-v4": ("tw-futures", "臺灣期貨逐槽位日資料特徵 v4", "data_tw_futures/taifex_portfolio_daily_v4/symbols/*_features.parquet", False),
    "legacy:stock-features": ("legacy-parquet", "舊版台股個股日特徵／可能與現行來源重疊", "data_parquet/*_features.parquet", False),
    "okx:hot-tail": ("okx", "OKX 近期 1 分 K／特徵 hot tail（與基底重疊，不加總）", "data_okx/1m/_hot_tail/*_features.parquet", False),
    "okx:daily": ("okx", "OKX 每日行情衍生表", "data_okx/daily/*_features.parquet", False),
    "okx:legacy-root": ("okx", "OKX 舊版根目錄行情特徵", "data_okx/*_features.parquet", False),
    "bybit:daily": ("bybit", "Bybit 每日行情衍生表", "data_bybit/daily/*_features.parquet", False),
    "bybit:hot-tail": ("bybit", "Bybit 近期 1 分 K hot tail（與基底重疊，不加總）", "data_bybit/1m/_hot_tail/*_features.parquet", False),
    "bybit:perpetual-daily": ("bybit", "Bybit 永續合約每日交易特徵", "data_bybit/perpetual_daily/*_features.parquet", False),
    "bybit:venue-training-features": ("bybit", "Bybit 單交易所訓練 funding 特徵（不含其他交易所）", "data_bybit/public_features/bybit_venue_daily.parquet", False),
    "bybit:legacy-root": ("bybit", "Bybit 舊版根目錄行情特徵", "data_bybit/*_features.parquet", False),
    "binance:daily": ("binance", "Binance 每日行情衍生表", "data_binance/daily/*_features.parquet", False),
    "binance:hot-tail": ("binance", "Binance 近期 1 分 K／特徵 hot tail（與基底重疊，不加總）", "data_binance/1m/_hot_tail/*_features.parquet", False),
    "binance:legacy-root": ("binance", "Binance 舊版根目錄行情特徵", "data_binance/*_features.parquet", False),
    "openbb:archives": ("openbb-compact", "OpenBB 已驗證端點封存", "data_openBB/compact/**/archive.parquet", True),
    "tw-futures:all-contracts": ("tw-index-futures", "TAIFEX 全期貨日資料", "data_tw_index_futures/all_futures_daily_sessions.parquet", True),
    "tw-futures:day-session": ("tw-index-futures", "TAIFEX 日盤合約視圖", "data_tw_index_futures/day_session_contracts.parquet", False),
    "tw-futures:front-month": ("tw-index-futures", "TAIFEX 近月視圖", "data_tw_index_futures/day_session_front_month.parquet", False),
    "tw-options:monthly-chain": ("tw-index-options-daily", "TXO 月選全鏈", "data_tw_index_options_daily/monthly_full_chain.parquet", True),
    "tw-options:weekly-chain": ("tw-index-options-daily", "TXO 週選全鏈", "data_tw_index_options_daily/weekly_full_chain.parquet", True),
    "tw-options:monthly-atm": ("tw-index-options-daily", "TXO 月選開盤 ATM 衍生表", "data_tw_index_options_daily/monthly_opening_atm_pairs.parquet", False),
    "tw-options:weekly-atm": ("tw-index-options-daily", "TXO 週選開盤 ATM 衍生表", "data_tw_index_options_daily/weekly_nearest_expiry_opening_atm_pairs.parquet", False),
    "tw-options:settlement": ("tw-index-options-daily", "TXO 最後結算價", "data_tw_index_options_daily/txo_final_settlement_history.parquet", False),
    "taifex-public:normalized": ("taifex-public-history", "TAIFEX 籌碼／風險正規化表", "data_taifex_public_history/normalized/*.parquet", True),
    # These are linked archive/operational grains, not market observations.
    # Keep each table inspectable without summing documents, links and their
    # parent announcement rows into a market-data total.
    "taifex-rules:announcements": ("taifex-public-history", "期交所歷史公告索引（非數值規則）", "data_taifex_public_history/rules/normalized/announcements.parquet", False),
    "taifex-rules:documents": ("taifex-public-history", "期交所公告與附件下載清冊", "data_taifex_public_history/rules/normalized/documents.parquet", False),
    "taifex-rules:document-links": ("taifex-public-history", "期交所公告與附件關聯（不可加總）", "data_taifex_public_history/rules/normalized/document_links.parquet", False),
    "taifex-ticks:tx": ("tw-index-derivatives-ticks", "台指期逐筆成交", "data_tw_index_derivatives_ticks/tx/trading_date=*/transactions.parquet", True),
    "taifex-ticks:txo": ("tw-index-derivatives-ticks", "台指選逐筆成交", "data_tw_index_derivatives_ticks/txo/trading_date=*/transactions.parquet", True),
    "cftc:legacy": ("cftc-legacy-pre2000", "CFTC 2000 年前 Legacy 合併主表", "data_cftc_legacy/normalized/legacy_pre2000.parquet", True),
    "cftc:futures-only": ("cftc-legacy-pre2000", "CFTC 僅期貨視圖", "data_cftc_legacy/normalized/legacy_futures_only_pre2000.parquet", False),
    "cftc:combined": ("cftc-legacy-pre2000", "CFTC 期貨加選擇權視圖", "data_cftc_legacy/normalized/legacy_futures_and_options_combined_pre2000.parquet", False),
    "free-public:observations": ("free-public-context", "免費公開資料觀測主表", "data_free_public/observations.parquet", True),
    "fred:observations": ("fred-crypto-macro", "FRED 發布版本觀測表", "data_fred_crypto_macro/observations.parquet", True),
    "dune:cex-flows": ("dune-crypto", "Dune 交易所資金流", "data_dune_crypto/normalized/cex_labeled_flows/year=*/*.parquet", True),
    "dune:dex-activity": ("dune-crypto", "Dune DEX 活動", "data_dune_crypto/normalized/dex_asset_activity/year=*/*.parquet", True),
    "dune:stablecoin": ("dune-crypto", "Dune 穩定幣發行／銷毀", "data_dune_crypto/normalized/stablecoin_mint_burn/year=*/*.parquet", True),
    "etf:issuer-metrics": ("crypto-etf-history", "ETF 發行商每日指標", "data_crypto_etf/normalized/issuer_daily_fund_metrics.parquet", True),
    "etf:issuer-holdings": ("crypto-etf-history", "ETF 發行商持股快照", "data_crypto_etf/normalized/issuer_holdings_snapshots.parquet", True),
    "etf:issuer-reserves": ("crypto-etf-history", "ETF 發行商儲備快照", "data_crypto_etf/normalized/issuer_reserve_snapshots.parquet", True),
    "etf:sec-filings": ("crypto-etf-history", "SEC 申報紀錄", "data_crypto_etf/normalized/sec/*/filings.parquet", True),
    "etf:sec-companyfacts": ("crypto-etf-history", "SEC 公司財報事實", "data_crypto_etf/normalized/sec/*/companyfacts.parquet", True),
    "crypto-public:normalized": ("crypto-historical-public", "加密歷史公開資料正規化表", "data_crypto_historical_public/normalized/*.parquet", True),
    "crypto-public:mixed-research-features": ("crypto-historical-public", "跨交易所與公開資料研究表（非單交易所訓練輸入）", "data_bybit/public_features/bybit_crypto_public_daily.parquet", False),
    "binance-archive:lifecycle": ("binance-public-archive", "Binance 合約生命週期", "data_binance_archive/instrument_lifecycle.parquet", True),
    "pepperstone:forex": ("forex-pepperstone", "Pepperstone 外匯行情", "data_peperstone/fores/*_features.parquet", True),
    "pepperstone:crypto": ("forex-pepperstone", "Pepperstone 加密貨幣行情", "data_peperstone/crypto/*_features.parquet", True),
    "pepperstone:commodities": ("forex-pepperstone", "Pepperstone 大宗商品行情", "data_peperstone/commodites/*_features.parquet", True),
    "pepperstone:other": ("forex-pepperstone", "Pepperstone 24 小時市場行情", "data_peperstone/24hTrading/*_features.parquet", True),
}


def _read_json(path: Path, *, compact_schemas=False, immutable_stats=False) -> Any:
    try:
        if path.name == "record_inventory_cache.json":
            # This canonical build treats cached footer values as read-only;
            # identical v3 stats can share their decoded vectors in this frame.
            return read_record_cache(path, share_stats=True, compact_schemas=compact_schemas,
                                     immutable_stats=immutable_stats)
        return private_json.loads(path.read_bytes())
    except (OSError, ValueError, UnicodeError, sqlite3.Error):
        return None


def _file_identity(stat: os.stat_result) -> list[int]:
    """Bind new footer observations to the file, not just size and mtime.

    Old cache entries lack this optional identity and retain their prior
    behavior until they are refreshed; do not make a schema migration turn
    the public inventory into a false complete/empty result.
    """

    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns]


def _cache_signature(path: Path, *, trusted_index: bool = False) -> list[int] | None:
    try:
        metadata = path.lstat()
    except OSError:
        return None
    if not stat.S_ISREG(metadata.st_mode):
        return None
    if trusted_index and (metadata.st_uid != os.getuid() or metadata.st_mode & 0o022):
        return None
    if path.name == "record_inventory_cache.json":
        try:
            target = cache_file(path)
            if target != path:
                metadata = target.lstat()
                if not stat.S_ISREG(metadata.st_mode):
                    return None
                if metadata.st_uid != os.getuid() or metadata.st_mode & 0o022:
                    return None
        except (OSError, ValueError, UnicodeError):
            return None
    return _file_identity(metadata)


def _selection_fingerprint(
    selected: Mapping[str, list[Path]],
    *, cache: Mapping[str, Any] | None = None,
) -> str | None:
    """Bind each dataset's exact path membership and five-part file identity."""

    digest = hashlib.blake2b(digest_size=16)
    pack_identity = struct.Struct("<QQQQQ").pack
    for dataset, paths in sorted(selected.items()):
        digest.update(b"D" + dataset.encode("utf-8") + b"\0")
        for path in paths:
            if cache is None:
                try:
                    identity = _source_file_identity(path, _observed_stat(path))
                except OSError:
                    return None
            else:
                entry = cache.get(str(path))
                identity = entry.get("file_identity") if isinstance(entry, _RUNTIME_MAPPING_TYPES) else None
                if not _valid_source_identity(identity):
                    return None
            try:
                if not _valid_source_identity(identity):
                    return None
                digest.update(b"F" + os.fsencode(path) + b"\0")
                digest.update(pack_identity(*identity[:5]))
                if len(identity) > 5:
                    digest.update(b"P" + identity[5].encode())
            except (OverflowError, TypeError, ValueError, struct.error):
                return None
    return digest.hexdigest()


def _dataset_memberships(selected: Mapping[str, list[Path]]) -> dict[str, str]:
    """Order-sensitive membership of each dataset, including empty datasets."""

    memberships = {}
    for dataset, paths in selected.items():
        digest = hashlib.blake2b(digest_size=16)
        digest.update(b"D" + dataset.encode("utf-8") + b"\0")
        for path in paths:
            digest.update(b"F" + os.fsencode(path) + b"\0")
        memberships[dataset] = digest.hexdigest()
    return memberships


def _membership_root(memberships: Mapping[str, str]) -> str:
    digest = hashlib.blake2b(digest_size=16)
    digest.update(b"dataset-membership-v1\0")
    for dataset, fingerprint in sorted(memberships.items()):
        digest.update(b"D" + dataset.encode("utf-8") + b"\0")
        digest.update(b"M" + fingerprint.encode("ascii") + b"\0")
    return digest.hexdigest()


def _membership_fingerprint(selected: Mapping[str, list[Path]]) -> str:
    """Bind the per-dataset tree, not only the union of physical file paths."""

    return _membership_root(_dataset_memberships(selected))


def _bound_dataset_memberships(payload: Mapping[str, Any]) -> Mapping[str, str] | None:
    members = payload.get("dataset_memberships")
    version = payload.get("dataset_membership_version")
    if (
        type(version) is not int or version != DATASET_MEMBERSHIP_VERSION
        or not isinstance(members, _RUNTIME_MAPPING_TYPES)
        or any(not isinstance(key, str) or not isinstance(value, str)
               or re.fullmatch(r"[0-9a-f]{32}", value) is None
               for key, value in members.items())
    ):
        return None
    return members if _membership_root(members) == payload.get("selection_membership") else None


def inventory_dataset_delta(
    before: Mapping[str, Any], after: Mapping[str, Any],
    selected: Mapping[str, list[Path]],
    *, memberships: Mapping[str, str] | None = None, details: dict[str, Any] | None = None,
) -> set[str] | None:
    """Find affected and retired datasets; this is NOT a freshness exemption.

    Versioned membership trees let additions/removals and reassignment be
    narrowed without guessing the old owner from today's paths. Missing or
    corrupt bindings require full reconstruction. Callers must still recheck
    source identities and validate their output generation before row reuse.
    """

    if any(type(payload.get("version")) is not int
           or payload.get("version") != INVENTORY_VERSION for payload in (before, after)):
        return None
    states = []
    for payload in (before, after):
        members = _bound_dataset_memberships(payload)
        files, schemas, datasets = (payload.get(name) for name in ("files", "schemas", "datasets"))
        if (
            members is None
            or not isinstance(files, _RUNTIME_MAPPING_TYPES) or not isinstance(schemas, _RUNTIME_MAPPING_TYPES)
            or not isinstance(datasets, _RUNTIME_MAPPING_TYPES)
            or any(not isinstance(key, str) for key in files)
            or any(not isinstance(value, _RUNTIME_MAPPING_TYPES) for value in files.values())
            or any(not isinstance(datasets.get(key), _RUNTIME_MAPPING_TYPES) for key in members)
        ):
            return None
        states.append((members, files, schemas, datasets))
    old_members, old_files, old_schemas, old_datasets = states[0]
    new_members, new_files, new_schemas, new_datasets = states[1]
    observed_members = memberships if memberships is not None else _dataset_memberships(selected)
    if new_members != observed_members:
        return None
    changed_schemas = {
        key for key in old_schemas.keys() | new_schemas.keys()
        if old_schemas.get(key) != new_schemas.get(key)
    }
    changed_paths = set()
    for key in old_files.keys() | new_files.keys():
        old, new = old_files.get(key, {}), new_files.get(key, {})
        if (old.get("stats"), old.get("error"), old.get("file_identity")) != (
            new.get("stats"), new.get("error"), new.get("file_identity"),
        ):
            changed_paths.add(key)
        for entry in (old, new):
            info = entry.get("stats")
            if isinstance(info, _RUNTIME_MAPPING_TYPES):
                schema_id = info.get("schema_id")
                if not isinstance(schema_id, str):
                    return None
                if schema_id in changed_schemas:
                    changed_paths.add(key)
    changed = set(old_members.keys() - new_members.keys())
    # datasets also contains non-owning rollups (group:* and yahoo:equities).
    # Only physical selected datasets own feature rows; never double-count them.
    for dataset, paths in selected.items():
        if (
            old_members.get(dataset) != new_members[dataset]
            or old_datasets.get(dataset) != new_datasets[dataset]
            or any(str(path) in changed_paths for path in paths)
        ):
            changed.add(dataset)
    if details is not None:
        details["changed_paths"] = frozenset(changed_paths)
    return changed


def _quick_index_path(cache_path: Path) -> Path:
    return cache_path.with_name("record_inventory_fast_index.json")


def _quick_index_checksum(payload: Mapping[str, Any]) -> str:
    body = {key: value for key, value in payload.items() if key != "checksum"}
    return hashlib.sha256(
        json.dumps(
            body, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()


def _read_quick_index(
    root: Path, cache_path: Path, *, snapshot: InventorySnapshot | None,
    discovered_on_miss: list[dict[str, list[Path]]] | None = None,
    observation: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    probe = observation if observation is not None else {}
    probe.update({"schema_version": 1, "policy": "unknown", "hints_checked": 0,
                  "full_signature_probe": False, "outcome": "index_unavailable"})
    index_path = _quick_index_path(cache_path)
    index_signature = _cache_signature(index_path, trusted_index=True)
    cache_signature = _cache_signature(cache_path)
    if index_signature is None or cache_signature is None:
        return None
    stage_started = time.perf_counter()
    payload = _read_json(index_path)
    cache_decode_ms = round((time.perf_counter() - stage_started) * 1_000, 3)
    if (
        _cache_signature(index_path, trusted_index=True) != index_signature
        or not isinstance(payload, _RUNTIME_MAPPING_TYPES)
        or payload.get("version") != FAST_INDEX_VERSION
        or payload.get("inventory_version") != INVENTORY_VERSION
        or payload.get("cache_signature") != cache_signature
        or not isinstance(payload.get("datasets"), _RUNTIME_MAPPING_TYPES)
        or type(payload.get("cached_files")) is not int
        or payload.get("identity_unbound_files") != 0
        or not isinstance(payload.get("feature_revision"), str)
        or len(payload["feature_revision"]) != 32
        or not isinstance(payload.get("selection_fingerprint"), str)
        or not isinstance(payload.get("source_observation_root"), str)
        or re.fullmatch(r"[0-9a-f]{32}", payload["source_observation_root"]) is None
        or payload.get("source_observation_matches_cache") is not True
        or not isinstance(payload.get("checksum"), str)
    ):
        probe["outcome"] = "index_contract_invalid"
        return None
    policy = payload.get("preflight_policy")
    probe["policy"] = (
        policy if policy == "refreshed-priority-uniform-v1" or policy == "recent-ctime-desc-v1"
        else "unspecified_legacy" if policy is None else "unknown"
    )
    try:
        if payload["checksum"] != _quick_index_checksum(payload):
            probe["outcome"] = "index_checksum_invalid"
            return None
    except (TypeError, ValueError):
        probe["outcome"] = "index_checksum_invalid"
        return None
    frame = _SOURCE_EVENT_FRAME.get()
    if frame is not None:
        binding = source_frame_binding(frame)
        probe.update(policy="continuous-source-events-v1", full_signature_probe=False)
        if payload.get("source_event_frame") != binding:
            probe["outcome"] = "source_event_root_changed"
            if discovered_on_miss is not None:
                discovered_on_miss.append(frame.selected)
            return None
        if _cache_signature(cache_path) != cache_signature:
            probe["outcome"] = "cache_moved_during_probe"
            return None
        probe["outcome"] = "unchanged_source_event_proof"
        if snapshot is not None:
            snapshot.check_root(root)
            snapshot.payload = snapshot.previous_payload = snapshot.changed_paths = snapshot.verified_features = None
            snapshot.selected = frame.selected
            snapshot.previous_cache_signature = snapshot.cache_signature = cache_signature
            snapshot.changed_dataset_ids = frozenset()
            snapshot.unchanged_selection = {
                'fingerprint': payload['selection_fingerprint'],
                'source_observation_root': payload['source_observation_root'],
                'feature_revision': payload['feature_revision'], 'source_event_frame': binding,
            }
        return dict(datasets=dict(payload["datasets"]), refreshed_files=0, identity_rechecked_files=0,
            cached_files=payload["cached_files"], identity_unbound_files=0,
            feature_revision=payload["feature_revision"], source_observation_root=payload["source_observation_root"],
            source_observation_matches_cache=True, fast_index_hit=True, changed_dataset_ids=[],
            source_event_sequence=frame.head['sequence'],
            record_event_policy=payload.get('record_event_policy'),
            timing_ms=dict(cache_decode=cache_decode_ms, discover=0., signature_scan=0., aggregate_and_persist=0.))
    # A changed hint can only force the already-existing complete slow path.
    # Passing hints never replaces the full membership/file-identity scan.
    preflight_hints = payload.get("preflight_file_hints", [])
    if not isinstance(preflight_hints, list) or len(preflight_hints) > FAST_INDEX_PREFLIGHT_HINTS:
        probe["outcome"] = "hint_contract_invalid"
        return None
    for hint in preflight_hints:
        if (
            not isinstance(hint, list) or len(hint) != 2
            or not isinstance(hint[0], str)
            or not _valid_source_identity(hint[1])
        ):
            probe["outcome"] = "hint_contract_invalid"
            return None
        probe["hints_checked"] += 1
        try:
            hint_path = Path(hint[0])
            if _source_file_identity(hint_path, hint_path.stat()) != hint[1]:
                probe["outcome"] = "source_hint_changed"
                return None
        except (OSError, ValueError):
            probe["outcome"] = "source_hint_unavailable"
            return None
    stage_started = time.perf_counter()
    selected = _selected_files(root)
    discover_ms = round((time.perf_counter() - stage_started) * 1_000, 3)
    stage_started = time.perf_counter()
    probe["full_signature_probe"] = True
    fingerprint = _selection_fingerprint(selected)
    signature_scan_ms = round((time.perf_counter() - stage_started) * 1_000, 3)
    if fingerprint is None:
        probe["outcome"] = "full_probe_source_unavailable"
        return None
    if _cache_signature(cache_path) != cache_signature:
        probe["outcome"] = "cache_moved_during_probe"
        return None
    if fingerprint != payload["selection_fingerprint"]:
        probe["outcome"] = "full_signature_changed"
        # A source changed, but the directory membership was just discovered
        # under a validated index/cache pair. The slow path will re-stat every
        # selected file and re-read changed footers; it need not glob again.
        if discovered_on_miss is not None:
            discovered_on_miss.append(selected)
        return None
    probe["outcome"] = "unchanged_full_probe"
    if snapshot is not None:
        snapshot.check_root(root)
        snapshot.payload = None
        snapshot.previous_payload = None
        snapshot.changed_paths = None
        snapshot.verified_features = None
        snapshot.selected = selected
        snapshot.previous_cache_signature = cache_signature
        snapshot.cache_signature = cache_signature
        snapshot.changed_dataset_ids = frozenset()
        snapshot.unchanged_selection = {
            'fingerprint': fingerprint,
            'source_observation_root': payload['source_observation_root'],
            'feature_revision': payload['feature_revision'],
        }
    return {
        "datasets": dict(payload["datasets"]),
        "refreshed_files": 0,
        "identity_rechecked_files": 0,
        "cached_files": payload["cached_files"],
        "identity_unbound_files": 0,
        "feature_revision": payload["feature_revision"],
        "source_observation_root": payload["source_observation_root"],
        "source_observation_matches_cache": True,
        "fast_index_hit": True,
        "changed_dataset_ids": [],
        "timing_ms": {
            "cache_decode": cache_decode_ms,
            "discover": discover_ms,
            "signature_scan": signature_scan_ms,
            "aggregate_and_persist": 0.0,
        },
    }


def _preflight_keys(cache: Mapping[str, Any], *, recently_refreshed=(), seed: str = "") -> list[str]:
    """Hint from real refreshes, not cross-filesystem ctime; never proves freshness.

    Reserve one quarter of hints for the remaining namespace. Every passing
    hint set still takes the complete canonical source-identity probe.
    """
    limit = min(FAST_INDEX_PREFLIGHT_HINTS, len(cache))
    if not limit:
        return []
    keys = sorted(cache)
    recent = sorted({key for key in recently_refreshed if isinstance(key, str) and key in cache})
    generator = random.Random(seed)
    priority = generator.sample(recent, min(len(recent), max(1, limit * 3 // 4)))
    chosen = set(priority)
    priority.extend(generator.sample([key for key in keys if key not in chosen], limit - len(priority)))
    return priority


def _write_quick_index(
    cache_path: Path, selected: Mapping[str, list[Path]],
    cache: Mapping[str, Any], datasets: Mapping[str, Any],
    feature_revision: str, source_observation_root: str,
    *, source_observation_matches_cache: bool, recently_refreshed: list[str],
) -> None:
    # Aggregation can witness a transient disappearance or replacement after
    # the footer pass. Its partial rows must not be paired with a fingerprint
    # of the old cached identities, even if those files immediately reappear.
    if not source_observation_matches_cache:
        return
    if len(cache) != len({str(path) for paths in selected.values() for path in paths}):
        return
    fingerprint = _selection_fingerprint(selected, cache=cache)
    signature = _cache_signature(cache_path)
    if fingerprint is None or signature is None:
        return
    index_path = _quick_index_path(cache_path)
    temporary = index_path.with_name(f"{index_path.name}.tmp.{uuid4().hex}")
    payload = {
        "version": FAST_INDEX_VERSION,
        "inventory_version": INVENTORY_VERSION,
        "cache_signature": signature,
        "selection_fingerprint": fingerprint,
        "datasets": datasets,
        "cached_files": len(cache),
        "identity_unbound_files": 0,
        "feature_revision": feature_revision,
        "source_observation_root": source_observation_root,
        "source_observation_matches_cache": True,
        "source_event_frame": source_frame_binding(_SOURCE_EVENT_FRAME.get()),
        "preflight_policy": "refreshed-priority-uniform-v1",
        "preflight_file_hints": [
            [key, cache[key]["file_identity"]]
            for key in _preflight_keys(cache, recently_refreshed=recently_refreshed, seed=feature_revision)
        ],
    }
    try:
        payload["checksum"] = _quick_index_checksum(payload)
        temporary.write_text(
            json.dumps(payload, separators=(",", ":")), encoding="utf-8"
        )
        os.replace(temporary, index_path)
    except (OSError, TypeError, ValueError):
        # Optional speed index failure must not invalidate the full inventory.
        pass
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass


def _entry_matches_stat(entry: Mapping[str, Any], stat: os.stat_result, *, path=None,
                        observed_identity=None) -> bool:
    return (
        entry.get("size") == stat.st_size
        and entry.get("mtime_ns") == stat.st_mtime_ns
        and (
            "file_identity" not in entry
            or entry["file_identity"] == (
                observed_identity if observed_identity is not None
                else _source_file_identity(path, stat) if path is not None else _file_identity(stat))
        )
    )


def _identity_unbound_count(entries: Any) -> int:
    if not isinstance(entries, _RUNTIME_MAPPING_TYPES):
        return 0
    return sum(
        not isinstance(entry, _RUNTIME_MAPPING_TYPES) or "file_identity" not in entry
        for entry in entries.values()
    )


def _date_text(value: Any, *, column: str) -> str | None:
    if column == "snapshot_ts_ns" and isinstance(value, int):
        try:
            return datetime.fromtimestamp(value / 1_000_000_000, tz=UTC).isoformat()
        except (OverflowError, ValueError, OSError):
            return None
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat() if value.tzinfo else value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    if column == "report_month" and isinstance(value, str) and re.fullmatch(r"\d{4}-(?:0[1-9]|1[0-2])", value):
        return value
    if isinstance(value, str) and _DATE_PREFIX.match(value):
        stamp = value.strip().replace(" ", "T", 1)
        if "T" in stamp and (stamp.endswith("Z") or re.search(r"[+-]\d{2}:\d{2}$", stamp)):
            try:
                return datetime.fromisoformat(stamp.replace("Z", "+00:00")).astimezone(UTC).isoformat()
            except ValueError:
                return None
        return stamp
    return None


def parquet_footer_count(path: Path) -> int | None:
    """Exact row count without decoding unused schemas/null/time statistics."""
    if _is_partition_source(path):
        stats = parquet_footer_stats(path)
        return stats["count"] if stats is not None else None
    try:
        import pyarrow.parquet as pq

        return pq.read_metadata(path).num_rows
    except (OSError, ValueError, RuntimeError, ImportError):
        return None


def parquet_footer_stats(path: Path) -> dict[str, Any] | None:
    """One logical table, with every immutable member's complete byte proof."""
    if not _is_partition_source(path):
        return _legacy_parquet_footer_stats(path)
    try:
        source = _partition_snapshot(path)
        # ParquetSource authenticated every member and decoded its footer once.
        result = _parquet_metadata_stats(source.member_footers, source.schema)
        source.verify()
        return result
    except (OSError, ValueError, RuntimeError, ImportError, KeyError, TypeError):
        return None


def _legacy_parquet_footer_stats(path: Path) -> dict[str, Any] | None:
    """Return exact stored-row count and date bounds only when footer proves them."""

    try:
        import pyarrow.parquet as pq

        with pq.ParquetFile(path) as parquet:
            return _parquet_metadata_stats((parquet.metadata,), parquet.schema_arrow)
    except (OSError, ValueError, RuntimeError, ImportError):
        return None


def _parquet_metadata_stats(footers, schema) -> dict[str, Any]:
    fields = [(field.name, str(field.type)) for field in schema]
    columns = [name for name, _ in fields]
    rows = sum(footer.num_rows for footer in footers)
    groups = [footer.row_group(index) for footer in footers for index in range(footer.num_row_groups)]
    flat = all(group.num_columns == len(fields) for group in groups)
    day_column = next((name for name in _DATE_COLUMNS if name in columns), None) if flat and footers else None
    if flat and {"report_month", "instrument_type", "trading_accounts", "_dataset"}.issubset(columns) and footers:
        day_column = "report_month"
    day_index = columns.index(day_column) if day_column is not None else None
    groups_with_rows = [(group, group.num_rows) for group in groups]
    counts: list[int | None] = []
    first = last = None
    for index in range(len(fields)):
        count = 0
        complete_nulls = flat
        lows: list[str] = []
        highs: list[str] = []
        complete_bounds = True
        for group, size in groups_with_rows if flat else ():
            stats = group.column(index).statistics
            nulls = stats.null_count if stats is not None else None
            if nulls is None:
                complete_nulls = False
                if index != day_index:
                    break
            else:
                count += size - nulls
            if index == day_index and size:
                low = _date_text(stats.min, column=day_column) if stats is not None and stats.has_min_max else None
                high = _date_text(stats.max, column=day_column) if stats is not None and stats.has_min_max else None
                if low is None or high is None:
                    complete_bounds = False
                else:
                    lows.append(low)
                    highs.append(high)
        counts.append(count if complete_nulls else None)
        if index == day_index and complete_bounds and lows:
            first, last = min(lows), max(highs)
    return {
        "count": rows, "first": first, "last": last, "time_column": day_column,
        "schema_id": hashlib.sha256(json.dumps(fields, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest(),
        "fields": fields, "non_null": counts,
    }


def _selected_files(root: Path) -> dict[str, list[Path]]:
    frame = _SOURCE_EVENT_FRAME.get()
    return frame.selected if frame is not None else _enumerate_selected_files(root)


def tw_public_inventory_manifests(root: Path) -> tuple[Path, ...]:
    return (root / "data_tw_public/dataset_manifest.json",
            root / "artifacts/data_refresh/tw_public/research-platforms/latest/dataset_manifest.json",
            root / "artifacts/data_refresh/tw_public/official-research-reports/latest/dataset_manifest.json",
            *(root / "artifacts/data_refresh/tw_public/etf-filings" / stage / "dataset_manifest.json"
              for stage in ("indexes", "holdings", "issuer-holdings")))


def tw_public_inventory_names(root: Path) -> list[str]:
    names = {"dgbas_release_vintages", "cbc_fx_reserve_release_vintages",
             "cbc_money_release_vintages", "gcis_open_data_catalog", "fsc_open_data_catalog"}
    for path in tw_public_inventory_manifests(root):
        manifest = _read_json(path)
        if isinstance(manifest, list):
            names.update(row["name"] for row in manifest if isinstance(row, _RUNTIME_MAPPING_TYPES)
                         and isinstance(row.get("name"), str) and _SAFE_NAME.fullmatch(row["name"]))
    return sorted(names)


def _enumerate_selected_files(root: Path) -> dict[str, list[Path]]:
    selected: dict[str, list[Path]] = {}
    base = root / "data_tw_public"
    for name in tw_public_inventory_names(root):
        selected[f"tw-public:{name}"] = _pattern_sources(base,f'{name}.parquet')
    overnight_path = base / "supplemental/cbc_overnight_official_pages.parquet"
    selected["tw-public:cbc_overnight_official_pages"] = _pattern_sources(base,'supplemental/cbc_overnight_official_pages.parquet')
    annual_path = base / "supplemental/cbc_usdtwd_annual_pages.parquet"
    selected["tw-public:cbc_usdtwd_annual_pages"] = _pattern_sources(base,'supplemental/cbc_usdtwd_annual_pages.parquet')
    mof_dates_path = base / "supplemental/mof_macro_release_dates.parquet"
    selected["tw-public:mof_macro_release_dates"] = _pattern_sources(base,'supplemental/mof_macro_release_dates.parquet')
    trade_pdf_path = base / "supplemental/mof_trade_release_values.parquet"
    selected["tw-public:mof_trade_release_values"] = _pattern_sources(base,'supplemental/mof_trade_release_values.parquet')
    original_mof_path = base / "supplemental/mof_original_release_archive.parquet"
    selected["tw-public:mof_original_release_archive"] = _pattern_sources(base,'supplemental/mof_original_release_archive.parquet')
    provisional_path = root / "artifacts/data_quality/tw_public_provisional_macro/events.parquet"
    selected["tw-public:provisional_macro_feature_events"] = _pattern_sources(root,'artifacts/data_quality/tw_public_provisional_macro/events.parquet')
    selected["tw-public:mops_xbrl_quarterly"] = _sorted_paths(
        base.glob("mops_xbrl/normalized/*/*/*/facts.parquet")
    )
    # One canonical research file per trading date.  Do not sum the raw
    # Shioaji minute_chunks: their overlapping retry windows double-count.
    minute_root = root / "data_tw_minute/research_dataset"
    selected["group:tw-minute-train"] = (
        _sorted_paths(minute_root.glob("trade_date=*/data.parquet"))
        if minute_root.is_dir() else []
    )
    microstructure_root = root / "data_tw_microstructure/hft_dataset"
    selected["group:tw-microstructure-train"] = (
        _sorted_paths(microstructure_root.glob("trade_date=*/data.parquet"))
        if microstructure_root.is_dir() else []
    )
    for exchange in _CRYPTO_EXCHANGES:
        directory = root / f"data_{exchange}" / "1m"
        selected[f"group:{exchange}"] = _feature_paths(directory) if directory.is_dir() else []
    for asset_class in _YAHOO_CLASSES:
        directory = root / "data_yahoo" / asset_class
        selected[f"yahoo:{asset_class}"] = _feature_paths(directory) if directory.is_dir() else []
    for group, relative in (
        ("forex-frankfurter", "data_forex_frankfurter"),
        ("coinmetrics-community", "data_coinmetrics_community/assets"),
    ):
        directory = root / relative
        selected[f"group:{group}"] = (
            _feature_paths(directory)
            if directory.is_dir() else []
        )
    for family, (_, _, pattern, _) in PHYSICAL_FAMILIES.items():
        if pattern.endswith("/*_features.parquet") and pattern.count("*") == 1:
            selected[f"physical:{family}"] = _feature_paths(
                root / pattern.removesuffix("/*_features.parquet"),
                files_only=True,
            )
        else:
            selected[f"physical:{family}"] = _pattern_sources(root, pattern)
    return selected


def _aggregate(paths: list[Path], cache: Mapping[str, Any], *,
               observation: _SourceObservation | None = None, dataset: str = "",
               refresh_entry=None, feature_groups=None, feature_schemas=None) -> dict[str, Any]:
    total = len(paths)
    inspected = 0
    invalid = 0
    counts = 0
    first: list[str] = []
    last: list[str] = []
    bounds_complete = True
    time_columns: set[str] = set()
    for path in paths:
        entry = cache.get(str(path))
        if not isinstance(entry, _RUNTIME_MAPPING_TYPES):
            if observation is not None:
                observation.observe(dataset, path, None, entry=None)
            continue
        try:
            stat = _observed_stat(path)
        except OSError:
            if observation is not None:
                observation.observe(dataset, path, None, entry=entry)
            continue
        if refresh_entry is not None and not _entry_matches_stat(entry, stat, path=path):
            entry, stat = refresh_entry(path, stat, entry)
        observed_identity = observation.observe(dataset, path, stat, entry=entry) if observation is not None else None
        if entry is None or stat is None:
            continue
        if not _entry_matches_stat(entry, stat, path=path, observed_identity=observed_identity):
            continue
        if feature_groups is not None:
            info = _feature_stats(entry, feature_schemas)
            if info is not None:
                feature_groups.setdefault(info['schema_id'], []).append(info)
        if entry.get("error") == "invalid_parquet":
            invalid += 1
            continue
        if not isinstance(entry.get("stats"), _RUNTIME_MAPPING_TYPES):
            continue
        info = entry["stats"]
        if not isinstance(info.get("count"), int):
            continue
        inspected += 1
        counts += info["count"]
        if info.get("first") and info.get("last"):
            first.append(str(info["first"]))
            last.append(str(info["last"]))
            time_columns.add(str(info.get("time_column") or ""))
        elif info["count"]:
            bounds_complete = False
    exact_count = inspected == total and total > 0
    bounds_verified = exact_count and (counts == 0 or bounds_complete and bool(first))
    return {
        "count": counts if exact_count else None,
        "verified_partial_count": counts if inspected else None,
        "first": min(first) if exact_count and bounds_complete and first else None,
        "last": max(last) if exact_count and bounds_complete and last else None,
        "time_column": next(iter(time_columns)) if len(time_columns) == 1 else None,
        "bounds_state": "verified" if bounds_verified else "unavailable" if exact_count else "partial",
        "files_inspected": inspected,
        "files_total": total,
        "invalid_files": invalid,
        "state": "verified" if exact_count else "empty" if total == 0 else "invalid" if invalid else "scanning",
        "basis": "Parquet footer：實際儲存列數與時間欄位 row-group min/max；不是發布或可訓練時間。",
    }


def _combine(parts: list[dict[str, Any]]) -> dict[str, Any]:
    files_total = sum(int(part["files_total"]) for part in parts)
    files_inspected = sum(int(part["files_inspected"]) for part in parts)
    invalid_files = sum(int(part["invalid_files"]) for part in parts)
    exact = bool(parts) and all(part["count"] is not None for part in parts)
    first = [str(part["first"]) for part in parts if part["first"]]
    last = [str(part["last"]) for part in parts if part["last"]]
    columns = {str(part.get("time_column")) for part in parts if part.get("time_column")}
    same_column = len(columns) == 1 and all(part.get("time_column") for part in parts)
    # Different temporal fields or timezone conventions have only a comparable
    # calendar-date envelope.  Their precise instants must not be mixed.
    date_only = not same_column
    return {
        "count": sum(int(part["count"]) for part in parts) if exact else None,
        "verified_partial_count": (
            sum(int(part.get("verified_partial_count") or 0) for part in parts)
            if files_inspected else None
        ),
        "first": min(value[:10] for value in first) if exact and len(first) == len(parts) and date_only else min(first) if exact and len(first) == len(parts) else None,
        "last": max(value[:10] for value in last) if exact and len(last) == len(parts) and date_only else max(last) if exact and len(last) == len(parts) else None,
        "time_column": next(iter(columns)) if same_column else None,
        "bounds_precision": "date" if date_only else "source_column",
        "bounds_state": (
            "verified" if exact and len(first) == len(parts)
            else "unavailable" if exact else "partial"
        ),
        "files_inspected": files_inspected,
        "files_total": files_total,
        "invalid_files": invalid_files,
        "state": "verified" if exact else "invalid" if invalid_files else "scanning" if files_total else "empty",
        "basis": "各子資料集 Parquet footer 合計；不同市場或資料集的列數不代表唯一交易事件。",
    }


def _read_footer_entry(path, source_stat, schemas, refreshed_schemas):
    """Bind fresh footer values to the same five-part source identity."""
    source_identity = _source_file_identity(path, source_stat)
    stats = parquet_footer_stats(path)
    try:
        after_stat = path.stat()
    except OSError:
        return None, None
    if source_identity != _source_file_identity(path, after_stat):
        return None, None
    if stats is None:
        return {"size": source_stat.st_size, "mtime_ns": source_stat.st_mtime_ns,
                "file_identity": source_identity, "error": "invalid_parquet"}, after_stat
    fields = stats.pop("fields")
    schema_id = stats["schema_id"]
    if schema_id not in refreshed_schemas:
        normalized = [list(field) for field in fields]
        previous_schema = schemas.get(schema_id)
        refreshed_schemas[schema_id] = previous_schema if previous_schema == normalized else normalized
    schemas[schema_id] = refreshed_schemas[schema_id]
    return {"size": source_stat.st_size, "mtime_ns": source_stat.st_mtime_ns,
            "file_identity": source_identity, "stats": stats}, after_stat


def _record_rollups(output):
    tw_parts=[v for k,v in output.items() if k.startswith('tw-public:') and k!='tw-public:mops_xbrl_quarterly']
    output['group:tw-public']=_combine(tw_parts)
    output['group:yahoo-market']=_combine([output[f'yahoo:{asset}'] for asset in _YAHOO_CLASSES])
    output['yahoo:equities']=_combine([output['yahoo:tw_stocks'],output['yahoo:us_stocks']])
    by_group={}
    for family,(group,_,_,primary) in PHYSICAL_FAMILIES.items():
        if primary:by_group.setdefault(group,[]).append(output[f'physical:{family}'])
    for group,parts in by_group.items():
        present=[p for p in parts if p['files_total']];missing=len(parts)-len(present)
        output[f'group:{group}']=_combine(present)
        output[f'group:{group}']['missing_families']=missing
        output[f'group:{group}']['basis']=(
            '僅合計清冊明列的主表 Parquet 儲存列；衍生視圖另列，不重複加總。不同表的列數不是唯一市場事件，亦非 PIT 可用性。'
            +(f' {missing} 項預期主表尚無實存檔案。' if missing else ''))


def _build_record_inventory_unlocked(
    repo_root: Path, *, refresh: bool = False, max_refresh_files: int = DEFAULT_REFRESH_FILES,
    snapshot: InventorySnapshot | None = None,
    fast_index_miss: bool = False,
    preselected: dict[str, list[Path]] | None = None,
    quick_index_probe_ms: float = 0.0,
    incremental_store: bool = False,
    incremental_metadata: bool = False,
    incremental_stats: bool = False,
    incremental_schemas: bool = False,
    capture_features: bool = False,
) -> dict[str, Any]:
    """Read inventory; optionally refresh at most ``max_refresh_files`` footers."""

    root = Path(repo_root)
    cache_path = root / "artifacts/live/data_monitor/record_inventory_cache.json"
    stage_start = time.perf_counter()
    if snapshot is not None:
        snapshot.check_root(root)
    previous_cache_signature = _cache_signature(cache_path)
    payload = _read_json(cache_path, compact_schemas=True, immutable_stats=refresh)
    if _cache_signature(cache_path) != previous_cache_signature:
        previous_cache_signature = None
    cache_decode_ms = round((time.perf_counter() - stage_start) * 1_000, 3)
    if snapshot is not None:
        snapshot.payload = payload
        snapshot.selected = None
        snapshot.previous_cache_signature = previous_cache_signature
        snapshot.cache_signature = previous_cache_signature
        snapshot.changed_dataset_ids = None
        snapshot.verified_features = None
        snapshot.unchanged_selection = None
        snapshot.previous_payload = None
        snapshot.changed_paths = None
    if not refresh and isinstance(payload, _RUNTIME_MAPPING_TYPES) and payload.get("version") == INVENTORY_VERSION:
        datasets = payload.get("datasets")
        files = payload.get("files")
        if (
            isinstance(datasets, _RUNTIME_MAPPING_TYPES)
            and isinstance(files, _RUNTIME_MAPPING_TYPES)
            and isinstance(payload.get("schemas"), _RUNTIME_MAPPING_TYPES)
        ):
            return {
                "datasets": dict(datasets),
                "refreshed_files": 0,
                "identity_rechecked_files": 0,
                "cached_files": len(files),
                "identity_unbound_files": _identity_unbound_count(files),
                "feature_revision": payload.get("feature_revision"),
                "source_observation_root": payload.get("source_observation_root"),
                "source_observation_matches_cache": payload.get("source_observation_matches_cache") is True,
                "fast_index_hit": False,
                "changed_dataset_ids": None,
                "timing_ms": {"cache_decode": cache_decode_ms},
            }
    cache: dict[str, Any] = (
        dict(payload.get("files", {}))
        # Retain identical footer semantics from the short-lived outer-v11
        # migration; restoring reader-compatible v10 must not drop observations.
        if isinstance(payload, _RUNTIME_MAPPING_TYPES) and payload.get("version") in {7, 11, INVENTORY_VERSION}
        and isinstance(payload.get("files"), _RUNTIME_MAPPING_TYPES)
        else {}
    )
    schemas: dict[str, Any] = (
        dict(payload.get("schemas", {}))
        if isinstance(payload, _RUNTIME_MAPPING_TYPES) and payload.get("version") in {11, INVENTORY_VERSION}
        and isinstance(payload.get("schemas"), _RUNTIME_MAPPING_TYPES) else {}
    )
    stage_start = time.perf_counter()
    selected = preselected if preselected is not None else _selected_files(root)
    dataset_memberships = _dataset_memberships(selected)
    membership_fingerprint = _membership_root(dataset_memberships)
    if snapshot is not None:
        snapshot.selected = selected
    all_paths = {str(path): path for paths in selected.values() for path in paths}
    discover_ms = round((time.perf_counter() - stage_start) * 1_000, 3)
    stage_start = time.perf_counter()
    refreshed = 0
    recently_refreshed: list[str] = []
    identity_rechecked = 0
    unavailable_during_refresh = False
    all_entries_unchanged = True
    previous_files = payload.get("files", {}) if isinstance(payload, _RUNTIME_MAPPING_TYPES) else {}
    refreshed_schemas: dict[str, list[list[str]]] = {}
    feature_inputs_changed = (
        not isinstance(payload, _RUNTIME_MAPPING_TYPES)
        or payload.get("version") != INVENTORY_VERSION
        or not isinstance(previous_files, _RUNTIME_MAPPING_TYPES)
        or previous_files.keys() != all_paths.keys()
        or payload.get("selection_membership") != membership_fingerprint
    )
    if refresh:
        for key, path in all_paths.items():
            try:
                stat = _observed_stat(path)
            except OSError:
                unavailable_during_refresh = True
                all_entries_unchanged = False
                continue
            entry = cache.get(key)
            entry_current = (
                isinstance(entry, _RUNTIME_MAPPING_TYPES)
                and _entry_matches_stat(entry, stat, path=path)
                and (isinstance(entry.get("stats"), _RUNTIME_MAPPING_TYPES) or entry.get("error") == "invalid_parquet")
                and (entry.get("error") == "invalid_parquet" or (
                        entry["stats"].get("schema_id") in schemas
                        and isinstance(entry["stats"].get("non_null"), _COUNT_VECTOR_TYPE)
                ))
                and not (
                    "/data_tw_microstructure/hft_dataset/" in key
                    and isinstance(entry.get("stats"), _RUNTIME_MAPPING_TYPES)
                    and entry["stats"].get("time_column") != "snapshot_ts_ns"
                )
            )
            if entry_current and "file_identity" in entry:
                continue
            identity_only = entry_current and "file_identity" not in entry
            if identity_only:
                if identity_rechecked >= min(DEFAULT_IDENTITY_REFRESH_FILES, max_refresh_files):
                    continue
                identity_rechecked += 1
            else:
                if refreshed >= max_refresh_files:
                    all_entries_unchanged = False
                    break
                refreshed += 1
            all_entries_unchanged = False
            updated, _ = _read_footer_entry(path, stat, schemas, refreshed_schemas)
            if updated is None:
                # The footer may belong to an old inode or an in-flight write.
                # Keep this file unverified and retry the next supervised run.
                unavailable_during_refresh = True
                cache.pop(key, None)
                feature_inputs_changed = True
                continue
            if not isinstance(entry, _RUNTIME_MAPPING_TYPES) or (
                entry.get("stats"), entry.get("error")
            ) != (updated.get("stats"), updated.get("error")):
                feature_inputs_changed = True
            cache[key] = updated
            if not identity_only:
                recently_refreshed.append(key)
        # Only reuse cached aggregates if every selected path checked so far
        # had an unchanged signature, no path was unavailable, and membership
        # is identical. A changed file can exhaust a zero footer budget and
        # break the loop before all paths are checked; it must not retain a
        # previously verified aggregate.
        if (
            refreshed == 0
            and all_entries_unchanged
            and not unavailable_during_refresh
            and cache.keys() == all_paths.keys()
            and isinstance(payload, _RUNTIME_MAPPING_TYPES)
            and payload.get("version") == INVENTORY_VERSION
            and isinstance(payload.get("datasets"), _RUNTIME_MAPPING_TYPES)
            and isinstance(payload.get("feature_revision"), str)
            and len(payload["feature_revision"]) == 32
            and payload.get("selection_membership") == membership_fingerprint
            and _bound_dataset_memberships(payload) == dataset_memberships
            and isinstance(payload.get("source_observation_root"), str)
            and re.fullmatch(r"[0-9a-f]{32}", payload["source_observation_root"]) is not None
            and payload.get("source_observation_matches_cache") is True
            and (not fast_index_miss or _identity_unbound_count(cache) > 0)
        ):
            if snapshot is not None:
                snapshot.changed_dataset_ids = frozenset()
            return {
                "datasets": dict(payload["datasets"]),
                "refreshed_files": 0,
                "identity_rechecked_files": 0,
                "cached_files": len(cache),
                "identity_unbound_files": _identity_unbound_count(cache),
                "feature_revision": payload.get("feature_revision"),
                "source_observation_root": payload.get("source_observation_root"),
                "source_observation_matches_cache": True,
                "fast_index_hit": False,
                "changed_dataset_ids": [],
                "timing_ms": {
                    "quick_index_probe": quick_index_probe_ms,
                    "cache_decode": cache_decode_ms,
                    "discover": discover_ms,
                    "signature_scan": round((time.perf_counter() - stage_start) * 1_000, 3),
                },
            }
        cache = {key: value for key, value in cache.items() if key in all_paths}
        referenced_schemas = {
            value["stats"]["schema_id"] for value in cache.values()
            if isinstance(value, _RUNTIME_MAPPING_TYPES) and isinstance(value.get("stats"), _RUNTIME_MAPPING_TYPES)
            and value["stats"].get("schema_id") in schemas
        }
        schemas = {key: value for key, value in schemas.items() if key in referenced_schemas}
    signature_scan_ms = round((time.perf_counter() - stage_start) * 1_000, 3)
    stage_start = time.perf_counter()
    observation = _SourceObservation()
    feature_datasets = []
    feature_verification_ms = 0.0
    aggregated_paths: set[str] = set()
    def reconcile_entry(path, source_stat, entry):
        nonlocal refreshed, feature_inputs_changed, unavailable_during_refresh
        key = str(path)
        # One physical file may belong to multiple owners. Once an owner has
        # consumed it, a later alias cannot replace that frame's cached entry
        # and leave the earlier aggregate bound to a different footer.
        if refreshed >= max_refresh_files or key in aggregated_paths:
            return entry, source_stat
        refreshed += 1
        updated, after_stat = _read_footer_entry(path, source_stat, schemas, refreshed_schemas)
        feature_inputs_changed = True
        if updated is None:
            unavailable_during_refresh = True
            cache.pop(key, None)
        else:
            cache[key] = updated
            if key not in recently_refreshed:
                recently_refreshed.append(key)
        return updated, after_stat
    output = {}
    for name, paths in selected.items():
        groups = {} if capture_features and snapshot is not None else None
        verified_at = time.perf_counter()
        observation.start(name)
        output[name] = _aggregate(paths, cache, observation=observation, dataset=name,
                                  refresh_entry=reconcile_entry if capture_features and refresh else None,
                                  feature_groups=groups, feature_schemas=schemas)
        if groups is not None:
            # The record pass already bound each accepted footer to an actual
            # file identity. Capture those same immutable inputs, rather than
            # observing mutable files again and starving publication forever.
            feature_datasets.append(FeatureDataset(name,len(paths),sum(map(len,groups.values())),
                observation.dataset_root(name),groups,schemas,output[name]))
            feature_verification_ms += (time.perf_counter() - verified_at) * 1_000
        aggregated_paths.update(str(path) for path in paths)
    event_frame = _SOURCE_EVENT_FRAME.get()
    feature_verified_at_utc = (datetime.fromtimestamp(event_frame.head['observed_at_ns'] / 1e9, UTC).isoformat()
                              if feature_datasets and event_frame is not None else
                              datetime.now(UTC).isoformat() if feature_datasets else None)
    source_observation_root = observation.root()
    if not recently_refreshed and isinstance(payload, _RUNTIME_MAPPING_TYPES):
        previous_recent = payload.get("recently_refreshed_files")
        if isinstance(previous_recent, list):
            recently_refreshed = [key for key in previous_recent if isinstance(key, str) and key in cache]
    tw_parts = [value for key, value in output.items()
                if key.startswith("tw-public:") and key != "tw-public:mops_xbrl_quarterly"]
    output["group:tw-public"] = _combine(tw_parts)
    yahoo_parts = [output[f"yahoo:{asset_class}"] for asset_class in _YAHOO_CLASSES]
    output["group:yahoo-market"] = _combine(yahoo_parts)
    output["yahoo:equities"] = _combine(
        [output["yahoo:tw_stocks"], output["yahoo:us_stocks"]]
    )
    primary_by_group: dict[str, list[dict[str, Any]]] = {}
    for family, (group, _, _, primary) in PHYSICAL_FAMILIES.items():
        if primary:
            primary_by_group.setdefault(group, []).append(output[f"physical:{family}"])
    for group, parts in primary_by_group.items():
        present_parts = [part for part in parts if part["files_total"]]
        missing_families = len(parts) - len(present_parts)
        output[f"group:{group}"] = _combine(present_parts)
        output[f"group:{group}"]["missing_families"] = missing_families
        output[f"group:{group}"]["basis"] = (
            "僅合計清冊明列的主表 Parquet 儲存列；衍生視圖另列，"
            "不重複加總。不同表的列數不是唯一市場事件，亦非 PIT 可用性。"
            + (f" {missing_families} 項預期主表尚無實存檔案。" if missing_families else "")
        )
    if not isinstance(payload, _RUNTIME_MAPPING_TYPES) or output != payload.get("datasets"):
        feature_inputs_changed = True
    if not isinstance(payload, _RUNTIME_MAPPING_TYPES) or source_observation_root != payload.get("source_observation_root"):
        feature_inputs_changed = True
    current_payload = {
        "version": INVENTORY_VERSION, "files": cache, "schemas": schemas,
        "datasets": output, "selection_membership": membership_fingerprint,
        "dataset_membership_version": DATASET_MEMBERSHIP_VERSION,
        "dataset_memberships": dataset_memberships,
        "source_observation_root": source_observation_root,
        "source_observation_matches_cache": observation.matches_cache,
        "recently_refreshed_files": recently_refreshed,
    }
    delta_details: dict[str, Any] = {}
    delta = (
        inventory_dataset_delta(payload, current_payload, selected, memberships=dataset_memberships,
                                details=delta_details)
        if isinstance(payload, _RUNTIME_MAPPING_TYPES) else None
    )
    changed_dataset_ids = sorted(delta) if delta is not None else None
    previous_revision = payload.get("feature_revision") if isinstance(payload, _RUNTIME_MAPPING_TYPES) else None
    feature_revision = (
        previous_revision
        if not feature_inputs_changed and isinstance(previous_revision, str)
        and len(previous_revision) == 32
        else uuid4().hex
    )
    if feature_revision != previous_revision and changed_dataset_ids == []:
        # A revision can also change because of an invalid prior revision or
        # cache contract. Do not advertise an empty safe delta in that case.
        changed_dataset_ids = None
    current_payload["feature_revision"] = feature_revision
    cache_encoding_observation = None
    cache_encode_ms = cache_write_ms = 0.0
    cache_payload_reused = False
    if refresh:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        # A missing/stale optional index can force the complete source scan
        # even when the resulting cache has not changed. Preserve its inode
        # and bytes after that proof, repairing only the quick index. This
        # is not a TTL, a source-stat exemption or a different cache format.
        cache_payload_reused = (
            not feature_inputs_changed
            and not (incremental_store and record_store_needs_migration(
                cache_path, len(cache), partitioned_metadata=incremental_metadata, factored_stats=incremental_stats,
                interned_schemas=incremental_schemas))
            and previous_cache_signature is not None
            and current_payload == payload
            and _cache_signature(cache_path) == previous_cache_signature
        )
        if not cache_payload_reused:
            cache_encoding_observation = write_record_delta(
                cache_path, current_payload, payload,
                expected_signature=previous_cache_signature, enable=incremental_store,
                partitioned_metadata=incremental_metadata,
                factored_stats=incremental_stats,
                interned_schemas=incremental_schemas,
            )
            if cache_encoding_observation is not None:
                # Transaction publication includes encoding only changed rows;
                # the full-cache encoder is not executed on this backend.
                cache_write_ms = cache_encoding_observation["publication_ms"]
            else:
                temporary = cache_path.with_name(f"{cache_path.name}.tmp.{uuid4().hex}")
                try:
                    cache_encoding_observation = {}
                    encode_started = time.perf_counter()
                    encoded = encode_record_cache(current_payload, observation=cache_encoding_observation)
                    cache_encode_ms = round((time.perf_counter() - encode_started) * 1_000, 3)
                    write_started = time.perf_counter()
                    temporary.write_bytes(encoded)
                    del encoded
                    os.replace(temporary, cache_path)
                    cache_write_ms = round((time.perf_counter() - write_started) * 1_000, 3)
                finally:
                    temporary.unlink(missing_ok=True)
        _write_quick_index(
            cache_path, selected, cache, output, feature_revision, source_observation_root,
            source_observation_matches_cache=observation.matches_cache,
            recently_refreshed=recently_refreshed,
        )
    if snapshot is not None:
        snapshot.payload = current_payload
        snapshot.cache_signature = _cache_signature(cache_path) if refresh else None
        snapshot.changed_dataset_ids = (
            frozenset(changed_dataset_ids) if changed_dataset_ids is not None else None
        )
        if capture_features and delta is not None and previous_cache_signature is not None:
            snapshot.previous_payload = payload
            snapshot.changed_paths = delta_details["changed_paths"]
        if feature_datasets and observation.matches_cache:
            snapshot.verified_features = _VerifiedFeatures(
                current_payload, selected, snapshot.cache_signature, feature_revision,
                source_observation_root, True, tuple(feature_datasets),
                feature_verified_at_utc, round(feature_verification_ms, 3),
            )
    return {
        "datasets": output,
        "refreshed_files": refreshed,
        "identity_rechecked_files": identity_rechecked,
        "cached_files": len(cache),
        "identity_unbound_files": _identity_unbound_count(cache),
        "feature_revision": feature_revision,
        "source_observation_root": source_observation_root,
        "source_observation_matches_cache": observation.matches_cache,
        "fast_index_hit": False,
        "changed_dataset_ids": changed_dataset_ids,
        "cache_payload_reused": cache_payload_reused,
        "cache_encoding_observation": cache_encoding_observation,
        "timing_ms": {
            "quick_index_probe": quick_index_probe_ms,
            "cache_decode": cache_decode_ms,
            "discover": discover_ms,
            "signature_scan": signature_scan_ms,
            "aggregate_and_persist": round((time.perf_counter() - stage_start) * 1_000, 3),
            "cache_encode": cache_encode_ms,
            "cache_write": cache_write_ms,
        },
    }


def _runtime_validation_observation(result: dict[str, Any]) -> dict[str, Any]:
    """Report actual guards in this process; not a cache freshness verdict."""
    result["mapping_validation_types"] = [value.__name__ for value in _RUNTIME_MAPPING_TYPES]
    return result


def build_record_inventory(
    repo_root: Path, *, refresh: bool = False, max_refresh_files: int = DEFAULT_REFRESH_FILES,
    snapshot: InventorySnapshot | None = None,
    incremental_store: bool = False,
    incremental_metadata: bool = False,
    incremental_stats: bool = False,
    incremental_schemas: bool = False,
    capture_features: bool = False,
    incremental_headers: bool = False,
    observer_deadline_seconds: float | None = None,
    max_footer_refresh_seconds: float | None = None,
) -> dict[str, Any]:
    frame = snapshot.source_frame if snapshot is not None else None
    if snapshot is not None:snapshot.incremental_headers=incremental_headers
    socket_path = os.environ.get("STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET")
    owned_frame = False
    if refresh and socket_path:
        from stockagent.live.source_event_index import SourceFrame, SourceProofUnavailable, SourceSnapshotTimeout
        if frame is not None:
            frame.close()
        try:
            if observer_deadline_seconds is None:
                frame = SourceFrame.live(repo_root, socket_path)
            else:
                frame = SourceFrame.live(repo_root, socket_path, deadline_seconds=observer_deadline_seconds)
        except SourceSnapshotTimeout as exc:
            raise SourceProofUnavailable(str(exc)) from exc
        except OSError as exc:
            if observer_deadline_seconds is None:
                raise
            raise SourceProofUnavailable("source observer socket unavailable within the snapshot budget") from exc
        if snapshot is not None:
            snapshot.source_frame = frame
        else:
            owned_frame = True
    try:
        with source_frame_scope(frame), _partition_snapshot_scope():
            return _build_record_inventory(repo_root, refresh=refresh,
                                       max_refresh_files=max_refresh_files, snapshot=snapshot,
                                       incremental_store=incremental_store, incremental_metadata=incremental_metadata,
                                       incremental_stats=incremental_stats, incremental_schemas=incremental_schemas,
                                       capture_features=capture_features,incremental_headers=incremental_headers,
                                       max_footer_refresh_seconds=max_footer_refresh_seconds)
    finally:
        if owned_frame:
            frame.close()


def _build_record_inventory(repo_root, *, refresh, max_refresh_files, snapshot, incremental_store=False,
                            incremental_metadata=False, incremental_stats=False, incremental_schemas=False,
                            capture_features=False,incremental_headers=False,max_footer_refresh_seconds=None):
    """Read the inventory, serializing refreshes across snapshot processes."""

    if not refresh:
        return _runtime_validation_observation(
            _build_record_inventory_unlocked(repo_root, refresh=False, snapshot=snapshot))
    lock_path = Path(repo_root) / "artifacts/live/data_monitor/record_inventory_cache.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+b") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            discovered_on_miss: list[dict[str, list[Path]]] = []
            preflight_observation: dict[str, Any] = {}
            probe_started = time.perf_counter()
            quick = _read_quick_index(
                Path(repo_root),
                Path(repo_root) / "artifacts/live/data_monitor/record_inventory_cache.json",
                snapshot=snapshot,
                discovered_on_miss=discovered_on_miss,
                observation=preflight_observation,
            )
            preflight_observation["wall_ms"] = round((time.perf_counter() - probe_started) * 1_000, 3)
            if quick is not None and (not incremental_headers or quick.get('record_event_policy')):
                quick["preflight_observation"] = preflight_observation
                if not (incremental_store and record_store_needs_migration(
                        Path(repo_root) / "artifacts/live/data_monitor/record_inventory_cache.json",
                        quick["cached_files"], partitioned_metadata=incremental_metadata, factored_stats=incremental_stats,
                        interned_schemas=incremental_schemas)):
                    return _runtime_validation_observation(quick)
            if incremental_headers:
                from stockagent.live.data_monitor_record_events import build_record_events
                result=build_record_events(repo_root,snapshot=snapshot,max_refresh_files=max_refresh_files,
                                           capture_features=capture_features,
                                           max_footer_refresh_seconds=max_footer_refresh_seconds)
                result['preflight_observation']=preflight_observation
                return _runtime_validation_observation(result)
            result = _build_record_inventory_unlocked(
                repo_root, refresh=True, max_refresh_files=max_refresh_files,
                snapshot=snapshot, fast_index_miss=True,
                preselected=discovered_on_miss[0] if discovered_on_miss else None,
                quick_index_probe_ms=preflight_observation["wall_ms"],
                incremental_store=incremental_store,
                incremental_metadata=incremental_metadata,
                incremental_stats=incremental_stats,
                incremental_schemas=incremental_schemas,
                capture_features=capture_features,
            )
            result["preflight_observation"] = preflight_observation
            return _runtime_validation_observation(result)
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


@dataclass(frozen=True)
class FeatureDataset:
    """Verified inputs for one owner; aggregation is lazy, never a stat exemption."""

    dataset_id: str
    files_total: int
    valid_files: int
    source_observation_root: str
    by_schema: Mapping[str, list[Mapping[str, Any]]]
    schemas: Mapping[str, Any]
    dataset_info: Mapping[str, Any]
    record_facts_root: str | None = None

    def rows(self, *, timing_ms: dict[str, float] | None = None,
             _counts: Mapping[str, tuple[int, int]] | None = None) -> list[dict[str, Any]]:
        started = time.perf_counter()
        by_field: dict[str, dict[str, Any]] = {}
        by_schema = self.by_schema
        schemas = self.schemas
        for schema_id, members in by_schema.items():
            # A schema's field names/types and row totals are shared by all
            # members. Sum Python integers by column (no float/uint overflow).
            row_count = sum(int(info.get("count") or 0) for info in members)
            columns = (zip(schemas[schema_id], zip(*(info["non_null"] for info in members), strict=True), strict=True)
                       if _counts is None else ((pair, None) for pair in schemas[schema_id]))
            for (name, dtype), counts in columns:
                field = by_field.get(name)
                if field is None:
                    field = {
                        "types": set(), "files_with_field": 0,
                        "rows_with_field": 0, "non_null_known_files": 0,
                        "verified_non_null": 0,
                    }
                    by_field[name] = field
                field["types"].add(dtype)
                field["files_with_field"] += len(members)
                field["rows_with_field"] += row_count
                if _counts is not None:
                    continue
                # JSON cache values are normally all integers. Let the C
                # accumulator handle that common case instead of creating a
                # Python list and type-checking millions of cells each cycle.
                # Missing or malformed statistics keep the original filter.
                try:
                    known_total = sum(counts)
                except TypeError:
                    known_total = None
                if type(known_total) is int:
                    field["non_null_known_files"] += len(counts)
                    field["verified_non_null"] += known_total
                else:
                    known = [value for value in counts if isinstance(value, int)]
                    field["non_null_known_files"] += len(known)
                    field["verified_non_null"] += sum(known)
        if _counts is not None:
            for name, field in by_field.items():
                known, total = _counts.get(name, (0, 0))
                if (type(known) is not int or type(total) is not int
                        or not 0 <= known <= field["files_with_field"] or total < 0):
                    # An optional projection proof is never a data-error gate.
                    return self.rows(timing_ms=timing_ms)
                field["non_null_known_files"], field["verified_non_null"] = known, total
        aggregated_at = time.perf_counter()
        rows = self._render_rows(by_field)
        if timing_ms is not None:
            timing_ms["aggregate_fields"] = timing_ms.get("aggregate_fields", 0.0) + (aggregated_at - started) * 1_000
            timing_ms["emit_rows"] = timing_ms.get("emit_rows", 0.0) + (time.perf_counter() - aggregated_at) * 1_000
        return rows

    def _render_rows(self, by_field) -> list[dict[str, Any]]:
        """Canonical public facts for independently validated sufficient stats."""
        rows: list[dict[str, Any]] = []
        for name, field in by_field.items():
            complete = self.valid_files == self.files_total and field["non_null_known_files"] == field["files_with_field"]
            rows.append({
                "dataset_id": self.dataset_id,
                "field": name,
                "types": sorted(field["types"]),
                "files_with_field": field["files_with_field"],
                "files_total": self.files_total,
                "rows_with_field": field["rows_with_field"] if self.valid_files == self.files_total else None,
                "verified_partial_rows_with_field": field["rows_with_field"],
                "non_null_count": field["verified_non_null"] if complete else None,
                "verified_partial_non_null": field["verified_non_null"] if field["non_null_known_files"] else None,
                "non_null_known_files": field["non_null_known_files"],
                "schema_state": "verified" if self.valid_files == self.files_total else "partial",
                "dataset_first": self.dataset_info.get("first"),
                "dataset_last": self.dataset_info.get("last"),
                "dataset_bounds_state": self.dataset_info.get("bounds_state", "unavailable"),
            })
        return rows


@dataclass(frozen=True)
class _VerifiedFeatures:
    """Inputs accepted by the canonical fresh scan, before public formatting.

    This is the same finite observation as a normal FeatureInventoryScan; it
    is not a claim that a mutable source remains unchanged until publication.
    The owner's frame is read-only after record publication. A replaced frame,
    selection or cache generation cannot consume these verified inputs.
    """

    payload: Mapping[str, Any]
    selected: dict[str, list[Path]]
    cache_signature: list[int] | None
    feature_revision: str
    source_root: str
    matches_cache: bool
    datasets: tuple[FeatureDataset, ...]
    verified_at_utc: str
    verification_ms: float


def _feature_stats(entry, schemas):
    """Canonical feature acceptance, after the caller's identity proof."""
    info = entry.get('stats')
    if not isinstance(info, _RUNTIME_MAPPING_TYPES):
        return None
    fields,non_null = schemas.get(info.get('schema_id')),info.get('non_null')
    if not isinstance(fields,(list,SharedSchema)) or not isinstance(non_null,_COUNT_VECTOR_TYPE) or len(fields)!=len(non_null):
        return None
    return info


def _scan_feature_dataset(dataset, paths, cache, schemas, datasets, observation):
    by_schema: dict[str, list[Mapping[str, Any]]] = {}
    valid_files = 0
    for path in paths:
        entry = cache.get(str(path))
        if not isinstance(entry, _RUNTIME_MAPPING_TYPES):
            observation.observe(dataset, path, None, entry=None)
            continue
        try:
            source_stat = _observed_stat(path)
        except OSError:
            observation.observe(dataset, path, None, entry=entry)
            continue
        observed_identity = observation.observe(dataset, path, source_stat, entry=entry)
        if not _entry_matches_stat(entry, source_stat, path=path, observed_identity=observed_identity):
            continue
        info = _feature_stats(entry, schemas)
        if info is None:
            continue
        valid_files += 1
        by_schema.setdefault(info["schema_id"], []).append(info)
    dataset_info = datasets.get(dataset, {}) if isinstance(datasets, _RUNTIME_MAPPING_TYPES) else {}
    return FeatureDataset(dataset, len(paths), valid_files, observation.dataset_root(dataset),
                          by_schema, schemas, dataset_info if isinstance(dataset_info, _RUNTIME_MAPPING_TYPES) else {})


def feature_non_null_delta(dataset, paths, snapshot, previous_rows):
    """Update integer/null sums from the exact preceding read-only frame.

    The caller first binds the encoded prior rows to the preceding DB identity,
    ABI and source root. Prior membership must match its bound hash, including
    additions/removals; an ambiguous reassignment requires full reduction.
    Every current file is still checked by the scan.
    Schema shape, types, row totals, bounds and final rows are rebuilt fresh.
    """
    before, after, prepared = snapshot.previous_payload, snapshot.payload, snapshot.verified_features
    if (not isinstance(before, _RUNTIME_MAPPING_TYPES) or not isinstance(after, _RUNTIME_MAPPING_TYPES)
            or snapshot.changed_paths is None or prepared is None
            or prepared.payload is not after or prepared.selected is not snapshot.selected
            or prepared.cache_signature != snapshot.cache_signature
            or not any(item is dataset for item in prepared.datasets)):
        return None
    old_members, new_members = _bound_dataset_memberships(before), _bound_dataset_memberships(after)
    if old_members is None or new_members is None:
        return None
    owner = dataset.dataset_id
    current_paths = [str(path) for path in paths]
    old_files, new_files = before.get("files"), after.get("files")
    if not isinstance(old_files, _RUNTIME_MAPPING_TYPES) or not isinstance(new_files, _RUNTIME_MAPPING_TYPES):
        return None
    if old_members.get(owner) == new_members.get(owner):
        prior_paths = current_paths
    else:
        # A candidate is usable only if it reproduces the exact prior owner's
        # order-sensitive hash. Globally new/removed files are enough for the
        # common append/delete case; moves between owners remain conservative.
        prior_paths = [path for path in current_paths if path in old_files]
        def bound(candidate):
            return _dataset_memberships({owner: candidate})[owner] == old_members.get(owner)
        if not bound(prior_paths):
            prior_paths = sorted(set(prior_paths) | (old_files.keys() - new_files.keys()))
            if not bound(prior_paths):
                return None
    counts = {}
    for owner, name, known, total in previous_rows:
        if (owner != dataset.dataset_id or type(name) is not str or name in counts
                or type(known) is not int):
            return None
        if total is None and known == 0:
            total = 0
        if type(total) is not int or total < 0 or known < 0:
            return None
        counts[name] = [known, total]
    prior_set, current_set = set(prior_paths), set(current_paths)
    changed = (snapshot.changed_paths & (prior_set | current_set)) | (prior_set ^ current_set)
    for payload, sign, members in ((before, -1, prior_set), (after, 1, current_set)):
        files, schemas = payload.get("files"), payload.get("schemas")
        if not isinstance(files, _RUNTIME_MAPPING_TYPES) or not isinstance(schemas, _RUNTIME_MAPPING_TYPES):
            return None
        for path in changed & members:
            entry = files.get(path)
            info = entry.get("stats") if isinstance(entry, _RUNTIME_MAPPING_TYPES) else None
            if not isinstance(info, _RUNTIME_MAPPING_TYPES):
                continue
            fields, values = schemas.get(info.get("schema_id")), info.get("non_null")
            if not isinstance(fields, (list, SharedSchema)) or not isinstance(values, _COUNT_VECTOR_TYPE) or len(fields) != len(values):
                continue  # Same invalid-footer classification as the canonical scan.
            for (name, _dtype), value in zip(fields, values, strict=True):
                if isinstance(value, int):  # Retain legacy bool/int and missing-count semantics.
                    state = counts.setdefault(name, [0, 0])
                    state[0] += sign
                    state[1] += sign * value
    return {name: tuple(value) for name, value in counts.items()}


class FeatureInventoryScan:
    """One complete canonical identity scan with independently lazy owner rows.

    Both full and incremental publishers consume this same verification and
    integer/null accounting. A cache hit may skip ``FeatureDataset.rows``;
    it must never skip iterating the selected files.
    """

    def __init__(self, repo_root: Path, *, snapshot: InventorySnapshot | None = None,
                 timing_ms: dict[str, float] | None = None) -> None:
        started = time.perf_counter()
        root = Path(repo_root)
        self.source_frame = snapshot.source_frame if snapshot is not None else None
        if snapshot is not None:
            snapshot.check_root(root)
            if snapshot.incremental_headers and snapshot.payload is None:
                from stockagent.live.data_monitor_record_events import prepare_snapshot
                prepare_snapshot(root,snapshot)
        if snapshot is not None and snapshot.payload is not None:
            payload = snapshot.payload
        else:
            cache_path = root / "artifacts/live/data_monitor/record_inventory_cache.json"
            signature = _cache_signature(cache_path)
            payload = _read_json(cache_path, compact_schemas=True)
            if snapshot is not None and (
                signature != snapshot.cache_signature
                or signature != _cache_signature(cache_path)
            ):
                # A quick-index frame may advance before the footer JSON is
                # decoded. Its empty delta does not cover this new generation.
                snapshot.previous_cache_signature = None
                snapshot.cache_signature = None
                snapshot.changed_dataset_ids = None
                snapshot.previous_payload = None
                snapshot.changed_paths = None
        if not isinstance(payload, _RUNTIME_MAPPING_TYPES) or payload.get("version") != INVENTORY_VERSION:
            raise ValueError("waiting_inventory")
        self.cache = payload.get("files", {})
        self.schemas = payload.get("schemas", {})
        self.datasets = payload.get("datasets", {})
        if not isinstance(self.cache, _RUNTIME_MAPPING_TYPES) or not isinstance(self.schemas, _RUNTIME_MAPPING_TYPES):
            raise ValueError("invalid_inventory")
        self.selected = (snapshot.selected if snapshot is not None and snapshot.selected is not None
                         else _selected_files(root))
        self.prepared = snapshot.verified_features if snapshot is not None else None
        if self.prepared is not None and (
            self.prepared.payload is not payload or self.prepared.selected is not self.selected
            or self.prepared.cache_signature != snapshot.cache_signature
            or self.prepared.feature_revision != payload.get("feature_revision")
            or self.prepared.source_root != payload.get("source_observation_root")
            or self.prepared.matches_cache is not True
        ):
            raise SourceRevisionChanged("verified feature frame no longer matches the record generation")
        self.observation = _SourceObservation()
        self.files_with_schema = 0
        self.finished = False
        self._iterated = False
        self.timing_ms = timing_ms if timing_ms is not None else {}
        self.timing_ms.update({"prepare": (time.perf_counter() - started) * 1_000,
                              "verify_file_signatures": 0.0, "aggregate_fields": 0.0,
                              "emit_rows": 0.0})

    def __iter__(self):
        with source_frame_scope(self.source_frame), _partition_snapshot_scope():
            yield from self._iterate()

    def _iterate(self):
        if self._iterated:
            raise ValueError("feature inventory scan is single-use")
        self._iterated = True
        if self.prepared is not None:
            self.timing_ms["verify_file_signatures"] = self.prepared.verification_ms
            for dataset in self.prepared.datasets:
                self.files_with_schema += dataset.valid_files
                yield dataset
            self.finished = True
            return
        for dataset, paths in self.selected.items():
            self.observation.start(dataset)
            started = time.perf_counter()
            verified = _scan_feature_dataset(dataset, paths, self.cache, self.schemas, self.datasets, self.observation)
            self.files_with_schema += verified.valid_files
            self.timing_ms["verify_file_signatures"] += (time.perf_counter() - started) * 1_000
            yield verified
        self.finished = True

    def summary(self, *, datasets_with_schema: int) -> dict[str, Any]:
        if not self.finished:
            raise ValueError("cannot publish an incomplete feature inventory scan")
        files_total = sum(len(paths) for paths in self.selected.values())
        return {
            "version": 1,
            "datasets_total": sum(bool(paths) for paths in self.selected.values()),
            "datasets_with_schema": datasets_with_schema,
            "files_total": files_total,
            "files_with_schema": self.files_with_schema,
            "source_observation_root": self.prepared.source_root if self.prepared is not None else self.observation.root(),
            "source_observation_matches_cache": self.prepared.matches_cache if self.prepared is not None else self.observation.matches_cache,
            "state": "complete" if files_total and self.files_with_schema == files_total else "empty" if not files_total else "partial",
            "basis": "Parquet schema 與 row-group null_count；不代表歷史完整、發布時間或訓練可用性。",
        }


def build_feature_inventory(
    repo_root: Path, *, snapshot: InventorySnapshot | None = None,
    timing_ms: dict[str, float] | None = None,
) -> dict[str, Any]:
    """List every observed field using the shared canonical scan and reductions."""

    try:
        scan = FeatureInventoryScan(repo_root, snapshot=snapshot, timing_ms=timing_ms)
    except ValueError as exc:
        if str(exc) not in {"waiting_inventory", "invalid_inventory"}:
            raise
        return {"version": 1, "rows": [], "datasets_total": 0,
                "datasets_with_schema": 0, "state": str(exc)}
    started = time.perf_counter()
    rows: list[dict[str, Any]] = []
    datasets_with_schema = 0
    for dataset in scan:
        owner_rows = dataset.rows(timing_ms=scan.timing_ms)
        datasets_with_schema += bool(owner_rows)
        rows.extend(owner_rows)
    if timing_ms is not None:
        timing_ms["verify_and_aggregate"] = (time.perf_counter() - started) * 1_000
        for key in timing_ms:
            timing_ms[key] = round(timing_ms[key], 3)
    return {"rows": rows, **scan.summary(datasets_with_schema=datasets_with_schema)}


__all__ = ["FeatureDataset", "FeatureInventoryScan", "InventorySnapshot", "PHYSICAL_FAMILIES", "build_feature_inventory", "build_record_inventory", "inventory_dataset_delta", "parquet_footer_stats"]
