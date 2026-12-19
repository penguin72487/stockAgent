"""Read-only official daily prices for public views, not execution evidence.

Reuse the canonical TWSE/TPEx materialization. No network, broker session,
ledger write, or invented intraday timestamp is allowed in this projection.
"""
from __future__ import annotations

from collections import OrderedDict
from collections.abc import Mapping
from bisect import bisect_left
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta
import hashlib
import math
from pathlib import Path
import threading
from typing import Any
from urllib.parse import urlparse

from stockagent.live.public_quote_display import PROTECTED_OBSERVATIONS_KEY, TAIPEI, _session


DAILY_QUOTE_FIELD = "official_daily_quote"
DAILY_PROJECTION_CONTRACT = "official_daily_quote_v2"
_SPECS = (
    ("twse_daily_ohlcv", "TWSE", "證券代號", "TWSE", ("twse.com.tw",),
     {"open": "開盤價", "high": "最高價", "low": "最低價", "close": "收盤價"}),
    ("tpex_daily_ohlcv", "TPEX", "代號", "TPEx", ("tpex.org.tw",),
     {"open": "開盤", "high": "最高", "low": "最低", "close": "收盤"}),
)
# These are the exchange's published AFTER-CLOSE fields, not live Bid/Ask.
# Optional columns preserve older canonical schemas without dropping OHLC.
_OPTIONAL_PRICES = {
    # Dataset 11549 does not license the full-universe final Bid/Ask fields.
    # The canonical MI_INDEX file has them, but availability is not a grant.
    "TWSE": {},
    "TPEX": {"last_bid": "最後買價", "last_ask": "最後賣價", "average_price": "均價",
             "next_reference_price": "次日參考價", "next_upper_limit": "次日漲停價",
             "next_lower_limit": "次日跌停價"},
}
_OPTIONAL_MEASURES = {
    "TWSE": {"volume_shares": "成交股數", "turnover": "成交金額", "trade_count": "成交筆數"},
    "TPEX": {"volume_shares": "成交股數", "turnover": "成交金額(元)", "trade_count": "成交筆數"},
}
_SECURITY_NAME = {"TWSE": "證券名稱", "TPEX": "名稱"}


def _day(value: Any) -> str | None:
    text = str(value)
    if len(text) != 10 or text[4] != "-" or text[7] != "-":
        return None
    try:
        return date.fromisoformat(text).isoformat()
    except ValueError:
        return None


def _price(value: Any) -> float | None:
    try:
        result = float(str(value).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) and result > 0 else None


def _measure(value: Any) -> int | float | None:
    try:
        result = float(str(value).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    if not math.isfinite(result) or result < 0:
        return None
    return int(result) if result.is_integer() else result


def _closing_clock(value: Any) -> bool:
    if _session(value) is None:
        return False
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(TAIPEI)
    return parsed.hour == 13 and parsed.minute == 30


def _daily_receipt_may_exist(session: str, *, observed: datetime | None = None) -> bool:
    """Mirror the existing receipt predicate before touching a daily file.

    A publishable observation needs a receipt at or after this session's
    13:30 close and no later than now. Before that instant, no row can pass
    the predicate in ``_load_sessions``. This is not an inference about
    trading, nor a replacement for any intraday quote or executable price.
    """
    day = _day(session)
    if day is None:
        return False
    now = observed or datetime.now(TAIPEI)
    if now.tzinfo is None:
        raise ValueError("daily quote observation time must be timezone-aware")
    return datetime.combine(date.fromisoformat(day), time(13, 30), tzinfo=TAIPEI) <= now


def _projected_daily_quote_rows(
    path: Path, *, columns: list[str], sessions: set[str],
    symbol_column: str, symbols: set[str] | None,
) -> list[dict[str, Any]]:
    """Push both predicates and columns into the maintained lazy reader.

    Do not decode wide historical source receipts for rows outside this public
    response. No sorting, aggregation, type coercion or value repair is done.
    """
    import polars as pl

    predicate = pl.col("date").is_in(sorted(sessions))
    if symbols is not None:
        predicate &= pl.col(symbol_column).is_in(sorted(symbols))
    return (pl.scan_parquet(path).filter(predicate).select(columns)
            .collect().to_dicts())


def _date_row_group_bounds(metadata) -> list[tuple[str, str]] | None:
    """Only trust a complete ISO-date envelope; unknown statistics never prune."""
    try:
        column = metadata.schema.names.index("date")
        bounds = []
        for idx in range(metadata.num_row_groups):
            group = metadata.row_group(idx)
            if not group.num_rows:
                continue
            stats = group.column(column).statistics
            if stats is None or not stats.has_min_max:
                return None
            low, high = _day(stats.min), _day(stats.max)
            if low is None or high is None or low > high:
                return None
            bounds.append((low, high))
        return bounds
    except (IndexError, ValueError, TypeError):
        return None


def read_verified_date_projection(source, *, start: str, end: str, columns: list[str],
                                  symbol_column: str | None = None, symbols: set[str] | None = None,
                                  prefiltered_symbol: bool = False, exact_sessions=None,
                                  prefiltered_quote_batch: bool = False):
    """Read a narrow observation slice inside an existing ParquetSource fence.

    The caller opens the canonical snapshot once, including all member proofs.
    Date footer statistics prune decoding only. One Dataset scanner serves the
    whole projection; unrelated members do not each start an Arrow scanner.
    """
    import pyarrow as pa

    dtype = source.schema.field("date").type
    if pa.types.is_date(dtype):
        lower, upper = date.fromisoformat(start), date.fromisoformat(end)
    elif pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        lower, upper = start, end
    else:
        raise ValueError("unsupported observation clock")
    # A retained book may need a few discrete dates several weeks apart.
    # Verify all source members, but do not decode intervening sessions.
    days = sorted(exact_sessions or ())
    def relevant(low, high):
        if days:
            index = bisect_left(days,low)
            return index < len(days) and days[index] <= high
        return low <= end and high >= start
    members = []
    for path, footer in zip(source.members, source.member_footers, strict=True):
        bounds = _date_row_group_bounds(footer)
        if bounds is None or any(relevant(low, high) for low, high in bounds):
            members.append(str(path))
    schema = pa.schema([source.schema.field(key) for key in columns], metadata=source.schema.metadata)
    if not members:
        return pa.Table.from_batches([], schema=schema)
    # For a public quote batch, match the requested sessions and symbols in
    # the decoder before reading wide receipt columns. Keep other consumers,
    # uncommon quote schemas and empty selections on their existing paths.
    # Date64 can appear as a millisecond timestamp or a date depending
    # on the reader. Only use native batch membership for text clocks.
    single = not days and prefiltered_symbol and symbols is not None and len(symbols) == 1
    batch = (prefiltered_quote_batch and not pa.types.is_date(dtype)
             and all(pa.types.is_string(f.type) or pa.types.is_large_string(f.type) for f in schema))
    if symbol_column is not None and symbols and (single or batch):
        symbol_type = source.schema.field(symbol_column).type
        if pa.types.is_string(symbol_type) or pa.types.is_large_string(symbol_type):
            try:
                import polars as pl
            except ImportError:
                pl = None  # the same Arrow read remains available on a minimal runtime
        else:
            pl = None
        if pl is not None:
            try:
                matches = (pl.col(symbol_column) == pl.lit(next(iter(symbols))) if len(symbols) == 1
                           else pl.col(symbol_column).is_in(sorted(symbols)))
                when = pl.col("date").is_between(pl.lit(lower), pl.lit(upper))
                if days:
                    when &= pl.col("date").is_in(days)
                scan = pl.scan_parquet(members, glob=False, hive_partitioning=False, parallel="prefiltered")
                found = (scan.filter(matches & when)
                         .select(columns).collect().to_arrow())
                return found.cast(schema)  # original dtypes, field order and metadata
            except pl.exceptions.PolarsError as exc:
                raise ValueError("cannot project verified security source") from exc
    import pyarrow.dataset as ds
    clock = ds.field("date")
    filters = (clock >= lower) & (clock <= upper)
    if days:
        filters &= clock.isin([date.fromisoformat(d) for d in days] if pa.types.is_date(dtype) else days)
    if symbol_column is not None and symbols is not None:
        if len(symbols) == 1:
            filters &= ds.field(symbol_column) == next(iter(symbols))
        else:
            filters &= ds.field(symbol_column).isin(sorted(symbols))
    return ds.dataset(members, schema=source.schema, format="parquet", partitioning=None).to_table(
        columns=columns, filter=filters, fragment_readahead=4, batch_readahead=4)


def _quote_columns(available, *, venue, symbol_column, columns, working):
    optional = {key: col for key, col in _OPTIONAL_PRICES[venue].items() if col in available}
    measures = {key: col for key, col in _OPTIONAL_MEASURES[venue].items() if col in available}
    profile = (_SECURITY_NAME[venue] if working and _SECURITY_NAME[venue] in available else None)
    selected = ["date", symbol_column, *columns.values(), "_dataset", "_source",
                "_downloaded_at_utc", "_url", *optional.values(), *measures.values()]
    if profile:
        selected.append(profile)
    return optional, measures, profile, selected


class OfficialDailyQuoteSource:
    """Bounded per-session cache; atomic canonical replacement invalidates it.

    Lazy predicates/column projection avoid decoding unrelated historical
    receipts. A single flight loads a complete session once; request-owned
    partial batches serve historical signals, positions, events and status
    without evicting/reloading that LRU for every record.
    """

    def __init__(self, public_root: Path, *, maximum_sessions: int = 64) -> None:
        self.public_root = Path(public_root)
        self.paths = tuple(self.public_root / f"{spec[0]}.parquet" for spec in _SPECS)
        self.maximum_sessions = max(1, maximum_sessions)
        self._lock = threading.RLock()
        self._signature: tuple[Any, ...] = ()
        self._sessions: OrderedDict[str, dict[str, dict[str, Any]]] = OrderedDict()
        self._prior_sessions: OrderedDict[str, str | None] = OrderedDict()
        self._verified_sources = {}
        self._venue_locks = {path: threading.Lock() for path in self.paths}
        self._inventory_lock = threading.Lock()
        self._live_projection = None
        self._failed_source_reads = 0

    @contextmanager
    def _source_view(self, path):
        """Reuse only a still-valid canonical source proof, never just the filename."""
        from stockagent.data.partitioned_parquet import ParquetSource
        lock = self._venue_locks[path]
        with lock:
            snapshot = self._verified_sources.get(path)
            if snapshot is not None:
                try:
                    snapshot.verify()
                except (OSError, ValueError):
                    self._verified_sources.pop(path,None)
                    snapshot = None
            if snapshot is None:
                snapshot = ParquetSource(path)
                self._verified_sources[path] = snapshot
        try:
            with snapshot:
                yield snapshot
        except (OSError,ValueError):
            with lock:
                if self._verified_sources.get(path) is snapshot:
                    self._verified_sources.pop(path,None)
            raise

    def signature(self) -> tuple[Any, ...]:
        # The retained flat file need not move when the downloader publishes
        # a new immutable generation. Fence both selectors, including their
        # creation/removal, before reusing a per-session positive/negative.
        def identity(path):
            try:
                s = path.stat()
                return (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
            except FileNotFoundError:
                return None
        return tuple(tuple(identity(member) for member in
                           (p, p.with_name(p.name+".source.json"), p.with_name(p.name+".manifest.json")))
                     for p in self.paths)

    def revision(self) -> str:
        return hashlib.sha256(repr(self.signature()).encode()).hexdigest()[:16]

    def _load(self, session: str) -> dict[str, dict[str, Any]]:
        return self._load_sessions({session})[session]

    def _load_sessions(
        self, sessions: set[str], *, symbols: set[str] | None = None, working: bool = False,
        observed_range: tuple[str,str] | None = None,
        include_verified_nontrade: bool = False, prefiltered_quote_batch: bool = False,
    ) -> dict[str, dict[str, dict[str, Any]]]:
        """Read each venue once for one exact public response's quote needs.

        Symbol filtering is an I/O projection, not a complete-session cache.
        Never insert a partial session into the shared session LRU.
        """
        import pyarrow.parquet as pq
        from polars.exceptions import PolarsError
        result: dict[str, dict[str, dict[str, Any]]] = {day: {} for day in sessions}
        now = datetime.now(TAIPEI)
        sessions = {day for day in sessions if _daily_receipt_may_exist(day, observed=now)}
        if observed_range is not None:
            lower,upper=observed_range
            if not working or not symbols or len(symbols)!=1 or sessions or _day(lower)!=lower or _day(upper)!=upper or lower>upper:
                raise ValueError("an observed range requires one security and two valid date bounds")
        elif not sessions:
            return result
        ambiguous: set[tuple[str, str]] = set()
        for dataset, venue, symbol_column, source, domains, columns in _SPECS:
            path = self.public_root / f"{dataset}.parquet"
            try:
                from stockagent.data.partitioned_parquet import resolve_source
                if working or resolve_source(path) != path:
                    with self._source_view(path) as snapshot:
                        optional_prices, measures, profile, selected = _quote_columns(
                            set(snapshot.schema.names), venue=venue, symbol_column=symbol_column,
                            columns=columns, working=True)
                        bounds=observed_range or (min(sessions),max(sessions))
                        rows = read_verified_date_projection(snapshot, start=bounds[0], end=bounds[1],
                            columns=selected, symbol_column=symbol_column, symbols=symbols,
                            prefiltered_symbol=bool(symbols and len(symbols)==1),
                            prefiltered_quote_batch=prefiltered_quote_batch,
                            **({"exact_sessions":sessions} if not observed_range and len(sessions)>1 else {})).to_pylist()
                else:
                    with pq.ParquetFile(path) as parquet:
                        optional_prices, measures, profile, selected = _quote_columns(
                            set(parquet.schema_arrow.names), venue=venue, symbol_column=symbol_column,
                            columns=columns, working=False)
                        bounds = _date_row_group_bounds(parquet.metadata)
                    selected_sessions = (sessions if bounds is None else
                        {day for day in sessions if any(low <= day <= high for low, high in bounds)})
                    if not selected_sessions:
                        continue
                    rows = _projected_daily_quote_rows(path, sessions=selected_sessions, symbols=symbols,
                                                       symbol_column=symbol_column, columns=selected)
            except (OSError, ValueError, KeyError, PolarsError):
                # A broken source cannot manufacture prices or stop the other venue.
                self._failed_source_reads += 1
                continue
            for row in rows:
                session = str(row.get("date") or "")
                symbol = str(row.get(symbol_column) or "").strip()
                if not symbol or (observed_range is None and session not in sessions):
                    continue
                if observed_range is not None:
                    if not lower<=session<=upper or not _daily_receipt_may_exist(session,observed=now):
                        continue
                    result.setdefault(session,{})
                clock = row.get("_downloaded_at_utc")
                host = urlparse(str(row.get("_url") or "")).hostname or ""
                verified = (
                    row.get("_dataset") == dataset and row.get("_source") == source
                    and str(row.get("_url") or "").startswith("https://")
                    and any(host == domain or host.endswith("." + domain) for domain in domains)
                    and _session(clock) is not None
                )
                if verified:
                    received = datetime.fromisoformat(str(clock).replace("Z", "+00:00"))
                    verified = (datetime.fromisoformat(f"{session}T13:30:00+08:00")
                                <= received <= datetime.now(TAIPEI))
                if not verified:
                    ambiguous.add((session, symbol))
                    continue
                prices = {field: _price(row.get(column)) for field, column in {**columns, **optional_prices}.items()}
                if not any(value is not None for value in prices.values()) and not (
                        include_verified_nontrade
                        and _measure(row.get(measures.get("volume_shares"))) == 0
                        and _measure(row.get(measures.get("trade_count"))) == 0):
                    continue  # Official no-trade markers are not zero prices.
                item = {"symbol": symbol, "session_date": session, "venue": venue,
                        "dataset_id": dataset, "grain": "daily", "received_at": clock,
                        "projection_contract": DAILY_PROJECTION_CONTRACT,
                        "quote_context": "official_after_close_not_realtime",
                        **prices, **{key: _measure(row.get(col)) for key, col in measures.items()}}
                if profile and isinstance(row.get(profile), str):
                    item["official_name"] = row[profile].strip()[:128]
                if "next_upper_limit" in prices or "next_lower_limit" in prices:
                    # Retain official no-limit sentinels verbatim. Do not call
                    # these today's prices or infer a universal +/-10% rule.
                    item["limit_scope"] = "next_exchange_session_published_bounds"
                prior = result[session].get(symbol)
                if prior and (prior["venue"] != venue or any(prior[k] != item[k] for k in prices)
                              or include_verified_nontrade and any(
                                  prior.get(key) != item.get(key) for key in ("volume_shares", "trade_count"))):
                    ambiguous.add((session, symbol))
                elif prior is None or str(clock) > str(prior["received_at"]):
                    result[session][symbol] = item
        for session, symbol in ambiguous:
            result[session].pop(symbol, None)
        return result

    def verified_nontrade(self, session: str, symbols: set[str]) -> dict[str, dict[str, Any]]:
        """Receipt-backed zero share and trade counts, separate from quotes."""
        if not symbols:
            return {}
        result = self._load_sessions({session}, symbols=symbols, working=True, include_verified_nontrade=True)[session]
        return {symbol: {key: row[key] for key in
                         ("symbol", "session_date", "venue", "dataset_id", "received_at", "volume_shares", "trade_count")}
                for symbol, row in result.items()
                if row.get("volume_shares") == 0 and row.get("trade_count") == 0}

    @contextmanager
    def read_view(self, payload: Any, *, session_date: str | None = None, live_close_day: str | None = None,
                  live_inventory: bool = False):
        """Pin the same official generation across all nested public records.

        A historical page can touch more dates than the process LRU holds.
        Collect its finite date/symbol projection once, rather than cycling
        through the same large Parquet files per row and per nested position.
        Role-specific verification remains in ``enrich`` below.
        """
        sessions: set[str] = set()
        symbols: set[str] = set()

        def collect(value: Any, inherited: str | None) -> None:
            if isinstance(value, Mapping):
                current = value.get("session_date") or inherited
                symbol = str(value.get("symbol") or "")
                if symbol and (day := _day(current)):
                    symbols.add(symbol)
                    sessions.add(day)
                    for key in ("entry_exchange_at", "entry_at", "exit_exchange_at",
                                "exit_at", "last_quote_at", "last_mark_at"):
                        if role_day := _session(value.get(key)):
                            sessions.add(role_day)
                    if prior_day := _day(value.get("daily_return_previous_close_date")):
                        sessions.add(prior_day)
                for key, child in value.items():
                    if key != DAILY_QUOTE_FIELD:
                        collect(child, current)
            elif isinstance(value, list):
                for child in value:
                    collect(child, inherited)

        collect(payload, session_date)
        if symbols and live_close_day:
            sessions.add(live_close_day)
        if live_inventory:
            # The full-session/history reader may be building many unrelated
            # sessions. Only a second inventory request needs to wait here.
            with self._inventory_lock:
                signature = self.signature()
                key = (signature, frozenset(sessions), frozenset(symbols))
                reusable = (bool(sessions) and len(sessions) * len(symbols) <= 8192
                            and all(_daily_receipt_may_exist(day) for day in sessions))
                previous = self._live_projection if reusable else None
                if previous and previous[0] == key:
                    for path in self.paths:
                        with self._venue_locks[path]:
                            snap = self._verified_sources.get(path)
                            if snap is not None:
                                try:
                                    snap.verify()
                                except (OSError, ValueError):
                                    previous = self._live_projection = None
                                    break
                if previous and previous[0] == key:
                    projected = previous[1]
                else:
                    failures = self._failed_source_reads
                    projected = self._load_sessions(sessions, symbols=symbols) if sessions else {}
                    if self.signature() != signature:
                        raise OSError("official daily source changed during inventory construction")
                    if reusable and failures == self._failed_source_reads:
                        self._live_projection = (key, projected)
            yield _OfficialDailyQuoteReadView(self, projected.copy())
            if self.signature() != signature:
                raise OSError("official daily source changed during public projection")
            return
        with self._lock:
            signature = self.signature()
            if signature != self._signature:
                self._sessions.clear()
                self._prior_sessions.clear()
                self._signature = signature
            cached = {day: self._sessions[day] for day in sessions if day in self._sessions}
            missing = sessions - cached.keys()
            # Only this partial batch repeats across records. The independent
            # full inventory projection already has its own exact cache.
            projected = (self._load_sessions(missing, symbols=symbols, prefiltered_quote_batch=True)
                         if missing else {})
            if self.signature() != signature:
                raise OSError("official daily source changed during batch construction")
        yield _OfficialDailyQuoteReadView(self, cached | projected)
        if self.signature() != signature:
            raise OSError("official daily source changed during public projection")

    def session(self, session: str) -> dict[str, dict[str, Any]]:
        if not _daily_receipt_may_exist(session):
            # Do not cache the temporary pre-close absence: the same source
            # generation may become admissible at 13:30.
            return {}
        with self._lock:
            signature = self.signature()
            if signature != self._signature:
                self._sessions.clear()
                self._prior_sessions.clear()
                self._signature = signature
            if session not in self._sessions:
                items = self._load(session)
                # Never cache a mixed generation read across an atomic promotion.
                if self.signature() != signature:
                    return {}
                self._sessions[session] = items
                while len(self._sessions) > self.maximum_sessions:
                    self._sessions.popitem(last=False)
            self._sessions.move_to_end(session)
            return self._sessions[session]

    def prior_completed_session(self, session: str) -> str | None:
        """Latest verified source day strictly before a current-session view.

        This is reference-only. It does not derive an exchange calendar or
        promise that a published NEXT-session bound is today's executable limit.
        Filtered date-column scans stay bounded; both caches share invalidation.
        """
        import pyarrow.parquet as pq

        if _day(session) is None:
            return None
        with self._lock:
            signature = self.signature()
            if signature != self._signature:
                self._sessions.clear()
                self._prior_sessions.clear()
                self._signature = signature
            if session not in self._prior_sessions:
                start = (datetime.fromisoformat(session) - timedelta(days=45)).date().isoformat()
                # Never search the retained November file for the previous
                # session while reading December quotes from a working head.
                selectors = any(ref is not None or parts is not None for _,ref,parts in signature)
                if selectors:
                    latest_day = (date.fromisoformat(session) - timedelta(days=1)).isoformat()
                    found = set()
                    for path in self.paths:
                        try:
                            with self._source_view(path) as snapshot:
                                dates = read_verified_date_projection(snapshot, start=start, end=latest_day,
                                                                      columns=["date"]).column("date").unique()
                                found.update(str(d) for d in dates.to_pylist() if _day(d))
                        except (OSError, ValueError, KeyError):
                            continue
                    latest = next((d for d in sorted(found, reverse=True) if self.session(d)), None)
                    if self.signature() != signature:
                        return None
                    self._prior_sessions[session] = latest
                    while len(self._prior_sessions) > self.maximum_sessions:
                        self._prior_sessions.popitem(last=False)
                    return latest
                # The maximum of an entirely earlier row group is a real date,
                # not a guess about published prices. Validate that date through
                # the same complete per-day provenance reader as before.
                known_maxima, complete = [], True
                for path in self.paths:
                    try:
                        with pq.ParquetFile(path) as parquet:
                            bounds = _date_row_group_bounds(parquet.metadata)
                    except (OSError, ValueError, KeyError):
                        bounds = None
                    if bounds is None or any(low < session <= high for low, high in bounds):
                        complete = False
                        break
                    known_maxima.extend(high for _, high in bounds if start <= high < session)
                newest = max(known_maxima, default=None) if complete else None
                if complete and (newest is None or self.session(newest)):
                    latest = newest
                else:
                    # A footer date that has no eligible receipt must not hide
                    # an earlier valid record inside its same row group.
                    days: set[str] = set()
                    for path in self.paths:
                        try:
                            values = pq.read_table(path, columns=["date"], filters=[
                                ("date", ">=", start), ("date", "<", session),
                            ]).column("date").unique().to_pylist()
                            days.update(str(value) for value in values if _day(value))
                        except (OSError, ValueError, KeyError):
                            continue
                    latest = next((day for day in sorted(days, reverse=True) if self.session(day)), None)
                if self.signature() != signature:
                    return None  # Never retain a date from mixed file generations.
                self._prior_sessions[session] = latest
                while len(self._prior_sessions) > self.maximum_sessions:
                    self._prior_sessions.popitem(last=False)
            self._prior_sessions.move_to_end(session)
            return self._prior_sessions[session]

    @staticmethod
    def _observation(fact: Mapping[str, Any], field: str, source_field: str) -> dict[str, Any]:
        return {"source_id": fact["dataset_id"], "grant_id": "government-open-data-v1",
                "dataset_id": fact["dataset_id"], "grain": "daily",
                "source_field": source_field, "price_role": field,
                "symbol": fact["symbol"], "venue": fact["venue"],
                "session_date": fact["session_date"],
                # Acquisition clock is truthful; the daily source has no tick clock.
                "observed_at": fact["received_at"], "value": fact[source_field]}

    def enrich(self, record: Mapping[str, Any], *, session_date: str | None = None) -> Mapping[str, Any]:
        symbol = str(record.get("symbol") or "")
        session = _day(record.get("session_date")) or _day(session_date)
        if not symbol or not session:
            return record
        fact = self.session(session).get(symbol)
        output = dict(record)
        prior_reference = False
        if fact is None and session == datetime.now(TAIPEI).date().isoformat():
            # During the live session today's after-close report is not yet
            # available. Show the last VERIFIED daily report separately, never
            # use it to validate or overwrite today's quotes/fills/TP/SL.
            prior_day = self.prior_completed_session(session)
            fact = self.session(prior_day).get(symbol) if prior_day else None
            prior_reference = fact is not None
        if fact is not None:
            daily = dict(fact)
            if prior_reference:
                daily["requested_session_date"] = session
                daily["prior_session_reference_only"] = True
            daily[PROTECTED_OBSERVATIONS_KEY] = {
                key: OfficialDailyQuoteSource._observation(fact, key, key)
                for key in ("open", "high", "low", "close", *_OPTIONAL_PRICES[fact["venue"]])
                if fact.get(key) is not None
            }
            output[DAILY_QUOTE_FIELD] = daily
        protected = record.get(PROTECTED_OBSERVATIONS_KEY)
        observations = dict(protected) if isinstance(protected, Mapping) else {}

        def verify(field: str, day: str | None, source_field: str) -> None:
            # An older entry/next-session exit has its own market date. Today's
            # report is neither necessary nor sufficient to verify that price.
            role_fact = self.session(day).get(symbol) if day else None
            if (role_fact is not None and role_fact[source_field] is not None
                    and record.get(field) == role_fact[source_field]):
                observations.setdefault(field, OfficialDailyQuoteSource._observation(role_fact, field, source_field))

        # Sizing uses official open, but a 09:01 VWAP fill is a different fact.
        if record.get("sizing_open_price") is not None:
            verify("sizing_open_price", session, "open")
        # Overnight historical replay explicitly names daily auction proxies.
        entry_source = str(record.get("entry_price_source") or "").casefold()
        entry_day = _session(record.get("entry_exchange_at") or record.get("entry_at"))
        if "official_close" in entry_source or entry_source == "actual_close_auction_print":
            if _closing_clock(record.get("entry_exchange_at") or record.get("entry_at")):
                verify("entry_price", entry_day, "close")
        elif "official_open" in entry_source:
            verify("entry_price", entry_day, "open")
        # Stock Buy & Hold origins are explicitly rebased to the previous
        # official close. A generic broker fill or a minute VWAP cannot use
        # this branch, even if its numerical value happens to be equal.
        if (record.get("instrument_type") == "stock_buy_and_hold"
                and record.get("capital_basis") == "one_board_lot_previous_close_notional"
                and record.get("replay_basis") == "cross_session_buy_and_hold_from_previous_close"
                and _closing_clock(record.get("entry_at"))):
            verify("entry_price", _session(record.get("entry_at")), "close")
        # A terminal paper close explicitly settled at the official close can
        # be independently verified. An intraday exit, even at the same number,
        # is not thereby an official closing observation.
        if record.get("exit_reason") in {
            "13_30_unlimited_close_paper_settlement", "13_30_official_close_settlement",
        } and _closing_clock(record.get("exit_exchange_at") or record.get("exit_at")):
            exit_day = _session(record.get("exit_exchange_at") or record.get("exit_at"))
            for field in ("exit_price", "last_exit_price"):
                verify(field, exit_day, "close")
            mark_day = _session(record.get("last_quote_at") or record.get("last_mark_at"))
            if mark_day == exit_day and _closing_clock(record.get("last_quote_at") or record.get("last_mark_at")):
                verify("last_mark_price", mark_day, "close")
        if (record.get("exit_reason") == "next_session_open_auction_fill"
                and record.get("opening_exit_order_status") == "filled"):
            exit_day = _session(record.get("exit_exchange_at") or record.get("exit_at"))
            if exit_day and exit_day == record.get("exit_session_date") and exit_day > session:
                for field in ("exit_price", "last_exit_price"):
                    verify(field, exit_day, "open")
        prior_day = _day(record.get("daily_return_previous_close_date"))
        if prior_day and any(record.get(key) is not None for key in (
            "daily_return_previous_close", "daily_return_reference_price",
        )):
            for field in ("daily_return_previous_close", "daily_return_reference_price"):
                verify(field, prior_day, "close")
        if observations:
            output[PROTECTED_OBSERVATIONS_KEY] = observations
        return output


class _OfficialDailyQuoteReadView:
    """Request-owned partial sessions; never masquerade as the shared LRU."""

    def __init__(self, source: OfficialDailyQuoteSource,
                 sessions: dict[str, dict[str, dict[str, Any]]]) -> None:
        self.source, self.sessions = source, sessions
        self._prior: dict[str, str | None] = {}

    def session(self, session: str) -> dict[str, dict[str, Any]]:
        if session in self.sessions:
            return self.sessions[session]
        # Today's reference-only fallback may discover a prior date not named
        # in the input. It still uses the canonical verified complete reader.
        result = self.source.session(session)
        self.sessions[session] = result
        return result

    @contextmanager
    def read_view(self, payload, *, session_date=None):
        # The live reader has already enumerated the enclosing positions and
        # close reference day. The outer context retains the generation fence.
        yield self

    def published_closes(self, day, symbols, policy):
        """Exactly the public 'close' field; no prior-day lookup and no fake position."""
        result = {}
        facts = self.session(day)
        for symbol in symbols:
            fact = facts.get(symbol)
            if not fact or fact.get("session_date") != day or fact.get("close") is None:
                continue
            proof = OfficialDailyQuoteSource._observation(fact,"close","close")
            record = {**fact, PROTECTED_OBSERVATIONS_KEY:{"close":proof}}
            permitted = policy.observation(record,"close",fact["close"])
            if permitted is not None:
                result[symbol] = permitted[0]
        return result

    def prior_completed_session(self, session: str) -> str | None:
        if session not in self._prior:
            self._prior[session] = self.source.prior_completed_session(session)
        return self._prior[session]

    def enrich(self, record: Mapping[str, Any], *, session_date: str | None = None):
        return OfficialDailyQuoteSource.enrich(self, record, session_date=session_date)
