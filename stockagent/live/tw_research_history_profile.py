"""One requested, admitted logical Parquet table. No cross-dataset scan, interpolation or page sampling."""

from __future__ import annotations

from calendar import monthrange
from collections import Counter, OrderedDict
from datetime import date, datetime, timezone
from functools import lru_cache
from threading import Lock, Timer
import re
from time import monotonic

CONTRACT = "tw_selected_source_history_profile_v1"
BATCH_SIZE = 512
ROWS_PER_CALL = 16_384
SECONDS_PER_CALL = 0.22
BUCKET_LIMIT = 128
CATEGORY_LIMIT = 40
CACHE_LIMIT = 16
IDLE_SECONDS = 120
_cache = OrderedDict()
_guard = Lock()
_timer = None
_WIDE_FINLAB = "physical:finlab:downloaded-datasets"
_STOCK = re.compile(r"[0-9]{4,6}[A-Z]?")
_PERIOD = re.compile(r"(\d{4})[-/]?(?:(Q)([1-4])|M?(0[1-9]|1[0-2]))", re.I)
_INTERVALS = {"month", "quarter", "year"}
_YEAR_FIELDS = {
    "year",
    "fiscal_year",
    "calendar_year",
    "年度",
    "民國年度",
    "年份",
    "年",
}
_MONTH_FIELDS = {"year_month", "yearmonth", "yyyymm", "年月", "資料年月"}
_DATE_FIELDS = {"date", "mdate", "日期", "年月日", "資料日期", "交易日期", "交易日"}


def _symbol(value):
    return str(value or "").strip().removesuffix(".TWO").removesuffix(".TW")


def wide_stock(dataset, field):
    key = _symbol(field)
    return key if dataset == _WIDE_FINLAB and _STOCK.fullmatch(key) else None


def native_time(value, *, dataset="", field=""):
    """Day/timestamp or an explicitly named reporting interval; NOT a publication or trading clock."""
    if not (
        isinstance(value, (date, datetime))
        or isinstance(value, str)
        and len(value) <= 48
        or type(value) is int
        and 0 <= value <= 99_999_999
    ):
        return None
    # Equal aware datetimes can have different native calendar dates. Cache
    # the full ISO spelling/zone, not datetime's UTC-only hash/equality.
    try:
        raw = (
            value.isoformat()
            if isinstance(value, date)
            else str(value)
            if type(value) is int
            else value
        )
        return _parse_time(raw) or _native_spelling(
            raw.strip(), dataset, field.casefold()
        )
    except (ValueError, OverflowError):
        return None


@lru_cache(maxsize=4096)
def _native_spelling(raw, dataset, field):
    # Parse calendar notation, not ID values or the date on which an issuer published.
    taiwan = (
        dataset.startswith(("tw-public:", "finmind:", "tej:"))
        or dataset == _WIDE_FINLAB
    )
    explicit_roc = raw.startswith(("民國", "中華民國"))
    body = raw.removeprefix("中華民國").removeprefix("民國")
    date_role = field in _DATE_FIELDS or field.endswith(("_date", "日期"))

    def year(y, *, allow_roc):
        if len(y) == 4 and not explicit_roc:
            return int(y)
        if 1 <= len(y) <= 3 and 0 < int(y) and (explicit_roc or taiwan and allow_roc):
            return 1911 + int(y)
        raise ValueError("unrecognized calendar")

    if m := re.fullmatch(r"(\d{1,4})/(\d{1,2})/(\d{1,2})([T ].+)?", body):
        y, mo, d, suffix = m.groups()
        dt = date(year(y, allow_roc=date_role), int(mo), int(d))
        return _parse_time(dt.isoformat() + (suffix or ""))
    if m := re.fullmatch(r"(\d{1,4})年(\d{1,2})月(\d{1,2})日", body):
        y, mo, d = m.groups()
        return _parse_time(
            date(year(y, allow_roc=date_role), int(mo), int(d)).isoformat()
        )
    if m := re.fullmatch(r"(\d{3})(\d{2})(\d{2})", body):
        if date_role and (taiwan or explicit_roc):
            y, mo, d = m.groups()
            return _parse_time(
                date(year(y, allow_roc=True), int(mo), int(d)).isoformat()
            )
    if m := re.fullmatch(r"(\d{1,4})年(?:第?([1-4])季|(\d{1,2})月)", body):
        y, q, mo = m.groups()
        y = year(y, allow_roc=bool(field))
        return _parse_time(f"{y:04d}-Q{q}" if q else f"{y:04d}-M{int(mo):02d}")
    if field in _MONTH_FIELDS and (m := re.fullmatch(r"(\d{3,4})[-/]?(\d{2})", body)):
        y, mo = m.groups()
        return _parse_time(f"{year(y, allow_roc=True):04d}-M{mo}")
    if (body.endswith("年") or field in _YEAR_FIELDS) and (
        m := re.fullmatch(r"(\d{1,4})年?", body)
    ):
        y = year(m[1], allow_roc=field in _YEAR_FIELDS)
        return date(y, 1, 1).toordinal(), date(y, 12, 31).toordinal(), "", "year"
    return None


@lru_cache(maxsize=4096, typed=True)
def _parse_time(value):
    from .tw_research_archive import _native_date

    day = _native_date(value)
    if day:
        a = date.fromisoformat(day).toordinal()
        moment = value if isinstance(value, datetime) else None
        if isinstance(value, str) and ("T" in value or " " in value.strip()):
            try:
                moment = datetime.fromisoformat(value.strip())
            except ValueError:
                return None
        if moment is not None:
            frac = (
                re.search(r"[T ]\d{2}:\d{2}:\d{2}\.(\d{1,9})", value)
                if isinstance(value, str)
                else None
            )
            nanos = (
                frac.group(1).ljust(9, "0")[6:9]
                if frac
                else f"{getattr(moment, 'nanosecond', 0):03d}"
            )
            if moment.utcoffset() is not None:
                utc = moment.astimezone(timezone.utc).replace(tzinfo=None)
                stamp = "z" + utc.isoformat(timespec="microseconds") + nanos
            else:
                stamp = "n" + moment.isoformat(timespec="microseconds") + nanos
            return a, a, stamp, "timestamp"
        return a, a, "", "day"
    # A bare six-digit source index could be a security code, not a month.
    if (
        isinstance(value, str)
        and not value.isdecimal()
        and (match := _PERIOD.fullmatch(value))
    ):
        year, quarter, q, m = match.groups()
        month = 1 + (int(q) - 1) * 3 if quarter else int(m)
        end_month = month + 2 if quarter else month
        try:
            a = date(int(year), month, 1)
            b = date(int(year), end_month, monthrange(int(year), end_month)[1])
        except ValueError:
            return None
        return a.toordinal(), b.toordinal(), "", "quarter" if quarter else "month"
    return None


def _day(n):
    return date.fromordinal(n).isoformat() if n is not None else None


def _axis(t):
    if t[3] == "year":
        return date.fromordinal(t[0]).year
    if t[3] not in ("quarter", "month"):
        return t[0]
    d = date.fromordinal(t[0])
    yearly = 4 if t[3] == "quarter" else 12
    return (d.year - 1) * yearly + (d.month - 1) // (12 // yearly) + 1


def _axis_days(n, grain):
    if grain == "year":
        return date(n, 1, 1).toordinal(), date(n, 12, 31).toordinal()
    if grain not in ("quarter", "month"):
        return n, n
    count = 4 if grain == "quarter" else 12
    year, offset = divmod(n - 1, count)
    first = 1 + offset * (12 // count)
    end = first + 12 // count - 1
    return date(year + 1, first, 1).toordinal(), date(
        year + 1, end, monthrange(year + 1, end)[1]
    ).toordinal()


class Window:
    def __init__(self):
        self.rows = self.valid = self.nulls = self.hidden = 0
        self.observed_units = 0
        self.first = self.last = self.low = self.high = None

    def add(self, key, value, state, unit_offset, keep_value=True):
        self.rows += 1
        self.observed_units |= 1 << unit_offset
        if state == "null":
            self.nulls += 1
        elif state != "observed":
            self.hidden += 1
        else:
            self.valid += 1
            if not keep_value:
                return
            if self.first is None or key < self.first[0]:
                self.first = key, value
            if self.last is None or key > self.last[0]:
                self.last = key, value
            if self.low is None or value < self.low:
                self.low = value
            if self.high is None or value > self.high:
                self.high = value

    def merge(self, other, unit_offset):
        self.rows += other.rows
        self.valid += other.valid
        self.nulls += other.nulls
        self.hidden += other.hidden
        self.observed_units |= other.observed_units << unit_offset
        if other.first is None:
            return
        if self.first is None or other.first[0] < self.first[0]:
            self.first = other.first
        if self.last is None or other.last[0] > self.last[0]:
            self.last = other.last
        if self.low is None or other.low < self.low:
            self.low = other.low
        if self.high is None or other.high > self.high:
            self.high = other.high

    def public(self, start, end, calendar_units):
        from .tw_research_archive import _display

        observed = self.observed_units.bit_count()
        return {
            "start": _day(start),
            "end": _day(end),
            "rows": self.rows,
            "valid_rows": self.valid,
            "calendar_units": calendar_units,
            "observed_units": observed,
            "gap_state": "no_rows"
            if not self.rows
            else "some_calendar_units_without_rows"
            if observed < calendar_units
            else "rows_each_calendar_unit",
            "null_rows": self.nulls,
            "not_displayable_rows": self.hidden,
            "first": _display(self.first[1]) if self.first else None,
            "last": _display(self.last[1]) if self.last else None,
            "min": _display(self.low),
            "max": _display(self.high),
        }


class Profile:
    def __init__(
        self,
        source,
        field,
        date_col,
        dims,
        symbol,
        identity,
        start,
        end,
        kind,
        has_series,
        dataset="",
        observation_columns=None,
    ):
        self.lock = Lock()
        self.used = monotonic()
        self.field, self.clock, self.dims, self.symbol, self.identity = (
            field,
            date_col,
            dims,
            symbol,
            identity,
        )
        self.start = date.fromisoformat(start).toordinal() if start else None
        self.end = date.fromisoformat(end).toordinal() if end else None
        self.kind = kind
        self.has_series = has_series
        self.dataset = dataset
        self.registered_clock = observation_columns is not None
        self.axes = (
            tuple(observation_columns)
            if self.registered_clock
            else ((date_col,) if date_col else ())
        )
        self.clock = self.axes[0] if self.axes else None
        self.source_rows = source.rows
        self.member = self.group = self.scanned = self.rows = self.valid = (
            self.nulls
        ) = self.hidden = self.undated = 0
        self.unassigned = self.undated_valid = 0
        self.begin = self.stop = self.first = self.last = self.first_row = (
            self.last_row
        ) = None
        self.low_axis = self.high_axis = None
        self.time_bases = set()
        self.blank_strings = self.displayed_blank_strings = 0
        self.reader = self.stream = None
        self.complete = False
        self.dimensions = None
        self.mixed = self.unsafe_dimension = False
        self.clock_types = set()
        self.previous_clock = None
        self.nonmonotone = False
        self.width = 1
        self.buckets = {}
        self.cats = Counter()
        self.cats_overflow = False
        self.answer = {
            "status": "scanning",
            "complete": False,
            "profile_contract": CONTRACT,
            "scope": "one_pinned_logical_table",
            "scan": {"processed_rows": 0, "total_rows": source.rows},
        }

    def close(self):
        self.stream = None
        if self.reader is not None:
            self.reader.close()
            self.reader = None

    def step(self, source):
        import pyarrow.parquet as pq
        from .tw_research_archive import _display

        if self.registered_clock:
            from .tw_research_archive_axes import native_observation

        remaining = ROWS_PER_CALL
        until = monotonic() + SECONDS_PER_CALL
        keys = list(
            dict.fromkeys(
                k
                for k in (self.field, self.identity, *self.axes, *self.dims)
                if k is not None
            )
        )
        # Keep ONLY the current bounded Arrow iterator between calls. It uses
        # the already admitted footer; repeated visits never decode old prefix batches.
        while remaining > 0 and monotonic() < until:
            if self.member >= len(source.members):
                self.complete = True
                break
            footer = source.member_footers[self.member]
            if self.group >= footer.num_row_groups:
                self.close()
                self.group = 0
                self.member += 1
                continue
            if self.reader is None:
                # A truncated/replaced external input should raise a read/fence
                # error, not fault the server through a long-lived memory map.
                self.reader = pq.ParquetFile(
                    source.members[self.member], memory_map=False, metadata=footer
                )
            if self.stream is None:
                self.stream = self.reader.iter_batches(
                    batch_size=max(
                        1, min(BATCH_SIZE, ROWS_PER_CALL, 4096 // len(keys))
                    ),
                    row_groups=[self.group],
                    columns=keys,
                    use_threads=False,
                )
            batch = next(self.stream, None)
            if batch is None:
                self.stream = None
                self.group += 1
                continue
            for row in batch.to_pylist():
                self.scanned += 1
                if (
                    self.symbol
                    and self.identity
                    and _symbol(row[self.identity]) != self.symbol
                ):
                    continue
                t = (
                    native_observation(row, self.axes, dataset=self.dataset)
                    if self.registered_clock and self.clock
                    else native_time(
                        row[self.clock], dataset=self.dataset, field=self.clock
                    )
                    if self.clock
                    else None
                )
                if t is None and self.clock:
                    self.unassigned += 1
                if self.start or self.end:
                    if (
                        not t
                        or self.start
                        and t[1] < self.start
                        or self.end
                        and t[0] > self.end
                    ):
                        continue
                value = row[self.field]
                display = _display(value)
                state = (
                    "null"
                    if value is None
                    else "not_displayable"
                    if display is None
                    else "observed"
                )
                # Only display-safe dimension values can identify a coherent series.
                dims = tuple(
                    (_symbol(_display(row[k])) or None)
                    if k == self.identity
                    else _display(row[k])
                    for k in self.dims
                    if k != self.field and k not in self.axes
                )
                if any(v is None for v in dims):
                    self.unsafe_dimension = True
                if self.dimensions is None:
                    self.dimensions = dims
                elif self.dimensions != dims:
                    self.mixed = True
                self.rows += 1
                if isinstance(value, str) and not value.strip():
                    self.blank_strings += 1
                    self.displayed_blank_strings += state == "observed"
                if state == "observed":
                    self.valid += 1
                elif state == "null":
                    self.nulls += 1
                else:
                    self.hidden += 1
                if not t:
                    self.undated += 1
                    self.undated_valid += int(state == "observed")
                else:
                    self.clock_types.add(t[3])
                    self.time_bases.add(t[2][:1] if t[3] == "timestamp" else t[3])
                    self.begin = t[0] if self.begin is None else min(t[0], self.begin)
                    self.stop = t[1] if self.stop is None else max(t[1], self.stop)
                    observation = t[2] if t[3] == "timestamp" else _day(t[0])
                    if (
                        self.previous_clock is not None
                        and observation <= self.previous_clock
                    ):
                        self.nonmonotone = True
                    self.previous_clock = observation
                if state == "observed":
                    period = t is not None and t[3] in _INTERVALS
                    labels = {k: _display(row[k]) for k in self.axes}
                    point = {
                        "row": self.scanned,
                        "date": _day(t[0]) if t and not period else None,
                        "time": labels.get(self.clock)
                        if len(labels) < 2
                        else " · ".join(
                            f"{k}={v}" for k, v in labels.items() if v is not None
                        )
                        or None,
                        "time_source_fields": labels,
                        "value": display,
                        "dimensions": {k: _display(row[k]) for k in self.dims},
                    }
                    if period:
                        point.update(period_start=_day(t[0]), period_end=_day(t[1]))
                    if self.first_row is None:
                        self.first_row = point
                    self.last_row = point
                    if t:
                        key = (observation, self.scanned)
                        if self.first is None or key < self.first[0]:
                            self.first = (key, point)
                        if self.last is None or key > self.last[0]:
                            self.last = (key, point)
                    if (
                        self.kind in {"flag", "text", "identifier"}
                        and not self.cats_overflow
                    ):
                        if (
                            display not in self.cats
                            and len(self.cats) >= CATEGORY_LIMIT
                        ):
                            self.cats_overflow = True
                            self.cats.clear()
                        else:
                            self.cats[display] += 1
                if t and len(self.time_bases) == 1:
                    axis = _axis(t)
                    self.low_axis = (
                        axis if self.low_axis is None else min(axis, self.low_axis)
                    )
                    self.high_axis = (
                        axis if self.high_axis is None else max(axis, self.high_axis)
                    )
                    while (self.high_axis - 1) // self.width - (
                        self.low_axis - 1
                    ) // self.width >= BUCKET_LIMIT:
                        grown = {}
                        for i, window in self.buckets.items():
                            dest = grown.get(i // 2)
                            if dest is None:
                                dest = grown[i // 2] = Window()
                            dest.merge(window, (i % 2) * self.width)
                        self.buckets = grown
                        self.width *= 2
                    idx, at = divmod(axis - 1, self.width)
                    bucket = self.buckets.get(idx)
                    if bucket is None:
                        bucket = self.buckets[idx] = Window()
                    bucket.add(
                        (observation, self.scanned),
                        value,
                        state,
                        at,
                        keep_value=self.kind == "number"
                        and not (self.mixed or self.unsafe_dimension),
                    )
                elif len(self.time_bases) > 1:
                    self.buckets.clear()
            remaining -= batch.num_rows
        if self.scanned == self.source_rows:
            self.complete = True
            self.close()
        if self.complete and self.scanned != self.source_rows:
            raise ValueError(
                "physical profile cardinality differs from verified footer"
            )

    def result(self):
        out = {
            "status": "scanning"
            if not self.complete
            else "observed"
            if self.rows
            else "not_observed",
            "complete": self.complete,
            "profile_contract": CONTRACT,
            "scope": "one_pinned_logical_table",
            "scan": {"processed_rows": self.scanned, "total_rows": self.source_rows},
        }
        if not self.complete:
            return out
        reason = (
            "not_numeric"
            if self.kind != "number"
            else "no_date_axis"
            if not self.clock
            else "no_observed_time"
            if self.begin is None
            else "mixed_dimensions"
            if self.mixed
            else "unknown_dimension"
            if self.unsafe_dimension
            else "mixed_clock_grain_or_basis"
            if len(self.time_bases) > 1
            else "unverified_time_grain"
            if not self.has_series and self.nonmonotone
            else "no_valid_dated_values"
            if self.valid == self.undated_valid
            else None
        )
        chart = {"kind": "none", "reason": reason, "buckets": []}
        coverage_chart = {
            "kind": "none",
            "buckets": [],
            "reason": "mixed_clock_grain_or_basis"
            if len(self.time_bases) > 1
            else "no_observed_time"
            if self.clock
            else "no_date_axis",
        }
        if self.low_axis is not None and len(self.time_bases) == 1:
            lo = (self.low_axis - 1) // self.width
            hi = (self.high_axis - 1) // self.width
            grain = next(iter(self.clock_types))
            unit = grain if grain in _INTERVALS else "day"
            buckets = [
                self.buckets.get(i, Window()).public(
                    _axis_days(max(self.low_axis, 1 + i * self.width), grain)[0],
                    _axis_days(min(self.high_axis, (i + 1) * self.width), grain)[1],
                    min(self.high_axis, (i + 1) * self.width)
                    - max(self.low_axis, 1 + i * self.width)
                    + 1,
                )
                for i in range(lo, hi + 1)
            ]
            # Rows of unlike series are countable; their magnitudes are not a time series.
            coverage_chart = {
                "kind": "dated_row_counts",
                "unit": "source_rows",
                "bucket_unit": unit,
                "bucket_width": self.width,
                "buckets": [
                    {
                        k: v
                        for k, v in b.items()
                        if k not in {"first", "last", "min", "max"}
                    }
                    for b in buckets
                ],
            }
            if not reason:
                chart = {
                    "kind": "numeric_envelope",
                    "bucket_days": self.width if unit == "day" else None,
                    "bucket_unit": unit,
                    "bucket_width": self.width,
                    "reason": None,
                    "interpolation": False,
                    "buckets": buckets,
                }
        cats = None
        if self.kind in {"text", "flag", "identifier"}:
            cats = {
                "exact": not self.cats_overflow,
                "min_distinct": CATEGORY_LIMIT + 1
                if self.cats_overflow
                else len(self.cats),
                "counts": []
                if self.cats_overflow
                else [{"value": v, "rows": n} for v, n in self.cats.most_common()],
            }
        out["profile"] = {
            "rows": self.rows,
            "valid_rows": self.valid,
            # An original empty string is a real stored value (preserved in
            # records/categories), but not evidence of a financial measurement.
            # 0, False and an explicitly recorded "0" remain real values.
            "nonblank_valid_rows": self.valid - self.displayed_blank_strings,
            "value_presence": "observed_nonblank"
            if self.valid > self.displayed_blank_strings
            else "only_blank_strings"
            if self.displayed_blank_strings
            else "no_displayable_values"
            if self.rows
            else "no_rows",
            "null_rows": self.nulls,
            "not_displayable_rows": self.hidden,
            "missing_rows": self.nulls + self.hidden,
            "undated_rows": self.undated,
            "undated_valid_rows": self.undated_valid,
            "unassigned_time_rows": self.unassigned,
            "start_date": _day(self.begin),
            "end_date": _day(self.stop),
            "requested_start": _day(self.start),
            "requested_end": _day(self.end),
            "edges_without_dated_rows": {
                "leading": [_day(self.start), _day(self.begin - 1)]
                if self.start is not None
                and self.begin is not None
                and self.start < self.begin
                else None,
                "trailing": [_day(self.stop + 1), _day(self.end)]
                if self.end is not None
                and self.stop is not None
                and self.stop < self.end
                else None,
                "no_dated_record": self.begin is None,
            },
            "native_grains": sorted(self.clock_types),
            "observation_columns": list(self.axes),
            "blank_string_rows": self.blank_strings,
            "period_bounds": "calendar_interval_not_a_release_or_fill_time",
            "comparison": "one_observed_series"
            if len(self.time_bases) == 1
            and not (
                self.mixed
                or self.unsafe_dimension
                or (not self.has_series and self.nonmonotone)
            )
            else "table_observations_only",
            "numbers": "native_finite_float_or_safe_integer;decimal_and_unsafe_integer_as_exact_text",
            "first": self.first[1]
            if self.first and len(self.time_bases) == 1
            else self.first_row,
            "last": self.last[1]
            if self.last and len(self.time_bases) == 1
            else self.last_row,
            "first_last_order": "native_clock_then_row"
            if self.first and len(self.time_bases) == 1
            else "physical_row",
            "first_physical": self.first_row,
            "last_physical": self.last_row,
            "categories": cats,
            "chart": chart,
            "coverage_chart": coverage_chart,
        }
        return out


def _sweep():
    global _timer
    with _guard:
        _timer = None
        _evict()
        if any(not s.complete for s in _cache.values()):
            _arm()


def _arm():
    global _timer
    if _timer is None:
        _timer = Timer(IDLE_SECONDS + 1, _sweep)
        _timer.daemon = True
        _timer.start()


def _evict(make_room=False):
    for key, s in list(_cache.items()):
        if monotonic() - s.used < IDLE_SECONDS and not (
            make_room and len(_cache) >= CACHE_LIMIT
        ):
            continue
        if s.lock.acquire(blocking=False):
            try:
                s.close()
                del _cache[key]
            finally:
                s.lock.release()


def profile(
    source,
    *,
    dataset,
    field,
    date_col,
    dims,
    symbol,
    start,
    end,
    version,
    members_revision,
    unverified_axes=False,
    observation_columns=None,
    symbol_field=None,
):
    from .tw_research_archive import _kind, _stock_dimension

    identity = symbol_field or _stock_dimension(dims)
    axes = (
        tuple(observation_columns)
        if observation_columns is not None
        else ((date_col,) if date_col else ())
    )
    wide = wide_stock(dataset, field)
    s_symbol = _symbol(symbol) if symbol else None
    if s_symbol and not identity and wide != s_symbol:
        return {
            "status": "symbol_field_mismatch" if wide else "no_symbol_axis",
            "complete": False,
        }
    if (start or end) and not axes:
        return {"status": "no_date_axis", "complete": False}
    dims = tuple(dict.fromkeys((*dims, identity))) if identity else tuple(dims)
    kind = "identifier" if field in dims else _kind(source.schema.field(field).type)
    # Provider revisions / all member signatures / selections are independent fences.
    key = (
        str(source.path),
        dataset,
        version,
        members_revision,
        field,
        date_col,
        dims,
        s_symbol,
        start,
        end,
        unverified_axes,
        axes if observation_columns is not None else None,
        identity,
        tuple(
            (s["device"], s["inode"], s["size"], s["mtime_ns"], s["ctime_ns"])
            for s in source.signatures
        ),
    )
    with _guard:
        _evict()
        state = _cache.get(key)
        if state is None:
            _evict(make_room=True)
            if len(_cache) >= CACHE_LIMIT:
                return {
                    "status": "scanning",
                    "complete": False,
                    "scan": {"processed_rows": 0, "total_rows": source.rows},
                    "reason": "profile_workers_busy",
                }
            state = Profile(
                source,
                field,
                date_col,
                dims,
                s_symbol,
                identity,
                start,
                end,
                kind,
                bool(wide or set(dims) - {field, *axes}),
                dataset=dataset,
                observation_columns=axes if observation_columns is not None else None,
            )
            state.unsafe_dimension = unverified_axes
            _cache[key] = state
        state.used = monotonic()
        _cache.move_to_end(key)
        if not state.lock.acquire(blocking=False):
            return state.answer
    try:
        if not state.complete:
            state.step(source)
            try:
                source.verify()
            except (ValueError, OSError) as exc:
                raise ChangedDuringProfile(
                    "source changed during selected profile"
                ) from exc
            state.answer = state.result()
            if not state.complete:
                with _guard:
                    _arm()
        return state.answer
    except Exception:
        state.close()
        with _guard:
            _cache.pop(key, None)
        raise
    finally:
        state.lock.release()


class ChangedDuringProfile(ValueError):
    pass
