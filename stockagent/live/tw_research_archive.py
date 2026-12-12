"""Owner research reader for registered market data, not a filesystem browser.

Selectors come from the data monitor's source owners. A client selects an
ordinal from a pinned member list and a field from its verified Arrow schema;
it cannot supply a path, glob, projection expression, SQL or URL. Pagination
is by native row, not by the chart's date grain or by an arbitrary lookback.
"""

from __future__ import annotations

from collections import OrderedDict
from contextlib import ExitStack
from datetime import date, datetime
from decimal import Decimal
from functools import lru_cache
import hashlib
import math
from pathlib import Path
import re
from threading import Lock
from time import monotonic


CONTRACT = "tw_research_archive_v1"
PAGE = 64
SCAN_ROWS = 16384
_SENSITIVE = re.compile(
    r"password|passwd|credential|api[_ -]?key|access[_ -]?token|secret|authorization|\btoken\b|cookie|session_id|private_key|account_id|身分證|住址|電話|電子郵件|信箱|銀行帳號|個人帳號|^_|(?:^|_)(?:path|url|payload|html|raw_body|body|email)(?:_|$)",
    re.I,
)
_DATE = (
    "trading_date","trade_date","date","Date","timestamp","datetime",
    "report_date","observation_date","publication_date","published_at",
    "日期","資料日期","交易日期","TradeDate","period","fiscal_period","year_month","年月","統計期","基準日",
    "observation_time","event_date","event_time","start_time","open_time","time_period","TradingDate",
    "period_end","reporting_date","報告日期","公告日期","年月日","source_index",
)
_DIMS = (
    "stock_id",
    "symbol",
    "證券代號",
    "公司代號",
    "代號",
    "ticker",
    "series_id",
    "indicator",
    "contract",
    "delivery_month",
    "expiry",
    "session",
    "strike",
    "put_call",
    "broker_id",
    "分點代號",
    "持股分級",
    "industry",
    "category",
    "unit",
    "stock_code",
    "security_id",
    "security_code",
    "company_code",
    "contract_month",
    "contract_code",
    "expiration",
    "currency",
    "series",
    "frequency",
    "product_id",
    "instrument_id",
    "securities_trader_id",
    "股票代號",
    "證券代碼",
    "契約",
    "商品代號",
    "到期月份",
    "到期月份(週別)",
    "履約價格",
    "買賣權",
    "幣別",
    "futures_id",
    "options_id",
    "contract_date",
    "futures_month",
    "settlement_month",
    "delivery_month_week",
    "security_type",
    "series_name",
    "underlying_id",
    "exchange",
    "exchange_id",
    "industry_category",
    "country",
    "price_type",
    "transaction_type",
    "sector",
    "計價幣別",
    "統計項目",
)
_SOURCE_DIMS = {
    "physical:free-public:observations": ("source","dataset","entity","metric","point_in_time_state"),
    "tej:desktop:5450abaff4b4308529ffe772": ("Period",),
    "tw-public:taifex_large_trader_futures_oi": (
        "Contract","SettlementMonth","TypeOfTraders","交易人類別",
    ),
    "physical:etf:sec-companyfacts": ("ticker","taxonomy","concept","tag","unit","form","fiscal_period"),
}
_MARKET_KEYS = (
    "stock_id",
    "symbol",
    "證券代號",
    "公司代號",
    "代號",
    "ticker",
    "stock_code",
    "security_id",
    "security_code",
    "company_code",
    "股票代號",
    "證券代碼",
)
_EXTRA_AXIS = re.compile(
    r"(?:^|[_ -])(?:id|code|series|month|expiry|expiration|maturity|strike|currency|unit|category|kind|side)$",
    re.I,
)
_JOIN_AXIS = re.compile(r"[ _-]")
_MARKET_NORMAL = tuple(_JOIN_AXIS.sub("", c).casefold() for c in _MARKET_KEYS)
_MEMBERS = OrderedDict()
_NAMES = OrderedDict()
_CACHE_LOCK = Lock()
_LOCKS = tuple(Lock() for _ in range(16))


def _rules(repo):
    from .tw_research_catalog import display_families

    return display_families(repo)


def _index_source(repo, rule):
    from stockagent.live.data_monitor_inventory import (
        _feature_paths,
        _pattern_sources,
        _sorted_paths,
    )

    pattern = Path(rule.pattern).relative_to(repo).as_posix()
    if rule.kind in {"flat", "flatfiles"}:
        return _feature_paths(
            Path(rule.pattern).parent, files_only=rule.kind == "flatfiles"
        )
    if rule.kind == "raw":
        return _sorted_paths(p for p in repo.glob(pattern) if p.is_file())
    if rule.kind in {"exact", "pattern"}:
        return _pattern_sources(repo, pattern)
    raise ValueError("unsupported source membership authority")


def _members(repo, rule):
    # No global filesystem or footer sweep. Directory enumeration is scoped
    # to a single requested family; ephemeral membership never certifies values.
    key = (str(repo), rule.owner, rule.pattern)
    with _LOCKS[hash(key) % len(_LOCKS)]:
        try:
            st = rule.prefix.stat()
            witness = st.st_dev, st.st_ino, st.st_mtime_ns
        except FileNotFoundError:
            witness = None
        with _CACHE_LOCK:
            saved = _MEMBERS.get(key)
            if saved and saved[0] == witness and monotonic() < saved[1]:
                _MEMBERS.move_to_end(key)
                return saved[2:]
        paths = tuple(_index_source(repo, rule))
        h = hashlib.sha256(rule.owner.encode())
        root_prefix=repo.as_posix().rstrip("/")+"/"
        for p in paths:
            key_path=p.as_posix()
            if not key_path.startswith(root_prefix):raise ValueError("unregistered archive member")
            h.update(b"\0" + key_path[len(root_prefix):].encode())
        version = h.hexdigest()[:24]
        with _CACHE_LOCK:
            _MEMBERS[key] = witness, monotonic() + 30, paths, version
            _MEMBERS.move_to_end(key)
            if len(_MEMBERS) > 24:
                _MEMBERS.popitem(last=False)
        return paths, version


def _label(path, rule):
    return _relative_label(path, rule.prefix.as_posix().rstrip("/")+"/")


def _relative_label(path, prefix):
    raw=path.as_posix()
    if not raw.startswith(prefix):raise ValueError("member outside registered family")
    relative=raw[len(prefix):]
    return (
        relative.removesuffix(".source.json")
        .removesuffix(".manifest.json")
        .removesuffix(".parquet")
    )


def _member_page(paths, revision, rule, term, offset):
    """No per-member path or label work for members outside an unfiltered page.

    Search labels belong to the ordered membership generation, not file contents.
    Values and column reads still go through the original snapshot proof.
    """
    prefix=rule.prefix.as_posix().rstrip("/")+"/"
    if not term:
        return len(paths),[{"index":i,"label":_relative_label(p,prefix)}
                           for i,p in enumerate(paths[offset:offset+PAGE],offset)]
    key=prefix,rule.owner,revision
    def pairs():
        for path in paths:
            shown=_relative_label(path,prefix)
            yield shown,shown.casefold()
    if len(paths)<=100000:
        with _LOCKS[hash(key)%len(_LOCKS)]:
            with _CACHE_LOCK:
                labels=_NAMES.get(key)
                if labels is not None:_NAMES.move_to_end(key)
            if labels is None:
                labels=tuple(pairs())
                with _CACHE_LOCK:
                    _NAMES[key]=labels
                    if len(_NAMES)>4:_NAMES.popitem(last=False)
    else:labels=pairs()
    page=[];total=0
    for i,(label,folded) in enumerate(labels):
        if term in folded:
            if offset<=total<offset+PAGE:page.append({"index":i,"label":label})
            total+=1
    return total,page


def _admitted_parent(repo, path):
    relative = path.relative_to(repo)
    if not relative.parts:
        return False
    root = repo / relative.parts[0]
    if root.is_symlink():
        # The registered public-market owner moved its whole logical root.
        # Admit this exact owner, never an arbitrary symlink under a dataset.
        allowed = repo / "service_data/stockagent-live" / root.name
        if root.name not in {"data_tw_public","data_bybit"}:
            return False
        try:
            if not root.samefile(allowed):
                return False
        except OSError:
            return False
    return path.parent.resolve() == root.resolve().joinpath(*relative.parts[1:-1])


def _safe_field(name):
    return (
        isinstance(name, str)
        and 0 < len(name) <= 320
        and not _SENSITIVE.search(name)
        and all(ord(c) >= 32 for c in name)
    )


def _admitted_field(dataset, name):
    # News exposes a headline/time/source index. The source owner's articles
    # and documents tables also carry licensed bodies under different names.
    return _safe_field(name) and not (
        dataset.startswith("news:manifest:")
        and name.lower()
        in {
            "text",
            "body",
            "content",
            "fulltext",
            "full_text",
            "article_text",
            "body_text",
            "raw_text",
        }
    )


def _display(value):
    if value is None or isinstance(value, bool):
        return value
    if type(value) is int:
        return str(value) if abs(value) > 2**53 - 1 else value
    if isinstance(value, Decimal):
        return str(value) if value.is_finite() else None
    if type(value) is float:
        return value if math.isfinite(value) else None
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, str) and len(value) <= 4096 and not _private_text(value):
        return value
    return None


def _private_text(value):
    low = value.strip().lower()
    return (
        low.startswith(
            (
                "/",
                "\\",
                "http://",
                "https://",
                "file:",
                "data:",
                "bearer ",
                "-----begin",
            )
        )
        or bool(re.match(r"^[a-z]:[\\/]", low))
        or any(s in low for s in ("access_token=", "api_key=", "password="))
    )


def _trusted_numeric_spelling(dataset, field, source_value):
    # A few official reports store numeric values as scalar text. Do not
    # generalize this to IDs, period labels, padded codes or arbitrary archives.
    native_report = dataset.startswith("tw-public:") and re.search(r"t187ap(?:05|06|07)_",dataset)
    measurement = field.startswith(("營業收入-","營業收入－","營業成本","營業利益","基本每股盈餘","稀釋每股盈餘"))
    known_measurement = native_report and measurement or (dataset,field) in {
        ("tej:desktop:5450abaff4b4308529ffe772","Highest Rate"),
        ("tw-public:taifex_large_trader_futures_oi","全市場未沖銷部位數"),
    }
    if not (known_measurement and isinstance(source_value,str) and len(source_value)<=48):
        return None
    spelling=source_value.strip()
    if not re.fullmatch(r"[+-]?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?",spelling):
        return None
    v=float(spelling.replace(",",""))
    return v if math.isfinite(v) and abs(v)<=2**53-1 else None


def _source_version(source):
    witness = (
        source.path,
        source.byte_sha256,
        *(
            source.before[k]
            for k in ("device", "inode", "size", "mtime_ns", "ctime_ns")
        ),
    )
    return hashlib.sha256(str(witness).encode()).hexdigest()[:24]


def _kind(dtype):
    import pyarrow.types as t

    if t.is_integer(dtype) or t.is_floating(dtype) or t.is_decimal(dtype):
        return "number"
    if (
        t.is_string(dtype)
        or t.is_large_string(dtype)
        or t.is_dictionary(dtype)
        and _kind(dtype.value_type) == "text"
    ):
        return "text"
    if t.is_date(dtype) or t.is_timestamp(dtype):
        return "date"
    if t.is_boolean(dtype):
        return "flag"
    return "structured"


def _stock_dimension(dims):
    by_name = {_JOIN_AXIS.sub("", c).casefold(): c for c in dims}
    # coid enters the dimension list only for the registered TEJ namespace.
    return next(
        (by_name[k] for k in _MARKET_NORMAL if k in by_name), by_name.get("coid")
    )


def _native_date(val):
    if isinstance(val, (date, datetime)):
        return val.isoformat()[:10]
    if isinstance(val, str) and re.match(r"^\d{4}-\d{2}-\d{2}(?:[ T]|$)", val):
        try:
            return date.fromisoformat(val[:10]).isoformat()
        except ValueError:
            pass
    if isinstance(val, str) and re.fullmatch(r"\d{8}", val):
        try:
            return date.fromisoformat(val).isoformat()
        except ValueError:
            pass
    return None


def _bounds(source, name):
    if not name:
        return None
    lows, highs = [], []
    for footer in source.member_footers:
        for i in range(footer.num_row_groups):
            group = footer.row_group(i)
            if not group.num_rows:
                continue
            # Use the leaf's real path; nested fields can shift Arrow ordinals.
            column = next(
                (
                    group.column(j)
                    for j in range(group.num_columns)
                    if group.column(j).path_in_schema == name
                ),
                None,
            )
            stats = column.statistics if column is not None else None
            if stats is None or not stats.has_min_max:
                return None
            low, high = _native_date(stats.min), _native_date(stats.max)
            if low is None or high is None:
                return None
            lows.append(low)
            highs.append(high)
    return [min(lows), max(highs)] if lows else None


def _outside(footer_group, field, lo, hi):
    if not field or not (lo or hi):
        return False
    column = next(
        (
            footer_group.column(i)
            for i in range(footer_group.num_columns)
            if footer_group.column(i).path_in_schema == field
        ),
        None,
    )
    stats = column.statistics if column is not None else None
    if stats is None or not stats.has_min_max:
        return False
    # Only full native date statistics can justify skipping this entire group.
    a, b = _native_date(stats.min), _native_date(stats.max)
    return bool(a and b and (lo and b < lo or hi and a > hi))


def _records(
    source, field, *, date_col, dims, symbol, start, end, position, limit, wide=None,
    dataset="",observation_columns=None,symbol_field=None,
):
    """Resume at a physical row, skipping unrelated row groups without decoding them."""
    import pyarrow.parquet as pq
    from .tw_research_archive_axes import native_observation
    from .tw_research_history_profile import _symbol

    axes = tuple(observation_columns) if observation_columns is not None else (date_col,) if date_col else ()
    capture = "date" if dataset.startswith("tw-public:") and "date" in source.schema.names and "date" not in axes else None
    keys = list(dict.fromkeys([field, *axes, *dims, *([capture] if capture else [])]))
    symbol_col = symbol_field or _stock_dimension(dims)
    if symbol_col and symbol_col not in keys:keys.append(symbol_col)
    if symbol and not symbol_col and wide != symbol:
        return {
            "status": "symbol_field_mismatch" if wide else "no_symbol_axis",
            "rows": [],
            "next_position": None,
        }
    if (start or end) and not axes:
        return {"status": "no_date_axis", "rows": [], "next_position": None}
    records, examined, at, cursor = [], 0, 0, position
    for member, footer in zip(source.members, source.member_footers, strict=True):
        if at + footer.num_rows <= position:
            at += footer.num_rows
            continue
        with pq.ParquetFile(member, memory_map=False, metadata=footer) as parquet:
            for group_no in range(footer.num_row_groups):
                group = footer.row_group(group_no)
                qty = group.num_rows
                if at + qty <= position or (
                    len(axes)==1 and date_col==axes[0] and date_col
                    and _kind(source.schema.field(date_col).type) == "date"
                    and _outside(group, date_col, start, end)
                ):
                    at += qty
                    continue
                for batch in parquet.iter_batches(
                    batch_size=512, row_groups=[group_no], columns=keys
                ):
                    if at + batch.num_rows <= position:
                        at += batch.num_rows
                        continue
                    skip = max(0, position - at)
                    for i, row in enumerate(batch.slice(skip).to_pylist(), at + skip):
                        cursor = i + 1
                        examined += 1
                        t = native_observation(row, axes, dataset=dataset) if axes else None
                        day = date.fromordinal(t[0]).isoformat() if t else None
                        through = date.fromordinal(t[1]).isoformat() if t else None
                        candidate = _symbol(row.get(symbol_col)) if symbol else ""
                        if (
                            (
                                not symbol
                                or (
                                    candidate == symbol
                                    if symbol_col
                                    else wide == symbol
                                )
                            )
                            and (not start or through is not None and through >= start)
                            and (not end or day is not None and day <= end)
                        ):
                            value = _display(row[field])
                            period = t and t[3] in {"month","quarter","year"}
                            clock_values = [str(v) for key in axes if (v:=_display(row[key])) is not None]
                            numeric=_trusted_numeric_spelling(dataset,field,value)
                            records.append(
                                {
                                    "row": cursor,
                                    "date": day if t and not period else None,
                                    **({"source_time":clock_values[0]} if t and t[3]=="timestamp" and clock_values else {}),
                                    **(
                                        {
                                            "native_period": " / ".join(clock_values),
                                            "period_start": day,
                                            "period_end": through,
                                        }
                                        if period
                                        else {}
                                    ),
                                    "value": value,
                                    **({"chart_value":numeric} if numeric is not None else {}),
                                    **({"capture_date":observed} if capture and (observed:=_native_date(row.get(capture))) else {}),
                                    "state": "null"
                                    if row[field] is None
                                    else "not_displayable"
                                    if value is None
                                    else "observed",
                                    "dimensions": {k: _display(row[k]) for k in dims},
                                }
                            )
                        if len(records) >= limit or examined >= SCAN_ROWS:
                            return {
                                "status": "observed" if records else "search_continues" if cursor<source.rows else "not_observed",
                                "rows": records,
                                "next_position": cursor
                                if cursor < source.rows
                                else None,
                            }
                    at += batch.num_rows
    return {
        "status": "observed" if records else "not_observed",
        "rows": records,
        "next_position": None,
    }


def _witness(p):
    stat = p.stat()
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_ctime_ns, stat.st_mtime_ns)


@lru_cache(maxsize=128)
def _matches_receipt(path, witness, expected):
    with path.open("rb") as f:
        actual = hashlib.file_digest(f, "sha256").hexdigest()
    return actual == expected and _witness(path) == witness


def build_archive(repo: Path, query: dict, *, owner: bool) -> dict:
    if not owner:
        raise PermissionError("research archive requires the owner listener")
    with ExitStack() as workset:
        return _build_archive(repo, query, workset)


def _build_archive(repo: Path, query: dict, workset: ExitStack) -> dict:
    from stockagent.live.data_monitor_inventory import PHYSICAL_FAMILIES
    from .tw_research_archive_axes import symbol_column, time_columns
    from .tw_research_history_profile import ChangedDuringProfile, wide_stock
    from .tw_research_snapshot import verified_research_snapshot

    repo = repo.resolve()
    section = query["kind"]
    out = {
        "contract": CONTRACT,
        "read_only": True,
        "kind": section,
        "status": "observed",
    }
    if section == "datasets":
        from .tw_research_provider_archive import provider_catalog

        rules = _rules(repo)
        out["datasets"] = [
            {
                "id": k,
                "label": PHYSICAL_FAMILIES[k.removeprefix("physical:")][1]
                if k.startswith("physical:")
                else k,
                "family": k.split(":")[0],
            }
            for k in sorted(rules)
        ]
        out["datasets"].extend(
            {"id": k, "label": v, "family": k.split(":")[0]}
            for k, v in sorted(provider_catalog(repo).items())
        )
        return out
    source_id = query["dataset"]
    out.update(dataset=source_id)
    expected_sha = expected_rows = None
    fixed_content_version = None
    if source_id.startswith(("finmind:", "tej:", "news:")):
        from .tw_research_provider_archive import provider_selection

        # A profile is a second projection of the SAME admitted records, not
        # another provider endpoint, source namespace, path or permission.
        selection_query = dict(query, kind="records") if section == "profile" else query
        selected = provider_selection(repo, selection_query, workset=workset)
        # Never serialize a provider's private receipt, path or internal map.
        out.update(
            (k, selected[k])
            for k in (
                "status",
                "members_revision",
                "member_count",
                "total",
                "offset",
                "members",
                "next_offset",
                "member_label",
            )
            if k in selected
        )
        if section == "members" or selected["status"] != "observed":
            return out
        logical = selected["source_path"]
        expected_sha = selected["expected_sha"]
        expected_rows = selected.get("expected_rows")
        fixed_content_version = selected.get('fixed_content_version')
        out["member"] = query["member"]
    else:
        rules = _rules(repo)
        if source_id not in rules:
            raise ValueError("unregistered research dataset")
        rule = rules[source_id]
        paths, membership = _members(repo, rule)
        out.update(members_revision=membership, member_count=len(paths))
        if query.get("members_revision", membership) != membership:
            return {**out, "status": "source_changed"}
        if section == "members":
            term = query.get("q", "").casefold()
            offset = query.get("offset", 0)
            total, page = _member_page(paths,membership,rule,term,offset)
            return {
                **out,
                "total": total,
                "offset": offset,
                "members": page,
                "next_offset": offset + PAGE if offset + PAGE < total else None,
            }
        idx = query["member"]
        if not 0 <= idx < len(paths):
            return {**out, "status": "member_missing"}
        original = paths[idx]
        logical = original.with_name(original.name.removesuffix(".source.json"))
        if any(
            p.is_symlink()
            for p in (
                original,
                logical,
                logical.with_name(logical.name + ".source.json"),
                logical.with_name(logical.name + ".manifest.json"),
            )
        ) or not _admitted_parent(repo, original):
            return {**out, "status": "redirected_member"}
        if not (
            logical.name.endswith(".parquet")
            or logical.name.endswith(".parquet.manifest.json")
        ):
            return {**out, "status": "unsupported_storage"}
        out.update(member=idx, member_label=_label(original, rule))
    try:
        with verified_research_snapshot(logical) as snapshot:
            if expected_sha is not None and (
                snapshot.path != logical
                or not (
                    snapshot.byte_sha256 == expected_sha
                    if snapshot.byte_sha256
                    else _matches_receipt(
                        snapshot.path, _witness(snapshot.path), expected_sha
                    )
                )
                or expected_rows is not None
                and snapshot.rows != expected_rows
            ):
                return {**out, "status": "receipt_mismatch"}
            version = fixed_content_version or _source_version(snapshot)
            out.update(version=version, source_rows=snapshot.rows)
            if query.get("version", version) != version:
                return {**out, "status": "source_changed"}
            names = snapshot.schema.names
            native_default = next((c for c in _DATE if c in names), None)
            if source_id.startswith("tej:") and "mdate" in names:
                native_default = "mdate"
            if native_default is None:
                names_i={c.casefold(): c for c in names if _admitted_field(source_id,c)}
                native_default=next((names_i[c.casefold()] for c in _DATE if c.casefold() in names_i),None)
            axes = time_columns(source_id,names,native_default)
            time_field = axes[0] if axes else None
            # For temporal pairs footer statistics on either column alone do not
            # certify an observed span. Both raw and profile use the native pair.
            chart_clock = time_field if axes == (native_default,) or (
                len(axes)==1 and _kind(snapshot.schema.field(time_field).type)=="date"
            ) else None
            exact_symbol = symbol_column(source_id,names)
            market_dims = [c for c in names if _admitted_field(source_id,c)
                and _JOIN_AXIS.sub("",c).casefold() in _MARKET_NORMAL and _kind(snapshot.schema.field(c).type)!="structured"]
            if source_id.startswith("tej:"):
                market_dims += [c for c in names if c.casefold()=="coid" and _kind(snapshot.schema.field(c).type)!="structured"]
            symbol_axis = exact_symbol or _stock_dimension(market_dims)
            taiwan_source=(source_id.startswith(("tw-public:","tej:","physical:tw-","physical:finlab:"))
                or source_id.startswith("finmind:") and source_id.rsplit(":",1)[1].startswith("TaiwanStock"))
            wide_mode=source_id=="physical:finlab:downloaded-datasets" and any(wide_stock(source_id,c) for c in names)
            def identity_field(c):
                return c in axes or c in _DIMS or c==symbol_axis or c=="date" or c in market_dims
            out.update(date_field=time_field,date_columns=list(axes),
                symbol_mode="row_axis" if symbol_axis and taiwan_source else "wide_columns" if wide_mode else "none")
            if section == "columns":
                term = query.get("q", "").casefold()
                fields = [c for c in snapshot.schema if term in c.name.casefold()]
                offset = query.get("offset", 0)
                out.update(
                    total=len(fields),
                    offset=offset,
                    next_offset=offset + PAGE if offset + PAGE < len(fields) else None,
                    available_dates=_bounds(snapshot, chart_clock),
                    columns=[
                        {
                            "key": f.name,
                            "kind": _kind(f.type),
                            **({"symbol":s} if (s:=wide_stock(source_id,f.name)) else {}),
                            "can_read": _admitted_field(source_id, f.name)
                            and _kind(f.type) != "structured",
                        }
                        for f in fields[offset : offset + PAGE]
                    ],
                )
            else:
                field = query["field"]
                if (
                    field not in names
                    or not _admitted_field(source_id, field)
                    or _kind(snapshot.schema.field(field).type) == "structured"
                ):
                    return {**out, "status": "field_not_displayable"}
                dims = [
                    c
                    for c in dict.fromkeys((*_DIMS,*_SOURCE_DIMS.get(source_id,())))
                    if c in names
                    and _kind(snapshot.schema.field(c).type) != "structured"
                ]
                if source_id.startswith("tej:"):
                    dims.extend(
                        c
                        for c in names
                        if c.casefold() == "coid"
                        and c not in dims
                        and _kind(snapshot.schema.field(c).type) != "structured"
                    )
                dims.extend(
                    c
                    for c in names
                    if c not in dims
                    and _JOIN_AXIS.sub("", c).casefold() in _MARKET_NORMAL
                    and _admitted_field(source_id, c)
                    and _kind(snapshot.schema.field(c).type) != "structured"
                )
                if symbol_axis and symbol_axis not in dims:dims.append(symbol_axis)
                if section == "profile":
                    from .tw_research_history_profile import profile

                    extra = [
                        c
                        for c in names
                        if c not in dims
                        and c not in (*axes, field)
                        # In this exact owner's monthly-revenue table this is
                        # the reported month, NOT a second contract or stock.
                        and not (
                            source_id.startswith("finmind:")
                            and source_id.endswith(":TaiwanStockMonthRevenue")
                            and c.casefold() == "revenue_month"
                        )
                        and (
                            _EXTRA_AXIS.search(c)
                            or _JOIN_AXIS.sub("", c).casefold() in _MARKET_NORMAL
                        )
                        and _admitted_field(source_id, c)
                        and _kind(snapshot.schema.field(c).type) != "structured"
                    ]
                    # Scope proof is optional; never decode an unbounded axis
                    # list or assume unexamined contract classes are identical.
                    overflow = len(extra) > 24
                    dims = dims + extra[:24]
                    out.update(
                        field=field,
                        value_kind=_kind(snapshot.schema.field(field).type),
                        dimensions=dims,
                        **profile(
                            snapshot,
                            dataset=source_id,
                            field=field,
                            date_col=time_field,
                            dims=dims,
                            symbol=query.get("symbol"),
                            start=query.get("start"),
                            end=query.get("end"),
                            version=version,
                            members_revision=out["members_revision"],
                            unverified_axes=overflow,
                            observation_columns=axes,symbol_field=symbol_axis,
                        ),
                    )
                    return out
                if section != "records":
                    raise ValueError("unsupported archive section")
                out.update(
                    field=field,
                    value_kind=_kind(snapshot.schema.field(field).type),
                    identifier=identity_field(field),
                    dimensions=dims,
                    position=query.get("position", 0),
                    **_records(
                        snapshot,
                        field,
                        date_col=time_field,
                        dims=dims,
                        symbol=query.get("symbol"),
                        start=query.get("start"),
                        end=query.get("end"),
                        position=query.get("position", 0),
                        limit=PAGE,
                        wide=wide_stock(source_id, field),
                        dataset=source_id,observation_columns=axes,symbol_field=symbol_axis,
                    ),
                )
    except ChangedDuringProfile:
        return {
            "contract": CONTRACT,
            "read_only": True,
            "kind": section,
            "dataset": source_id,
            "status": "source_changed",
            "complete": False,
        }
    except (OSError, KeyError, ValueError, TypeError, OverflowError):
        # Do not echo local paths, exception messages or stale partial rows.
        return {
            "contract": CONTRACT,
            "read_only": True,
            "kind": section,
            "dataset": source_id,
            "status": "source_unavailable",
        }
    return out
