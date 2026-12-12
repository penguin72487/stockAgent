"""Server-only selectors for receipt-owned research tables (never a file browser).

Only the owner route may call these functions. Successful row selection returns
an INTERNAL path and expected digest/count; its caller must check both inside
the same ParquetSource fence as schema/row reads. No data values, credentials,
raw request JSON, external lookups or write connections belong here.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import threading
from collections import OrderedDict
from contextlib import contextmanager
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path


PAGE = 64
_NEWS = {
    "articles": "文章與標題",
    "article_stocks": "文章－個股關聯",
    "documents": "去重文本",
    "metadata_observations": "來源中繼資料觀測",
}
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,90}")
_SCOPE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,80}")
_SHA = re.compile(r"[a-f0-9]{64}")
_TASK = re.compile(r"[a-f0-9]{24}")
_REQUEST = re.compile(r"[a-f0-9]{32}")
_NEWS_GEN = r"versions/[0-9]{8}T[0-9]{6}Z-[a-f0-9]{8}"
_TEJ_SCOPES = ("editable_source_scope_v1", "legacy_scope_unverified_v3")
_LOCK = threading.RLock()
_ISSUED = OrderedDict()
_VIEWS = OrderedDict()
_COUNTS = OrderedDict()


class _Unavailable(Exception):
    def __init__(self, status):
        self.status = status


def _sig(p):
    st = p.stat()
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _digest(value, length=24):
    return hashlib.sha256(
        json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()[:length]


def _trusted(root, relative):
    rel = Path(relative)
    if rel.is_absolute() or ".." in rel.parts or not rel.parts:
        raise _Unavailable("redirected_member")
    p = root / rel
    try:
        redirected = p.resolve(strict=False) != p or p.is_symlink()
    except (OSError, RuntimeError):
        raise _Unavailable("redirected_member") from None
    if redirected:
        raise _Unavailable("redirected_member")
    return p


@lru_cache(maxsize=80)
def _json_at(p, sig):
    with p.open("rb") as f:
        raw = f.read(sig[2] + 1)
    if len(raw) != sig[2] or sig != _sig(p):
        raise _Unavailable("source_changed")
    d = json.loads(raw)
    if not isinstance(d, dict):
        raise _Unavailable("receipt_mismatch")
    return d


def _doc(root, relative, cap=256 * 1024):
    return _doc_at(_trusted(root, relative), cap)


def _doc_at(p, cap=256 * 1024):
    try:
        sig = _sig(p)
    except FileNotFoundError:
        raise _Unavailable("receipt_unavailable") from None
    if not 0 < sig[2] <= cap:
        raise _Unavailable("receipt_mismatch")
    return _json_at(p, sig)


@contextmanager
def _db(root, relative):
    p = _trusted(root, relative)
    try:
        ident = _sig(p)[:2]
    except FileNotFoundError:
        raise _Unavailable("source_unavailable") from None
    con = sqlite3.connect(p.as_uri() + "?mode=ro", uri=True, timeout=0.4)
    try:
        con.row_factory = sqlite3.Row
        con.execute("pragma query_only=ON")
        con.execute("begin")
        yield con, ident
        if _sig(p)[:2] != ident:
            raise _Unavailable("source_changed")
    finally:
        con.close()


def _remember(cache, key, value, maximum):
    with _LOCK:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > maximum:
            cache.popitem(last=False)


@lru_cache(maxsize=4)
def _news_manifest(root, msig, vsig):
    m = _doc(root, "data_news/manifest.json", 32 * 1024**2)
    v = _doc(root, "data_news/verification.json", 1024**2)
    generation = m.get("generation")
    sha = hashlib.sha256(json.dumps(m, sort_keys=True).encode()).hexdigest()
    parts = m.get("parts")
    if (
        m.get("state") != "ready"
        or m.get("contract_version") != 2
        or not isinstance(generation, str)
        or not re.fullmatch(_NEWS_GEN, generation)
        or v.get("state") != "verified"
        or v.get("generation") != generation
        or v.get("manifest_content_sha256") != sha
        or not isinstance(parts, list)
        or v.get("parts_verified") != len(parts)
        or v.get("row_counts") != m.get("row_counts")
    ):
        raise _Unavailable("receipt_mismatch")
    by = {table: [] for table in _NEWS}
    seen = set()
    for part in parts:
        kind = part.get("table_name")
        rp = part.get("path")
        if (
            kind not in by
            or not isinstance(rp, str)
            or rp in seen
            or not re.fullmatch(
                _NEWS_GEN + "/" + kind + r"/part-[0-9]{6,12}\.parquet", rp
            )
            or not _SHA.fullmatch(str(part.get("sha256")))
            or type(part.get("rows")) is not int
            or part["rows"] < 0
            or type(part.get("bytes")) is not int
            or part["bytes"] <= 0
        ):
            raise _Unavailable("receipt_mismatch")
        seen.add(rp)
        by[kind].append((rp, part["sha256"], part["rows"], part["bytes"]))
    if (
        m["row_counts"] != {k: sum(x[2] for x in rows) for k, rows in by.items()}
        or v.get("bytes_verified") != sum(x[3] for rows in by.values() for x in rows)
        or _sig(_trusted(root, "data_news/manifest.json")) != msig
        or _sig(_trusted(root, "data_news/verification.json")) != vsig
    ):
        raise _Unavailable("receipt_mismatch")
    return sha, {k: tuple(v) for k, v in by.items()}


def _news(root):
    return _news_manifest(
        root,
        _sig(_trusted(root, "data_news/manifest.json")),
        _sig(_trusted(root, "data_news/verification.json")),
    )


def _finmind_inventory(root, tier):
    series = _doc(root, f"data_finmind/{tier}/status.json", 2 * 1024**2).get(
        "series", {}
    )
    if not isinstance(series, dict):
        return {}
    return {
        f"finmind:{tier}:{k}": f"FinMind {tier}｜{k}"
        for k, v in series.items()
        if _NAME.fullmatch(k)
        and isinstance(v, dict)
        and any(type(v.get(f)) is int and v[f] > 0 for f in ("rows", "retained_rows"))
    }


def _desktop_inventory(root):
    with _db(root, "data_tej/queue.sqlite3") as (c, _):
        # The source's compound covering index starts with scope/table/kind/state.
        # Do not query the multi-GB tasks table to discover all table names.
        sql = """select t.table_id,t.name from tables t where exists
               (select 1 from tasks a where a.scope_contract in (?,?) and a.table_id=t.table_id
                and a.kind='download' and a.state='complete' and a.actual_rows>0)"""
        return {
            f"tej:desktop:{r[0]}": "TEJ Smart Wizard｜" + str(r[1] or r[0])[:160]
            for r in c.execute(sql, _TEJ_SCOPES)
            if _TASK.fullmatch(str(r[0]))
        }


def _api_table(code):
    pieces = code.split(".")
    if len(pieces) != 2 or any(
        not re.fullmatch("[a-zA-Z0-9_]{1,50}", p) for p in pieces
    ):
        raise _Unavailable("unregistered_dataset")
    return "/".join(pieces)


def _api_inventory(root):
    with _db(root, "data_tej/api_trial_v1/queue.sqlite3") as (c, _):
        native = [
            t
            for (t,) in c.execute(
                "select distinct table_id from pages where rows>0 and parquet_path is not null"
            )
        ]
    try:
        names = {
            r["table_id"]: str(r.get("name") or r["table_id"])[:160]
            for r in _doc(
                root, "data_tej/api_trial_v1/scope_inventory.json", 2 * 1024**2
            ).get("tables", [])
            if isinstance(r, dict) and "table_id" in r
        }
    except _Unavailable:
        names = {}
    return {
        f"tej:api:{n.replace('/', '.')}": "TEJ API｜" + names.get(n, n)
        for n in native
        if isinstance(n, str)
        and re.fullmatch(r"[A-Za-z0-9_]{1,50}/[A-Za-z0-9_]{1,50}", n)
    }


def provider_catalog(repo):
    """Enumerate accepted/parquet-backed families from their registered owners only."""
    root = Path(repo).resolve(strict=True)
    out = {}
    for func, args in (
        (_finmind_inventory, ("complement",)),
        (_finmind_inventory, ("sponsor",)),
        (_desktop_inventory, ()),
        (_api_inventory, ()),
    ):
        try:
            out.update(func(root, *args))
        except (_Unavailable, OSError, ValueError, TypeError, sqlite3.Error):
            pass
    try:
        _, tables = _news(root)
        out.update(
            {
                f"news:manifest:{k}": "新聞研究封存｜" + _NEWS[k]
                for k, v in tables.items()
                if v
            }
        )
    except (_Unavailable, OSError, ValueError, TypeError):
        pass
    return out


def _native_id(ds, identity):
    # 52-bit lookup handle is exact for JS numbers. It is not authority: every
    # lookup additionally requires the full issued native key, dataset and view.
    return int(_digest((ds, identity), 13), 16)


def _published_member(rev, ds, native, label):
    handle = _native_id(ds, native)
    key = rev, ds, handle
    with _LOCK:
        old = _ISSUED.get(key)
        if old is not None and old != native:
            raise _Unavailable("source_changed")  # never route a hash collision
        _remember(_ISSUED, key, native, 16384)
    return {"index": handle, "label": label[:260]}


def _member_key(rev, ds, handle):
    with _LOCK:
        value = _ISSUED.get((rev, ds, handle))
    if value is None:
        raise _Unavailable("source_changed")
    return value


def _basis(q, namespace, snapshot):
    requested = q.get("members_revision")
    rev = _digest((namespace, snapshot))
    if requested and requested != rev:
        raise _Unavailable("source_changed")
    return rev


def _mark(base, rev, total, offset, rows):
    return {
        **base,
        "members_revision": rev,
        "total": total,
        "offset": offset,
        "members": rows,
        "next_offset": offset + len(rows)
        if offset + len(rows) < total and rows
        else None,
    }


def _result(root, prefix, rel, sha, rows, byte_count=None):
    return _result_at(_trusted(root, prefix/rel), sha, rows, byte_count)


def _result_at(path, sha, rows, byte_count=None):
    if (
        not isinstance(sha, str)
        or not _SHA.fullmatch(sha)
        or type(rows) is not int
        or rows < 0
    ):
        raise _Unavailable("receipt_mismatch")
    if not path.is_file():
        raise _Unavailable("cold_unavailable")
    if byte_count is not None and (
        type(byte_count) is not int or _sig(path)[2] != byte_count
    ):
        raise _Unavailable("receipt_mismatch")
    return {"source_path": path, "expected_sha": sha, "expected_rows": rows}


@lru_cache(maxsize=16)
def _legacy_api_proof(
    raw_path,
    raw_generation,
    parquet_path,
    pq_generation,
    raw_sha,
    native,
    rows,
    columns_json,
    fallback,
):
    """Older TEJ API receipts pin raw JSON, not the Parquet bytes. Require
    full native row/column parity before using the digest of the local bytes.
    Never take a hash of an unverified local table and call it a receipt.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    if raw_generation[2] > 64 * 1024**2 or pq_generation[2] > 64 * 1024**2:
        raise _Unavailable("missing_parquet_proof")
    raw = raw_path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != raw_sha:
        raise _Unavailable("receipt_mismatch")
    native_table = json.loads(raw, parse_float=Decimal).get("datatable", {})
    columns = native_table.get("columns")
    values = native_table.get("data")
    if (
        columns != json.loads(columns_json)
        or not isinstance(columns, list)
        or not isinstance(values, list)
        or len(values) != rows
        or not all(isinstance(r, list) and len(r) == len(columns) for r in values)
    ):
        raise _Unavailable("receipt_mismatch")
    names = [c["name"] for c in columns]
    if len(set(names)) != len(names):
        raise _Unavailable("receipt_mismatch")
    with parquet_path.open("rb") as f:
        verified_sha = hashlib.file_digest(f, "sha256").hexdigest()
        f.seek(0)
        with pq.ParquetFile(f) as pf:
            md = pf.schema_arrow.metadata or {}
            if (
                pf.schema_arrow.names != names
                or pf.metadata.num_rows != rows
                or md.get(b"source_table_id") != native.encode()
                or md.get(b"source_contract") != b"tej_trial_native_pages_v1"
                or json.loads(md.get(b"source_columns", b"null")) != columns
            ):
                raise _Unavailable("receipt_mismatch")
            actual = pf.read()
    for i, col in enumerate(columns):
        expected = [r[i] for r in values]
        name = col["name"]
        if name in fallback:
            target = pa.array(
                [str(v) if v is not None else None for v in expected], pa.string()
            )
        else:
            m = re.fullmatch(r"decimal\(([0-9]+),([0-9]+)\)", str(col.get("type", "")))
            if m:
                target = pa.array(
                    [Decimal(str(v)) if v is not None else None for v in expected],
                    type=pa.decimal128(*map(int, m.groups())),
                )
            else:
                target = pa.array(expected)
        if not actual.column(name).combine_chunks().equals(target):
            raise _Unavailable("receipt_mismatch")
    if _sig(raw_path) != raw_generation or _sig(parquet_path) != pq_generation:
        raise _Unavailable("source_changed")
    return verified_sha


def _finmind_state(c, dbpath):
    try:
        r = c.execute(
            "select epoch,seq,token from finmind_monitor_meta_v1 where id=1"
        ).fetchone()
        if r:
            return ("queue", *r)
    except sqlite3.OperationalError:
        pass
    # Conservative fallback for older owners without the native change journal.
    wal = dbpath.with_name(dbpath.name + "-wal")
    return ("file", _sig(dbpath), _sig(wal) if wal.exists() else None)


def _finmind_view(c, ns, dataset, state, q):
    ds = q["dataset"]
    current = _digest((ns, state))
    old = q.get("members_revision")
    if not old or old == current:
        _remember(_VIEWS, (ds, current), (ns, state), 128)
        return current
    with _LOCK:
        saved = _VIEWS.get((ds, old))
    if not saved or saved[0] != ns:
        raise _Unavailable("source_changed")
    previous = saved[1]
    if previous == state:
        return old
    if previous[0] != "queue" or state[0] != "queue" or previous[1] != state[1]:
        raise _Unavailable("source_changed")
    if q["kind"] != "members":
        # An unrelated acquisition cannot change the issued primary key. Its
        # current state/receipt and the reader's source version are rechecked.
        return old
    if not 0 < state[2] - previous[2] <= 4096:
        raise _Unavailable("source_changed")
    seq, token = previous[2], previous[3]
    for ev, key, prior, nxt in c.execute(
        "select seq,task_key,previous,token from finmind_monitor_events_v1 "
        "where seq>? and seq<=? order by seq",
        (seq, state[2]),
    ):
        native = json.loads(key)
        if (
            not isinstance(native, list)
            or len(native) != 3
            or ev != seq + 1
            or prior != token
            or native[0] == dataset
        ):
            raise _Unavailable("source_changed")
        seq, token = ev, nxt
    if (seq, token) != (state[2], state[3]):
        raise _Unavailable("source_changed")
    _remember(_VIEWS, (ds, old), (ns, state), 128)
    return old


def _finmind_search(term):
    """Indexable ID/partition prefixes. A date alone denotes the whole-market stream."""
    if not term:
        return "", ()
    fields = term.split(maxsplit=1)
    if len(fields) == 1 and re.fullmatch(
        r"[12][0-9]{3}(?:-[0-9-]*)?|history", fields[0]
    ):
        return " and data_id='' and partition>=? and partition<?", (
            fields[0],
            fields[0] + "\uffff",
        )
    code = fields[0]
    if len(fields) > 1 or code == "all":
        part = fields[1] if len(fields) > 1 else ""
        return " and data_id=? and partition>=? and partition<?", (
            "" if code == "all" else code,
            part,
            part + "\uffff",
        )
    return " and data_id>=? and data_id<?", (code, code + "\uffff")


# These downloader datasets use the native ISO day column (not a capture/
# report month). Keep retained and unproved task bounds in the view.
_ISO_OBSERVATION_TABLES = frozenset({
    "TaiwanStockPrice","TaiwanStockDayTrading","TaiwanStockInstitutionalInvestorsBuySell",
    "TaiwanStockMarginPurchaseShortSale","TaiwanStockTradingDailyReport"
})


def _finmind_read_window(dataset,q):
    if dataset not in _ISO_OBSERVATION_TABLES:
        return "", ()
    lo,hi,symbol=(q.get(k) for k in ("start","end","symbol"))
    tests=[];params=[]
    if lo or hi:
        iso_glob="[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]"
        proof="state='complete' AND first_data_date GLOB ? AND last_data_date GLOB ? AND first_data_date<=last_data_date"
        overlap=" AND ".join((["last_data_date>=?"] if lo else [])+(["first_data_date<=?"] if hi else []))
        tests.append("(NOT coalesce(("+proof+"),0) OR ("+overlap+"))")
        params += [iso_glob,iso_glob,*[d for d in (lo,hi) if d]]
    if symbol:
        tests.append("(data_id='' OR data_id=?)")
        params.append(symbol)
    return "".join(" and "+x for x in tests),tuple(params)


def _finmind_history_path(root, prefix, relative, workset):
    path = _trusted(root, prefix/relative)
    if workset is None or path.exists():
        return path, None
    from stockagent.data_sync.desync_snapshots import SnapshotError
    from stockagent.data_sync.finmind_history_reader import open_retained_member

    try:
        return workset.enter_context(open_retained_member(root/prefix, path))
    except (OSError, SnapshotError, ValueError):
        raise _Unavailable('cold_unavailable') from None


def _finmind(root, q, tier, dataset, *, workset=None):
    ds = q["dataset"]
    prefix = Path("data_finmind") / tier
    db = prefix / "queue.sqlite3"
    if ds not in _finmind_inventory(root, tier):
        raise _Unavailable("unregistered_dataset")
    with _db(root, db) as (c, ident):
        report = _doc(root, prefix / "status.json", 2 * 1024**2)["series"][dataset]
        retained = (report.get("retained_rows") or 0) > (report.get("rows") or 0)
        # An exhausted refresh does not erase an older, accepted nonempty
        # receipt. Only inspect that bounded dataset when its owner reports
        # retained material beyond current complete tasks.
        held = (
            tuple(
                tuple(r)
                for r in c.execute(
                    "select data_id,partition,state,rows,receipt_path from tasks where dataset=? "
                    "and state<>'complete' and rows>0 and receipt_path is not null order by data_id,partition",
                    (dataset,),
                )
            )
            if retained
            else ()
        )
        rev = _finmind_view(
            c,
            (str(root), ds, ident, _digest(held)),
            dataset,
            _finmind_state(c, root / db),
            q,
        )
        qualifying = (
            " where dataset=? and rows>0 and (state='complete' or receipt_path is not null)"
            if held
            else " where dataset=? and state='complete' and rows>0"
        )

        def count_rows(filter_sql="", params=()):
            cache_key = rev, ds, filter_sql, params
            with _LOCK:
                known = _COUNTS.get(cache_key)
            if known is None:
                known = c.execute(
                    "select count(*) from tasks" + qualifying + filter_sql,
                    (dataset, *params),
                ).fetchone()[0]
                _remember(_COUNTS, cache_key, known, 512)
            return known

        count = count_rows()
        base = {"status": "observed", "members_revision": rev, "member_count": count}
        if q["kind"] == "members":
            term = q.get("q", "").strip()
            offset = q.get("offset", 0)
            filt, params = _finmind_search(term)
            window, bindings = _finmind_read_window(dataset,q)
            filt,params=filt+window,params+bindings
            total = count_rows(filt, params) if filt else count
            # Without a term, (dataset,state,rowid) serves the page directly.
            # With a term, use the native (dataset,data_id,partition) primary index.
            hint = (
                " indexed by idx_finmind_dataset_state"
                if not term
                else " indexed by sqlite_autoindex_tasks_1"
            )
            order = "rowid desc" if not term else "data_id,partition desc"
            records = c.execute(
                "select data_id,partition,state from tasks"
                + hint
                + qualifying
                + filt
                + " order by "
                + order
                + " limit ? offset ?",
                (dataset, *params, PAGE, offset),
            )
            rows = [
                _published_member(
                    rev,
                    ds,
                    (i, p),
                    f"{i or '全市場'} · {p}"
                    + (f" · 先前取得，更新狀態 {state}" if state != "complete" else ""),
                )
                for i, p, state in records
            ]
            return _mark(base, rev, total, offset, rows)
        native = _member_key(rev, ds, q["member"])
        row = c.execute(
            "select rows,receipt_path,kind,state from tasks"
            + qualifying
            + " and data_id=? and partition=?",
            (dataset, *native),
        ).fetchone()
        if row is None:
            raise _Unavailable("source_changed")
        i, part = native
        name = hashlib.sha256(i.encode()).hexdigest()[:12] if i else "all"
        if not _SCOPE.fullmatch(part) or ".." in part:
            raise _Unavailable("receipt_mismatch")
        rc = f"receipts/{dataset}/{name}/{part}.json"
        overlay = ""
        if dataset == "USStockPriceMinute":
            # Mirror the original downloader's retained read-only baseline +
            # working namespace. Never silently fall back past a new head.
            alternate = "working_incremental_v1/" + rc
            head = _trusted(root, prefix / alternate)
            if head.exists():
                overlay = "working_incremental_v1/"
                rc = alternate
        if rc != row["receipt_path"]:
            raise _Unavailable("receipt_mismatch")
        legacy_workset = (workset if tier == 'complement' and dataset == 'USStockPriceMinute'
                          and not overlay else None)
        receipt_path, receipt_version = _finmind_history_path(root, prefix, rc, legacy_workset)
        receipt = _doc_at(receipt_path)
        if (
            receipt.get("status") != "complete"
            or (
                receipt.get("dataset"),
                receipt.get("data_id"),
                receipt.get("partition"),
            )
            != (dataset, i, part)
            or receipt.get("rows") != row["rows"]
            or receipt.get("kind") not in (None, row["kind"])
        ):
            raise _Unavailable("receipt_mismatch")
        rel = receipt.get("parquet_path")
        if not isinstance(rel, str):
            raise _Unavailable("unsupported_storage")
        family = overlay + f"parquet/{dataset}/{name}/{part}/"
        if not rel.startswith(family):
            raise _Unavailable("redirected_member")
        basename = rel[len(family) :]
        sha = receipt.get("sha256")
        frozen = re.fullmatch(
            r"history(?:-schema-[a-f0-9]{64}(?:-r[0-9]{1,9})?)?\.parquet\.manifest\.json\.parts/generation_([a-f0-9]{64})\.json",
            basename,
        )
        if not frozen and not (
            basename == str(sha) + ".parquet" and _SHA.fullmatch(str(sha))
        ):
            raise _Unavailable("receipt_mismatch")
        payload, payload_version = _finmind_history_path(root, prefix, rel, None if frozen else legacy_workset)
        if receipt_version and payload_version and receipt_version != payload_version:
            raise _Unavailable('source_changed')
        chosen = _result_at(
            payload, sha, row["rows"], receipt.get("parquet_size_bytes")
        )
        if payload_version is not None:
            chosen['fixed_content_version'] = _digest((payload_version, rel, sha))
        if frozen:
            desc = _doc(root, prefix / rel, 16 * 1024**2)
            identity = desc.get("source_identity", {})
            if (
                desc.get("manifest_sha256") != frozen[1]
                or desc.get("rows") != row["rows"]
                or not isinstance(identity, dict)
                or (
                    identity.get("dataset"),
                    identity.get("data_id"),
                    identity.get("kind"),
                )
                != (dataset, i, row["kind"])
            ):
                raise _Unavailable("receipt_mismatch")
        return {
            **base,
            "member_label": f"{i or '全市場'} · {part}"
            + (
                f" · 先前取得，更新狀態 {row['state']}"
                if row["state"] != "complete"
                else ""
            ),
            **chosen,
        }


def _tej(root, q, is_api, table):
    ds = q["dataset"]
    prefix = Path("data_tej/api_trial_v1" if is_api else "data_tej")
    with _db(root, prefix / "queue.sqlite3") as (c, ident):
        if is_api:
            native = _api_table(table)
            records = c.execute(
                "select request_id,parquet_path,receipt_path,rows,sha256,raw_path from pages "
                "where table_id=? and rows>0 and parquet_path is not null order by request_id",
                (native,),
            ).fetchall()
            if not records:
                raise _Unavailable("unregistered_dataset")
        else:
            if (
                not _TASK.fullmatch(table)
                or not c.execute(
                    "select 1 from tables where table_id=?", (table,)
                ).fetchone()
            ):
                raise _Unavailable("unregistered_dataset")
            # Native covering scope index includes ROWID and amounts. Fetching
            # every receipt_path here caused thousands of random data-page reads
            # just to display the first 64 native identities.
            records = c.execute(
                "select rowid,null,actual_rows,scope_contract from tasks where scope_contract in (?,?) "
                "and table_id=? and kind='download' and state='complete' and actual_rows>0 order by rowid desc",
                (*_TEJ_SCOPES, table),
            ).fetchall()
        # Native TEJ table selection is substantially smaller than a full
        # provider queue. Bind membership to the exact returned task IDs/scope.
        rev = _basis(q, (str(root), ds, ident), [tuple(r) for r in records])
        base = {
            "status": "observed",
            "members_revision": rev,
            "member_count": len(records),
        }
        if q["kind"] == "members":
            term = q.get("q", "").casefold()
            offset = q.get("offset", 0)
            if not is_api:
                if not term:
                    eligible = records
                elif re.fullmatch(r"[a-f0-9]{1,24}", term):
                    found = {
                        rid
                        for (rid,) in c.execute(
                            "select rowid from tasks where task_id>=? and task_id<?",
                            (term, term + "g"),
                        )
                    }
                    eligible = [r for r in records if r[0] in found]
                else:
                    eligible = [
                        r
                        for r in records
                        if term in r[3].casefold()
                        or term
                        in ("舊版範圍未驗證" if r[3] == _TEJ_SCOPES[1] else "正式查詢")
                    ]
                page = eligible[offset : offset + PAGE]
                ids = (
                    {
                        rid: task
                        for rid, task in c.execute(
                            "select rowid,task_id from tasks where rowid in ("
                            + ",".join("?" for _ in page)
                            + ")",
                            tuple(r[0] for r in page),
                        )
                    }
                    if page
                    else {}
                )
                rows = [
                    _published_member(
                        rev,
                        ds,
                        (ids[r[0]], r[3]),
                        ids[r[0]]
                        + (" · 舊版範圍未驗證" if r[3] == _TEJ_SCOPES[1] else "")
                        + f" · {r[2]:,} 列",
                    )
                    for r in page
                ]
                return _mark(base, rev, len(eligible), offset, rows)
            matched = [
                (idx, row)
                for idx, row in enumerate(records)
                if term in str(row[0]).casefold()
                or not is_api
                and term in str(row[3]).casefold()
            ]
            rows = [
                {
                    "index": idx,
                    "label": r[0]
                    if is_api
                    else r[0] + (" · 舊版範圍未驗證" if r[3] == _TEJ_SCOPES[1] else ""),
                }
                for idx, r in matched[offset : offset + PAGE]
            ]
            return _mark(base, rev, len(matched), offset, rows)
        if is_api:
            idx = q["member"]
            if idx >= len(records):
                raise _Unavailable("member_missing")
            row = records[idx]
        else:
            key, scope = _member_key(rev, ds, q["member"])
            row = c.execute(
                "select task_id,receipt_path,actual_rows,scope_contract from tasks where "
                "task_id=? and table_id=? and scope_contract=? and kind='download' and state='complete' and actual_rows>0",
                (key, table, scope),
            ).fetchone()
            if row is None:
                raise _Unavailable("source_changed")
        key = row[0]
        if is_api:
            if not _REQUEST.fullmatch(key):
                raise _Unavailable("receipt_mismatch")
            name = native.split("/")[1]
            family = f"pages/{name}/{key}"
            if tuple(row[i] for i in (1, 2, 5)) != (
                family + ".parquet",
                family + ".receipt.json",
                family + ".json",
            ):
                raise _Unavailable("redirected_member")
            r = _doc(root, prefix / row[2])
            if r.get("contract") != "tej_trial_native_pages_v1" or (
                r.get("table_id"),
                r.get("request_id"),
                r.get("parquet_path"),
                r.get("rows"),
                r.get("raw_sha256"),
                r.get("raw_path"),
            ) != (native, key, row[1], row[3], row[4], row[5]):
                raise _Unavailable("receipt_mismatch")
            sha = r.get("parquet_sha256")
            if sha is None:
                raw = _trusted(root, prefix / row[5])
                parquet = _trusted(root, prefix / row[1])
                sha = _legacy_api_proof(
                    raw,
                    _sig(raw),
                    parquet,
                    _sig(parquet),
                    r["raw_sha256"],
                    native,
                    row[3],
                    json.dumps(r["columns"], sort_keys=True),
                    tuple(r.get("physical_string_fallback_fields") or ()),
                )
            item = _result(root, prefix, row[1], sha, row[3])
        else:
            if not _TASK.fullmatch(key) or row[1] != f"receipts/{key}.json":
                raise _Unavailable("receipt_mismatch")
            r = _doc(root, prefix / row[1], 2 * 1024**2)
            if (
                r.get("provider"),
                r.get("task_id"),
                r.get("table_id"),
                r.get("exported_rows"),
            ) != ("tej_smart_wizard", key, table, row[2]):
                raise _Unavailable("receipt_mismatch")
            rel = r.get("parquet_path")
            if not isinstance(rel, str):
                raise _Unavailable("unsupported_storage")
            if not re.fullmatch(
                r"datasets/(?:v[0-9]+/(?:native_company_period_record_key3_v1/literal_source_yyyymm_period_key_v1/|[A-Za-z0-9_]+/)?)?"
                + table
                + "/"
                + key
                + r"\.parquet",
                rel,
            ):
                raise _Unavailable("redirected_member")
            item = _result(
                root,
                prefix,
                rel,
                r.get("parquet_sha256"),
                row[2],
                r.get("parquet_bytes"),
            )
        return {
            **base,
            "member_label": key
            + (" · 舊版範圍未驗證" if not is_api and row[3] == _TEJ_SCOPES[1] else ""),
            **item,
        }


def _articles(root, q, kind):
    digest, tables = _news(root)
    data = tables[kind]
    rev = _basis(q, (str(root), q["dataset"]), digest)
    base = {"status": "observed", "members_revision": rev, "member_count": len(data)}

    def label(p):
        parts = Path(p).parts
        return f"{parts[1]} · {Path(parts[-1]).stem}"

    if q["kind"] == "members":
        term = q.get("q", "").casefold()
        offset = q.get("offset", 0)
        entries = [
            (i, label(r[0]))
            for i, r in enumerate(data)
            if term in label(r[0]).casefold()
        ]
        return _mark(
            base,
            rev,
            len(entries),
            offset,
            [{"index": i, "label": s} for i, s in entries[offset : offset + PAGE]],
        )
    idx = q["member"]
    if idx >= len(data):
        raise _Unavailable("member_missing")
    path, sha, rows, size = data[idx]
    return {
        **base,
        "member_label": label(path),
        **_result(root, Path("data_news"), path, sha, rows, size),
    }


def provider_selection(repo, q, *, workset=None):
    """Dispatch only registered owner namespaces. Never forward stdout/private metadata."""
    try:
        root = Path(repo).resolve(strict=True)
        ds = q["dataset"]
        kind = q["kind"]
        if kind not in {"members", "columns", "records"} or not isinstance(ds, str):
            raise ValueError("invalid selection")
        if kind == "members":
            if (
                type(q.get("offset", 0)) is not int
                or not 0 <= q.get("offset", 0) < 10**16
                or len(q.get("q", "")) > 120
            ):
                raise ValueError("invalid offset/filter")
        elif (
            type(q.get("member")) is not int
            or not 0 <= q["member"] < 10**16
            or "members_revision" not in q
        ):
            raise ValueError("invalid member")
        if "members_revision" in q and not re.fullmatch(
            r"[a-f0-9]{24}", str(q["members_revision"])
        ):
            raise ValueError("invalid source generation")
        parts = ds.split(":")
        if len(parts) != 3 or not _NAME.fullmatch(parts[2]) or ".." in parts[2]:
            raise _Unavailable("unregistered_dataset")
        provider, role, dataset = parts
        if provider == "finmind" and role in {"complement", "sponsor"}:
            return _finmind(root, q, role, dataset, workset=workset)
        if provider == "tej" and role in {"desktop", "api"}:
            return _tej(root, q, role == "api", dataset)
        if provider == "news" and role == "manifest" and dataset in _NEWS:
            return _articles(root, q, dataset)
        raise _Unavailable("unregistered_dataset")
    except _Unavailable as e:
        return {"status": e.status}
    except FileNotFoundError:
        return {"status": "cold_unavailable"}
    except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, InvalidOperation):
        return {"status": "source_unavailable"}
