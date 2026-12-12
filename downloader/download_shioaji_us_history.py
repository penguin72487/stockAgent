"""Incremental production US market-data history in the existing Shioaji history slot."""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import UTC, date, datetime, time, timedelta
import fcntl
import inspect
import math
import json
import os
from pathlib import Path
import sqlite3
import time as clock
from urllib.parse import quote

from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file
from downloader.common import SharedRateLimiter, load_env_file, resolve_request_interval
from stockagent.live.shioaji_schedule import (
    HISTORICAL_MAX_TRAFFIC_FRACTION,
    NEW_YORK,
    TAIPEI,
    TrafficBudgetReached,
    TrafficUsageUnavailable,
    admit_historical_traffic,
    historical_login_pause_seconds,
    historical_query_is_protected,
    us_cash_market_open,
    us_equity_close_candidate,
)

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "data_us_shioaji"
CONTROL = ROOT / "artifacts/data_repair/shioaji_us_history"
SHARED = ROOT / "artifacts/data_repair/shioaji_history_shared/login.lock"
WAITERS = tuple(
    ROOT / f"artifacts/data_repair/{name}/scheduler.json"
    for name in ("shioaji_futures_history", "shioaji_historical_market_data")
)
FIRST = date(2026, 10, 27)
DAY = timedelta(days=1)
PAGE = 100_000
SESSIONS = ("PreMarket", "Regular", "AfterHours", "Overnight")
SESSION_CODES = {"Unknown": 0, **{name: i for i, name in enumerate(SESSIONS, 1)}}
SOURCE = "shioaji_us_equity_all_sessions_v1"
SCHEDULER = "stockagent-shioaji-us-history.timer"
KCOLS = ("ts", "Open", "High", "Low", "Close", "Volume", "Amount", "Session")
TCOLS = (
    "ts",
    "close",
    "volume",
    "bid_price",
    "bid_volume",
    "ask_price",
    "ask_volume",
    "tick_type",
    "session",
    "updates_last",
    "odd_lot",
)


class Deferred(Exception):
    """A shared admission issue leaves the current page pending."""


class ReferenceEmpty(Deferred):
    """A liquid reference hasn't supplied positive evidence for this session scope."""


def marketdata_login_failure(error: Exception) -> str:
    """Classify native login replies without persisting their sensitive details."""
    detail = str(error).casefold()
    code = str(getattr(error, "code", ""))
    if code == "451" or "too many connections" in detail:
        return "connection_capacity"
    if any(word in detail for word in ("sign data is timeout", "signature has expired", "signature expired")):
        return "production_login_signature_timeout"
    if any(word in detail for word in ("invalid api key", "api key is invalid", "api key not found",
                                       "invalid token", "api key expired", "wrong api key")):
        return "production_api_key_rejected"
    if any(word in detail for word in ("ip not allowed", "invalid ip", "ip is not allowed", "ip restriction")):
        return "production_ip_rejected"
    if code == "403" or ("production" in detail and "permission" in detail) or any(
            word in detail for word in ("permission denied", "not authorized", "no permission",
                                                        "insufficient permission", "權限", "not entitled")):
        return "production_marketdata_permission_rejected"
    return "production_marketdata_login_" + type(error).__name__


def closed_head(now: datetime) -> date:
    """All sessions of a US trade date have ended by 20:00 Eastern."""
    if now.tzinfo is None:
        raise ValueError("timezone-aware clock required")
    local = now.astimezone(NEW_YORK)
    day = local.date() if local.time() >= time(20) else local.date() - DAY
    while us_equity_close_candidate(day)[0] is None:
        day -= DAY
    return day


def schedule_reason(now: datetime) -> str | None:
    if us_cash_market_open(now):
        return "us_regular_session"
    if historical_query_is_protected(now):
        return "tw_opening_reservation"
    if historical_login_pause_seconds(
        now,
        fop_workers=int(os.environ.get("SHIOAJI_US_ACTIVE_FOP_WORKERS", "0") or 0),
        reserved_stock_quotes=int(os.environ.get("SHIOAJI_RESERVED_STOCK_QUOTE_CLIENTS", "2")),
    ):
        return "live_connection_reservation"
    from downloader.shioaji_history_repair import recent_login_waiter

    if any(recent_login_waiter(path, now=now) for path in WAITERS):
        return "higher_priority_history_waiting"
    return None


def next_wakes(now: datetime) -> tuple[datetime, datetime | None]:
    local = now.astimezone(TAIPEI)
    hour = local.replace(minute=0, second=0, microsecond=0)
    candidates = {hour + timedelta(hours=i, minutes=5) for i in range(72)}
    candidates.update(datetime.combine(local.date() + i * DAY, time(5, 0, 20), TAIPEI) for i in range(4))
    future = sorted(value for value in candidates if value > local)
    eligible = next(
        (
            value
            for value in future
            if not us_cash_market_open(value)
            and not historical_query_is_protected(value)
            and not historical_login_pause_seconds(value)
        ),
        None,
    )
    return future[0].astimezone(UTC), eligible.astimezone(UTC) if eligible else None


def open_queue(root: Path) -> sqlite3.Connection:
    db = sqlite3.connect(root / "history.sqlite3", timeout=15)
    db.row_factory = sqlite3.Row
    db.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS contracts(
            exchange TEXT, code TEXT, first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
            current INTEGER NOT NULL, planned_through TEXT, PRIMARY KEY(exchange,code));
        CREATE TABLE IF NOT EXISTS work(
            id INTEGER PRIMARY KEY, exchange TEXT, code TEXT, kind TEXT, start TEXT, end TEXT,
            state TEXT NOT NULL DEFAULT 'pending', offset INTEGER NOT NULL DEFAULT 0,
            ready_at TEXT NOT NULL DEFAULT '', attempts INTEGER NOT NULL DEFAULT 0, error TEXT,
            generation INTEGER NOT NULL DEFAULT 0,
            UNIQUE(exchange,code,kind,start,end));
        CREATE INDEX IF NOT EXISTS pending_work ON work(kind,end DESC,ready_at)
            WHERE state IN ('pending','retry','empty_recheck');
        CREATE INDEX IF NOT EXISTS unavailable_work ON work(exchange,code) WHERE state='unavailable_contract';
        CREATE TABLE IF NOT EXISTS pages(
            work_id INTEGER, offset INTEGER, rows INTEGER NOT NULL, daily_rows INTEGER NOT NULL,
            bytes INTEGER NOT NULL, first_ns INTEGER, last_ns INTEGER, sha TEXT,
            receipt TEXT NOT NULL, PRIMARY KEY(work_id,offset));
        CREATE TABLE IF NOT EXISTS metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS job_counts(kind TEXT,state TEXT,n INTEGER NOT NULL,PRIMARY KEY(kind,state));
        CREATE TABLE IF NOT EXISTS stored_counts(kind TEXT PRIMARY KEY,rows INTEGER,daily_rows INTEGER,
            bytes INTEGER,first_ns INTEGER,last_ns INTEGER);
        CREATE TRIGGER IF NOT EXISTS count_new_job AFTER INSERT ON work BEGIN
            INSERT INTO job_counts VALUES(NEW.kind,NEW.state,1) ON CONFLICT(kind,state) DO UPDATE SET n=n+1;
        END;
        CREATE TRIGGER IF NOT EXISTS count_job_transition AFTER UPDATE OF state ON work WHEN OLD.state!=NEW.state BEGIN
            UPDATE job_counts SET n=n-1 WHERE kind=OLD.kind AND state=OLD.state;
            INSERT INTO job_counts VALUES(NEW.kind,NEW.state,1) ON CONFLICT(kind,state) DO UPDATE SET n=n+1;
        END;
        CREATE TRIGGER IF NOT EXISTS count_removed_job AFTER DELETE ON work BEGIN
            UPDATE job_counts SET n=n-1 WHERE kind=OLD.kind AND state=OLD.state;
        END;
    """)
    if "generation" not in {row[1] for row in db.execute("PRAGMA table_info(work)")}:
        db.execute("ALTER TABLE work ADD COLUMN generation INTEGER NOT NULL DEFAULT 0")
    if not db.execute("SELECT 1 FROM metadata WHERE key='summary_counts_v1'").fetchone():
        with db:
            db.execute(
                "INSERT OR REPLACE INTO job_counts SELECT kind,state,COUNT(*) FROM work GROUP BY kind,state"
            )
            for (kind,) in db.execute("SELECT DISTINCT kind FROM work"):
                rebuild_stored_counts(db, kind)
            db.execute("INSERT INTO metadata VALUES('summary_counts_v1','1')")
    return db


def rebuild_stored_counts(db, kind):
    """Used on initial conversion or a corrupted partition, outside the normal heartbeat."""
    db.execute(
        """INSERT OR REPLACE INTO stored_counts SELECT ?,COALESCE(SUM(p.rows),0),
        COALESCE(SUM(p.daily_rows),0),COALESCE(SUM(p.bytes),0),MIN(p.first_ns),MAX(p.last_ns)
        FROM pages p JOIN work w ON w.id=p.work_id WHERE w.kind=?""",
        (kind, kind),
    )


def contract_key(contract) -> tuple[str, str]:
    def field(name):
        value = getattr(contract, name)
        return str(getattr(value, "value", value))

    if field("region") != "US" or field("security_type") != "STK":
        raise ValueError("broker returned a non-US-equity contract")
    venue, code = field("exchange"), field("code")
    if not venue or not code or any(c in venue + code for c in "\x00\n\r"):
        raise ValueError("invalid US contract identity")
    return venue, code


def inventory(db, api, observed: datetime) -> int:
    """Preserve all previously observed contract identities, including disappeared listings."""
    rows = set()
    for contract in api.contracts.list("STK", region="US"):
        rows.add(contract_key(contract))
    if not rows:
        raise Deferred("us_catalogue_empty_or_no_entitlement")
    stamp = observed.isoformat()
    with db:
        previous = set(map(tuple, db.execute("SELECT exchange,code FROM contracts WHERE current=1")))
        if previous != rows:
            db.execute("DELETE FROM metadata WHERE key='regular_frontier'")
        db.execute("UPDATE contracts SET current=0 WHERE current=1")
        db.executemany(
            """INSERT INTO contracts(exchange,code,first_seen,last_seen,current) VALUES(?,?,?,?,1)
            ON CONFLICT(exchange,code) DO UPDATE SET current=1,last_seen=excluded.last_seen""",
            ((venue, code, stamp, stamp) for venue, code in sorted(rows)),
        )
        db.execute("INSERT OR REPLACE INTO metadata VALUES('catalog_observed_at',?)", (stamp,))
        db.execute("""UPDATE work SET state='pending',ready_at='',error=NULL WHERE state='unavailable_contract'
            AND EXISTS(SELECT 1 FROM contracts c WHERE c.exchange=work.exchange AND c.code=work.code AND c.current=1)""")
    return len(rows)


def seed(db, head: date) -> None:
    """Set-based incremental seeding, with disjoint query intervals even as the head advances."""
    with db:
        groups = db.execute(
            """SELECT DISTINCT planned_through FROM contracts WHERE current=1
                               AND (planned_through IS NULL OR planned_through<?)""",
            (str(head),),
        ).fetchall()
        for (through,) in groups:
            begin = date.fromisoformat(through) + DAY if through else FIRST
            regular_heads = {
                date.fromisoformat(row[0])
                for row in db.execute(
                    "SELECT DISTINCT end FROM work WHERE kind='regular' AND end BETWEEN ? AND ?",
                    (str(begin), str(head)),
                )
            }
            day = begin
            while day <= head:
                end = min(day + 29 * DAY, head)
                split = min((d for d in regular_heads if day <= d <= end), default=None)
                if split is not None:
                    end = split if day == split else split - DAY
                if any(us_equity_close_candidate(day + n * DAY)[0] for n in range((end - day).days + 1)):
                    if day in regular_heads:
                        # Some contracts already requested this regular close while
                        # extended trading was open. Only those need the other sessions.
                        db.execute(
                            """INSERT OR IGNORE INTO work(exchange,code,kind,start,end)
                            SELECT c.exchange,c.code, CASE WHEN EXISTS(SELECT 1 FROM work r WHERE
                              r.exchange=c.exchange AND r.code=c.code AND r.kind='regular' AND r.start=? AND r.end=?)
                              THEN 'extended' ELSE 'kbars' END,?,? FROM contracts c
                            WHERE c.current=1 AND c.planned_through IS ?""",
                            (str(day),) * 4 + (through,),
                        )
                    else:
                        _seed_range(db, "kbars", day, end, through)
                day = end + DAY
            for n in range((head - begin).days + 1):
                day = begin + n * DAY
                if us_equity_close_candidate(day)[0] is not None:
                    _seed_range(db, "ticks", day, day, through)
            db.execute(
                "UPDATE contracts SET planned_through=? WHERE current=1 AND planned_through IS ?",
                (str(head), through),
            )


def _seed_range(db, kind, start, end, through):
    db.execute(
        """INSERT OR IGNORE INTO work(exchange,code,kind,start,end)
        SELECT exchange,code,?,?,? FROM contracts WHERE current=1 AND planned_through IS ?""",
        (kind, str(start), str(end), through),
    )


def next_work(db, now: datetime, head: date):
    local = now.astimezone(NEW_YORK)
    day = str(local.date())
    close, _ = us_equity_close_candidate(local.date())
    waiting = {
        key.removeprefix("release:"): day
        for key, value in db.execute("SELECT key,value FROM metadata WHERE key LIKE 'release:%'")
        for day, until in (json.loads(value),)
        if now.astimezone(UTC).isoformat() < until
    }
    # Confirm both distinct US data entitlements on real, already planned work.
    # One tick page after the first accepted minute range avoids discovering a
    # tick-only denial weeks later. Never allocate an extra broker call or login.
    first = dict(
        db.execute(
            "SELECT key,value FROM metadata WHERE key IN "
            "('first_source:kbars','first_source:ticks','tick_probe_day')"
        )
    )
    if (
        "first_source:kbars" in first
        and "first_source:ticks" not in first
        and first.get("tick_probe_day") != str(head)
        and waiting.get("ticks") != str(head)
    ):
        for venue, symbol in (("NYSE", "BRK.A"), ("NASDAQ", "AAPL")):
            check = db.execute(
                """SELECT * FROM work WHERE exchange=? AND code=? AND kind='ticks'
               AND start=? AND end=? AND offset=0 AND state='pending' AND ready_at<=?""",
                (venue, symbol, str(head), str(head), now.isoformat()),
            ).fetchone()
            if check is not None:
                return check
    if close and close <= local.time() < time(20) and local.date() > head and waiting.get("regular") != day:
        # Only materialize a regular-only task when there is a slot for its
        # request. All untouched contracts still cost one combined call at 20:00.
        due = db.execute(
            """SELECT * FROM work WHERE kind='regular' AND end=? AND
            state IN ('pending','retry','empty_recheck') AND ready_at<=? ORDER BY ready_at,id LIMIT 1""",
            (day, now.isoformat()),
        ).fetchone()
        if due:
            return due
        mark = db.execute("SELECT value FROM metadata WHERE key='regular_frontier'").fetchone()
        marked_day, last_id = json.loads(mark[0]) if mark is not None else (None, 0)
        contract = db.execute(
            """SELECT c.rowid,c.exchange,c.code FROM contracts c WHERE c.rowid>? AND c.current=1 AND
            NOT EXISTS(SELECT 1 FROM work w WHERE w.exchange=c.exchange AND w.code=c.code
                AND w.kind='regular' AND w.start=? AND w.end=?) ORDER BY c.rowid LIMIT 1""",
            (last_id if marked_day == day else 0, day, day),
        ).fetchone()
        if contract:
            with db:
                item = db.execute(
                    "INSERT INTO work(exchange,code,kind,start,end) VALUES(?,?,'regular',?,?)",
                    (contract["exchange"], contract["code"], day, day),
                )
                db.execute(
                    "INSERT OR REPLACE INTO metadata VALUES('regular_frontier',?)",
                    (json.dumps([day, contract["rowid"]]),),
                )
            return db.execute("SELECT * FROM work WHERE id=?", (item.lastrowid,)).fetchone()
    # Two indexed lanes per priority. Avoid sorting every outstanding tick-day on every call.
    bars = ("regular", "kbars", "extended")
    for newest, families in ((True, bars), (False, bars), (True, ("ticks",)), (False, ("ticks",))):
        for kind in families:
            if newest and waiting.get(kind) == str(head):
                continue
            date_clause = "w.end=?" if newest else "w.end<?"
            task = db.execute(
                f"""SELECT w.* FROM work w WHERE w.kind=? AND {date_clause}
                AND w.state IN ('pending','retry','empty_recheck') AND w.ready_at<=?
                ORDER BY w.end DESC,w.ready_at,w.id LIMIT 1""",
                (kind, str(head), now.isoformat()),
            ).fetchone()
            if task is not None:
                return task
    return None


def idle_state(db, now):
    for (value,) in db.execute("SELECT value FROM metadata WHERE key LIKE 'release:%'"):
        if json.loads(value)[1] > now.astimezone(UTC).isoformat():
            return "awaiting_market_publication"
    return "no_due_queries"


def frame_from_sdk(payload, kind):
    import polars as pl

    cols = TCOLS if kind == "ticks" else KCOLS
    data = {key: getattr(payload, key) for key in cols}
    size = len(data["ts"])
    if not size:
        if any(values is not None and len(values) for values in data.values()):
            raise ValueError("nonempty market columns without timestamps")
        return None
    for name, values in data.items():
        if values is None or len(values) != size:
            raise ValueError(f"Shioaji {kind} column length mismatch: {name}")
        if name in ("Session", "session"):
            values = [getattr(value, "value", value) for value in values]
            data[name] = [SESSION_CODES[value] if isinstance(value, str) else value for value in values]
    schema = {k: pl.Float64 for k in cols}
    schema.update(
        {
            k: pl.Int64
            for k in cols
            if k in ("ts", "Volume", "volume", "bid_volume", "ask_volume", "tick_type", "session", "Session")
        }
    )
    for k in ("updates_last", "odd_lot"):
        if k in schema:
            schema[k] = pl.Boolean
    frame = pl.DataFrame(data, schema=schema)
    if frame["ts"].null_count() or frame["ts"].min() <= 0:
        raise ValueError("invalid UTC nanosecond timestamps")
    if kind != "ticks" and not frame["ts"].is_sorted():
        frame = frame.sort("ts", maintain_order=True)
    if kind != "ticks" and frame.select(pl.struct("ts", "Session").is_duplicated().any()).item():
        raise ValueError("duplicate Shioaji bar end and session")
    if kind == "extended" and (frame["Session"] == 2).any():
        raise ValueError("regular bars returned for an extended-only request")
    if kind == "regular" and (frame["Session"] != 2).any():
        raise ValueError("non-regular bars returned for a regular-only request")
    if kind != "ticks":
        if frame.filter(
            pl.any_horizontal(
                [~pl.col(k).is_finite().fill_null(False) for k in ("Open", "High", "Low", "Close")]
            )
            | (pl.col("Low") > pl.min_horizontal("Open", "Close"))
            | (pl.col("High") < pl.max_horizontal("Open", "Close"))
        ).height:
            raise ValueError("invalid Shioaji OHLC values")
    volume = frame["volume" if kind == "ticks" else "Volume"]
    if volume.null_count() or volume.min() < 0:
        raise ValueError("invalid trade volume in shares")
    return frame


def regular_daily(bars):
    import polars as pl

    return (
        bars.filter(pl.col("Session") == 2)
        .with_columns(
            pl.from_epoch("ts", time_unit="ns")
            .dt.replace_time_zone("UTC")
            .dt.convert_time_zone("America/New_York")
            .dt.date()
            .alias("trade_date")
        )
        .group_by("trade_date", maintain_order=True)
        .agg(
            pl.col("Open").first(),
            pl.col("High").max(),
            pl.col("Low").min(),
            pl.col("Close").last(),
            pl.col("Volume").sum(),
            pl.when(pl.col("Amount").is_null().any())
            .then(None)
            .otherwise(pl.col("Amount").sum())
            .alias("Amount"),
            pl.len().alias("bar_count"),
        )
    )


def check_query_dates(frame, task):
    """Overnight and closing prints may cross UTC midnight; SDK epochs remain UTC."""
    start, end = date.fromisoformat(task["start"]), date.fromisoformat(task["end"])
    # Across the broker's 20:00 ET rollover transition both conventions must
    # fit. Regular-only bars always belong to their local civil session.
    lower = (
        datetime.combine(start, time(), NEW_YORK)
        if task["kind"] == "regular"
        else datetime.combine(start - DAY, time(20), NEW_YORK)
    )
    upper = datetime.combine(end + DAY, time(), NEW_YORK)
    if (
        frame["ts"].min() < int(lower.timestamp()) * 1_000_000_000
        or frame["ts"].max() > int(upper.timestamp()) * 1_000_000_000
    ):
        raise ValueError("source observations outside the requested US trade dates")


def page_base(root: Path, task) -> Path:
    # Keep the exchange's punctuation, including BRK.A, distinct across venues.
    group = (
        root
        / "parts"
        / task["kind"]
        / ("exchange=" + quote(task["exchange"], safe=""))
        / ("symbol=" + quote(task["code"], safe=""))
        / (task["start"] + "_" + task["end"])
    )
    if task["generation"]:
        group = group / f"repair-{task['generation']}"
    return group / f"{task['offset']:012d}"


def page_identity(task):
    return {k: task[k] for k in ("exchange", "code", "kind", "start", "end", "offset")}


def save_page(root, task, frame, observed, *, empty_retry=False, tail_recheck=False):
    import pyarrow.parquet as pq

    base = page_base(root, task)
    receipt = {
        "source": SOURCE,
        **page_identity(task),
        "observed_at_utc": observed.isoformat(),
        "rows": 0,
        "daily_rows": 0,
        "first_ns": None,
        "last_ns": None,
        "files": [],
        "empty_retry": empty_retry,
        "tail_recheck": tail_recheck,
    }
    if frame is not None:
        products = [("source", base.with_suffix(".parquet"), frame)]
        if task["kind"] in ("regular", "kbars"):
            daily = regular_daily(frame)
            if daily.height:
                products.append(("regular_daily_derived", base.with_suffix(".daily.parquet"), daily))
                receipt["daily_rows"] = daily.height
        for role, path, table in products:
            atomic_write_parquet(path, table, durable=True)
            if pq.read_metadata(path).num_rows != table.height:
                raise OSError("Shioaji Parquet row count differs after write")
            receipt["files"].append(
                {
                    "role": role,
                    "path": str(path.relative_to(root)),
                    "rows": table.height,
                    "bytes": path.stat().st_size,
                    "sha256": sha256_file(path),
                }
            )
        receipt.update(rows=frame.height, first_ns=frame["ts"].min(), last_ns=frame["ts"].max())
    atomic_write_json(base.with_suffix(".json"), receipt, durable=True)
    return receipt


def retained_page(root, task, *, verify_stored=False):
    import pyarrow.parquet as pq

    path = page_base(root, task).with_suffix(".json")
    if not path.exists():
        return None
    receipt = json.loads(path.read_bytes())
    if receipt["source"] != SOURCE or any(receipt[k] != v for k, v in page_identity(task).items()):
        raise ValueError("retained page has a different query identity")
    if not verify_stored and receipt["empty_retry"] and task["state"] in ("retry", "empty_recheck"):
        return None
    base = page_base(root, task)
    expected = (
        {str(base.with_suffix(".parquet").relative_to(root)): receipt["rows"]} if receipt["rows"] else {}
    )
    if receipt["daily_rows"]:
        expected[str(base.with_suffix(".daily.parquet").relative_to(root))] = receipt["daily_rows"]
    if {f["path"]: f["rows"] for f in receipt["files"]} != expected:
        raise ValueError("retained page has a different set of files")
    for f in receipt["files"]:
        data = root / f["path"]
        if (
            data.stat().st_size != f["bytes"]
            or pq.read_metadata(data).num_rows != f["rows"]
            or sha256_file(data) != f["sha256"]
        ):
            raise ValueError("retained Shioaji page failed integrity verification")
    return receipt


def invalidate_work(db, task, cause):
    # A changed tick page can shift every later offset for this symbol/day.
    # Start a new generation of this one query and preserve the physical evidence.
    with db:
        db.execute("DELETE FROM pages WHERE work_id=?", (task["id"],))
        rebuild_stored_counts(db, task["kind"])
        db.execute(
            """UPDATE work SET state='pending',offset=0,ready_at='',attempts=0,
            error=?,generation=generation+1 WHERE id=?""",
            (cause, task["id"]),
        )


def audit_stored(db, root, *, limit=8):
    """Rotate through accepted immutable pages by SQLite rowid, without broker calls."""
    marker = db.execute("SELECT value FROM metadata WHERE key='audit_cursor'").fetchone()
    cursor = int(marker[0]) if marker else 0
    checked = invalid = 0
    batch = db.execute(
        """SELECT p.rowid AS audit_id,p.offset AS page_offset,p.sha AS stored_sha,
        p.rows AS stored_rows,p.receipt AS stored_path,w.* FROM pages p JOIN work w ON w.id=p.work_id
        WHERE p.rowid>? ORDER BY p.rowid LIMIT ?""",
        (cursor, limit),
    ).fetchall()
    invalidated = set()
    for row in batch:
        cursor = row["audit_id"]
        if row["id"] in invalidated:
            continue
        task = dict(row, offset=row["page_offset"])
        try:
            receipt = retained_page(root, task, verify_stored=True)
            if (
                receipt is None
                or receipt["rows"] != row["stored_rows"]
                or str(page_base(root, task).with_suffix(".json").relative_to(root)) != row["stored_path"]
            ):
                raise ValueError("persisted page receipt mismatch")
            digest = next((f["sha256"] for f in receipt["files"] if f["role"] == "source"), None)
            if digest != row["stored_sha"]:
                raise ValueError("SQLite page digest mismatch")
        except (KeyError, TypeError, ValueError, FileNotFoundError):
            invalidate_work(db, task, "retained_payload_integrity")
            invalidated.add(row["id"])
            invalid += 1
        checked += 1
    with db:
        db.execute(
            "INSERT OR REPLACE INTO metadata VALUES('audit_cursor',?)",
            (str(cursor if len(batch) == limit else 0),),
        )
    return checked, invalid


def commit_page(db, root, task, receipt):
    n = receipt["rows"]
    offset = task["offset"]
    state = "complete" if n or offset else "observed_empty"
    ready = ""
    if receipt["empty_retry"]:
        state = "empty_recheck"
        ready = (datetime.fromisoformat(receipt["observed_at_utc"]) + timedelta(hours=1)).isoformat()
    if task["kind"] == "ticks" and n == PAGE:
        state = "pending"
    sha = next((f["sha256"] for f in receipt["files"] if f["role"] == "source"), None)
    with db:
        size = sum(f["bytes"] for f in receipt["files"])
        previous_page = db.execute(
            "SELECT rows FROM pages WHERE work_id=? AND offset=?", (task["id"], offset)
        ).fetchone()
        if offset and n:
            prev = db.execute(
                "SELECT last_ns,sha FROM pages WHERE work_id=? AND offset=?", (task["id"], offset - PAGE)
            ).fetchone()
            if prev is None or (n == PAGE and sha == prev[1]):
                raise ValueError("tick paging did not advance or the prefix is missing")
        db.execute(
            "INSERT OR REPLACE INTO pages VALUES(?,?,?,?,?,?,?,?,?)",
            (
                task["id"],
                offset,
                n,
                receipt["daily_rows"],
                size,
                receipt["first_ns"],
                receipt["last_ns"],
                sha,
                str(page_base(root, task).with_suffix(".json").relative_to(root)),
            ),
        )
        db.execute(
            "UPDATE work SET state=?,offset=?,ready_at=?,error=NULL,attempts=0 WHERE id=?",
            (state, offset + n if state == "pending" else offset, ready, task["id"]),
        )
        if receipt.get("tail_recheck"):
            db.execute(
                """INSERT OR IGNORE INTO work(exchange,code,kind,start,end,ready_at)
                VALUES(?,?,'kbars',?,?,?)""",
                (
                    task["exchange"],
                    task["code"],
                    task["end"],
                    task["end"],
                    (datetime.fromisoformat(receipt["observed_at_utc"]) + timedelta(minutes=5)).isoformat(),
                ),
            )
        if n:
            method = "ticks" if task["kind"] == "ticks" else "kbars"
            db.execute(
                "INSERT OR IGNORE INTO metadata(key,value) VALUES(?,?)",
                (
                    "first_source:" + method,
                    json.dumps(
                        {
                            "work_id": task["id"],
                            "offset": offset,
                            "observed_at_utc": receipt["observed_at_utc"],
                            "rows": n,
                            "parquet_sha256": sha,
                        }
                    ),
                ),
            )
        if previous_page is not None and previous_page[0]:
            rebuild_stored_counts(db, task["kind"])
        else:
            db.execute(
                """INSERT INTO stored_counts VALUES(?,?,?,?,?,?) ON CONFLICT(kind) DO UPDATE SET
                rows=rows+excluded.rows,daily_rows=daily_rows+excluded.daily_rows,bytes=bytes+excluded.bytes,
                first_ns=COALESCE(MIN(first_ns,excluded.first_ns),first_ns,excluded.first_ns),
                last_ns=COALESCE(MAX(last_ns,excluded.last_ns),last_ns,excluded.last_ns)""",
                (task["kind"], n, receipt["daily_rows"], size, receipt["first_ns"], receipt["last_ns"]),
            )


def summary(db, root, head, calls, state, now):
    jobs = {kind: dict() for kind in ("kbars", "regular", "extended", "ticks")}
    for kind, status, count in db.execute("SELECT kind,state,n FROM job_counts WHERE n>0"):
        jobs[kind][status] = count
    totals = {k: dict(rows=0, daily_rows=0, bytes=0, first_ns=None, last_ns=None) for k in jobs}
    for row in db.execute("SELECT * FROM stored_counts"):
        values = dict(row)
        totals[values.pop("kind")] = values
    venues = dict(db.execute("SELECT exchange,COUNT(*) FROM contracts WHERE current=1 GROUP BY exchange"))
    result = {
        "source": SOURCE,
        "state": state,
        "observed_at_utc": now.isoformat(),
        "history_start": str(FIRST),
        "target_trade_date": str(head),
        "calendar_basis": us_equity_close_candidate(head)[1],
        "current_contracts": sum(venues.values()),
        "exchanges": venues,
        "retained_contracts": db.execute("SELECT COUNT(*) FROM contracts").fetchone()[0],
        "work": jobs,
        "stored": totals,
        "first_source_observations": {
            key.removeprefix("first_source:"): json.loads(value)
            for key, value in db.execute("SELECT key,value FROM metadata WHERE key LIKE 'first_source:%'")
        },
        "quote_calls_this_run": calls,
        "volume_unit": "shares",
        "timestamp_unit": "UTC Unix nanoseconds",
        "sessions": SESSIONS,
    }
    atomic_write_json(root / "summary.json", result)
    return result


class QuoteBudget:
    def __init__(self, api, *, max_calls, deadline):
        self.api = api
        self.max_calls = max_calls
        self.deadline = deadline
        self.calls = 0
        self.limiter = SharedRateLimiter(
            resolve_request_interval("shioaji_quote_query"), name="shioaji_quote_query"
        )
        self.confirmed = {}

    def check(self):
        if self.calls >= self.max_calls or clock.monotonic() >= self.deadline:
            raise Deferred("batch_boundary")
        reason = schedule_reason(datetime.now(UTC))
        if reason:
            raise Deferred(reason)

    def traffic(self):
        from downloader.download_shioaji_tw_kbars import _check_traffic_budget

        try:
            _check_traffic_budget(self.api, max_fraction=HISTORICAL_MAX_TRAFFIC_FRACTION)
        except TrafficBudgetReached as exc:
            raise Deferred("shared_traffic_reserve") from exc
        except TrafficUsageUnavailable as exc:
            raise Deferred("shared_traffic_sample_unavailable") from exc

    def call(self, method, contract, **kwargs):
        from stockagent.live.shioaji_traffic_ledger import shioaji_query

        self.check()
        self.limiter.wait()
        self.check()

        def admit(usage):
            self.check()
            try:
                admit_historical_traffic(usage)
            except TrafficUsageUnavailable as exc:
                raise Deferred("shared_traffic_sample_unavailable") from exc
            except TrafficBudgetReached as exc:
                raise Deferred("shared_traffic_reserve") from exc

        with shioaji_query(
            self.api,
            consumer=f"us_stock_{method}",
            method=method,
            asset_class="us_stocks",
            details={
                "contract": contract.code,
                **{k: kwargs[k] for k in ("date", "start", "end") if k in kwargs},
            },
            admit_usage=admit,
        ) as record:
            self.calls += 1
            response = getattr(self.api, method)(contract, timeout=15_000, **kwargs)
            record(response)
            return response

    def verify_empty(self, kind, head, sessions=None):
        self.traffic()
        key = (kind, head)
        if key in self.confirmed and clock.monotonic() - self.confirmed[key] < 300:
            return
        # IDC, unavailable US entitlement and exhausted traffic can all give
        # empty replies. A tiny independent positive control prevents filing
        # thousands of false historical empties under the production account.
        import shioaji as sj

        control = self.api.contracts.get("AAPL", security_type="STK", region="US", exchange="NASDAQ")
        if control is None:
            raise Deferred("us_source_unverified")
        method = "ticks" if kind == "ticks" else "kbars"
        params = (
            {"date": str(head), "query_type": sj.TicksQueryType.LastCount, "last_cnt": 1, "full": True}
            if method == "ticks"
            else {"start": str(head), "end": str(head)}
        )
        if not len(self.call(method, control, sessions=sessions, **params).ts):
            raise ReferenceEmpty("us_source_unverified")
        self.confirmed[key] = clock.monotonic()


def collect(api, db, root, *, observed, max_calls, deadline):
    import shioaji as sj
    from stockagent.data.working_parquet import SourceWorkingCapacityDeferred, require_source_acquisition_capacity

    head = closed_head(observed)
    budget = QuoteBudget(api, max_calls=max_calls, deadline=deadline)
    budget.check()
    sessions = [getattr(sj.UsTradingSession, name) for name in SESSIONS]
    catalog = db.execute("SELECT value FROM metadata WHERE key='catalog_observed_at'").fetchone()
    if not catalog or (observed - datetime.fromisoformat(catalog[0])).total_seconds() >= 3600:
        audit_stored(db, root)
        inventory(db, api, observed)
    seed(db, head)
    state = "running"
    summary(db, root, head, 0, state, observed)
    next_report = clock.monotonic() + 60
    failed_in_a_row = 0
    prior_probe = db.execute("SELECT value FROM metadata WHERE key='tick_probe_day'").fetchone()
    probed = bool(prior_probe and prior_probe[0] == str(head))
    try:
        while True:
            budget.check()
            now = datetime.now(UTC)
            new_head = closed_head(now)
            if new_head > head:
                head = new_head
                seed(db, head)
                probed = False
            task = next_work(db, now, head)
            if task is None:
                state = idle_state(db, datetime.now(UTC))
                break
            try:
                try:
                    receipt = retained_page(root, task)
                except (KeyError, TypeError, ValueError, FileNotFoundError):
                    invalidate_work(db, task, "interrupted_page_integrity")
                    continue
                if receipt is None:
                    contract = api.contracts.get(
                        task["code"], region="US", exchange=task["exchange"], security_type="STK"
                    )
                    if contract is None:
                        with db:
                            db.execute(
                                """UPDATE work SET state='unavailable_contract',error='unresolved_in_broker_catalog'
                                WHERE exchange=? AND code=? AND state IN ('pending','retry','empty_recheck')""",
                                (task["exchange"], task["code"]),
                            )
                        continue
                    if contract_key(contract) != (task["exchange"], task["code"]):
                        raise ValueError("resolved US contract differs from the queued identity")
                    kind = task["kind"]
                    method = "ticks" if kind == "ticks" else "kbars"
                    params = (
                        {"start": task["start"], "end": task["end"]}
                        if method == "kbars"
                        else {"date": task["end"], "full": True, "offset": task["offset"]}
                    )
                    selected = (
                        [sj.UsTradingSession.Regular]
                        if kind == "regular"
                        else [s for s in sessions if s != sj.UsTradingSession.Regular]
                        if kind == "extended"
                        else sessions
                    )
                    require_source_acquisition_capacity(root)
                    calls_before = budget.calls
                    try:
                        response = budget.call(method, contract, sessions=selected, **params)
                    finally:
                        if (
                            not probed
                            and kind == "ticks"
                            and task["end"] == str(head)
                            and budget.calls > calls_before
                        ):
                            with db:
                                db.execute(
                                    "INSERT OR REPLACE INTO metadata VALUES('tick_probe_day',?)", (str(head),)
                                )
                            probed = True
                    frame = frame_from_sdk(response, kind)
                    reference = date.fromisoformat(task["end"])
                    while us_equity_close_candidate(reference)[0] is None:
                        reference -= DAY
                    tail_missing = False
                    if frame is not None:
                        check_query_dates(frame, task)
                        earliest_tail = datetime.combine(reference - DAY, time(20), NEW_YORK)
                        tail_missing = (
                            kind == "kbars"
                            and task["start"] < task["end"]
                            and reference == head
                            and frame["ts"].max() < int(earliest_tail.timestamp()) * 1_000_000_000
                        )
                        if not tail_missing:
                            budget.confirmed[kind, reference] = clock.monotonic()
                        if method == "ticks" and frame.height > PAGE:
                            raise ValueError("provider returned more than the documented page size")
                    else:
                        try:
                            budget.verify_empty(kind, reference, selected)
                        except ReferenceEmpty:
                            if reference < head:
                                raise
                            retry_at = (datetime.now(UTC) + timedelta(minutes=5)).isoformat()
                            with db:
                                db.execute(
                                    "INSERT OR REPLACE INTO metadata VALUES(?,?)",
                                    ("release:" + kind, json.dumps([str(reference), retry_at])),
                                )
                                db.execute(
                                    "UPDATE work SET state='retry',ready_at=?,error='awaiting_release' WHERE id=?",
                                    (retry_at, task["id"]),
                                )
                            continue
                    # A late publication remains eligible across subsequent paid sessions.
                    # A full page followed by a verified empty terminator is already complete.
                    retry = frame is None and not task["offset"] and task["end"] >= str(head - DAY)
                    receipt = save_page(
                        root, task, frame, datetime.now(UTC), empty_retry=retry, tail_recheck=tail_missing
                    )
                try:
                    commit_page(db, root, task, receipt)
                except ValueError:
                    invalidate_work(db, task, "tick_offset_evidence_conflict")
                    raise
                failed_in_a_row = 0
            except (OSError, sqlite3.DatabaseError, Deferred):
                raise
            except Exception as exc:
                # Preserve the failing identity and cursor. Valid sibling
                # contracts continue; an account/service-wide fault stops the batch.
                kind = type(exc).__name__
                api_code = getattr(exc, "code", None)
                if api_code in (401, 403, 429, 451) or kind in (
                    "MarketDataQueryUsageLimitError",
                    "TokenError",
                ):
                    raise Deferred(
                        f"broker_{kind}_{api_code if isinstance(api_code, int) else 'limited'}"
                    ) from exc
                delay = min(3600, 60 * 2 ** min(task["attempts"], 6))
                with db:
                    db.execute(
                        """UPDATE work SET state='retry', attempts=attempts+1, error=?,ready_at=? WHERE id=?""",
                        (kind, (datetime.now(UTC) + timedelta(seconds=delay)).isoformat(), task["id"]),
                    )
                failed_in_a_row += 1
                if failed_in_a_row >= 3:
                    raise Deferred("consecutive_source_or_schema_errors") from exc
            if clock.monotonic() >= next_report:
                summary(db, root, head, budget.calls, "running", datetime.now(UTC))
                next_report = clock.monotonic() + 60
    except SourceWorkingCapacityDeferred as exc:
        state = exc.admission.get("reason") or exc.REASON
        exc.provider_calls = budget.calls
        raise
    except Deferred as exc:
        state = str(exc)
    finally:
        summary(
            db, root, head, budget.calls, state if state != "running" else "interrupted", datetime.now(UTC)
        )
    return state


def scheduled_run(args):
    from stockagent.data.working_parquet import require_source_acquisition_capacity
    from stockagent.data_sync.workspace_source_handoff import guard_path

    observed = datetime.now(UTC)

    def report(reason):
        stamp = datetime.now(UTC)
        next_timer, eligible = next_wakes(stamp)
        next_check = (
            stamp + timedelta(seconds=60)
            if reason
            in (
                "higher_priority_history_waiting",
                "history_login_slot_busy",
                "connection_capacity",
                "awaiting_market_publication",
            )
            else next_timer
        )
        record = {
            "source": SOURCE,
            "state": reason,
            "observed_at_utc": stamp.isoformat(),
            "next_check_at_utc": next_check.isoformat(),
            "next_eligible_timer_at_utc": eligible.isoformat() if eligible else None,
            "history_start": str(FIRST),
            "scheduler": SCHEDULER,
        }
        atomic_write_json(args.control_dir / "scheduler.json", record)
        print(json.dumps(record), flush=True)

    reason = schedule_reason(observed)
    if reason:
        report(reason)
        return 79 if reason == "higher_priority_history_waiting" else 0
    calls = (
        args.max_calls
        if args.max_calls is not None
        else math.ceil(args.max_seconds / resolve_request_interval("shioaji_quote_query"))
    )
    if calls < 1 or args.max_seconds < 1:
        raise ValueError("positive query and wall-time budgets required")
    guard_path(args.output_dir)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    # Measure physical headroom before borrowing the shared broker connection.
    require_source_acquisition_capacity(args.output_dir)
    args.lock.parent.mkdir(parents=True, exist_ok=True)
    with args.lock.open("a+b") as slot:
        try:
            fcntl.flock(slot, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            report("history_login_slot_busy")
            return 79
        reason = schedule_reason(datetime.now(UTC))
        if reason:
            report(reason)
            return 79 if reason == "higher_priority_history_waiting" else 0
        guard_path(args.output_dir)
        if (args.output_dir / "history.sqlite3").is_file():
            with closing(open_queue(args.output_dir)) as db:
                latest = db.execute("SELECT value FROM metadata WHERE key='catalog_observed_at'").fetchone()
                if latest and 0 <= (observed - datetime.fromisoformat(latest[0])).total_seconds() < 3600:
                    head = closed_head(observed)
                    seed(db, head)
                    if next_work(db, observed, head) is None:
                        state = idle_state(db, observed)
                        summary(db, args.output_dir, head, 0, state, observed)
                        report(state)
                        return 79 if state == "awaiting_market_publication" else 0
        secrets = {k: os.environ[k] for k in ("SHIOAJI_API_KEY", "SHIOAJI_SECRET_KEY") if os.environ.get(k)}
        load_env_file(
            args.env_file, allowed_names=("SHIOAJI_API_KEY", "SHIOAJI_SECRET_KEY"), environment=secrets
        )
        if not all(secrets.get(k) for k in ("SHIOAJI_API_KEY", "SHIOAJI_SECRET_KEY")):
            raise Deferred("credentials_unavailable")
        import shioaji as sj

        report("connecting_readonly")
        api = sj.Shioaji(simulation=False)
        logged_in = False
        try:
            if "offset" not in inspect.signature(api.ticks).parameters:
                raise Deferred("us_full_tick_paging_sdk_required")
            api.set_event_callback(lambda *_: None)
            try:
                api.login(
                    api_key=secrets["SHIOAJI_API_KEY"],
                    secret_key=secrets["SHIOAJI_SECRET_KEY"],
                    subscribe_trade=False,
                )
            except sj.ShioajiError as exc:
                reason = marketdata_login_failure(exc)
                if reason == "connection_capacity":
                    report(reason)
                    return 79
                if reason in {"production_marketdata_permission_rejected", "production_api_key_rejected",
                              "production_ip_rejected"}:
                    record_marketdata_access(args.control_dir, reason)
                raise Deferred(reason) from exc
            logged_in = True
            record_marketdata_access(args.control_dir, "production_marketdata_login_succeeded")
            with closing(open_queue(args.output_dir)) as db:
                state = collect(
                    api,
                    db,
                    args.output_dir,
                    observed=datetime.now(UTC),
                    max_calls=calls,
                    deadline=clock.monotonic() + args.max_seconds,
                )
            report(state)
            return 79 if state in ("higher_priority_history_waiting", "awaiting_market_publication") else 0
        finally:
            if logged_in:
                api.logout()


def record_marketdata_access(control_dir: Path, state: str) -> None:
    """Preserve a real login outcome across later market-window checks."""
    atomic_write_json(control_dir / "marketdata_access.json", {
        "source": SOURCE,
        "state": state,
        "observed_at_utc": datetime.now(UTC).isoformat(),
        "read_only": True,
        "market_data_response_verified": False,
    })


def main(argv=None):
    from stockagent.data.working_parquet import SourceWorkingCapacityDeferred
    from stockagent.data_sync.workspace_volume import WorkspaceMountProbeTimeout
    from stockagent.data_sync.desync_snapshots import SnapshotError

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=OUTPUT)
    parser.add_argument("--control-dir", type=Path, default=CONTROL)
    parser.add_argument(
        "--env-file", type=Path, default=Path(os.environ.get("SHIOAJI_ENV_FILE", ROOT / ".env"))
    )
    parser.add_argument(
        "--lock",
        type=Path,
        default=Path(os.environ.get("SHIOAJI_HISTORY_LOGIN_LOCK_ROOT", SHARED.parent)) / "login.lock",
    )
    parser.add_argument(
        "--max-calls", type=int, help="Optional finite batch size; default follows the shared rate limit"
    )
    parser.add_argument("--max-seconds", type=int, default=3600)
    parser.add_argument("--native-exit", type=int, choices=range(129, 193), help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.native_exit:
        stamp = datetime.now(UTC)
        next_timer, eligible = next_wakes(stamp)
        atomic_write_json(
            args.control_dir / "scheduler.json",
            {
                "source": SOURCE,
                "scheduler": SCHEDULER,
                "state": "failed",
                "reason": "native_process_signal",
                "signal": args.native_exit - 128,
                "observed_at_utc": stamp.isoformat(),
                "next_check_at_utc": next_timer.isoformat(),
                "next_eligible_timer_at_utc": eligible.isoformat() if eligible else None,
            },
        )
        return 0
    try:
        return scheduled_run(args)
    except Exception as exc:
        capacity = exc.admission if isinstance(exc, SourceWorkingCapacityDeferred) else None
        reason = (capacity.get("reason") or SourceWorkingCapacityDeferred.REASON if capacity is not None
                  else str(exc) if isinstance(exc, Deferred) else type(exc).__name__)
        retry_probe = bool(capacity and capacity.get("probe_inflight") and
                           reason in {"capacity_sample_pending", "capacity_sample_expired"})
        stamp = datetime.now(UTC)
        next_timer, eligible = next_wakes(stamp)
        atomic_write_json(
            args.control_dir / "scheduler.json",
            {
                "source": SOURCE,
                "scheduler": SCHEDULER,
                "state": "deferred"
                if isinstance(
                    exc, (Deferred, SourceWorkingCapacityDeferred, WorkspaceMountProbeTimeout, SnapshotError)
                )
                else "failed",
                "reason": reason,
                **({"capacity": capacity, "provider_calls": getattr(exc, "provider_calls", 0)}
                   if capacity is not None else {}),
                "observed_at_utc": stamp.isoformat(),
                "next_check_at_utc": (stamp + timedelta(seconds=60) if retry_probe else next_timer).isoformat(),
                "next_eligible_timer_at_utc": eligible.isoformat() if eligible else None,
            },
        )
        print(f"[shioaji-us-history] {reason}", flush=True)
        if retry_probe:
            return 79
        return (
            75
            if isinstance(
                exc, (Deferred, SourceWorkingCapacityDeferred, WorkspaceMountProbeTimeout, SnapshotError)
            )
            else 1
        )


if __name__ == "__main__":
    raise SystemExit(main())
