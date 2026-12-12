"""Private, read-only stock-news timeline over two source-fenced projections."""

from __future__ import annotations

import base64
from datetime import date, datetime, time
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from urllib.parse import parse_qsl, urlsplit

from .tw_research_macro import _TW
from .tw_research_market_sources import _https


CONTRACT = "tw_stock_news_v1"
INDEX_ABI = 1
INDEX_ROOT = Path("service_data/tw_research_stock_news")
SOURCES = {"archive": "多來源封存", "finmind": "FinMind 下載器"}
_SYMBOL = re.compile(r"[0-9]{4,6}[A-Z]?")
_KEY = re.compile(r"[0-9a-f]{64}")
_TIME = re.compile(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]\.[0-9]{6}")

# One headline per source identity/day, not one copy per related stock. The
# covering key serves both the date filter and the cursor without sorting the
# other symbols or reading any article body.
SCHEMA = """
CREATE TABLE IF NOT EXISTS item (
    day TEXT NOT NULL, key BLOB NOT NULL, label TEXT NOT NULL, publisher TEXT,
    url TEXT, clock TEXT, clock_basis TEXT, observed_at TEXT, known_at INTEGER NOT NULL,
    PRIMARY KEY (day,key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS link (
    symbol TEXT NOT NULL, day TEXT NOT NULL, sort_time TEXT NOT NULL, key BLOB NOT NULL,
    PRIMARY KEY (symbol,day,sort_time,key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS meta (id INTEGER PRIMARY KEY CHECK(id=1), body TEXT NOT NULL);
"""


def is_stock_news_symbol(value) -> bool:
    return isinstance(value, str) and _SYMBOL.fullmatch(value) is not None


def safe_article_url(raw: str | None) -> str | None:
    url = _https(raw)
    if not url:
        return None
    sensitive = re.compile(r"key|token|secret|signature|password|passwd|session|credential|auth")
    try:
        for key, _ in parse_qsl(urlsplit(url).query, max_num_fields=40):
            if sensitive.search(key.lower()):
                return None
    except ValueError:
        return None
    return url


def epoch_us(value: datetime) -> int:
    if value.utcoffset() is None:
        raise ValueError("timezone-aware observation clock required")
    return round(value.timestamp() * 1_000_000)


def _taipei_day(clock, basis, source_day):
    if basis == "source_timezone_aware" and isinstance(clock, str):
        try:
            stamp = datetime.fromisoformat(clock)
            if stamp.utcoffset() is not None:
                return stamp.astimezone(_TW).date().isoformat()
        except (ValueError, OverflowError):
            pass
    # A receipt or an unzoned time cannot certify a publication instant.
    return source_day


def _cursor(fence, position):
    raw = json.dumps([fence, position[0], position[1], position[2].hex()], separators=(",", ":"))
    return base64.urlsafe_b64encode(raw.encode()).decode().rstrip("=")


def _position(cursor, fence):
    if not cursor:
        return None
    try:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,240}", cursor):
            raise ValueError
        version, day, clock, key = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
        if (not isinstance(version, str) or not _KEY.fullmatch(version)
                or not isinstance(day, str) or day and date.fromisoformat(day).isoformat() != day
                or not isinstance(clock, str) or clock and not _TIME.fullmatch(clock)
                or not isinstance(key, str) or not _KEY.fullmatch(key)):
            raise ValueError
    except (TypeError, ValueError, UnicodeError) as error:
        raise ValueError("invalid stock news cursor") from error
    if version != fence:
        return False
    return day, clock, bytes.fromhex(key)


def _open_indexes(conn, root):
    statuses = {}
    for source, label in SOURCES.items():
        path = root / f"{source}.sqlite3"
        try:
            if path.resolve(strict=True) != path or not path.is_file():
                raise ValueError("redirected news index")
            conn.execute(f"ATTACH DATABASE ? AS {source}", (path.as_uri() + "?mode=ro",))
            statuses[source] = {"label": label, "status": "attached"}
        except (OSError, ValueError, sqlite3.Error):
            statuses[source] = {"label": label, "status": "unavailable"}
    conn.execute("PRAGMA query_only=ON")
    conn.execute("BEGIN")
    for source, state in statuses.items():
        if state["status"] != "attached":
            continue
        try:
            row = conn.execute(f"SELECT body FROM {source}.meta WHERE id=1").fetchone()
            m = json.loads(row[0]) if row else {}
            if m.get("abi") != INDEX_ABI or m.get("source") != source or not isinstance(m.get("revision"), str):
                raise ValueError("wrong index contract")
            revision = m["revision"]
            if not _KEY.fullmatch(revision):
                raise ValueError("wrong index generation")
            state.update(status="partial" if m.get("missing_partitions", 0) else "verified",
                         revision=revision, indexed_at=m["indexed_at"],
                         first=m.get("first"), last=m.get("last"),
                         missing_partitions=m.get("missing_partitions", 0))
        except (KeyError, ValueError, TypeError, AttributeError, sqlite3.Error):
            state["status"] = "unavailable"
    return statuses


def _rows(conn, source, *, symbol, start, end, cutoff, undated, pos, limit, archive, same_day):
    where = "l.symbol=? AND l.day BETWEEN ? AND ? AND i.known_at<=?"
    lo = start if start else ("" if undated else "0001-01-01")
    if same_day:
        # The Taipei day of a timezone-aware article can cross the source's
        # midnight. Any valid UTC offset differs from Taipei by <32 hours, so
        # at most five native dates need to be considered from the B-tree.
        ordinal = date.fromisoformat(same_day).toordinal()
        lo = date.fromordinal(max(1, ordinal - 2)).isoformat()
        hi = date.fromordinal(min(date.max.toordinal(), ordinal + 2)).isoformat()
        args = [symbol, lo, hi, cutoff, same_day]
        where += " AND taipei_news_day(i.clock,i.clock_basis,l.day)=?"
        order = ("l.sort_time", "l.day", "l.key")
    else:
        args = [symbol, lo, end, cutoff]
        order = ("l.day", "l.sort_time", "l.key")
    if pos is not None:
        where += f" AND ({','.join(order)})<(?,?,?)"
        args.extend((pos[1], pos[0], pos[2]) if same_day else pos)
    if source == "finmind" and archive:
        # Exact canonical URL, same security and stated source day. Keep
        # conflicting date observations instead of silently rewriting them.
        extra = " AND taipei_news_day(n.clock,n.clock_basis,a.day)=?" if same_day else ""
        where += f""" AND NOT EXISTS (
            SELECT 1 FROM archive.link AS a
            JOIN archive.item AS n ON n.day=a.day AND n.key=a.key
            WHERE a.symbol=l.symbol AND a.day=l.day AND a.key=l.key AND n.known_at<=?
              AND (n.url IS NOT NULL OR i.url IS NULL){extra}
        )"""
        args.append(cutoff)
        if same_day:
            args.append(same_day)
    args.append(limit)
    return conn.execute(f"""SELECT l.day,l.sort_time,l.key,i.label,i.publisher,i.url,i.clock,i.clock_basis,i.observed_at
        FROM {source}.link AS l JOIN {source}.item AS i ON i.day=l.day AND i.key=l.key
        WHERE {where} ORDER BY {','.join(col + ' DESC' for col in order)} LIMIT ?""", args).fetchall()


def read_stock_news(repo: Path, *, symbol, asof, start, end, cursor, now, owner, limit=40):
    if owner is not True:
        raise PermissionError("stock news is private research")
    if not is_stock_news_symbol(symbol) or not 1 <= limit <= 120 or now.utcoffset() is None:
        raise ValueError("invalid stock news selection")
    asof_day = date.fromisoformat(asof)
    if asof_day > now.astimezone(_TW).date() or end is not None and end > asof or start and start > (end or asof):
        raise ValueError("out-of-scope stock news date")
    upper = end or asof
    undated = not (start or end)
    same_day = start if start and start == end else None
    cutoff = epoch_us(min(now, datetime.combine(asof_day, time.max, _TW)))
    out = dict(contract=CONTRACT, read_only=True, symbol=symbol, asof=asof, start=start, end=end,
               includes_undated=undated, items=[], next_cursor=None, sources=[], status="unavailable")
    conn = sqlite3.connect(":memory:", uri=True, timeout=0.25)
    try:
        if same_day:
            conn.create_function("taipei_news_day", 3, _taipei_day, deterministic=True)
        status = _open_indexes(conn, repo.absolute() / INDEX_ROOT)
        usable = [source for source, m in status.items() if m["status"] in ("verified", "partial")]
        out["sources"] = [dict(key=k, **{n: v for n, v in s.items() if n != "revision"}) for k, s in status.items()]
        if not usable:
            return out
        scope = [INDEX_ABI, symbol, asof, start, end, [status[k].get("revision") for k in SOURCES]]
        if same_day:
            scope.append("taipei_news_day_v1")
        fence = hashlib.sha256(json.dumps(scope).encode()).hexdigest()
        pos = _position(cursor, fence)
        if pos is False:
            out["status"] = "source_changed"
            return out
        found = [(row, source) for source in usable for row in _rows(
            conn, source, symbol=symbol, start=start, end=upper, cutoff=cutoff, undated=undated,
            pos=pos, limit=limit + 1, archive="archive" in usable, same_day=same_day)]
        page = sorted(found, key=lambda pair: (pair[0][1], pair[0][0], pair[0][2]) if same_day else pair[0][:3],
                      reverse=True)
        for (day, _, key, title, publisher, url, clock, basis, observed), source in page[:limit]:
            out["items"].append(dict(key=key.hex(), date=same_day or day or None, title=title, publisher=publisher,
                                     url=safe_article_url(url), source_time=clock, clock_basis=basis,
                                     observed_at=observed, source=source))
        if len(page) > limit:
            out["next_cursor"] = _cursor(fence, page[limit - 1][0][:3])
        out["status"] = "partial" if any(s["status"] != "verified" for s in status.values()) else (
            "verified" if page else "not_observed")
        return out
    except sqlite3.Error:
        return {**out, "items": [], "next_cursor": None, "status": "unavailable"}
    finally:
        conn.close()
