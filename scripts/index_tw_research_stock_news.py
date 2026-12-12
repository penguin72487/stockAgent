"""Build only the personal stock-news headline index from existing receipts."""

from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import tempfile
from time import monotonic, sleep

from downloader.news_fulltext_disk import BackingDiskSampler
from downloader.news_fulltext_policy import NewsError, normalize_url
from stockagent.data.news_dataset import MIN_FREE_BYTES
from stockagent.live.tw_research_archive import _matches_receipt, _witness
from stockagent.live.tw_research_macro import _TW, _clock
from stockagent.live.tw_research_market_sources import _finmind_capture, _partition_days
from stockagent.live.tw_research_provider_archive import _doc, _news, _result, _sig, _trusted
from stockagent.live.tw_research_stock_news import INDEX_ABI, INDEX_ROOT, SCHEMA, epoch_us, is_stock_news_symbol


ROOT = Path(__file__).resolve().parents[1]
ITEM = "INSERT INTO item VALUES(?,?,?,?,?,?,?,?,?)"
LINK = "INSERT INTO link VALUES(?,?,?,?)"


def _connection(path):
    con = sqlite3.connect(path, timeout=5)
    con.execute("PRAGMA cache_size=-65536")
    return con


def _meta(con):
    row = con.execute("SELECT body FROM meta WHERE id=1").fetchone()
    return json.loads(row[0]) if row else {}


def _publish_meta(con, source, revision, **facts):
    payload = dict(abi=INDEX_ABI, source=source, revision=revision,
                   indexed_at=datetime.now(timezone.utc).isoformat(), **facts)
    con.execute("INSERT OR REPLACE INTO meta VALUES(1,?)", (json.dumps(payload),))
    return payload


class Capacity:
    def __init__(self, root):
        self.root = root
        self.sampler = BackingDiskSampler(root, probe_timeout_seconds=60)

    def check(self, reserve=0):
        # Another Windows workload can briefly stall the authority. Wait for
        # a new admitted observation rather than discarding verified progress
        # or treating a guest free-block report as physical capacity.
        deadline = monotonic() + 150
        while True:
            sample = self.sampler.sample(shutil.disk_usage(self.root).free)
            remaining = deadline - monotonic()
            if sample["state"] in {"available", "not_required"}:
                if sample["free_bytes"] >= MIN_FREE_BYTES + reserve:
                    return
                break
            if remaining <= 0:
                break
            if sample["inflight"]:
                self.sampler.wait(min(remaining, 15))
            else:
                sleep(min(remaining, 5))
        raise RuntimeError(f"stock-news index: physical backing space is not admitted "
                           f"({sample['state']}, free={sample['free_bytes']}, reserve={MIN_FREE_BYTES + reserve})")


def _archive_members(repo, records):
    found = []
    for rel, digest, count, size in records:
        p = _result(repo, Path("data_news"), rel, digest, count, size)["source_path"]
        stamp = _witness(p)
        if not _matches_receipt(p, stamp, digest):
            raise ValueError("archive member does not match its verified bytes")
        found.append((p, stamp))
    return found


def _copy_rows(src, dst, query, insert):
    src.execute(query)
    count = 0
    while batch := src.fetchmany(32768):
        dst.executemany(insert, batch)
        count += len(batch)
    return count


def index_archive(repo, directory, capacity):
    from concurrent.futures import ThreadPoolExecutor

    import duckdb

    generation, tables = _news(repo)
    destination = directory / "archive.sqlite3"
    if destination.is_file():
        with sqlite3.connect(destination.as_uri() + "?mode=ro", uri=True) as old:
            m = _meta(old)
            if m.get("abi") == INDEX_ABI and m.get("source") == "archive" and m.get("revision") == generation:
                return {**m, "rebuilt": False}
    capacity.check(5 * 2**30)
    verification = _doc(repo, "data_news/verification.json", 1024**2)
    known_at = _clock(verification.get("verified_at_utc"))
    if not known_at or verification["manifest_content_sha256"] != generation:
        raise ValueError("news archive has no generation-bound verification")
    if not tables["articles"] or not tables["article_stocks"]:
        raise ValueError("news archive has no verified article associations")
    with ThreadPoolExecutor(max_workers=2) as pool:
        linked = pool.submit(_archive_members, repo, tables["article_stocks"])
        articles = _archive_members(repo, tables["articles"])
        links = linked.result()
    with tempfile.TemporaryDirectory(prefix="archive-candidate.", dir=directory) as temporary:
        work = Path(temporary)
        candidate = work / "index.sqlite3"
        con = _connection(candidate)
        scan = duckdb.connect()
        try:
            scan.execute("SET threads=2; SET memory_limit='3GB'; SET preserve_insertion_order=false; SET TimeZone='UTC'")
            scan.execute("SET temp_directory=?", [str(work / "spill")])
            scan.execute("""CREATE TEMP TABLE assoc AS
                SELECT DISTINCT upper(trim(stock_id)) AS symbol, unhex(article_id) AS key
                FROM read_parquet(?, hive_partitioning=false)
                WHERE regexp_full_match(upper(trim(stock_id)), '[0-9]{4,6}[A-Z]?')
                  AND regexp_full_match(article_id,'[0-9a-f]{64}')""", [[str(p) for p, _ in links]])
            scan.execute("""CREATE TEMP TABLE projected AS
                SELECT unhex(a.article_id) AS key, coalesce(cast(a.publication_date AS varchar),'') AS day,
                  coalesce(nullif(substr(trim(a.title),1,320),''),'原表沒有標題') AS label,
                  substr(a.provider,1,100) AS publisher, a.url, a.publication_clock_status AS basis,
                  CASE WHEN basis='source_timezone_aware' AND a.published_at_utc IS NOT NULL
                    THEN strftime(a.published_at_utc AT TIME ZONE 'Asia/Taipei','%H:%M:%S.%f') ELSE '' END AS sort_time,
                  CASE WHEN basis='source_timezone_aware' AND a.published_at_utc IS NOT NULL
                    THEN strftime(a.published_at_utc AT TIME ZONE 'Asia/Taipei','%Y-%m-%dT%H:%M:%S+08:00') END AS clock,
                  strftime(a.observed_at_utc,'%Y-%m-%dT%H:%M:%S.%fZ') AS observed,
                  greatest(epoch_us(a.available_at_utc),epoch_us(a.observed_at_utc), ?,
                     CASE WHEN basis='source_timezone_aware' THEN epoch_us(a.published_at_utc) END) AS known
                FROM read_parquet(?, hive_partitioning=false) a
                SEMI JOIN (SELECT DISTINCT key FROM assoc) b ON unhex(a.article_id)=b.key
                WHERE a.available_at_utc IS NOT NULL AND a.observed_at_utc IS NOT NULL
                """, [epoch_us(known_at), [str(p) for p, _ in articles]])
            print("archive: stock IDs joined to verified article projection", flush=True)
            capacity.check(2 * 2**30)
            # Only the unpublished candidate uses journal-off. A crash cannot
            # expose it to a reader or replace the last verified index.
            con.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;" + SCHEMA)
            rows = _copy_rows(scan, con, """SELECT day,key,label,publisher,url,clock,basis,observed,known
                 FROM projected ORDER BY day,key""", ITEM)
            events = _copy_rows(scan, con, """SELECT b.symbol,a.day,a.sort_time,a.key
                 FROM assoc b JOIN projected a USING(key) ORDER BY b.symbol,a.day,a.sort_time,a.key""", LINK)
            first, last = scan.execute("SELECT min(nullif(day,'')), max(nullif(day,'')) FROM projected").fetchone()
            if not rows or not events or _news(repo)[0] != generation or any(
                    _witness(p) != stamp for p, stamp in articles + links):
                raise ValueError("archive changed while the stock projection was being built")
            summary = _publish_meta(con, "archive", generation, first=first, last=last, headlines=rows, relations=events)
            con.commit()
            if con.execute("PRAGMA quick_check").fetchone() != ("ok",):
                raise ValueError("stock-news archive index did not pass SQLite readback")
        finally:
            con.close()
            scan.close()
        with candidate.open("rb") as stream:
            os.fsync(stream.fileno())
        os.replace(candidate, destination)
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    return {**summary, "rebuilt": True}


def _finmind_display(raw, day):
    if not isinstance(raw, str) or raw[:10] != day:
        return None
    try:
        value = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if len(raw) == 10:
        return "", None, "date_only"
    if value.utcoffset() is not None:
        return value.astimezone(_TW).strftime("%H:%M:%S.%f"), raw, "source_timezone_aware"
    return value.strftime("%H:%M:%S.%f"), raw, "source_local_unverified"


def _finmind_records(source, day, received_at):
    seen = {}
    entries = set()
    origins = {}
    for raw, symbol, url, publisher, title in (source.scan().select("date", "stock_id", "link", "source", "title")
                                              .collect().iter_rows()):
        if not is_stock_news_symbol(symbol) or not isinstance(title, str) or not title.strip():
            continue
        reading = _finmind_display(raw, day)
        if reading is None:
            continue
        clock, stamp, basis = reading
        label, pub = title.strip()[:320], str(publisher or "")[:100]
        if isinstance(url, str) and url not in origins:
            try:
                origin = normalize_url(url)
            except NewsError:
                origins[url] = (None, None)
            else:
                origins[url] = (origin, hashlib.sha256(origin.encode()).digest())
        origin, identity = origins.get(url, (None, None)) if isinstance(url, str) else (None, None)
        if identity is None:
            identity = hashlib.sha256(json.dumps(["finmind", raw, pub, label], ensure_ascii=False).encode()).digest()
        old = seen.get(identity)
        fields = (clock, label, pub, origin or "", stamp or "", basis)
        if old is None or fields > old:
            seen[identity] = fields
        entries.add((symbol, identity))
    obtained = received_at.isoformat()
    known = epoch_us(received_at)
    items = [(day, key, title, publisher, url or None, raw or None, basis, obtained, known)
             for key, (_, title, publisher, url, raw, basis) in seen.items()]
    links = [(symbol, day, seen[key][0], key) for symbol, key in entries]
    return items, links


def _receipt_stamp(repo, base, dataset, day):
    loc = base / "receipts" / dataset / "all" / (day + ".json")
    return json.dumps(_sig(_trusted(repo, loc.relative_to(repo))), separators=(",", ":"))


def index_finmind(repo, directory, capacity, *, batch_size=128):
    from polars.exceptions import PolarsError

    base, dataset = repo / "data_finmind/complement", "TaiwanStockNews"
    partitions = tuple(_partition_days(base, dataset))
    if not partitions:
        raise ValueError("no accepted FinMind news partitions")
    path = directory / "finmind.sqlite3"
    capacity.check((2 if path.is_file() else 4) * 2**30)
    con = _connection(path)
    try:
        # The web gateway's source directory is read-only. Idle WAL readers
        # would need to recreate the -shm/-wal files after the last writer
        # closes them. Use normal rollback locking, with a short atomic
        # commit per batch and no early exclusive lock from cache spilling.
        con.executescript("PRAGMA journal_mode=DELETE; PRAGMA cache_spill=OFF;" + SCHEMA + """
            CREATE INDEX IF NOT EXISTS link_by_day ON link(day);
            CREATE TABLE IF NOT EXISTS partition(day TEXT PRIMARY KEY, stamp TEXT, sha TEXT, headlines INTEGER, relations INTEGER);
        """)
        old = _meta(con)
        if old and (old.get("abi"), old.get("source")) != (INDEX_ABI, "finmind"):
            raise ValueError("FinMind headline index ABI differs")
        tracked = dict(con.execute("SELECT day,stamp FROM partition"))
        failed = set()
        changed = 0
        inventory = set(partitions)
        absent = set(tracked) - inventory
        def publish(force=False):
            nonlocal old
            days = list(con.execute("SELECT day,stamp,sha,headlines,relations FROM partition ORDER BY day"))
            if not days:
                return
            missing = len((inventory - set(tracked)) | failed | absent)
            if force or not old or missing != old.get("missing_partitions"):
                revision = hashlib.sha256(json.dumps(days, separators=(",", ":")).encode()).hexdigest()
                old = _publish_meta(con, "finmind", revision, first=days[0][0], last=days[-1][0],
                                    headlines=sum(r[3] for r in days), relations=sum(r[4] for r in days),
                                    accepted_partitions=len(days), missing_partitions=missing)

        # Seal progress in bounded transactions. Busy or unavailable inputs
        # retain the last accepted partition and are retried on the next run.
        # Don't publish a new cursor generation for an entirely unchanged pass.
        for offset in range(0, len(partitions), batch_size):
            capacity.check()
            staged = []
            for day in partitions[offset:offset + batch_size]:
                try:
                    date.fromisoformat(day)
                    stamp = _receipt_stamp(repo, base, dataset, day)
                    if tracked.get(day) == stamp:
                        continue
                    captured = _finmind_capture(base, dataset, day, datetime.now(timezone.utc))
                    if captured is None:
                        raise ValueError("receipt not visible at index cutoff")
                    source, at, digest = captured
                    with source:
                        items, links = _finmind_records(source, day, at)
                    if _receipt_stamp(repo, base, dataset, day) != stamp:
                        raise ValueError("receipt replaced while reading")
                    staged.append((day, stamp, digest, items, links))
                except (KeyError, OSError, ValueError, TypeError, PolarsError):
                    failed.add(day)
            if not staged:
                continue
            with con:
                for day, stamp, digest, items, links in staged:
                    con.execute("DELETE FROM link WHERE day=?", (day,))
                    con.execute("DELETE FROM item WHERE day=?", (day,))
                    con.executemany(ITEM, items)
                    con.executemany(LINK, links)
                    con.execute("INSERT OR REPLACE INTO partition VALUES(?,?,?,?,?)",
                                (day, stamp, digest, len(items), len(links)))
                    changed += 1
                    tracked[day] = stamp
                publish(force=True)
            if offset == 0 or (offset // batch_size) % 5 == 0:
                print(f"finmind: {len(tracked)}/{len(partitions)} indexed, {len(failed)} unverified", flush=True)
        with con:
            publish()
        if not old:
            raise ValueError("no FinMind news partition could be verified")
        return {**old, "partitions_updated": changed}
    finally:
        con.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=("archive", "finmind", "all"), default="all")
    args = parser.parse_args()
    os.umask(0o077)
    directory = ROOT / INDEX_ROOT
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    errors = False
    capacity = Capacity(directory)
    for source, worker in (("finmind", index_finmind), ("archive", index_archive)):
        if args.source not in ("all", source):
            continue
        start = monotonic()
        try:
            with (directory / f"{source}.writer.lock").open("a+b") as lock:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                print(json.dumps({**worker(ROOT, directory, capacity), "seconds": round(monotonic() - start, 3)}), flush=True)
        except (OSError, ValueError, KeyError, RuntimeError, sqlite3.Error) as exc:
            # Continue the independent source if one is not readable.
            print(json.dumps({"source": source, "state": "unavailable", "error": str(exc)[:300]}), flush=True)
            errors = True
    return int(errors)


if __name__ == "__main__":
    raise SystemExit(main())
