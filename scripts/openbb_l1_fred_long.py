"""Normalize the audited OpenBB FRED segments without a cross-series wide scan.

The source scope identifies the series column for each observation. Immutable
parts store just the corresponding value and its original collection lineage.
Revisions append parts and change the active selection; prior parts stay valid
for readers that opened the preceding DuckDB catalog.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import fcntl
import hashlib
from itertools import batched
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from typing import Iterator

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from downloader.artifact_io import atomic_write_json, sha256_file

ENDPOINT = "economy.fred_series"
CONTRACT = "openbb_l1_fred_long_v1"
BASE_COLUMNS = ("date", "_scope_key", "_provider", "_openbb_endpoint", "_retrieved_at", "_query_json")
SCHEMA = pa.schema([
    ("series_id", pa.string()), ("observation_date", pa.date32()), ("value", pa.float64()),
    ("retrieved_at", pa.string()), ("query_json", pa.string()),
    ("source_segment_id", pa.string()), ("source_row", pa.int64()), ("source_revision", pa.string()),
])


def compatible_series_group(schema: pa.Schema | None) -> str | None:
    """Only the name of one numerical series may vary within a compacted batch."""
    if schema is None or len(schema) != len(BASE_COLUMNS) + 1 or not set(BASE_COLUMNS).issubset(schema.names):
        return None
    names = set(schema.names) - set(BASE_COLUMNS)
    if len(names) != 1:
        return None
    name, = names
    # DuckDB identifies SQL columns case-insensitively. Capitalized FRED IDs
    # cannot collide with each other or with a reserved provenance column.
    if (not re.fullmatch(r'[A-Z0-9_.-]+', name) or name.lower() in BASE_COLUMNS
            or not pa.types.is_float64(schema.field(name).type)):
        return None
    base = pa.schema([schema.field(col) for col in BASE_COLUMNS])
    return 'fred-series:' + hashlib.sha256(base.serialize().to_pybytes()).hexdigest()


def _hash(value) -> str:
    return hashlib.sha256(json.dumps(value, separators=(",", ":"), sort_keys=True).encode()).hexdigest()


def _identity(path: Path) -> tuple[int, ...]:
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


@dataclass(frozen=True)
class Segment:
    segment_id: str
    path: Path
    rows: int
    bytes: int
    revision: str


def _sources(connection: sqlite3.Connection) -> list[Segment]:
    return [
        Segment(str(row[0]), Path(row[1]), int(row[2]), int(row[3]), _hash([CONTRACT, *tuple(row)]))
        for row in connection.execute(
            "SELECT segment_id,output_path,output_rows,output_bytes,source_signature,"
            "schema_fingerprint,updated_at FROM l1_compaction_segments "
            "WHERE status='success' AND endpoint=? ORDER BY segment_id", (ENDPOINT,),
        )
    ]


def _null_count(column) -> int | None:
    stats = column.statistics
    return stats.null_count if stats is not None and stats.has_null_count else None


def _normalized_batches(parquet: pq.ParquetFile, source: Segment) -> Iterator[pa.Table]:
    names = parquet.schema_arrow.names
    if len(set(names)) != len(names) or not set(BASE_COLUMNS).issubset(names):
        raise ValueError("unexpected FRED source schema")
    value_fields = {name: i for i, name in enumerate(names) if name not in BASE_COLUMNS}
    offset = 0
    for group_number in range(parquet.num_row_groups):
        group = parquet.metadata.row_group(group_number)
        raw = parquet.read_row_group(group_number, columns=list(BASE_COLUMNS), use_threads=False)
        nrows = len(raw)
        if not nrows:
            continue
        if any(pc.unique(raw[name]).to_pylist() != [expected] for name, expected in (
            ("_openbb_endpoint", ENDPOINT), ("_provider", "fred")
        )):
            raise ValueError("FRED provider or endpoint differs from the registered source")
        scopes = pc.run_end_encode(raw["_scope_key"].combine_chunks())
        symbols = scopes.values.to_pylist()
        lengths = scopes.run_ends.to_pylist()
        if any(symbol not in value_fields for symbol in symbols):
            raise ValueError("FRED scope is not a single exact value column")
        selected_fields = set(symbols)
        values = parquet.read_row_group(group_number, columns=sorted(selected_fields), use_threads=False)
        # Only the column named by the source row may contain a value. Parquet
        # null counts let us prove this without decoding the padded matrix.
        counts = {name: _null_count(group.column(index)) for name, index in value_fields.items()}
        off_scope = [name for name, count in counts.items()
                     if name not in selected_fields and count != nrows]
        if off_scope:
            extra = parquet.read_row_group(group_number, columns=off_scope, use_threads=False)
            if any(extra[name].null_count != nrows for name in off_scope):
                raise ValueError("FRED value appears outside its recorded scope")
        selected_counts = dict.fromkeys(selected_fields, 0)
        chunks = []
        previous = 0
        for end, symbol in zip(lengths, symbols, strict=True):
            column = values[symbol].slice(previous, end - previous)
            selected_counts[symbol] += len(column) - column.null_count
            chunks.extend(pc.cast(column, pa.float64(), safe=True).chunks)
            previous = end
        if any(values[name].null_count != nrows - count for name, count in selected_counts.items()):
            raise ValueError("FRED value appears outside its recorded scope")
        dates = pc.cast(raw["date"], pa.date32(), safe=True)
        if dates.null_count or raw["_retrieved_at"].null_count or raw["_query_json"].null_count:
            raise ValueError("missing FRED source date or collection lineage")
        yield pa.Table.from_arrays([
            raw["_scope_key"], dates, pa.chunked_array(chunks, type=pa.float64()), raw["_retrieved_at"],
            raw["_query_json"], pa.repeat(source.segment_id, nrows),
            pa.array(range(offset, offset + nrows), type=pa.int64()), pa.repeat(source.revision, nrows),
        ], schema=SCHEMA)
        offset += nrows


def _write_part(directory: Path, sources: tuple[Segment, ...]) -> tuple:
    key = _hash([source.revision for source in sources])
    stage = directory / f".{key}.{os.getpid()}.parquet"
    receipts = []
    try:
        with pq.ParquetWriter(stage, SCHEMA, compression="zstd", write_page_checksum=True) as writer:
            buffered, buffered_rows = [], 0
            for source in sources:
                before = _identity(source.path)
                if before[2] != source.bytes:
                    raise ValueError(f"FRED source bytes differ for {source.segment_id}")
                parquet = pq.ParquetFile(source.path)
                rows, first, last = 0, None, None
                for batch in _normalized_batches(parquet, source):
                    span = pc.min_max(batch["observation_date"]).as_py()
                    first = span["min"] if first is None else min(first, span["min"])
                    last = span["max"] if last is None else max(last, span["max"])
                    rows += len(batch)
                    buffered_rows += len(batch)
                    buffered.append(batch)
                    if buffered_rows >= 122_880:
                        writer.write_table(pa.concat_tables(buffered), row_group_size=122_880)
                        buffered.clear()
                        buffered_rows = 0
                if rows != source.rows or _identity(source.path) != before:
                    raise ValueError(f"FRED source changed or row count differs for {source.segment_id}")
                receipts.append((source.revision, key, rows, str(first) if first else None,
                                 str(last) if last else None))
            if buffered:
                writer.write_table(pa.concat_tables(buffered), row_group_size=122_880)
        rows_total = sum(item[2] for item in receipts)
        footer = pq.ParquetFile(stage)
        if footer.schema_arrow != SCHEMA or footer.metadata.num_rows != rows_total:
            raise ValueError("FRED part readback differs from its source")
        content_hash = sha256_file(stage)
        target = directory / f"part-{content_hash}.parquet"
        if target.exists():
            if sha256_file(target) != content_hash:
                raise ValueError("immutable FRED part hash conflict")
        else:
            os.replace(stage, target)
        return (key, str(target), content_hash, json.dumps(_identity(target))), receipts
    finally:
        stage.unlink(missing_ok=True)


def _batches(sources: list[Segment]) -> Iterator[tuple[Segment, ...]]:
    batch, rows = [], 0
    for source in sorted(sources, key=lambda item: (-item.rows, item.segment_id)):
        if batch and (rows + source.rows > 500_000 or len(batch) == 768):
            yield tuple(batch)
            batch, rows = [], 0
        batch.append(source)
        rows += source.rows
    if batch:
        yield tuple(batch)


@contextmanager
def _writer(directory: Path):
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "writer.lock").open("a") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield None
            return
        with closing(sqlite3.connect(directory / "parts.sqlite3")) as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS parts(
                    id TEXT PRIMARY KEY, path TEXT, sha256 TEXT, identity TEXT);
                CREATE TABLE IF NOT EXISTS members(
                    revision TEXT PRIMARY KEY, part TEXT, rows INTEGER, first TEXT, last TEXT);
            """)
            yield db


def receipt_directory(root: Path) -> Path:
    return root / "compact_l1" / "economy" / "fred_series" / "long_v1"


def _previous(directory: Path, sources: list[Segment]) -> dict | None:
    previous_path = directory / "current.json"
    if not previous_path.is_file():
        return None
    plan = json.loads(previous_path.read_text())
    if (plan["contract"] != CONTRACT or plan["source_revision_sha256"] != _hash([s.revision for s in sources])
            or plan["rows"] != sum(s.rows for s in sources)):
        return None
    if any(_identity(Path(part["path"])) != tuple(part["identity"]) for part in plan["parts"]):
        raise ValueError("FRED normalized part differs from its successful readback")
    return plan


def normalize(root: Path, source_db: sqlite3.Connection, *, workers: int = 4) -> dict | None:
    """Build only missing immutable parts for a coherent active-segment read."""
    root = root.absolute()
    directory = receipt_directory(root)
    sources = _sources(source_db)
    if not sources:
        return None
    if previous := _previous(directory, sources):
        return previous
    with _writer(directory) as db:
        if db is None:
            return None
        rows = {row[0]: tuple(row[1:]) for row in db.execute("SELECT * FROM members")}
        parts = {row[0]: tuple(row[1:]) for row in db.execute("SELECT * FROM parts")}
        pending = [source for source in sources if source.revision not in rows]
        started = time.monotonic()
        done, source_rows_done = len(sources) - len(pending), sum(s.rows for s in sources if s.revision in rows)
        observed_done = done
        rows_total = sum(source.rows for source in sources)

        def progress(state, error=None):
            now = datetime.now(UTC)
            elapsed = time.monotonic() - started
            eta = round((len(sources) - done) * elapsed / (done - observed_done)) if (
                state == "running" and done > observed_done) else None
            atomic_write_json(directory / "progress.json", dict(
                contract=CONTRACT, state=state, observed_at_utc=now.isoformat(),
                source_segments_total=len(sources), source_segments_complete=done,
                source_rows_total=rows_total, source_rows_complete=source_rows_done,
                seconds_elapsed=round(elapsed, 2), remaining_seconds=eta,
                estimated_complete_at_utc=(now + timedelta(seconds=eta)).isoformat() if eta is not None else None,
                error=error,
            ))

        progress("running")
        try:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                # Only one wave of work can hold decoded Arrow batches at once.
                for wave in batched(_batches(pending), workers):
                    futures = [pool.submit(_write_part, directory, batch) for batch in wave]
                    for future in futures:
                        part, members = future.result()
                        with db:
                            db.execute("INSERT INTO parts VALUES (?,?,?,?)", part)
                            db.executemany("INSERT INTO members VALUES (?,?,?,?,?)", members)
                        parts[part[0]] = part[1:]
                        rows.update((member[0], member[1:]) for member in members)
                        done += len(members)
                        source_rows_done += sum(member[2] for member in members)
                    progress("running")
            if _sources(source_db) != sources:
                progress("source_advanced")
                return None
            active = {s.revision for s in sources}
            active_rows = [rows[revision] for revision in active]
            selected_ids = {row[0] for row in active_rows}
            selected = [dict(path=parts[part][0], sha256=parts[part][1],
                             identity=json.loads(parts[part][2])) for part in sorted(selected_ids)]
            if any(_identity(Path(part["path"])) != tuple(part["identity"]) for part in selected):
                raise ValueError("FRED normalized part identity changed during publication")
            excluded = sorted(revision for revision, row in rows.items()
                              if row[0] in selected_ids and revision not in active)
            ranges = [(row[2], row[3]) for row in active_rows if row[1]]
            plan = dict(contract=CONTRACT, endpoint=ENDPOINT, rows=rows_total,
                        source_segments=len(sources), parts=selected, excluded=excluded,
                        source_revision_sha256=_hash([source.revision for source in sources]),
                        first_date=min((pair[0] for pair in ranges), default=None),
                        last_date=max((pair[1] for pair in ranges), default=None),
                        view_signature=_hash([CONTRACT, [p["sha256"] for p in selected], excluded]),
                        completed_at_utc=datetime.now(UTC).isoformat())
            if sum(row[1] for row in active_rows) != rows_total:
                raise ValueError("FRED normalized member coverage differs from active source")
            atomic_write_json(directory / "current.json", plan, durable=True)
            progress("ready")
            return plan
        except Exception as error:
            progress("failed", type(error).__name__)
            raise


def compactor_selection(root: Path, source_db: sqlite3.Connection, *, workers: int) -> dict | None:
    if not (receipt_directory(root) / "current.json").is_file():
        return None  # Initial normalization deliberately runs outside the L1 write lock.
    return normalize(root, source_db, workers=workers)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("data_openBB"))
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be positive")
    path = args.output_dir.resolve() / "_state" / "openbb_archive.sqlite3"
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        plan = normalize(args.output_dir, db, workers=args.workers)
    if plan is None:
        return 75
    print(json.dumps({key: value for key, value in plan.items() if key not in {"parts", "excluded"}}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
