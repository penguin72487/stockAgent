"""Checkpoint only verified closed-session read models, never trading state.

The application cache may disappear on reboot. SQLite commits the lookup
index and the verified daily Parquets together. An exact journal head is
required on both sides; the ordinary dashboard still validates restored rows.
"""

from __future__ import annotations

import argparse
from contextlib import closing
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import sys
import tempfile
import time

ROOT = Path(
    os.environ.get("STOCKAGENT_READ_MODEL_PROJECT_ROOT")
    or Path(__file__).resolve().parents[1]
)
sys.path.insert(0, str(ROOT))
DEFAULT_STORE = Path("/var/lib/stockagent-public-dashboards/closed-signals-v1.sqlite3")
DEFAULT_CACHE = Path("/var/cache/stockagent-public-dashboards")
SOURCE = ROOT / "artifacts/live/tw_day_trade_simulation/signals.jsonl"
ABI = "closed_public_signal_read_model_v1"
LOOKUP_STORE_ENV = "STOCKAGENT_PUBLIC_SIGNAL_READ_MODEL_PATH"
AUX = {
    "marks.jsonl": (False, True),
    "benchmark_marks.jsonl": (False, True),
    "events.jsonl": (True,),
}
NAME = re.compile(
    r"(?:ledger-session-index-v1-[a-f0-9]{64}\.json|"
    r"position-history-index-v1-[a-f0-9]{64}\.json\.gz|"
    r"history-projection-all-1m-v2-[a-f0-9]{64}\.json\.gz|"
    r"detail-session-projection-v2-[a-f0-9]{64}/(?:latest-decisions-v2/)?"
    r"\d{4}-\d\d-\d\d\.(?:json|parquet))\Z"
)


def sha(content):
    return hashlib.sha256(content).hexdigest()


def admit(directory, changed_bytes):
    if not changed_bytes:
        return
    # The SQLite rollback journal and concurrent service traffic need room on
    # both ext4 and the real Windows volume backing WSL, not just guest df.
    from stockagent.data_sync.cache_capacity import _admit_backing_volume
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred

    required = 25 * 1024**3 + 3 * changed_bytes + (8 << 20)
    if shutil.disk_usage(directory).free < required:
        raise OSError(
            "insufficient space for recoverable signal read-model transaction"
        )
    for attempt in range(2):
        try:
            _admit_backing_volume(directory, required)
            return
        except CapacityDeferred as exc:
            # A busy WSL/Windows bridge may fail to MEASURE available space.
            # Repeat that same measurement once; never grant credit on timeout
            # or retry an actual insufficient-space decision as a success.
            if attempt or exc.details.get("reason") != "physical_backing_headroom_unconfirmed":
                raise
            time.sleep(1)


def _regular(root, name):
    if not NAME.fullmatch(name) or root.is_symlink():
        raise ValueError("unknown private read-model path")
    path = root / name
    if any(
        p.is_symlink() for p in (path, *path.parents) if p == root or root in p.parents
    ):
        raise ValueError("symlink in private read-model path")
    if path.exists() and not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError("private read-model member is not regular")
    return path


def source_key(source):
    from stockagent.live.dashboard_updates import metadata_signature
    from stockagent.live.paper_journal import head_for_source_generation

    generation = metadata_signature(source.stat())
    head = head_for_source_generation(source, generation)
    if source.name != "signals.jsonl" or not head:
        raise ValueError("no accepted immutable signal journal")
    return [str(source.resolve()), list(generation), head]


def lookup_signal_members(source, names, *, limits, store=None, expected_fence=None):
    """Read only requested blobs from one committed, source-bound SQLite snapshot.

    This is not a full-cache restore. The first element is the *recorded*
    immutable source generation, which the consumer must independently verify.
    A missing/busy/corrupt accelerator is not evidence of an empty trading day.
    """
    store = Path(store or os.environ.get(LOOKUP_STORE_ENV) or DEFAULT_STORE)
    try:
        if (source.name != "signals.jsonl" or not names or len(names) != len(limits)
                or store.is_symlink() or store.parent.is_symlink() or not store.is_file()
                or store.stat().st_mode & 0o077 or store.parent.stat().st_mode & 0o077
                or any(not NAME.fullmatch(n) or type(m) is not int or m <= 0 for n, m in zip(names, limits))):
            return None
        # SQLite WAL readers must see the newest committed generation. Never
        # use immutable=1 on a live checkpointer.
        with closing(sqlite3.connect(store.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.05)) as db:
            db.execute("BEGIN")
            header = db.execute("SELECT body FROM head WHERE id=1 AND length(body) BETWEEN 1 AND ?",
                                (8 << 20,)).fetchone()
            if not header:
                return None
            document = json.loads(header[0])
            if not isinstance(document, list) or not 3 <= len(document) <= 7:
                return None
            abi, fence, members = document[:3]
            if (abi != ABI or not isinstance(fence, list) or len(fence) != 3
                    or fence[0] != str(source.resolve()) or not isinstance(fence[1], list)
                    or len(fence[1]) != 5 or not all(type(i) is int and i >= 0 for i in fence[1])
                    or not isinstance(fence[2], str) or not re.fullmatch(r"[0-9a-f]{64}", fence[2])
                    or not isinstance(members, dict) or not 1 <= len(members) <= 20_000
                    or (expected_fence is not None and fence != expected_fence)):
                return None
            result = []
            for name, limit in zip(names, limits):
                expected = members.get(name)
                if not isinstance(expected, str) or not re.fullmatch(r"[0-9a-f]{64}", expected):
                    return None
                row = db.execute("SELECT body FROM member WHERE name=? AND digest=? AND length(body) BETWEEN 1 AND ?",
                                 (name, expected, limit)).fetchone()
                if not row or not isinstance(row[0], bytes) or sha(row[0]) != expected:
                    return None
                result.append(row[0])
            return fence, result
    except (OSError, ValueError, TypeError, sqlite3.Error):
        return None


def signal_read_tmpfs(path):
    """Only the kernel's actual /dev/shm mount qualifies as volatile storage."""
    try:
        shm = Path("/dev/shm")
        return (path.resolve(strict=True).is_relative_to(shm) and not shm.is_symlink()
                and path.stat().st_dev == shm.stat().st_dev and any(
                    fields[4] == "/dev/shm" and fields[fields.index("-")+1] == "tmpfs"
                    for fields in (line.split() for line in Path("/proc/self/mountinfo").read_text().splitlines())))
    except (OSError, IndexError, ValueError):
        return False


def restore_one_signal_day(source, cache, folder, day, *, generation, head, lineage, spans,
                           maximum_bytes, store=None):
    """Materialize one requested closed shard, never historical signals or trades."""
    if (not re.fullmatch(r"\d{4}-\d\d-\d\d", day) or not spans or not head
            or cache.is_symlink() or not cache.is_dir() or cache.stat().st_mode & 0o077
            or not re.fullmatch(r"detail-session-projection-v2-[0-9a-f]{64}", folder)):
        return False
    names = (f"{folder}/{day}.json", f"{folder}/{day}.parquet")
    try:
        targets = tuple(_regular(cache, name) for name in names)
        if all(p.is_file() for p in targets):
            return True
        expected_fence = [str(source.resolve()), list(generation), head]
        found = lookup_signal_members(source, names, limits=(1 << 20, maximum_bytes), store=store,
                                      expected_fence=expected_fence)
        if found is None:
            return False
        fence, (raw, parquet) = found
        receipt = json.loads(raw)
        if (not isinstance(receipt, dict) or receipt.get("source") != fence[0] or receipt.get("source_lineage") != lineage
                or receipt.get("spans") != [list(item) for item in spans]
                or receipt.get("parquet_sha256") != sha(parquet)):
            return False
    except (OSError, TypeError, ValueError):
        return False
    try:
        # Same storage admission as full recovery; this request pays only for
        # missing members of its own day. Publish the receipt last. Existing
        # files belong to the original producer and are never overwritten.
        growth = sum(len(data) for path, data in zip(targets, (raw, parquet)) if not path.exists())
        if signal_read_tmpfs(cache):
            # No guest filesystem or Windows VHDX bytes are written. Keep
            # the same reserve on both actual backing resources, and bound
            # the decompressed/temporary work by the single selected day.
            required = 25 * 1024**3 + 3 * growth + (8 << 20)
            mem = re.search(r"^MemAvailable:\s+(\d+) kB$", Path("/proc/meminfo").read_text(), re.M)
            if mem is None or min(int(mem[1])*1024, shutil.disk_usage(cache).free) < required:
                raise OSError("insufficient verified tmpfs or RAM for closed signal day")
        else:
            admit(cache, growth)
        if source_key(source) != fence:
            return False
        for path, data in ((targets[1], parquet), (targets[0], raw)):
            if path.exists():
                continue
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".day-read-", delete=False) as handle:
                tmp = Path(handle.name)
                try:
                    handle.write(data)
                    handle.flush()
                    os.fsync(handle.fileno())
                    try:
                        os.link(tmp, path)
                    except FileExistsError:
                        pass
                finally:
                    tmp.unlink(missing_ok=True)
        return source_key(source) == fence
    except FileExistsError:
        # Another reader won the mkdir/link race; the ordinary reader
        # independently revalidates both of the installed members.
        return all(p.is_file() for p in targets)


def _auxiliary_indexes(source, cache, old_fences):
    """Small lookup tables for the status route, NOT the underlying market rows.

    These streams need not be immutable journals. Independently hash an exact
    full prefix once per changed generation; never restore a stale index for
    even one subsequent append or same-length rewrite.
    """
    from stockagent.live import tw_day_trade_dashboard as d
    from stockagent.live.dashboard_updates import metadata_signature

    files, fences = [], {}
    for basename, policies in AUX.items():
        path = source.parent / basename
        if not path.is_file() or path.is_symlink():
            continue
        stat_before = path.stat()
        generation = list(metadata_signature(stat_before))
        checked = None
        for fallback in policies:
            ip = d._persistent_ledger_index_path(path, recorded_at_fallback=fallback)
            if (
                not ip
                or not _regular(cache, ip.name).is_file()
                or ip.stat().st_size > 8 << 20
            ):
                continue
            body = ip.read_bytes()
            index = d._load_persistent_ledger_index(
                path,
                recorded_at_fallback=fallback,
                stat=stat_before,
                verified_payload=body,
            )
            if (
                not index
                or index.scanned_offset != generation[2]
                or index.observed_size != generation[2]
                or (
                    index.device,
                    index.inode,
                    index.observed_size,
                    index.modified_ns,
                    index.changed_ns,
                )
                != tuple(generation)
                or not index.prefix_sha256
                or index.journal_head
            ):
                continue
            fence = [basename, generation, index.prefix_sha256]
            if old_fences.get(ip.name) != fence:
                if checked is None:
                    with path.open("rb") as stream:
                        checked = hashlib.file_digest(stream, "sha256").hexdigest()
                if checked != index.prefix_sha256:
                    continue
            files.append((ip.name, sha(body), body))
            fences[ip.name] = fence
        if list(metadata_signature(path.stat())) != generation:
            raise OSError("optional status source changed during capture: " + basename)
    return files, fences


def _curve_fence(root, state):
    """The signal head is NOT a certificate for marks, benchmarks or the roster."""
    from stockagent.live import tw_day_trade_dashboard as d
    from stockagent.live.dashboard_updates import metadata_signature

    if not isinstance(state, dict) or not isinstance(state.get("enabled_markets"), list):
        return None  # no committed paper roster
    if state.get("product") != "tw_day_trade":
        return None
    roster = sorted(state["enabled_markets"])
    sources = {}
    for name in ("marks.jsonl", "benchmark_marks.jsonl", d.BENCHMARK_HISTORY_FILENAME,
                 d.OVERNIGHT_HISTORY_FILENAME):
        path = root / name
        try:
            if path.is_symlink():
                raise ValueError("untrusted curve source")
            sources[name] = list(metadata_signature(path.stat()))
        except FileNotFoundError:
            sources[name] = None
    carried = d.carried_valuation_view.accepted(root, markets=tuple(roster))
    return ["committed_daily_oracle_v2", d.DASHBOARD_SCHEMA_VERSION, state["product"], roster, sources,
            d._history_projection_source_fingerprint(carried)]


def _curve_member(source, cache, previous=None):
    """Prove this optional exact packed curve against the normal committed reader."""
    from stockagent.live import tw_day_trade_dashboard as d
    from stockagent.live.tw_day_trade_service_sync import committed_paper_history_read_guard

    root = source.parent
    path = d._persistent_history_projection_path(root, history_encoding="minute_columns_v2")
    if not path or not _regular(cache, path.name).is_file():
        return None
    with committed_paper_history_read_guard(root) as state:
        fence = _curve_fence(root, state)
        if not fence:
            return None
        if path.stat().st_size > d._HISTORY_PROJECTION_CACHE_MAX_COMPRESSED_BYTES:
            raise ValueError("oversized annual curve")
        body = path.read_bytes()
        digest = sha(body)
        if previous and previous.get(path.name) == (digest, fence):
            return (path.name, digest, body), fence
        # Ask the original reader to admit (or replace) its own envelope.
        # Equal economic values alone do not admit an old schema/source key.
        query = dict(state_dir=root, range_key="all", resolution="1m",
                     history_encoding="minute_columns_v2", use_memory_cache=False,
                     _committed_history_state=state)
        admitted = d.build_dashboard_history_snapshot(**query)
        if path.stat().st_size > d._HISTORY_PROJECTION_CACHE_MAX_COMPRESSED_BYTES:
            raise ValueError("oversized annual curve")
        body = path.read_bytes()
        digest = sha(body)
        # An envelope cannot certify itself. Compute the oracle via the
        # ordinary per-session source reader, never this all-year cache.
        native = d.build_dashboard_history_snapshot(**query, use_persistent_cache=False)
        envelope = json.loads(gzip.decompress(body))
        snap = envelope["snapshot"]
        if (envelope.get("cache_schema_version") != d._HISTORY_PROJECTION_CACHE_SCHEMA_VERSION
                or not re.fullmatch(r"[0-9a-f]{64}", str(envelope.get("source_fingerprint", "")))
                or not native.get("returned_points") or admitted != native or snap != native):
            raise ValueError("annual curve differs from committed reader")
        axis = snap["minute_axis"]
        series = snap["minute_series"]
        if (not axis or any(type(x) is not int for x in axis)
                or any(a >= b for a, b in zip(axis, axis[1:]))
                or not series or len({row["series_id"] for row in series}) != len(series)):
            raise ValueError("invalid annual minute axis or series")
        for row in series:
            idx = row["minute_indexes"]
            if (not idx or any(type(i) is not int or not 0 <= i < len(axis) for i in idx)
                    or any(a >= b for a, b in zip(idx, idx[1:]))
                    or any(len(row[k]) != len(idx) for k in
                           ("return_pct", "cumulative_return_pct", "quality_flags"))):
                raise ValueError("incomplete annual minute columns")
        if _curve_fence(root, state) != fence:
            raise OSError("annual curve sources changed during readback")
        return (path.name, digest, body), fence


def _position_scope(root):
    from stockagent.live import tw_day_trade_dashboard as d
    inventory = d._position_history_source_signature(root, _record_dependency=False)
    if any(p.is_symlink() or p.parent.is_symlink() or p.parent.parent.is_symlink()
           for p, _ in inventory):
        raise ValueError("untrusted position archive")
    signature = [list(item) for _, item in inventory]
    return inventory, signature, [d._POSITION_HISTORY_INDEX_SCHEMA_VERSION, len(inventory),
                                  d._history_projection_source_fingerprint({"sources":signature})]


def _position_member(source, cache, previous):
    """Only the global lookup: later carry archives may supersede an old position.

    Verify every locator and scalar against its archived row. Nothing here
    creates a position; the ordinary query still rehydrates current source rows.
    """
    from stockagent.live import tw_day_trade_dashboard as d
    root = source.parent.resolve()
    path = d._persistent_position_history_index_path(root)
    if not path or not _regular(cache, path.name).is_file():
        return None
    inventory, signature, fence = _position_scope(root)
    if not inventory or path.stat().st_size > 64 << 20:
        return None
    body = path.read_bytes()
    digest = sha(body)
    if previous.get(path.name) != (digest, fence):
        payload = json.loads(gzip.decompress(body))
        groups = payload.get("per_source_entries", [])
        if (payload.get("schema_version") != fence[0] or payload.get("root") != str(root)
                or payload.get("source_signature") != signature
                or payload.get("sources") != [sig[0] for sig in signature] or len(groups) != len(inventory)):
            return None  # a previous archive generation, not a reusable index
        for index, (archive, _) in enumerate(inventory):
            doc = json.loads(archive.read_bytes())
            day = archive.parent.name
            expected = []
            if doc.get("session_date") == day:
                for offset, row in enumerate(doc.get("positions") or ()):
                    if not isinstance(row, dict):
                        continue
                    market, symbol = str(row.get("market") or ""), str(row.get("symbol") or "")
                    expected.append([str(row.get("position_id") or f"{day}:{market}:{symbol}"),
                        index, offset, day, market, symbol, str(row.get("name") or ""),
                        int(row.get("signed_shares") or 0), d._finite_float(row.get("target_weight")) or 0.0])
            if groups[index] != expected:
                raise ValueError("position locator differs from archived source: " + archive.name)
        if _position_scope(root)[2] != fence:
            return None
    return (path.name, digest, body), fence


def _closed_event_members(root, cache, days):
    """Recover only already materialized, certified per-day order/fill views.

    An unchanged *signal* head does not bind either execution journal.
    These small fragments avoid materializing a large individual session again.
    """
    from stockagent.live import tw_day_trade_dashboard as d
    from stockagent.live.dashboard_updates import metadata_signature
    from stockagent.live.paper_journal import head_for_source_generation
    files, fences = [], {}
    for name in ("orders.jsonl", "fills.jsonl"):
        path = root / name
        if not path.is_file() or path.is_symlink():
            continue
        stat_before = path.stat()
        gen = metadata_signature(stat_before)
        catalog = d._event_catalog_seed(path, stat=stat_before, recorded_at_fallback=False)
        ip = d._persistent_ledger_index_path(path, recorded_at_fallback=False)
        if not catalog or not ip or not _regular(cache,ip.name).is_file() or ip.stat().st_size > 8 << 20:
            continue
        index_body = ip.read_bytes()
        idx = d._load_persistent_ledger_index(path, stat=stat_before, recorded_at_fallback=False,
                                              verified_payload=index_body)
        # Independent complete indexes may have different local lineage UUIDs.
        # Verify ALL spans against the canonical catalog; preserve the local
        # index and its original receipts as a pair. Never rewrite a lineage.
        if (not idx or not idx.journal_head or catalog.journal_head != idx.journal_head
                or catalog.spans != idx.spans or idx.observed_size != gen[2]
                or idx.scanned_offset != gen[2] or catalog.scanned_offset != gen[2]
                or [idx.device,idx.inode,idx.observed_size,idx.modified_ns,idx.changed_ns] != list(gen)
                or idx.journal_head != head_for_source_generation(path, gen)):
            continue
        folder = d._detail_session_projection_root(path, d._EVENT_PAGE_COLUMN_TYPES)
        if not folder or not folder.is_dir() or folder.is_symlink():
            continue
        cert = [name, list(gen), idx.journal_head, folder.name, ip.name]
        files.append((ip.name,sha(index_body),index_body))
        fences[ip.name] = cert
        for rp in sorted(folder.glob("*.json")):
            day = rp.stem
            if day not in days or day not in idx.spans:
                continue
            parq = d._validated_projected_ledger_session_file(path, index=idx, session_date=day,
                projected_schema=d._EVENT_PAGE_COLUMN_TYPES, load_body=False)
            if parq is None:
                continue
            rel = folder.name+"/"+rp.name
            body = _regular(cache,rel).read_bytes()
            receipt = json.loads(body)
            if (receipt.get("parquet_sha256") != parq.sha256 or receipt.get("rows") != parq.rows
                    or receipt.get("spans") != [list(s) for s in idx.spans[day]]):
                raise OSError("event projection changed during capture")
            for member, digest, data in ((rel,sha(body),body), (rel[:-4]+"parquet",parq.sha256,None)):
                files.append((member,digest,data))
                fences[member] = cert
        if metadata_signature(path.stat()) != gen or head_for_source_generation(path,gen) != idx.journal_head:
            raise OSError("event journal changed during readback")
    return files, fences


def publish(source, cache, store, proof):
    from stockagent.live import tw_day_trade_dashboard as d
    from stockagent.live.tw_day_trade_service_sync import PaperReadChanged

    if (
        proof.get("contract") != "closed_signal_shard_readback_v1"
        or proof.get("status") != "complete"
        or proof.get("scope_current") is not True
        or not proof.get("days")
        or proof["expected"] != len(proof["days"])
    ):
        raise ValueError("completed canonical closed-shard readback required")
    if (
        not cache.is_dir()
        or cache.is_symlink()
        or store.is_symlink()
        or store.parent.is_symlink()
    ):
        raise ValueError("invalid private cache/state root")
    ot = os.environ.get(d._LEDGER_SESSION_INDEX_CACHE_ENV)
    os.environ[d._LEDGER_SESSION_INDEX_CACHE_ENV] = str(cache)
    try:
        fence = source_key(source)
        index = d._load_persistent_ledger_index(
            source, recorded_at_fallback=False, stat=source.stat()
        )
        if (
            index is None
            or index.journal_head != fence[2]
            or index.lineage != proof["lineage"]
            or [
                index.device,
                index.inode,
                index.observed_size,
                index.modified_ns,
                index.changed_ns,
            ]
            != fence[1]
            or index.scanned_offset != fence[1][2]
            or sorted(
                day
                for day in index.spans
                if proof["start_date"] <= day <= proof["end_date"]
            )
            != sorted(proof["days"])
        ):
            raise ValueError(
                "closed readback does not cover this exact index generation"
            )
        index_file = d._persistent_ledger_index_path(source, recorded_at_fallback=False)
        shard = d._detail_session_projection_root(source, d._SIGNAL_PAGE_COLUMN_TYPES)
        index_raw = _regular(cache, index_file.name).read_bytes()
        if (
            d._load_persistent_ledger_index(
                source,
                recorded_at_fallback=False,
                stat=source.stat(),
                verified_payload=index_raw,
            )
            != index
        ):
            raise OSError("date index changed during readback")

        def members():
            yield index_file.name, sha(index_raw), index_raw
            for day, item in sorted(proof["days"].items()):
                if not re.fullmatch(r"\d{4}-\d\d-\d\d", day) or item["status"] not in {
                    "reused_verified",
                    "rebuilt_verified",
                }:
                    raise ValueError("unqualified day in closed readback")
                full = d._validated_projected_ledger_session_file(
                    source,
                    index=index,
                    session_date=day,
                    projected_schema=d._SIGNAL_PAGE_COLUMN_TYPES,
                    load_body=False,
                )
                if not full or (full.rows, full.sha256) != (
                    item["rows"],
                    item["parquet_sha256"],
                ):
                    raise ValueError(
                        "daily body no longer matches canonical readback: " + day
                    )
                for folder in (shard, shard / "latest-decisions-v2"):
                    rel = (folder / (day + ".json")).relative_to(cache).as_posix()
                    rp = _regular(cache, rel)
                    if not rp.is_file() and folder != shard:
                        continue
                    body = rp.read_bytes()
                    rec = json.loads(body)
                    if folder == shard:
                        if (
                            rec["parquet_sha256"] != full.sha256
                            or rec["spans"] != [list(v) for v in index.spans[day]]
                            or rec["source_lineage"] != index.lineage
                        ):
                            raise ValueError("daily receipt changed")
                    elif (
                        rec["source"] != fence[0]
                        or rec["day"] != day
                        or rec["full_rows"] != full.rows
                        or rec["full_sha256"] != full.sha256
                        or rec["contract"] != d._LATEST_SIGNAL_SESSION_CONTRACT
                    ):
                        continue  # optional accelerator; never recover from a different parent
                    yield rel, sha(body), body
                    yield rel[:-4] + "parquet", rec["parquet_sha256"], None

        store.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if store.parent.stat().st_mode & 0o077:
            raise ValueError("read model needs a private state directory")
        with closing(sqlite3.connect(store, timeout=2)) as db, db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "CREATE TABLE IF NOT EXISTS head(id INTEGER PRIMARY KEY CHECK(id=1), body BLOB NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS member(name TEXT PRIMARY KEY, digest TEXT NOT NULL, body BLOB NOT NULL)"
            )
            keep = {}
            changed = 0
            old_head = db.execute("SELECT body FROM head WHERE id=1").fetchone()
            previous = json.loads(old_head[0]) if old_head else []
            aux, aux_fences = _auxiliary_indexes(
                source, cache, previous[3] if len(previous) >= 4 else {}
            )
            members_now = list(members()) + aux
            event_files, event_fences = _closed_event_members(source.parent, cache, proof["days"])
            members_now.extend(event_files)
            curve_status = "not_materialized"
            try:
                previous_curves = {name:(previous[2].get(name), key)
                                   for name, key in previous[4].items()} if len(previous) >= 5 else {}
                curve = _curve_member(source, cache, previous_curves)
            except PaperReadChanged:
                # An unacknowledged marks update need not invalidate closed signal shards.
                curve, curve_status = None, "waiting_committed_curve"
            curve_fences = {}
            if curve:
                member, certificate = curve
                members_now.append(member)
                curve_fences[member[0]] = certificate
                curve_status = "verified"
            position_fences = {}
            previous_positions = {name:(previous[2].get(name), key)
                                  for name,key in previous[5].items()} if len(previous) >= 6 else {}
            position = _position_member(source, cache, previous_positions)
            if position:
                member, certificate = position
                members_now.append(member)
                position_fences[member[0]] = certificate
            old = {
                name: (digest, size)
                for name, digest, size in db.execute(
                    "SELECT name,digest,length(body) FROM member"
                )
            }
            marker = store.with_suffix(".invalid-member.json")
            if (
                marker.is_file()
                and not marker.is_symlink()
                and marker.stat().st_size < 4096
            ):
                failed = json.loads(marker.read_bytes())
                name = failed.get("name")
                if name in old and failed.get("digest") == old[name][0]:
                    blob = db.execute(
                        "SELECT body FROM member WHERE name=?", (name,)
                    ).fetchone()[0]
                    if sha(blob) != old[name][0]:
                        del old[name]
            admit(
                store.parent,
                sum(
                    _regular(cache, name).stat().st_size
                    for name, digest, _ in members_now
                    if old.get(name, (None, None))[0] != digest
                ),
            )
            for name, digest, body in members_now:
                path = _regular(cache, name)
                existing = old.get(name)
                if existing != (digest, path.stat().st_size):
                    data = path.read_bytes() if body is None else body
                    if sha(data) != digest:
                        raise OSError("changed read-model member: " + name)
                    db.execute(
                        "INSERT OR REPLACE INTO member VALUES(?,?,?)",
                        (name, digest, data),
                    )
                    changed += 1
                keep[name] = digest
            if source_key(source) != fence:
                raise OSError("signal journal advanced before checkpoint")
            # Remove obsolete rows only from this new disposable read-model database.
            for (name,) in db.execute("SELECT name FROM member").fetchall():
                if name not in keep:
                    db.execute("DELETE FROM member WHERE name=?", (name,))
            header = json.dumps(
                [ABI, fence, keep, aux_fences, curve_fences, position_fences, event_fences], sort_keys=True, separators=(",", ":")
            ).encode()
            db.execute("INSERT OR REPLACE INTO head VALUES(1,?)", (header,))
        os.chmod(store, 0o600)
        return {
            "status": "verified_checkpoint",
            "files": len(keep),
            "changed": changed,
            "days": len(proof["days"]),
            "annual_curve": curve_status,
            "position_archives": position[1][1] if position else 0,
            "closed_event_files": len(event_fences),
            "head": fence[2],
        }
    finally:
        if ot is None:
            os.environ.pop(d._LEDGER_SESSION_INDEX_CACHE_ENV, None)
        else:
            os.environ[d._LEDGER_SESSION_INDEX_CACHE_ENV] = ot


def restore(source, cache, store):
    if store.is_symlink() or cache.is_symlink() or store.parent.is_symlink():
        raise ValueError("invalid recovery root")
    if not store.is_file():
        return {"status": "no_checkpoint", "restored": 0}
    if not cache.is_dir() or cache.stat().st_mode & 0o077:
        raise ValueError("private application cache required")
    with closing(
        sqlite3.connect(store.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)
    ) as db:
        db.execute("BEGIN")
        header = json.loads(
            db.execute("SELECT body FROM head WHERE id=1").fetchone()[0]
        )
        abi, fence, files = header[:3]
        aux_fences = header[3] if len(header) >= 4 else {}
        curve_fences = header[4] if len(header) >= 5 else {}
        position_fences = header[5] if len(header) >= 6 else {}
        event_fences = header[6] if len(header) >= 7 else {}
        if len(header) not in (3, 4, 5, 6, 7):
            raise ValueError("unsupported read-model header")
        if abi != ABI or not 1 <= len(files) <= 20000:
            raise ValueError("unknown read-model header")
        if source_key(source) != fence:
            return {"status": "source_changed", "restored": 0}
        restored = 0
        copied = 0
        restored_curves = 0
        restored_positions = 0
        sizes = {
            name: n for name, n in db.execute("SELECT name,length(body) FROM member")
        }
        if files.keys() != sizes.keys():
            raise OSError("incomplete read-model membership")
        from stockagent.live.dashboard_updates import metadata_signature

        def current(name):
            if name in event_fences:
                from stockagent.live.paper_journal import head_for_source_generation
                basename, gen, head, folder, index_name = event_fences[name]
                if basename not in {"orders.jsonl", "fills.jsonl"} or not (name == index_name or name.split("/")[0] == folder):
                    raise ValueError("unqualified event source")
                path = source.parent / basename
                return (not path.is_symlink() and path.is_file() and list(metadata_signature(path.stat())) == gen
                        and head_for_source_generation(path, tuple(gen)) == head)
            if name.startswith("position-history-"):
                key = hashlib.sha256(str(source.parent.resolve()).encode()).hexdigest()
                if name != f"position-history-index-v1-{key}.json.gz" or not position_fences.get(name):
                    raise ValueError("unqualified historical position index")
                return _position_scope(source.parent.resolve())[2] == position_fences[name]
            if name.startswith("history-projection-"):
                from stockagent.live.tw_day_trade_service_sync import PaperReadChanged, committed_paper_history_read_guard
                key = hashlib.sha256(str(source.parent.resolve()).encode()).hexdigest()
                if name != f"history-projection-all-1m-v2-{key}.json.gz" or not curve_fences.get(name):
                    raise ValueError("unqualified annual curve member")
                try:
                    with committed_paper_history_read_guard(source.parent) as state:
                        return _curve_fence(source.parent, state) == curve_fences[name]
                except PaperReadChanged:
                    return False
            if name not in aux_fences:
                return True
            basename, generation, _ = aux_fences[name]
            if basename not in AUX:
                raise ValueError("unknown status read-model source")
            actual = source.parent / basename
            return (
                actual.is_file()
                and not actual.is_symlink()
                and list(metadata_signature(actual.stat())) == generation
            )

        missing = [
            name
            for name in files
            if not _regular(cache, name).exists() and current(name)
        ]
        admit(cache, sum(sizes[name] for name in missing))
        # Install independent status/curve/position accelerators immediately;
        # only the signal date index depends on the complete set of daily files.
        # An interrupted restore still publishes no unverified signal index.
        def priority(name):
            if name in aux_fences or name in curve_fences or name in position_fences or name in event_fences:
                return 0
            return 2 if name.startswith("ledger-") else 1
        for name in sorted(missing, key=lambda key: (priority(key), key)):
            digest = files[name]
            target = _regular(cache, name)
            if target.exists():
                continue
            row = db.execute(
                "SELECT digest,body FROM member WHERE name=?", (name,)
            ).fetchone()
            if not row or row[0] != digest or sha(row[1]) != digest:
                from downloader.artifact_io import atomic_write_bytes

                atomic_write_bytes(
                    store.with_suffix(".invalid-member.json"),
                    json.dumps({"name": name, "digest": digest}).encode(),
                    durable=True,
                    mode=0o600,
                )
                raise OSError("damaged read model: " + name)
            target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(
                dir=target.parent, prefix=".restore-", delete=False
            ) as handle:
                tmp = Path(handle.name)
                try:
                    handle.write(row[1])
                    handle.flush()
                    os.fsync(handle.fileno())
                    if name.startswith("ledger-") and source_key(source) != fence:
                        raise OSError("signal head changed during restore")
                    if not current(name):
                        continue
                    try:
                        os.link(tmp, target)
                    except FileExistsError:
                        continue  # a real producer won; never overwrite
                    restored += 1
                    restored_curves += int(name in curve_fences)
                    restored_positions += int(name in position_fences)
                    copied += len(row[1])
                finally:
                    tmp.unlink(missing_ok=True)
        if source_key(source) != fence:
            raise OSError("signal head changed during restore")
        return {
            "status": "restored" if restored else "already_present",
            "restored": restored,
            "bytes": copied,
            "curve_restored": restored_curves,
            "position_index_restored": restored_positions,
            "head": fence[2],
        }


def _control_bytes(path, *, maximum=None, receipt=False):
    """Frozen overlays may supply this file alone. Keep the original per-input limits."""
    import stat

    if receipt:
        from stockagent.live import service_code_release as owner

        if hasattr(owner, "_receipt_bytes"):
            return owner._receipt_bytes(path)
    before = path.lstat()
    if maximum is not None and before.st_size > maximum:
        raise ValueError("public control file exceeds limit")
    # A standalone recovery worker must not import deployment code to read a proof.
    reader = getattr(sys.modules.get("stockagent.runtime_identity"), "read_regular_bytes", None)
    if reader is not None:
        return reader(path, expected=before)

    def stamp(info):
        return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
                info.st_size, info.st_mtime_ns, info.st_ctime_ns)

    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode):
            raise ValueError("public control is not a regular file")
        if stamp(before) != stamp(opened):
            raise RuntimeError("public control changed before open")
        os.set_blocking(fd, True)
        with os.fdopen(fd, "rb", closefd=False) as stream:
            data = stream.read(opened.st_size + 1)
        if (len(data) != opened.st_size or stamp(os.fstat(fd)) != stamp(opened)
                or stamp(path.lstat()) != stamp(opened)):
            raise RuntimeError("public control changed during read")
        return data
    finally:
        os.close(fd)


def run_pinned(action, *, closed_receipt=None, store=DEFAULT_STORE, cache=DEFAULT_CACHE):
    """Use the installed public reader's code namespace, never a moving worktree."""
    from stockagent.live.service_code_release import configured_release, run_in_namespace

    if action not in {"restore", "publish"} or (action == "publish") != bool(closed_receipt):
        raise ValueError("invalid native read-model action")
    release = configured_release(ROOT, role="public")
    member = "scripts/maintain_public_signal_read_model.py"
    if not release or member not in json.loads(_control_bytes(release, receipt=True))["code"]["files"]:
        raise ValueError("native public release has no admitted recovery helper")
    args = ["-B", member, action, "--store", str(store), "--cache", str(cache)]
    if closed_receipt:
        args += ["--closed-receipt", str(closed_receipt)]
    result = run_in_namespace(release, ROOT, args, timeout=240 if action=="restore" else 1800,
                              mount_role="public", measure_wsl_backing=True)
    if result.returncode or configured_release(ROOT, role="public") != release:
        raise OSError("native read model failed or public release changed")
    outcome = json.loads(result.stdout)
    return {**outcome, "native_release": str(release)}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("action", choices=["publish", "restore"])
    ap.add_argument("--closed-receipt", type=Path)
    ap.add_argument("--cache", type=Path, default=DEFAULT_CACHE)
    ap.add_argument("--store", type=Path, default=DEFAULT_STORE)
    ap.add_argument("--native", action="store_true", help="use the installed public release")
    args = ap.parse_args()
    if args.action == "publish" and not args.closed_receipt:
        ap.error("publish requires --closed-receipt")
    if args.native:
        print(json.dumps(run_pinned(args.action, closed_receipt=args.closed_receipt, store=args.store, cache=args.cache)))
        return
    outcome = (
        publish(
            SOURCE, args.cache, args.store, json.loads(_control_bytes(args.closed_receipt))
        )
        if args.action == "publish"
        else restore(SOURCE, args.cache, args.store)
    )
    print(json.dumps(outcome))


if __name__ == "__main__":
    main()
