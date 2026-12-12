"""Penguin authority: DuckLake dataset versions and sealed replication exports."""
from __future__ import annotations
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
import re
import stat
from pathlib import Path
import shutil
import subprocess
import time
import uuid

from downloader.artifact_io import atomic_write_json
from stockagent.data_sync.immutable_replication import digest, read_manifest, replicate, seal, verify
from stockagent.runtime_identity import identity_sha256, runtime_identity, validate_runtime_lock


D_LAKE_LEGACY_ROOT = Path('/srv/stockagent-d-volume/stockagent-immutable-lake')
D_LAKE_ROOT = D_LAKE_LEGACY_ROOT.parent / 'stockagent-cold-primary' / D_LAKE_LEGACY_ROOT.name


class CatalogOwnerBusy(BlockingIOError):
    """The canonical catalog owner is working; the committed catalog is intact."""


class CatalogColdCapacity(OSError):
    """The guarded D lake has no writable bytes; retain its committed catalog."""


class CatalogTradingPriority(CatalogOwnerBusy):
    """Defer migration-time cold catalog work during Taiwan trading."""


def _migration_pause_requested(state: Path) -> bool:
    pause = state / 'source-replication-migration-pause.json'
    if not os.path.lexists(pause):
        return False
    descriptor = os.open(pause, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_mode & 0o077 or info.st_size > 4096 or info.st_nlink != 1):
            raise ValueError('source replication migration pause is not a private local file')
        request = json.loads(stream.read(4097))
    if (not isinstance(request, dict)
            or request.get('contract') != 'stockagent.source_replication_migration_pause.v1'
            or request.get('paused') is not True):
        raise ValueError('source replication migration pause identity differs')
    return True


def _trading_priority_window(*, now=None) -> bool:
    """Use the same verified, cached session window as the storage timers."""
    from datetime import time as wall_time
    from scripts.check_outside_tw_opening_resource_window import TAIPEI, evaluate
    from scripts.storage_priority_cache import evaluate_cached
    observed = now or datetime.now(TAIPEI)
    calendar = Path('data_tw_public').absolute()
    result = evaluate_cached(observed, calendar, lambda: evaluate(
        observed, minimum_runway_minutes=120, protected_until=wall_time(13, 30),
        official_calendar_root=calendar))
    return result['protected'] is True


def _migration_catalog_trading_deferred(c: dict, *, now=None) -> bool:
    """Do not start a D-wide migration catalog while day trading has priority."""
    from stockagent.data_sync.local_migration_window import VERSION_STATE, active
    if not c.get('cold_root') or Path(c['cold_root']) != Path('/srv/stockagent-packed'):
        return False
    state = Path(c['state_root'])
    return (_migration_pause_requested(state)
            and not (state == VERSION_STATE.parent and active())
            and _trading_priority_window(now=now))


def configuration(path=Path("/etc/stockagent/lakehouse-control.json")) -> dict:
    if path.is_symlink() or path.stat().st_mode & 0o077 or path.stat().st_uid != os.geteuid():
        raise ValueError("lakehouse control needs its private locally owned configuration")
    value = json.loads(path.read_bytes())
    if value.get("schema_version") != 1:
        raise ValueError("unsupported lakehouse configuration")
    if validate_runtime_lock(json.loads(Path(value["runtime_lock"]).read_bytes()), runtime_identity()):
        raise ValueError("lakehouse Mamba runtime changed")
    return value


def guard(c: dict):
    from stockagent.data_sync.cold_primary import _check_d_primary_mount
    from stockagent.data_sync.packed_backup import mounted_volume
    _check_d_primary_mount(Path(c["cold_root"]))
    mount = Path("/srv/stockagent-d-volume")
    if mounted_volume(mount)[2] != "D:":
        raise ValueError("immutable lake must use the enrolled D volume")
    lake = Path(c["lake_root"])
    if (not lake.is_relative_to(mount) or lake.resolve() != lake
            or any(p.is_symlink() for p in (lake, *lake.parents))):
        raise ValueError("lake root is redirected or outside D")
    if lake.exists() and lake.stat().st_dev != mount.stat().st_dev:
        raise ValueError("lake root is on a different filesystem")


def sql_text(value):
    return "'" + str(value).replace("'", "''") + "'"


def _canonical_row_digest(rows):
    """Hash exactly the original canonical JSON list, one complete row at a time."""
    encoder = json.JSONEncoder(ensure_ascii=False, sort_keys=True,
                               separators=(',', ':'), allow_nan=False)
    digest = hashlib.sha256(b'[')
    count = 0
    for row in rows:
        if count:
            digest.update(b',')
        digest.update(encoder.encode(row).encode('utf-8'))
        count += 1
    digest.update(b']')
    return count, digest.hexdigest()


def _query_rows(connection, batch_rows=16):
    while rows := connection.fetchmany(batch_rows):
        yield from rows


def _metadata_sort_fits_memory(content_bytes, row_count, sql_limit, available):
    """Choose an algorithm from current headroom, without changing limits."""
    if (any(type(value) is not int or value < 0 for value in (content_bytes, row_count, available))
            or not isinstance(sql_limit, str)):
        return False
    match = re.fullmatch(r'([0-9]{1,20})(?:\.([0-9]{1,4}))?\s*([A-Za-z]+)', sql_limit)
    units = {'B': 1, **{prefix + 'B': 1000**power for power, prefix in enumerate('KMGTPE', 1)},
             **{prefix + 'iB': 1024**power for power, prefix in enumerate('KMGTPE', 1)}}
    if match is None or match[3] not in units:
        return False
    unit, fraction = units[match[3]], match[2] or '0'
    sql_bytes = int(match[1])*unit + int(fraction)*unit//10**len(fraction)
    # Native 3.91-GB full-key sorting peaked at 8.51 GB RSS. Keep generous
    # room for DuckDB buffers, Python rows, concurrent services and uncertainty.
    required = content_bytes*8 + row_count*1024 + 64*1024**2
    return sql_bytes >= required and available >= required + 8*1024**3


def _metadata_rows(connection, *, maximum_bytes=64*1024**2, maximum_rows=2048, single_pass=False):
    """Preserve full-row order with an admitted single pass or bounded pages.

    Keys are small and unique under the canonical append-only ingestion. If an
    older/invalid registry has duplicate, NULL or invalid keys, retain its exact
    ORDER BY ALL behavior, not a deduplicated or partially observed digest.
    With measured SQL/host/cgroup headroom, unique leading keys allow one
    narrow-key sort followed by the same complete row stream. Otherwise each
    page retains its original full-payload sort. Callers retain the publication
    lock across the complete stream; a restored
    private registry has no writer. This does not relax snapshot ownership.
    """
    if maximum_bytes <= 0 or maximum_rows <= 0:
        raise ValueError('metadata pages require positive bounds')
    connection.execute('SELECT * FROM lake.source_metadata LIMIT 0')
    columns = [row[0] for row in connection.description]
    if columns[:2] != ['relative', 'sha256'] or 'bytes' not in columns:
        yield from _query_rows(connection.execute('SELECT * FROM lake.source_metadata ORDER BY ALL'))
        return
    keys = connection.execute('SELECT relative,sha256,bytes,'
                              'dense_rank() OVER (ORDER BY relative,sha256) AS ordering_rank '
                              'FROM lake.source_metadata '
                              'ORDER BY relative,sha256,bytes').fetchall()
    if (any(not isinstance(r[0], str) or not isinstance(r[1], str)
            or type(r[2]) is not int or r[2] < 0 for r in keys)
            or len({r[:2] for r in keys}) != len(keys)
            or keys and keys[-1][3] != len(keys)):
        yield from _query_rows(connection.execute('SELECT * FROM lake.source_metadata ORDER BY ALL'))
        return
    if single_pass:
        try:
            from stockagent.remote_build import observe_node
            available = observe_node(Path.cwd(), Path.cwd())['limits']['memory_headroom_bytes']
            sql_limit = connection.execute("SELECT current_setting('memory_limit')").fetchone()[0]
            fits = _metadata_sort_fits_memory(sum(row[2] for row in keys), len(keys), sql_limit, available)
        except (ImportError, OSError, ValueError, KeyError, TypeError):
            fits = False  # Unknown headroom keeps the original bounded algorithm.
        if fits:
            # The leading two fields are non-null and unique, so their order
            # determines precisely the full ORDER BY ALL order. Sort the small
            # keys once; never repeatedly scan wide payloads for every page.
            observed = 0
            for row in _query_rows(connection.execute('SELECT * FROM lake.source_metadata ORDER BY relative,sha256')):
                observed += 1
                yield row
            if observed != len(keys):
                raise ValueError('metadata membership changed during single-pass digest')
            return
    index = 0
    while index < len(keys):
        end, size = index, 0
        while end < len(keys) and end-index < maximum_rows:
            if end > index and size + keys[end][2] > maximum_bytes:
                break
            size += keys[end][2]
            end += 1
        first, last = keys[index], keys[end-1]
        # Explicit lexical predicates avoid DuckDB's unsupported STRUCT
        # BETWEEN rewrite. Simple relative bounds permit zone-map pruning.
        query = ('SELECT * FROM lake.source_metadata WHERE relative>=? AND relative<=? '
                 'AND (relative>? OR (relative=? AND sha256>=?)) '
                 'AND (relative<? OR (relative=? AND sha256<=?)) ORDER BY ALL')
        connection.execute(query, [first[0], last[0], first[0], *first[:2], last[0], *last[:2]])
        observed = 0
        for row in _query_rows(connection):
            observed += 1
            yield row
        if observed != end-index:
            raise ValueError('metadata page membership changed during digest')
        index = end


def _registered_table_digest(connection, table):
    if table not in {'dataset_releases', 'source_objects', 'catalog_captures', 'source_metadata'}:
        raise ValueError('unexpected lakehouse registry table')
    rows = (_metadata_rows(connection, single_pass=True) if table == 'source_metadata' else
            _query_rows(connection.execute('SELECT * FROM lake.' + table + ' ORDER BY ALL')))
    return _canonical_row_digest(rows)[1]


def _metadata_value(c, row):
    raw = (row['captured_bytes_utf8'].encode() if 'captured_bytes_utf8' in row else
           (Path(c['cold_root']) / row['relative']).read_bytes())
    if len(raw) != row['bytes'] or hashlib.sha256(raw).hexdigest() != row['sha256']:
        raise ValueError('source metadata changed after catalog capture')
    return {'relative': row['relative'], 'sha256': row['sha256'],
            'bytes': row['bytes'], 'content_utf8': raw.decode('utf-8')}


def _new_metadata_descriptors(c, files, registered_keys, *, workers=1):
    """Validate every captured value, but retain only new small descriptors.

    Known content is still read, hashed and UTF-8 validated before any registry
    transaction. A new value is revalidated by the bounded Arrow reader when
    consumed; a late change must abort the transaction, not commit partial data.
    Captured mutable heads retain their original, already pinned bytes.
    """
    if type(workers) is not int or not 1 <= workers <= 4:
        raise ValueError('metadata verification workers must be between one and four')
    incoming = []
    candidates = (row for row in files if row['role'] == 'cold_metadata')

    def verify(row):
        # Do not retain the decoded payload in a completed Future. Every
        # original byte, length, SHA and UTF-8 value is still checked.
        _metadata_value(c, row)
        return row

    def admit(row):
        if (row['relative'], row['sha256']) not in registered_keys:
            incoming.append(row)

    if workers == 1:
        for row in candidates:
            admit(verify(row))
        return incoming

    # D's per-file RPC latency dominates this pass. Keep only one outstanding
    # read per worker and consume in original order, so failure, descriptor
    # ordering and the transaction boundary remain the same as serial mode.
    from collections import deque
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix='catalog-metadata') as pool:
        pending = deque()
        for row in candidates:
            pending.append(pool.submit(verify, row))
            if len(pending) == workers:
                admit(pending.popleft().result())
        while pending:
            admit(pending.popleft().result())
    return incoming


def _metadata_arrow_reader(c, incoming, *, maximum_bytes=16*1024**2, maximum_rows=1024):
    import pyarrow as pa
    if maximum_bytes <= 0 or maximum_rows <= 0:
        raise ValueError('metadata ingestion requires positive batch bounds')
    schema = pa.schema([('relative', pa.string()), ('sha256', pa.string()),
                        ('bytes', pa.int64()), ('content_utf8', pa.string())])

    def batches():
        rows, size = [], 0
        for descriptor in incoming:
            if rows and (size+descriptor['bytes'] > maximum_bytes or len(rows) >= maximum_rows):
                batch = pa.RecordBatch.from_pylist(rows, schema=schema)
                rows, size = [], 0
                yield batch
                del batch
            rows.append(_metadata_value(c, descriptor))
            size += descriptor['bytes']
        if rows:
            yield pa.RecordBatch.from_pylist(rows, schema=schema)

    return pa.RecordBatchReader.from_batches(schema, batches())


def _insert_new_metadata(con, c, incoming, key_snapshot):
    """Insert prechecked values in the same native snapshot, or recheck in SQL.

    The caller holds the canonical catalog owner lock. ``incoming`` excludes
    keys present when ``key_snapshot`` was read, and every payload is checked
    again by the Arrow reader. The transaction's snapshot must still be that
    exact committed DuckLake snapshot before the redundant full anti-join can
    be omitted. A changed or unavailable snapshot keeps the original SQL
    conflict check, including its treatment of duplicate incoming rows.
    """
    if not incoming:
        return
    current_snapshot = con.execute("SELECT max(snapshot_id) FROM ducklake_snapshots('lake')").fetchone()[0]
    con.register('incoming_metadata', _metadata_arrow_reader(c, incoming))
    if key_snapshot is not None and current_snapshot == key_snapshot:
        con.execute('INSERT INTO lake.source_metadata SELECT * FROM incoming_metadata')
    else:
        con.execute("INSERT INTO lake.source_metadata SELECT i.* FROM incoming_metadata i WHERE NOT EXISTS (SELECT 1 FROM lake.source_metadata o WHERE o.relative=i.relative AND o.sha256=i.sha256)")


def _delete_discarded_source_objects(con, relatives):
    """Apply the already-authorized exact disposition in one registry scan."""
    if not relatives:
        return
    import pyarrow as pa
    keys = pa.table({'relative': pa.array(relatives, type=pa.string())})
    con.register('discarded_object_keys', keys)
    con.execute('DELETE FROM lake.source_objects WHERE relative IN (SELECT relative FROM discarded_object_keys)')


def connect(c: dict, *, database=None, data_root=None, read_only=False):
    import duckdb
    con = duckdb.connect()
    con.execute("SET memory_limit='-1'")
    con.execute("SET extension_directory=" + sql_text(c["extensions"]))
    con.execute("LOAD postgres")
    con.execute("LOAD ducklake")
    os.environ["PGPASSWORD"] = c["catalog_password"]
    name = database or c["catalog_database"]
    path = "ducklake:postgres:dbname=" + name + " host=127.0.0.1 port=5432 user=" + c["catalog_role"]
    lake_root = Path(c["lake_root"])
    options = "DATA_PATH " + sql_text(data_root or lake_root / "data") + ", DATA_INLINING_ROW_LIMIT 0"
    if read_only:
        options += ", READ_ONLY, CREATE_IF_NOT_EXISTS false"
    if not read_only or (name == c["catalog_database"] and data_root is None and lake_root == D_LAKE_ROOT):
        # Catalog file references are relative. The enrolled D relocation
        # changes their physical base for live connections, including readers.
        options += ", OVERRIDE_DATA_PATH true"
    con.execute("ATTACH " + sql_text(path) + " AS lake (" + options + ")")
    return con


def provision_extensions(c: dict):
    import duckdb
    root = Path(c["extensions"])
    root.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as con:
        con.execute("SET extension_directory=" + sql_text(root))
        con.execute("INSTALL postgres")
        con.execute("INSTALL ducklake")
        con.execute("LOAD ducklake")
        rows = con.execute("SELECT extension_name, extension_version FROM duckdb_extensions() WHERE extension_name IN ('postgres','ducklake')").fetchall()
    files = {p.relative_to(root).as_posix(): digest(p) for p in root.rglob("*") if p.is_file()}
    atomic_write_json(Path(c["state_root"]) / "extension-lock.json", {"extensions": rows, "files": files})


def notify_transport(c: dict, subpaths=(), *, control_backup_identity=None):
    from scripts.configure_artifact_ingress_syncthing import credentials, request
    if control_backup_identity is None:
        state = Path(c["state_root"]) / "pending-transport-scan.json"
        allowed = None
    else:
        if not isinstance(control_backup_identity, str) or not re.fullmatch(r'[0-9a-f]{64}', control_backup_identity):
            raise ValueError('control backup scan requires its exact envelope identity')
        state = Path(c['state_root']) / 'control-backup-scans' / (control_backup_identity + '.json')
        allowed = {'tools/dispatch', 'batch-' + control_backup_identity}
        if subpaths:
            raise ValueError('control backup scan cannot select arbitrary subpaths')
    paths = set(subpaths)
    if state.exists():
        previous = json.loads(state.read_bytes())
        if allowed is not None and previous.get('state') == 'scan_requested':
            return previous
        if previous.get("state") == "retry_scan":
            paths.update(previous.get("paths", ("lakehouse",)))
    if allowed is not None and not paths:
        paths.update(allowed)
    if not paths:
        return
    from stockagent.data_sync.immutable_replication import safe
    for path in paths:
        safe(Path(c["transport_root"]).parent, path)
        if (path not in allowed if allowed is not None else
                path != "lakehouse" and not re.fullmatch(r"lakehouse/lake-[0-9a-f]{64}", path)):
            raise ValueError("transport scan is outside its fixed delivery scope")
    pending = {"state": "retry_scan", "paths": sorted(paths), "observed_at_utc": datetime.now(timezone.utc).isoformat()}
    atomic_write_json(state, pending)
    try:
        base, key = credentials()
        if request(base, key, "/rest/system/status")["myID"] != c["producer_device_id"]:
            raise ValueError("lake source transport identity differs")
        folder = "stockagent-backup-ingress-lab203"
        if request(base, key, "/rest/db/status", {"folder": folder}, timeout=5).get("state") == "scanning":
            waiting = {**pending, "reason": "existing_scan_in_progress"}
            atomic_write_json(state, waiting)
            return waiting
        for path in sorted(paths):
            request(base, key, "/rest/db/scan", {"folder": folder, "sub": path}, method="POST", timeout=30)
            paths.remove(path)
            atomic_write_json(state, {**pending, "paths": sorted(paths)})
        atomic_write_json(state, {"state": "scan_requested", "paths": [], "observed_at_utc": datetime.now(timezone.utc).isoformat()})
    except Exception as error:
        atomic_write_json(state, {**pending, "paths": sorted(paths), "error_type": type(error).__name__})
    return json.loads(state.read_bytes())


def _source_metadata_signature(paths, include_orphans):
    """One complete stat observation per path and per verification pass."""
    entries = []
    for path in paths:
        observed = path.stat()
        entries.append((str(path), observed.st_ino, observed.st_size,
                        observed.st_mtime_ns, observed.st_ctime_ns))
    return identity_sha256([include_orphans, entries])


def register(c: dict) -> dict:
    if _migration_catalog_trading_deferred(c):
        raise CatalogTradingPriority('catalog census waits until the TW trading priority window ends')
    from stockagent.data_sync.backup_stream import _catalog_metadata_workers, capture_catalog
    import pyarrow as pa
    started = time.perf_counter()
    guard(c)
    state = Path(c["state_root"])
    with (state / "catalog-owner.lock").open("a") as owner:
        try:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise CatalogOwnerBusy('canonical catalog owner is busy') from error
        # DuckLake must create Parquet on its guarded D data path.  A full
        # volume cannot accept a changed catalog; avoid repeated full source
        # censuses and futile SQL writes until its real capacity returns.
        # Unknown/failed capacity observations still propagate as errors.
        capacity_root = Path(c['lake_root'])
        while not capacity_root.exists() and capacity_root != capacity_root.parent:
            capacity_root = capacity_root.parent
        if shutil.disk_usage(capacity_root).free == 0:
            raise CatalogColdCapacity('guarded cold lake has no writable capacity')
        # Immutable manifests and publication heads are the change boundary.
        # Bounded reuse avoids 20k HDD stats each minute; a full catalog recapture
        # remains mandatory hourly and for any unavailable source/recovery.
        paths = [Path("configs/data_sync/packed_datasets.json"), Path("configs/data_sync/backup_history_disposition_20261004.json"),
                 *sorted((Path(c["cold_root"]) / "heads").glob("*/*.json")),
                 *sorted((Path(c["cold_root"]) / "manifests").glob("*/*.json"))]
        from stockagent.data_sync.testing_disposition import DEFAULT_POLICY
        if DEFAULT_POLICY.exists():
            paths.append(DEFAULT_POLICY)
        include_orphans = c.get("include_unreferenced_cold_objects", False)
        if type(include_orphans) is not bool:
            raise ValueError("unreferenced source inclusion must be an explicit boolean")
        source_signature = lambda: _source_metadata_signature(paths, include_orphans)
        token = source_signature()
        cache = state / "catalog-input-signature.json"
        status_path = state / "catalog-status.json"
        if cache.exists() and status_path.exists():
            recorded = json.loads(cache.read_bytes())
            age = time.time() - recorded["full_capture_epoch"]
            status = json.loads(status_path.read_bytes())
            if (recorded.get('registry_contract') == 2 and recorded["input_signature_sha256"] == token and 0 <= age <= 3600 and status["unavailable_release_count"] == 0):
                con = connect(c, read_only=True)
                try:
                    snapshot = con.execute("SELECT max(snapshot_id) FROM ducklake_snapshots('lake')").fetchone()[0]
                    rows = con.execute("SELECT count(*) FROM lake.dataset_releases").fetchone()[0]
                    if snapshot == status["snapshot_id"] and rows == status["release_count"]:
                        result = {**status, "observed_at_utc": datetime.now(timezone.utc).isoformat(), "changed": False,
                                  "full_capture_observed_at_utc": recorded["full_capture_observed_at_utc"],
                                  "reuse_scope": "unchanged source metadata; hourly full inventory",
                                  "complete_workflow_seconds": time.perf_counter() - started}
                        atomic_write_json(status_path, result)
                        return result
                finally:
                    con.close()
        catalog = capture_catalog(Path(c["cold_root"]), Path("configs/data_sync/packed_datasets.json"),
                                  Path("configs/data_sync/backup_history_disposition_20261004.json"),
                                  include_unreferenced_objects=include_orphans)
        if catalog["metadata_errors"]:
            atomic_write_json(state / 'catalog-refresh-errors.json', {
                'state': 'catalog_refresh_rejected',
                'observed_at_utc': datetime.now(timezone.utc).isoformat(),
                'source_catalog_sha256': catalog.get('identity_sha256'),
                'metadata_errors': catalog['metadata_errors'],
                'last_committed_registry_preserved': True}, durable=True)
            raise ValueError("source catalog metadata errors must remain explicit")
        con = connect(c)
        try:
            con.execute("CALL ducklake_set_option('lake', 'parquet_compression', 'zstd')")
            con.execute("CREATE TABLE IF NOT EXISTS lake.dataset_releases (dataset VARCHAR, source_snapshot_id VARCHAR, manifest_sha256 VARCHAR, source_fingerprint_sha256 VARCHAR, manifest_relative VARCHAR, available BOOLEAN, current_head BOOLEAN, missing_objects_json VARCHAR)")
            con.execute("CREATE TABLE IF NOT EXISTS lake.source_objects (relative VARCHAR, sha256 VARCHAR, bytes BIGINT, role VARCHAR)")
            con.execute("CREATE TABLE IF NOT EXISTS lake.catalog_captures (capture_sha256 VARCHAR, observed_at_utc VARCHAR, release_count BIGINT, available_bytes BIGINT)")
            con.execute("CREATE TABLE IF NOT EXISTS lake.source_metadata (relative VARCHAR, sha256 VARCHAR, bytes BIGINT, content_utf8 VARCHAR)")
            captured = con.execute("SELECT count(*) FROM lake.catalog_captures WHERE capture_sha256=?", [catalog["identity_sha256"]]).fetchone()[0]
            key_snapshot = con.execute("SELECT max(snapshot_id) FROM ducklake_snapshots('lake')").fetchone()[0]
            registered_keys = set(con.execute('SELECT relative,sha256 FROM lake.source_metadata').fetchall())
            metadata = _new_metadata_descriptors(c, catalog['files'], registered_keys,
                workers=_catalog_metadata_workers(Path(c['cold_root'])))
            missing_metadata = len(metadata)
            changed = not captured or bool(missing_metadata)
            if changed:
                releases = [{"dataset": r["dataset"], "source_snapshot_id": r["snapshot_id"], "manifest_sha256": r["manifest_sha256"],
                             "source_fingerprint_sha256": r["source_fingerprint_sha256"], "manifest_relative": r["manifest_relative"],
                             "available": not bool(r["missing_objects"]), "current_head": r["current_head"],
                             "missing_objects_json": json.dumps(r["missing_objects"], sort_keys=True)} for r in catalog["releases"]]
                objects = [{k: r[k] for k in ("relative", "sha256", "bytes", "role")} for r in catalog["files"]]
                con.register("incoming_releases", pa.Table.from_pylist(releases))
                con.register("incoming_objects", pa.Table.from_pylist(objects))
                con.execute("BEGIN")
                con.execute("DELETE FROM lake.dataset_releases")
                con.execute("INSERT INTO lake.dataset_releases SELECT * FROM incoming_releases")
                # Source objects are a persistent unique set. Mutable heads
                # have new SHA entries; they are sealed only in version exports.
                con.execute("INSERT INTO lake.source_objects SELECT i.* FROM incoming_objects i WHERE NOT EXISTS (SELECT 1 FROM lake.source_objects o WHERE o.relative=i.relative AND o.sha256=i.sha256)")
                # Only the explicit test disposition waives these exact,
                # otherwise unreferenced CAS payloads. Historical registry
                # metadata stays auditable; unrelated object versions remain.
                _delete_discarded_source_objects(con, catalog.get("discarded_testing_objects", []))
                _insert_new_metadata(con, c, metadata, key_snapshot)
                if not captured:
                    con.execute("INSERT INTO lake.catalog_captures VALUES (?, ?, ?, ?)", [catalog["identity_sha256"], catalog["observed_at_utc"], len(releases), sum(r["bytes"] for r in objects)])
                con.execute("COMMIT")
            snapshot = con.execute("SELECT max(snapshot_id) FROM ducklake_snapshots('lake')").fetchone()[0]
            current_rows = con.execute("SELECT count(*) FROM lake.dataset_releases").fetchone()[0]
            if current_rows != len(catalog["releases"]):
                raise ValueError("DuckLake dataset version coverage differs")
            columns = con.execute("SELECT count(*) FROM lake.source_objects").fetchone()[0]
            result = {"state": "registered", "observed_at_utc": datetime.now(timezone.utc).isoformat(), "snapshot_id": snapshot,
                      "registry_contract": 2,
                      "source_catalog_sha256": catalog["identity_sha256"], "release_count": current_rows,
                      "source_object_versions": columns, "available_release_count": sum(not r["missing_objects"] for r in catalog["releases"]),
                      "unavailable_release_count": sum(bool(r["missing_objects"]) for r in catalog["releases"]),
                      "changed": changed, "complete_workflow_seconds": time.perf_counter() - started}
            atomic_write_json(state / "catalog-status.json", result)
            if token == source_signature():
                atomic_write_json(cache, {"input_signature_sha256": token, "full_capture_epoch": time.time(),
                                         "registry_contract": 2,
                                         "full_capture_observed_at_utc": result["observed_at_utc"]})
            return result
        finally:
            con.close()


def _previous_catalog_export(c: dict, expected_snapshot: int):
    """Select one committed incremental donor, never scan historical payloads."""
    from stockagent.data_sync.catalog_incremental import CONTRACT, read_catalog_donor
    candidates = []
    for path in Path(c['state_root']).glob('export-*.json'):
        match = re.fullmatch(r'export-([0-9]+)\.json', path.name)
        if match and int(match[1]) < expected_snapshot:
            candidates.append((int(match[1]), path))
    for snapshot, path in sorted(candidates, reverse=True):
        if path.is_symlink() or path.stat().st_size > 1024**2:
            raise ValueError('catalog donor enrollment is redirected or oversized')
        row = json.loads(path.read_bytes())
        if not isinstance(row, dict):
            raise ValueError('catalog donor enrollment is not an object')
        if row.get('state') != 'published':
            continue
        # Once the latest published export is from the old copy format there
        # is no enrolled immutable donor. Seed once, without reading history.
        if row.get('data_materialization', {}).get('contract') != CONTRACT:
            return None
        identity = row.get('delivery_identity_sha256')
        from stockagent.data_sync.immutable_replication import HASH
        if not isinstance(identity, str) or not HASH.fullmatch(identity):
            raise ValueError('catalog donor enrollment identity differs')
        root = Path(c['lake_root']) / 'releases' / ('lake-' + identity)
        if (row.get('snapshot_id') != snapshot or not isinstance(row.get('delivery_root'), str)
                or _catalog_export_path(c, row['delivery_root']) != root):
            raise ValueError('catalog donor enrollment scope differs')
        donor = read_catalog_donor(root)
        manifest = donor.manifest
        context = manifest['context']
        if (manifest['identity_sha256'] != identity
                or context.get('kind') != 'ducklake_catalog_and_data'
                or context.get('ducklake_snapshot_id') != snapshot
                or any(context.get(key) != c[key] for key in ('producer_device_id', 'receiver_device_id'))):
            raise ValueError('catalog donor sealed identity differs')
        return donor
    return None


def export(c: dict, expected_snapshot: int, *, on_owner_busy=None) -> dict:
    guard(c)
    state = Path(c["state_root"])
    journal = state / ("export-" + str(expected_snapshot) + ".json")
    with (state / "catalog-owner.lock").open("a") as owner:
        waited = False
        while True:
            try:
                fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError as error:
                if on_owner_busy is None or on_owner_busy() is not True:
                    raise CatalogOwnerBusy('canonical catalog owner is busy') from error
                waited = True
        if waited:
            # A workspace or mount may change while another activity owns
            # the catalog. Revalidate before reading or publishing anything.
            guard(c)
        if journal.exists():
            result = json.loads(journal.read_bytes())
            if result["state"] == "published":
                verify(_catalog_export_path(c, result["delivery_root"]))
                return result
            return finish_export(c, result, journal)
        con = connect(c, read_only=True)
        try:
            actual = con.execute("SELECT max(snapshot_id) FROM ducklake_snapshots('lake')").fetchone()[0]
            if actual != expected_snapshot:
                return {'state': 'catalog_advanced', 'snapshot_id': actual, 'delivery_identity_sha256': None}
            totals = con.execute("SELECT count(*) FROM lake.dataset_releases").fetchone()[0]
            objects = con.execute("SELECT count(*) FROM lake.source_objects").fetchone()[0]
            # Old immutable snapshots remain independently exportable during
            # a registry migration; the next register invalidates its cache.
            tables = {r[0] for r in con.execute("SELECT table_name FROM duckdb_tables() WHERE database_name='lake'").fetchall()}
            base_tables = {'dataset_releases', 'source_objects', 'catalog_captures'}
            if not base_tables <= tables or tables - (base_tables | {'source_metadata'}):
                raise ValueError('unexpected lakehouse registry schema')
            row_hashes = {table: _registered_table_digest(con, table)
                          for table in sorted(tables)}
        finally:
            con.close()
        root = Path(c["lake_root"])
        staging = root / (".export-" + uuid.uuid4().hex)
        staging.mkdir(parents=True)
        from stockagent.data_sync.catalog_incremental import copy_catalog_data
        data_files, materialization = copy_catalog_data(
            root / 'data', staging / 'data', previous=_previous_catalog_export(c, expected_snapshot))
        import psycopg
        from stockagent.control.backup import logical_database_state
        from stockagent.data_sync.backup_auxiliary import CONTROL
        with psycopg.connect(host="127.0.0.1", dbname=c["catalog_database"], user=c["catalog_role"], password=c["catalog_password"]) as database:
            database.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            snapshot = database.execute("SELECT pg_export_snapshot()").fetchone()[0]
            logical = logical_database_state(database)
            result = subprocess.run(["runuser", "-u", "postgres", "--", "pg_dump", "-Fc", "--no-owner", "--no-privileges",
                                     "--snapshot", snapshot, c["catalog_database"]], capture_output=True, timeout=120)
        if result.returncode:
            raise RuntimeError("DuckLake catalog logical export failed")
        control = staging / "control"
        control.mkdir()
        (control / "archive.backup").write_bytes(result.stdout)
        atomic_write_json(control / "logical-state.json", logical)
        atomic_write_json(control / "receipt.json", {"contract": CONTROL, "same_mvcc_snapshot_as_dump": True,
            "archive": "archive.backup", "logical_state_file": "logical-state.json", "sha256": digest(control / "archive.backup"),
            "logical_state_file_sha256": digest(control / "logical-state.json"), "logical_state_identity_sha256": logical["identity_sha256"],
            "table_count": logical["table_count"], "row_count": logical["row_count"], "source_observed_at_utc": datetime.now(timezone.utc).isoformat(),
            "bytes": len(result.stdout), "control_database_restore_verified": False})
        atomic_write_json(staging / "catalog-state.json", {"snapshot_id": expected_snapshot, "dataset_release_count": totals, "source_object_versions": objects,
                                                        "table_row_sha256": row_hashes,
                                                        "catalog_database": c["catalog_database"], "catalog_role": c["catalog_role"]})
        manifest = seal(staging, {"kind": "ducklake_catalog_and_data", "ducklake_snapshot_id": expected_snapshot,
                                 "producer_device_id": c["producer_device_id"], "receiver_device_id": c["receiver_device_id"]})
        if {name: value for name, value in manifest['files'].items() if name.startswith('data/')} != data_files:
            raise ValueError('sealed catalog data differs from the observed source')
        destination = root / "releases" / ("lake-" + manifest["identity_sha256"])
        destination.parent.mkdir(exist_ok=True)
        if destination.exists():
            raise ValueError("immutable export already exists without its journal")
        transport = Path(c["transport_root"]) / destination.name
        result = {"state": "publication_prepared", "snapshot_id": expected_snapshot, "delivery_identity_sha256": manifest["identity_sha256"],
                  "delivery_root": str(destination), "transport_root": str(transport), "staging_root": str(staging),
                  "data_materialization": materialization}
        atomic_write_json(journal, result)
        return finish_export(c, result, journal)


def _catalog_export_path(c: dict, recorded: str) -> Path:
    """Resolve pre-move local journal paths without rewriting their evidence."""
    path = Path(recorded)
    if (Path(c['lake_root']) == D_LAKE_ROOT and path.is_relative_to(D_LAKE_LEGACY_ROOT)
            and '..' not in path.parts):
        return D_LAKE_ROOT / path.relative_to(D_LAKE_LEGACY_ROOT)
    return path


def finish_export(c: dict, result: dict, journal: Path) -> dict:
    destination = _catalog_export_path(c, result["delivery_root"])
    transport = Path(result["transport_root"])
    identity = result["delivery_identity_sha256"]
    if (destination != Path(c["lake_root"]) / "releases" / ("lake-" + identity)
            or transport != Path(c["transport_root"]) / ("lake-" + identity)):
        raise ValueError("publication journal differs from enrolled roots")
    if not destination.exists():
        staging = _catalog_export_path(c, result["staging_root"])
        if staging.parent != Path(c["lake_root"]) or not staging.name.startswith(".export-"):
            raise ValueError("publication staging is outside this owner")
        if verify(staging)["identity_sha256"] != identity:
            raise ValueError("interrupted publication staging identity differs")
        staging.rename(destination)
    if verify(destination)["identity_sha256"] != identity:
        raise ValueError("interrupted publication destination identity differs")
    proof = replicate(destination, transport, Path(c["binaries"]) / "bin/rclone")
    finished = {**result, "state": "published", "replication": proof}
    atomic_write_json(journal, finished)
    notify_transport(c, ["lakehouse/" + transport.name])
    return finished


def catalog_enrollment(c: dict, delivery_id: str):
    """Find this exact completed export; incomplete intents cannot admit ACKs."""
    from stockagent.data_sync.immutable_replication import HASH
    from stockagent.data_sync.offhost_backup import _regular
    if not HASH.fullmatch(delivery_id):
        raise ValueError("invalid catalog delivery identity")
    for path in sorted(Path(c['state_root']).glob('export-*.json')):
        _regular(path)
        if path.stat().st_size > 1024**2:
            raise ValueError('catalog export journal is oversized')
        row = json.loads(path.read_bytes())
        if not isinstance(row, dict):
            raise ValueError('catalog export journal is not an enrollment')
        if row.get('state') == 'published' and row.get('delivery_identity_sha256') == delivery_id:
            snapshot = row.get('snapshot_id')
            if type(snapshot) is not int or snapshot < 0 or path.name != 'export-' + str(snapshot) + '.json':
                raise ValueError('catalog export enrollment identity differs')
            return row
    return None


def acceptance(c: dict, delivery_id: str, *, enrolled_source=None, enrolled_catalog=None) -> dict:
    from stockagent.data_sync.immutable_replication import HASH
    from stockagent.data_sync.immutable_transport_cache import validate_archive_receipt, validate_sources
    if not HASH.fullmatch(delivery_id):
        raise ValueError("invalid lifecycle delivery identity")
    if enrolled_source is not None and enrolled_catalog is not None:
        raise ValueError('receipt admission has conflicting enrollment scopes')
    path = Path(c["receipt_root"]) / ("lake-" + delivery_id + ".json")
    if not path.exists():
        pending_scan = Path(c["state_root"]) / "pending-transport-scan.json"
        if pending_scan.exists() and json.loads(pending_scan.read_bytes())["state"] == "retry_scan":
            notify_transport(c)
        return {"state": "waiting_nas_archive_acceptance", "delivery_identity_sha256": delivery_id}
    source = Path(c["lake_root"]) / "releases" / ("lake-" + delivery_id)
    if not source.exists():
        source = Path(c["transport_root"]) / ("lake-" + delivery_id)
    if source.exists():
        manifest = read_manifest(source) if enrolled_source is not None or enrolled_catalog is not None else verify(source)
        manifest_bytes = (source / "manifest.json").read_bytes()
    else:
        cached = json.loads((Path(c["state_root"]) / ("cache-retirement-" + delivery_id + ".json")).read_bytes())
        if cached["state"] not in ("prepared", "renamed", "retired"):
            raise ValueError("missing source wave without a recovery-gated cache journal")
        manifest_bytes = cached["manifest_bytes_utf8"].encode()
        manifest = json.loads(manifest_bytes)
        if manifest["identity_sha256"] != delivery_id or identity_sha256({k: v for k, v in manifest.items() if k != "identity_sha256"}) != delivery_id:
            raise ValueError("cached archive source manifest differs")
        validate_sources(c, delivery_id, manifest, cached["primary_signatures"])
    if enrolled_source is not None:
        # NAS has independently restored this exact sealed payload. Confirm
        # its enrolled authority membership without rereading gigabytes in
        # the sender. Full local recovery/set/SHA gates still precede GC.
        context = manifest['context']
        mapping = context.get('source_object_paths', {rel: rel for rel in manifest['files']})
        if (manifest['identity_sha256'] != delivery_id or context.get('kind') != 'immutable_source_objects'
                or any(context.get(k) != c[k] for k in ('producer_device_id', 'receiver_device_id'))
                or set(mapping) != set(manifest['files'])
                or {mapping[rel]+'@'+item['sha256'] for rel,item in manifest['files'].items()}
                   != set(enrolled_source['file_keys'])
                or sum(item['bytes'] for item in manifest['files'].values()) != enrolled_source['bytes']):
            raise ValueError('NAS receipt differs from the enrolled source publication')
    if enrolled_catalog is not None:
        # Producer publication already sealed and fully verified this exact
        # catalog, and NAS independently restored it. Admit that paired proof
        # without a second HDD payload pass; the GC caller still performs every
        # full local SHA/reconstruction/process gate before removing transport.
        from stockagent.data_sync.immutable_replication import ACK
        context = manifest['context']
        row, copied = enrolled_catalog, enrolled_catalog.get('replication', {})
        expected_root = Path(c['lake_root']) / 'releases' / ('lake-' + delivery_id)
        expected_transport = Path(c['transport_root']) / ('lake-' + delivery_id)
        expected_bytes = sum(item['bytes'] for item in manifest['files'].values()) + len(manifest_bytes) + 65
        codes = copied.get('command_exit_codes')
        if (row.get('state') != 'published' or row.get('delivery_identity_sha256') != delivery_id
                or not isinstance(row.get('delivery_root'), str)
                or _catalog_export_path(c, row['delivery_root']) != expected_root
                or row.get('transport_root') != str(expected_transport)
                or type(row.get('snapshot_id')) is not int or row['snapshot_id'] < 0
                or context.get('kind') != 'ducklake_catalog_and_data'
                or context.get('ducklake_snapshot_id') != row['snapshot_id']
                or any(context.get(k) != c[k] for k in ('producer_device_id', 'receiver_device_id'))
                or copied.get('contract') != ACK or copied.get('delivery_identity_sha256') != delivery_id
                or copied.get('manifest_file_sha256') != hashlib.sha256(manifest_bytes).hexdigest()
                or copied.get('complete_files') != len(manifest['files']) + 2 or copied.get('complete_bytes') != expected_bytes
                or any(copied.get(k) is not True for k in ('all_files_sha256_verified', 'exact_file_set_verified', 'source_unchanged_verified'))
                or not isinstance(codes, list) or len(codes) != 2 or any(type(v) is not int or v != 0 for v in codes)):
            raise ValueError('NAS receipt differs from the enrolled catalog publication')
    value = validate_archive_receipt(c, delivery_id, manifest, manifest_bytes)
    result = {"state": "nas_archive_file_recovery_verified", "delivery_identity_sha256": delivery_id, "receipt_identity_sha256": value["identity_sha256"],
              "catalog_semantic_restore_verified": value.get("catalog_semantic_restore_verified", False)}
    if enrolled_catalog is not None:
        result['admission_basis'] = 'enrolled_closed_catalog_and_paired_nas_restore'
    return result


def retire_accepted_transport(c, delivery_id, proof):
    from stockagent.data_sync.immutable_transport_cache import retire
    from stockagent.data_sync.work_progress import work_pass
    if c.get("transport_cache_retirement") is not True:
        return {"state": "disabled"}
    try:
        guard(c)
        with work_pass('dry_run'):
            retire(c, delivery_id, proof, apply=False)
        guard(c)
        with work_pass('apply'):
            result = retire(c, delivery_id, proof, apply=True)
        notify_transport(c, ["lakehouse/lake-" + delivery_id])
        return {k: result[k] for k in ('state', 'reclaimed_bytes', 'primary_source_files_deleted', 'nas_archive_files_deleted')}
    except (OSError, ValueError) as error:
        from stockagent.data_sync.backup_transport_cache import retirement_failure_reason
        result = {"state": "retirement_deferred", "error_type": type(error).__name__,
                  "reason_code": retirement_failure_reason(error), "detail": str(error)[:512]}
        if isinstance(error, OSError):
            result.update(errno=error.errno, error_path=str(error.filename) if error.filename else None)
        return result


def _publish_source_wave(c, chosen, physical, ledger_path, ledger, *, redelivery=None):
    """Durable fixed wave, including recovery between copying/sealing/enrollment."""
    from downloader.artifact_io import atomic_write_text
    from stockagent.data_sync.immutable_replication import safe
    from stockagent.data_sync.offhost_backup import copy_verified_many
    from stockagent.data_sync.packed_backup import object_descriptor
    journal_path = Path(c['state_root']) / 'source-wave-current.json'
    journal = json.loads(journal_path.read_bytes()) if journal_path.exists() else {}
    if journal.get('state') in ('copying', 'sealed'):
        chosen = journal['files']
        body = journal['intent']
        if identity_sha256(body) != journal['intent_sha256'] or body['files'] != chosen:
            raise ValueError('interrupted source wave intent differs')
        if any(body[k] != c[k] for k in ('producer_device_id', 'receiver_device_id')):
            raise ValueError('interrupted source wave pairing differs')
    else:
        body = {'contract': 'durable_immutable_source_wave_v1', 'files': [list(r) for r in chosen],
                'producer_device_id': c['producer_device_id'], 'receiver_device_id': c['receiver_device_id']}
        if redelivery:
            body['redelivery'] = redelivery
        journal = {'state': 'copying', 'intent': body, 'intent_sha256': identity_sha256(body), 'files': body['files']}
        atomic_write_json(journal_path, journal, durable=True)
    chosen = journal['files']
    source_paths, descriptors = {}, {}
    for relative, sha, count in chosen:
        if object_descriptor(relative) != sha or type(count) is not int or count < 0:
            raise ValueError('fixed source wave object identity differs')
        flat = 'payload/' + Path(relative).parts[1] + '-' + sha
        source_paths[flat] = relative
        descriptors[flat] = {'sha256': sha, 'bytes': count}
    context = {'kind': 'immutable_source_objects', 'producer_device_id': c['producer_device_id'],
               'receiver_device_id': c['receiver_device_id'], 'source_object_paths': source_paths,
               'transport_layout': 'flat-sha256-v1'}
    if body.get('redelivery'):
        context['redelivery'] = body['redelivery']
    staging = physical / '.staging' / ('lake-raw-' + journal['intent_sha256'])
    delivery_id = journal.get('delivery_identity_sha256')
    published = physical / 'lakehouse' / ('lake-' + delivery_id) if delivery_id else None
    if published and published.exists():
        manifest = verify(published)
    else:
        staging.mkdir(parents=True, exist_ok=True)
        allowed = set(descriptors) | {r + '.partial' for r in descriptors} | {'manifest.json', 'READY'}
        for path in staging.rglob('*'):
            safe(staging, path.relative_to(staging).as_posix())
            if not path.is_dir() and (not path.is_file() or path.relative_to(staging).as_posix() not in allowed):
                raise ValueError('retain unknown interrupted source-wave member')
        fresh = []
        for flat, spec in descriptors.items():
            source = safe(Path(c['cold_root']), source_paths[flat])
            destination = safe(staging, flat)
            partial = safe(staging, flat + '.partial')
            if destination.exists():
                if destination.stat().st_size != spec['bytes'] or digest(destination) != spec['sha256']:
                    raise ValueError('completed interrupted wave member conflicts')
                if partial.exists():
                    raise ValueError('retain ambiguous completed and partial members')
                continue
            if partial.exists():
                # This name is owned by a durable intent and never published.
                # Reuse completed bytes; recopy only an interrupted short write
                # after independently proving the unchanged authoritative bytes.
                if partial.stat().st_size > spec['bytes']:
                    raise ValueError('retain oversized interrupted wave member')
                if partial.stat().st_size != spec['bytes'] or digest(partial) != spec['sha256']:
                    if source.stat().st_size != spec['bytes'] or digest(source) != spec['sha256']:
                        raise ValueError('interrupted source is no longer recoverable')
                    from stockagent.data_sync.materialized_cache import process_references_many
                    if process_references_many([partial]):
                        raise ValueError('interrupted copy still has a process owner')
                    partial.unlink()
            if not partial.exists():
                fresh.append((source, partial, spec['sha256'], spec['bytes']))
            else:
                partial.rename(destination)
        copy_verified_many(fresh)
        for _, partial, _, _ in fresh:
            partial.rename(partial.with_name(partial.name.removesuffix('.partial')))
        if (staging / 'manifest.json').exists():
            manifest = verify(staging, require_ready=False)
            if not (staging / 'READY').exists():
                atomic_write_text(staging / 'READY', manifest['identity_sha256'] + '\n', durable=True)
        else:
            manifest = seal(staging, context)
        if manifest['context'] != context or manifest['files'] != descriptors:
            raise ValueError('interrupted wave sealed identity differs from its intent')
        delivery_id = manifest['identity_sha256']
        journal.update(state='sealed', delivery_identity_sha256=delivery_id)
        atomic_write_json(journal_path, journal, durable=True)
        published = physical / 'lakehouse' / ('lake-' + delivery_id)
        published.parent.mkdir(exist_ok=True)
        staging.rename(published)
    if manifest['context'] != context or manifest['files'] != descriptors:
        raise ValueError('published wave differs from its durable intent')
    size = sum(r[2] for r in chosen)
    ledger['deliveries'].setdefault(delivery_id, {'file_keys': [r[0] + '@' + r[1] for r in chosen], 'bytes': size})
    if body.get('redelivery'):
        retry = body['redelivery']
        ledger['deliveries'][delivery_id]['retry_of'] = retry['delivery_identity_sha256']
        original = ledger['deliveries'][retry['delivery_identity_sha256']]
        attempts = original.setdefault('redeliveries', [])
        if delivery_id not in attempts:
            attempts.append(delivery_id)
        original['last_redelivery_epoch'] = time.time()
    atomic_write_json(ledger_path, ledger, durable=True)
    atomic_write_json(journal_path, {**journal, 'state': 'enrolled'}, durable=True)
    return delivery_id, published


def stage_source_wave(c: dict) -> dict:
    """One bounded append-only wave over the existing authoritative CAS.

    No source/transport removal. Archive membership is counted only from exact
    paired NAS independent-restore receipts, not from transfer completion.
    """
    state = Path(c["state_root"])
    if _migration_pause_requested(state):
        status_path = state / 'source-replication-status.json'
        previous = json.loads(status_path.read_bytes()) if status_path.exists() else {}
        result = {**previous, 'state': 'paused_for_user_migration',
                  'observed_at_utc': datetime.now(timezone.utc).isoformat(),
                  'reason': 'user_requested_no_backup_during_migration',
                  'source_deletion_enabled': False}
        atomic_write_json(status_path, result)
        return result
    from stockagent.data_sync.immutable_replication import safe
    from stockagent.data_sync.nas_coverage import read_ledger, restic_keys
    from stockagent.data_sync.immutable_transport_cache import PHYSICAL_TRANSPORT_ROOT, retirement_summary
    policy = source_wave_policy(c)
    guard(c)
    refresh_error = None
    if policy['refresh_source_catalog']:
        checkpoint = state / 'source-catalog-refresh.json'
        previous = json.loads(checkpoint.read_bytes()) if checkpoint.exists() else {}
        if previous.get('state') in ('registered', 'refresh_deferred') and previous.get('retry_at_epoch', 0) > time.time():
            refresh_error = previous.get('error')
        else:
            try:
                register(c)
                atomic_write_json(checkpoint, {'state': 'registered',
                    'observed_at_utc': datetime.now(timezone.utc).isoformat(),
                    'retry_at_epoch': time.time()+policy['catalog_refresh_retry_seconds']}, durable=True)
            except BlockingIOError:
                pass  # The shared catalog owner is capturing/exporting; use its last committed version.
            except (OSError, ValueError) as error:
                # A rejected new registry version cannot withhold already
                # committed, authorized immutable objects from the sender.
                refresh_error = {'error_type': type(error).__name__,
                    'scope': 'new catalog refresh; last committed registry remains in use'}
                atomic_write_json(checkpoint, {'state': 'refresh_deferred', 'error': refresh_error,
                    'observed_at_utc': datetime.now(timezone.utc).isoformat(),
                    'retry_at_epoch': time.time()+policy['catalog_refresh_retry_seconds']}, durable=True)
    ledger_path = state / "source-replication-ledger.json"
    with (state / "source-replication-owner.lock").open("a") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        ledger = json.loads(ledger_path.read_bytes()) if ledger_path.exists() else {"deliveries": {}}
        status_path = state / 'source-replication-status.json'
        previous_status = json.loads(status_path.read_bytes()) if status_path.exists() else {}
        atomic_write_json(status_path, {**previous_status, 'state': 'processing_immutable_increments',
                                      'observed_at_utc': datetime.now(timezone.utc).isoformat()})
        acknowledged = set()
        pending = []
        changed = False
        receipt_errors = []
        scan = state/'pending-transport-scan.json'
        if scan.exists() and json.loads(scan.read_bytes()).get('state') == 'retry_scan':
            notify_transport(c)
        for delivery_id, row in ledger["deliveries"].items():
            try:
                proof = row.get("nas_acceptance")
                if not proof:
                    proof = (acceptance(c, delivery_id, **({'enrolled_source': row} if policy['decouple_nas_acceptance'] else {}))
                             if (Path(c['receipt_root'])/('lake-'+delivery_id+'.json')).exists()
                             else {'state': 'waiting_nas_archive_acceptance'})
            except (OSError, ValueError, KeyError, TypeError) as error:
                receipt_errors.append({'delivery_identity_sha256': delivery_id, 'error_type': type(error).__name__})
                pending.append(delivery_id)
                continue
            if proof["state"] == "nas_archive_file_recovery_verified":
                if row.get("nas_acceptance") != proof:
                    row["nas_acceptance"] = proof
                    changed = True
                retired = state / ('cache-retirement-' + delivery_id + '.json')
                retirement = retirement_summary(retired)
                if retirement is not None:
                    if row.get('transport_retirement') != retirement:
                        row['transport_retirement'] = retirement
                        changed = True
                # Archive coverage must survive a crash without waiting for
                # HDD unlink/parent audits. The bounded GC owner consumes the
                # same exact proof and canonical retirement implementation.
                acknowledged.update(row["file_keys"])
            else:
                pending.append(delivery_id)
        # Persist new ACKs before admitting the next wave, but do not rewrite
        # an ever-growing ledger once per already accepted historical wave.
        if changed:
            atomic_write_json(ledger_path, ledger, durable=True)
        # A replacement proof covers the same canonical file keys. The failed
        # attempt remains retained and never acquires a fabricated ACK.
        pending = [key for key in pending if not any(
            ledger['deliveries'][child].get('nas_acceptance')
            and ledger['deliveries'][child].get('retry_of') == key
            and set(ledger['deliveries'][child]['file_keys']) == set(ledger['deliveries'][key]['file_keys'])
            and ledger['deliveries'][child]['bytes'] == ledger['deliveries'][key]['bytes']
            for child in ledger['deliveries'][key].get('redeliveries', []))]
        con = connect(c, read_only=True)
        try:
            rows = con.execute("SELECT DISTINCT relative, sha256, bytes FROM lake.source_objects WHERE role IN ('packed_object','unreferenced_cold_object') ORDER BY bytes,relative,sha256").fetchall()
            from stockagent.data_sync.remote_archive_format import filter_registered_objects
            rows,remote_selection=filter_registered_objects(con,rows,Path(c['cold_root']),state)
        finally:
            con.close()
        total = sum(row[2] for row in rows)
        covered = covered_count = 0
        for relative, sha, count in rows:
            if relative + '@' + sha in acknowledged:
                covered += count
                covered_count += 1
        pending_bytes = sum(ledger['deliveries'][key]['bytes'] for key in pending)
        retained_bytes = sum(row['bytes'] for row in ledger['deliveries'].values()
            if row.get('transport_retirement', {}).get('state') != 'retired')
        result = {"state": "waiting_nas_archive_acceptance" if pending else "monitoring_increments",
                  "observed_at_utc": datetime.now(timezone.utc).isoformat(), "available_object_bytes": total,
                  "nas_archive_covered_bytes": covered, "available_object_count": len(rows),
                  "nas_archive_covered_objects": covered_count,
                  "nas_archive_historical_objects": len(acknowledged), "pending_delivery_ids": pending,
                  "pending_bytes": pending_bytes,
                  "maximum_pending_deliveries": None if policy['decouple_nas_acceptance'] else policy['maximum_pending_deliveries'],
                  "maximum_wave_bytes": policy['maximum_wave_bytes'],
                  "publication_waits_for_nas_ack": not policy['decouple_nas_acceptance'],
                  "retained_transport_bytes": retained_bytes, "receipt_errors": receipt_errors,
                  "catalog_refresh_error": refresh_error,
                  "redelivery_attempts": sum(len(row.get('redeliveries', [])) for row in ledger['deliveries'].values()),
                  "source_deletion_enabled": False, "transport_deletion_enabled": c.get('transport_cache_retirement') is True,
                  "transport_cache_reclaimed_bytes": sum(r.get('transport_retirement',{}).get('reclaimed_bytes',0) for r in ledger['deliveries'].values()
                                                          if r.get('transport_retirement',{}).get('state') == 'retired')}
        if remote_selection is not None:
            result['remote_archive_format']=remote_selection
        if policy['decouple_nas_acceptance'] or len(pending) < policy['maximum_pending_deliveries']:
            # NAS priority only orders new candidates; published objects can
            # never be chosen again. Filter them before loading the potentially
            # large Restic ledger or sorting the full committed registry. A
            # pending copy journal/redelivery is resumed below independently.
            published = {key for row in ledger['deliveries'].values() for key in row['file_keys']}
            unpublished = [row for row in rows if row[0] + '@' + row[1] not in published]
            already_nas = set()
            if unpublished and policy['prioritize_uncovered_nas']:
                already_nas = restic_keys(read_ledger(Path(policy['restic_state_root']) / 'ledger.json'))
            eligible = sorted(unpublished, key=lambda row: (row[0] + '@' + row[1] in already_nas, row[2], row[0], row[1]))
            room = (policy['maximum_retained_transport_bytes'] - retained_bytes if policy['decouple_nas_acceptance']
                    else policy['maximum_pending_bytes'] - pending_bytes)
            result.update(publication_capacity_room_bytes=room,
                          unpublished_source_object_count=len(unpublished),
                          minimum_next_source_object_bytes=min((row[2] for row in unpublished), default=None))
            limit = min(policy['maximum_wave_bytes'], room)
            chosen = []
            size = 0
            for row in eligible:
                if len(chosen) >= policy['maximum_wave_files']:
                    break
                if size + row[2] > limit:
                    if (not chosen and row[2] <= policy['maximum_single_object_bytes']
                            and row[2] <= room):
                        chosen.append(row)
                        size += row[2]
                        break
                    continue
                chosen.append(row)
                size += row[2]
            journal_path = state / 'source-wave-current.json'
            fresh_chosen,fresh_size=list(chosen),size
            redelivery = None
            if journal_path.exists():
                journal = json.loads(journal_path.read_bytes())
                if (journal.get('state') in ('copying', 'sealed')
                        and journal.get('delivery_identity_sha256') not in ledger['deliveries']):
                    chosen = journal['files']
                    size = sum(r[2] for r in chosen)
                    redelivery = journal['intent'].get('redelivery')
                elif journal.get('delivery_identity_sha256') in ledger['deliveries']:
                    atomic_write_json(journal_path, {**journal, 'state': 'enrolled'}, durable=True)
            if redelivery is None and policy['receiver_requested_redelivery'] and not (
                    journal_path.exists() and json.loads(journal_path.read_bytes()).get('state') in ('copying', 'sealed')):
                try:
                    retry_files, retry_request = requested_source_redelivery(c, ledger, room, policy)
                    if retry_files:
                        chosen, redelivery = retry_files, retry_request
                        size = sum(r[2] for r in chosen)
                except (OSError, ValueError, KeyError, TypeError) as error:
                    result['redelivery_request_error'] = type(error).__name__
            allowed_remote_rows={tuple(row) for row in rows} if remote_selection is not None else None
            if allowed_remote_rows is not None and any(tuple(row) not in allowed_remote_rows for row in chosen):
                # Keep already published old deliveries and their ACKs intact.
                # Only an uncommitted local control journal is parked, so it
                # cannot override every new-format selection on each restart.
                from stockagent.data_sync.remote_archive_format import hold_legacy_source_journal
                active_journal=json.loads(journal_path.read_bytes()) if journal_path.exists() else {}
                if (active_journal.get('state') in ('copying','sealed')
                        and any(tuple(row) not in allowed_remote_rows for row in active_journal.get('files',[]))):
                    result['legacy_source_wave_held']=hold_legacy_source_journal(journal_path)
                result['legacy_redelivery_deferred']=redelivery is not None
                chosen,size,redelivery=fresh_chosen,fresh_size,None
            if chosen:
                physical = PHYSICAL_TRANSPORT_ROOT
                from stockagent.data_sync.transport_placement import D_BACKING, on_e, backing, check_transport
                # Only the original enrolled transport adopts E. An isolated
                # replay's explicit physical root must not probe or write to
                # the host's real workspace merely because E is enrolled.
                if physical == D_BACKING and on_e():
                    from stockagent.data_sync.workspace_volume import admit
                    check_transport()
                    admit(size)
                    physical = backing()
                transport_parent = Path(c["transport_root"]).parent
                if not physical.samefile(transport_parent) or shutil.disk_usage(physical).free < size + 64 * 1024**3:
                    raise ValueError("bounded source replication lacks its enrolled transport/capacity")
                delivery_id, destination = _publish_source_wave(c, chosen, physical, ledger_path, ledger,
                                                               redelivery=redelivery)
                pending.append(delivery_id)
                result.update(state="waiting_nas_archive_acceptance", pending_delivery_ids=pending,
                              pending_bytes=pending_bytes + size, retained_transport_bytes=retained_bytes+size,
                              redelivery_attempts=sum(len(row.get('redeliveries', [])) for row in ledger['deliveries'].values()))
                notify_transport(c, ["lakehouse/" + destination.name])
            elif room <= 0 or (unpublished and room < min(row[2] for row in unpublished)):
                result['state'] = 'waiting_transport_capacity'
        atomic_write_json(state / "source-replication-status.json", result)
        return result


def source_wave_policy(c: dict) -> dict:
    policy = {'maximum_pending_deliveries': 1, 'maximum_wave_bytes': 1024**3,
              'maximum_single_object_bytes': 8 * 1024**3,
              'maximum_pending_bytes': 8 * 1024**3, 'maximum_wave_files': 1024,
              'prioritize_uncovered_nas': False, 'restic_state_root': '/var/lib/stockagent/backup-stream',
              'decouple_nas_acceptance': False, 'maximum_retained_transport_bytes': 256 * 1024**3,
              'receiver_requested_redelivery': False, 'maximum_redelivery_attempts': 3,
              'redelivery_cooldown_seconds': 600, 'refresh_source_catalog': False,
              'catalog_refresh_retry_seconds': 600}
    configured = c.get('source_replication', {})
    if not isinstance(configured, dict) or set(configured) - set(policy):
        raise ValueError('unknown bounded source replication policy')
    policy.update(configured)
    bounds = {'maximum_pending_deliveries': (1, 8), 'maximum_wave_bytes': (1024**2, 8 * 1024**3),
              'maximum_single_object_bytes': (1024**2, 8 * 1024**3),
              'maximum_pending_bytes': (1024**2, 64 * 1024**3), 'maximum_wave_files': (1, 4096),
              'maximum_retained_transport_bytes': (1024**2, 1024**4),
              'maximum_redelivery_attempts': (1, 10), 'redelivery_cooldown_seconds': (1, 86400),
              'catalog_refresh_retry_seconds': (60, 3600)}
    if any(type(policy[k]) is not int or not lower <= policy[k] <= upper for k, (lower, upper) in bounds.items()):
        raise ValueError('source replication exceeds its bounded resource policy')
    if (type(policy['prioritize_uncovered_nas']) is not bool
            or type(policy['decouple_nas_acceptance']) is not bool
            or type(policy['receiver_requested_redelivery']) is not bool
            or type(policy['refresh_source_catalog']) is not bool
            or not Path(policy['restic_state_root']).is_absolute()
            or policy['maximum_wave_bytes'] > policy['maximum_pending_bytes']):
        raise ValueError('invalid source replication priority or pending budget')
    return policy


def requested_source_redelivery(c, ledger, room, policy):
    """A paired receiver's failed job requests a new immutable attempt.

    Preserve the failed directory/NAS attempt; the existing receiver discovers
    the new sealed delivery without executing code or overwriting its archive.
    At most one attempt is active per failed root; all other jobs keep moving.
    """
    from stockagent.data_sync.immutable_replication import HASH, safe
    path = Path(c['receipt_root']) / 'relay-status.json'
    if not path.exists():
        return [], None
    if path.is_symlink() or path.stat().st_size > 1024**2:
        raise ValueError('receiver retry status is redirected or oversized')
    value = json.loads(path.read_bytes())
    if (any(value.get(k) != c[k] for k in ('producer_device_id', 'receiver_device_id'))
            or any(value.get(k) is not True for k in ('nas_mount_guard_verified', 'single_owner_verified', 'runtime_lock_verified'))):
        raise ValueError('redelivery needs the paired fixed receiver owner')
    age = (datetime.now(timezone.utc) - datetime.fromisoformat(value['observed_at_utc'])).total_seconds()
    if not -300 <= age <= 86400:
        return [], None
    # READY and payload arrive independently. Incomplete ingress and temporary
    # NAS/capacity conditions need receiver retries, not duplicate payloads.
    failed_jobs = [j for j in value['jobs']
                   if j.get('state') in ('deferred', 'rejected', 'retry_wait')
                   and j.get('transport_action') not in ('wait_for_Syncthing', 'waiting_for_manifest_and_READY')
                   and j.get('error_type') not in ('FileNotFoundError', 'TimeoutError',
                       'ConnectionError', 'CapacityError')]
    failed = {j.get('delivery', '').removeprefix('lake-') for j in failed_jobs}
    for job in failed_jobs:
        name = job.get('delivery', '')
        identity = name.removeprefix('lake-')
        if job.get('state') not in ('deferred', 'rejected', 'retry_wait') or not HASH.fullmatch(identity):
            continue
        row = ledger['deliveries'].get(identity)
        if not row or row.get('nas_acceptance'):
            continue
        identity = row.get('retry_of', identity)
        row = ledger['deliveries'][identity]
        if row.get('nas_acceptance'):
            continue
        attempts = row.get('redeliveries', [])
        if (len(attempts) >= policy['maximum_redelivery_attempts']
                or any(ledger['deliveries'][key].get('nas_acceptance') for key in attempts)
                or (attempts and attempts[-1] not in failed)
                or time.time() - row.get('last_redelivery_epoch', 0) < policy['redelivery_cooldown_seconds']):
            continue
        root = safe(Path(c['transport_root']), 'lake-'+identity)
        m = json.loads((root / 'manifest.json').read_bytes())
        if (m['identity_sha256'] != identity or identity_sha256({k:v for k,v in m.items() if k!='identity_sha256'}) != identity
                or (root/'READY').read_text() != identity+'\n' or m['context']['kind'] != 'immutable_source_objects'):
            raise ValueError('requested retry differs from the enrolled sealed source')
        files = [(m['context']['source_object_paths'][rel], item['sha256'], item['bytes'])
                 for rel,item in m['files'].items()]
        if (set(r[0]+'@'+r[1] for r in files) != set(row['file_keys'])
                or sum(r[2] for r in files) != row['bytes']):
            raise ValueError('requested retry membership differs from the source ledger')
        if row['bytes'] > room:
            continue
        return files, {'delivery_identity_sha256': identity, 'attempt': len(attempts)+1,
                       'request_identity_sha256': identity_sha256(value)}
    return [], None


def restore_lake_delivery(root: Path, scratch: Path, *, extensions: Path, pg_bin: Path, validate_restored=None) -> dict:
    """Canonical private PG restore plus native DuckLake queries on restored files."""
    from stockagent.control.recovery import restore_control
    manifest = verify(root)
    if manifest["context"].get("kind") != "ducklake_catalog_and_data":
        raise ValueError("semantic lake restore requires a fixed catalog/data delivery")
    expected = json.loads((root / "catalog-state.json").read_bytes())
    allowed = {'dataset_releases', 'source_objects', 'catalog_captures', 'source_metadata'}
    names = set(expected['table_row_sha256'])
    if (not allowed - {'source_metadata'} <= names or names - allowed
            or type(expected['snapshot_id']) is not int
            or expected['snapshot_id'] != manifest['context']['ducklake_snapshot_id']):
        raise ValueError('restored registry schema/snapshot is outside the fixed local validator')
    def validate(options):
        import duckdb
        con = duckdb.connect()
        try:
            con.execute("SET memory_limit='-1'")
            con.execute("SET extension_directory=" + sql_text(extensions))
            con.execute("LOAD postgres")
            con.execute("LOAD ducklake")
            os.environ.pop("PGPASSWORD", None)
            path = "ducklake:postgres:dbname=" + options["dbname"] + " host=" + options["host"] + " port=" + str(options["port"]) + " user=" + options["user"]
            con.execute("ATTACH " + sql_text(path) + " AS lake (DATA_PATH " + sql_text(root / "data") + ", OVERRIDE_DATA_PATH true, DATA_INLINING_ROW_LIMIT 0)")
            snapshot = con.execute("SELECT max(snapshot_id) FROM ducklake_snapshots('lake')").fetchone()[0]
            actual = {table: _registered_table_digest(con, table)
                      for table in expected["table_row_sha256"]}
            if actual != expected["table_row_sha256"] or snapshot != expected["snapshot_id"]:
                raise ValueError("restored native DuckLake version/rows differ")
            result = {"catalog_semantic_restore_verified": True, "ducklake_snapshot_id": snapshot,
                      "ducklake_all_registered_rows_verified": True}
            # Only a caller's fixed local validator can extend this proof.
            # No received JSON, program or callback is ever executed.
            extra = validate_restored(con) if validate_restored else {}
            if not isinstance(extra, dict) or result.keys() & extra.keys():
                raise ValueError('additional recovery proof cannot replace native catalog checks')
            return {**result, **extra}
        finally:
            con.close()
    return restore_control(root / "control", scratch, pg_bin=pg_bin, validator=validate)
