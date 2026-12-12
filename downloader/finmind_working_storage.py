"""Local history migration inside the canonical FinMind complement owner.

This changes storage only: no request, publication clock, retry state, source
observation or accepted row value is manufactured. Old payloads and receipts
remain recoverable. An indexed cursor makes idle sweeps bounded and resumable.
"""
from __future__ import annotations

from contextlib import closing,nullcontext
from datetime import UTC,datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import time


INPUT_BATCH_ROWS = 65_536
BACKGROUND_MAX_ROWS = 8 * INPUT_BATCH_ROWS


class _PriorityArrived(Exception):
    """A pending release or explicit query should receive the next dispatch."""


def background_turn_ready(connection,root,now):
    """Local history may yield a background batch, never due/finite demand."""
    from downloader import download_finmind_complement as owner
    from downloader.provider_priority import finmind_candidate
    from downloader import finmind_product_query_verification as verification
    from downloader.finmind_scheduling import protected_stock_opening
    if protected_stock_opening(now):
        return False
    delegated = owner._sponsor_delegated(root,now)
    if owner._next_task(connection,now,delegated=delegated,incremental_only=True) is not None:
        return False
    retry_filter,retry_args = owner.retry_cohorts.admission_clause(connection,now)
    if finmind_candidate(connection,now,delegated=delegated,retry_filter=retry_filter,
                          retry_args=retry_args,background_only=True) is not None:
        return False
    if verification.next_task(connection,now,retry_filter,retry_args) is not None:
        return False
    if connection.execute("SELECT 1 FROM sqlite_master WHERE name='finmind_priority_tasks'").fetchone():
        if connection.execute('SELECT 1 FROM finmind_priority_tasks p JOIN tasks t '
            'USING(dataset,data_id,partition) '
            "WHERE t.state IN ('pending','failed') AND (t.next_attempt_at_utc IS NULL OR t.next_attempt_at_utc<=?) "
            +retry_filter.replace('tasks.','t.')+' LIMIT 1',(now.isoformat(),*retry_args)).fetchone():
            return False
    return True


def background_turn(root,owner_fd,*,connection=None,seconds=5):
    from downloader import download_finmind_complement as owner
    return migrate_local(root,owner_fd,limit=256,seconds=seconds,
        maximum_file_bytes=1024**2,maximum_rows=BACKGROUND_MAX_ROWS,retry_idle_windows=True,
        connection=connection,
        can_continue=lambda connection:background_turn_ready(connection,root,owner._now()))


def capacity_wait_turn(root,owner_fd,*,seconds):
    """Use an existing capacity backoff, never its rejected admission.

    A fresh per-table growth check remains mandatory. Compressed daily
    histories can use multiple Arrow batches without growing decoding memory.
    Recheck release and finite demand before each batch and before publication.
    """
    return background_turn(root,owner_fd,seconds=seconds)


def migrate_local(root: Path, owner_fd: int, *, limit=16, seconds=8,
                  maximum_file_bytes=None,maximum_rows=None,can_continue=None,connection=None,
                  retry_idle_windows=False):
    from downloader import download_finmind_complement as owner
    from downloader.artifact_io import atomic_write_bytes,atomic_write_json,sha256_file
    from stockagent.data.partitioned_parquet import ParquetSource,is_partition_manifest,MAX_MEMBERS
    from stockagent.data.ordered_parquet_stream import write_ordered_stream
    from stockagent.data.working_parquet import admit_source_growth
    from stockagent.data_sync.cache_capacity import GenerationWriteBudget
    from stockagent.data_sync.source_seals import index_finmind_receipt
    root = root.absolute()
    held,current = os.fstat(owner_fd),(root/'worker.lock').stat()
    if (held.st_dev,held.st_ino) != (current.st_dev,current.st_ino):
        raise ValueError('FinMind migration requires the original worker lock')
    fcntl.flock(owner_fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    started = time.monotonic()
    result = {'contract':'finmind_local_incremental_working_migration_v2',
              'observed_at_utc':datetime.now(UTC).isoformat(),'provider_calls':0,
              'data_files_removed':0,'migrated':[],'issues':[],'examined':0,
              'yielded_to_priority':False}
    prepared=connection
    queue=(root/'queue.sqlite3').resolve(strict=True)
    if not queue.is_relative_to(root.resolve()):
        raise ValueError('FinMind storage queue escaped original owner root')
    if prepared is not None:
        database=next((Path(row[2]).resolve() for row in prepared.execute('PRAGMA database_list')
                       if row[1]=='main'),None)
        if database!=queue or prepared.in_transaction:
            raise ValueError('FinMind storage turn requires the drained original queue connection')
    else:
        # The original owner already initialized this queue. Idle maintenance
        # must not replay retry migrations, ANALYZE or account preparation.
        # mode=rw cannot create a replacement queue if its mount disappears.
        import sqlite3
        prepared=sqlite3.connect(queue.as_uri()+'?mode=rw',uri=True,timeout=.2)
    reused=connection is not None
    context=nullcontext(prepared) if reused else closing(prepared)
    with context as connection:
        result['prepared_connection_reused']=reused
        result['queue_prepare_seconds']=time.monotonic()-started
        # A constant leading key leaves rowid ordered inside this partial
        # index. Local idle turns must not scan millions of immutable day jobs.
        connection.execute("CREATE INDEX IF NOT EXISTS idx_working_storage_id_history_cursor "
            "ON tasks(kind) WHERE kind='id_history' AND receipt_path IS NOT NULL "
            "AND state IN ('complete','partial')")
        connection.execute('CREATE TABLE IF NOT EXISTS working_storage_cursor '
                           '(singleton INTEGER PRIMARY KEY CHECK(singleton=1),last_rowid INTEGER NOT NULL)')
        connection.execute('INSERT OR IGNORE INTO working_storage_cursor VALUES (1,0)')
        connection.execute('CREATE TABLE IF NOT EXISTS working_storage_failures '
                           '(task_rowid INTEGER PRIMARY KEY,retry_after REAL NOT NULL,error_type TEXT NOT NULL)')
        connection.commit()
        cursor = connection.execute('SELECT last_rowid FROM working_storage_cursor WHERE singleton=1').fetchone()[0]
        retries = connection.execute(
            'SELECT t.rowid,t.dataset,t.data_id,t.partition,t.kind,t.priority,t.state,t.receipt_path '
            'FROM working_storage_failures f JOIN tasks t ON t.rowid=f.task_rowid '
            "WHERE f.retry_after<=? AND t.state IN ('complete','partial') "
            "AND (f.error_type!='requires_idle_window' OR ?) ORDER BY f.retry_after LIMIT ?",
            (time.time(),int(retry_idle_windows or maximum_file_bytes is None and maximum_rows is None),limit)).fetchall()
        records = connection.execute(
            "SELECT rowid,dataset,data_id,partition,kind,priority,state,receipt_path FROM tasks "
            "WHERE rowid>? AND receipt_path IS NOT NULL AND kind='id_history' "
            "AND state IN ('complete','partial') ORDER BY rowid LIMIT ?",(cursor,limit-len(retries))).fetchall()
        records = list({row[0]:row for row in [*retries,*records]}.values())
        for rowid,dataset,data_id,partition,kind,priority,state,relative in records:
            if time.monotonic()-started >= seconds:
                break
            if can_continue is not None and not can_continue(connection):
                result['yielded_to_priority'] = True
                break
            result['examined'] += 1
            task = owner.Task(dataset,data_id,partition,kind,priority,state)
            receipt_path = root/relative
            try:
                before = receipt_path.read_bytes()
                receipt = json.loads(before)
                source_path = root/str(receipt['parquet_path'])
                if not source_path.resolve().is_relative_to(root.resolve()):
                    raise ValueError('source namespace escaped FinMind root')
                if is_partition_manifest(source_path):
                    # Existing accepted parts already use the native protocol.
                    pass
                else:
                    if ((maximum_file_bytes is not None and receipt['parquet_size_bytes']>maximum_file_bytes)
                            or (maximum_rows is not None and receipt['rows']>maximum_rows)):
                        # A long table is not a corrupt source. Retain this
                        # exact key for the original owner's longer idle turn.
                        cursor = max(cursor,rowid)
                        with connection:
                            connection.execute('INSERT OR REPLACE INTO working_storage_failures VALUES (?,?,?)',
                                               (rowid,time.time()+60,'requires_idle_window'))
                            connection.execute('UPDATE working_storage_cursor SET last_rowid=? WHERE singleton=1',(cursor,))
                        continue
                    item_started = time.monotonic()
                    if (source_path.stat().st_size != receipt['parquet_size_bytes']
                            or sha256_file(source_path) != receipt['sha256']):
                        raise ValueError('legacy source byte identity differs')
                    source = ParquetSource(source_path)
                    if source.rows != receipt['rows']:
                        raise ValueError('legacy source row count differs')
                    growth = 64*1024**2 + 3*sum(footer.row_group(i).total_byte_size
                        for footer in source.member_footers for i in range(footer.num_row_groups))
                    if admit_source_growth(root,growth).get('state') not in {'admitted','not_enrolled'}:
                        result['deferred'] = 'physical_capacity'
                        break
                    identifier = hashlib.sha256(data_id.encode()).hexdigest()[:12] if data_id else 'all'
                    folder = owner._working_root(root,task)/'parquet'/dataset/identifier/partition
                    schema_hash = hashlib.sha256(source.schema.serialize().to_pybytes()).hexdigest()
                    pointer = folder/'history.parquet.manifest.json'
                    previous = ParquetSource(pointer) if pointer.is_file() else None
                    minimum_rows = max(1, (source.rows + MAX_MEMBERS - 1) // MAX_MEMBERS)
                    default_rows = 512 if kind == 'id_history' and source.rows <= INPUT_BATCH_ROWS else 8192
                    typed_previous = previous is not None and previous.schema.equals(source.schema, check_metadata=True)
                    grain = max(previous.manifest['partition_rows'] if typed_previous else default_rows,
                                1 << (minimum_rows - 1).bit_length())
                    if previous is not None and (not typed_previous or previous.manifest['partition_rows'] != grain):
                        pointer = folder/f'history-schema-{schema_hash}-r{grain}.parquet.manifest.json'
                    def unchanged():
                        source.verify()
                        if receipt_path.read_bytes() != before:
                            raise ValueError('FinMind receipt advanced during local migration')
                    def check_priority():
                        if (source.rows > INPUT_BATCH_ROWS and can_continue is not None
                                and not can_continue(connection)):
                            raise _PriorityArrived
                    def batches():
                        with closing(source.iter_batches(batch_size=INPUT_BATCH_ROWS, use_threads=False)) as stream:
                            while True:
                                check_priority()
                                batch = next(stream, None)
                                if batch is None:
                                    return
                                yield batch
                    def before_commit():
                        check_priority()
                        unchanged()
                    with GenerationWriteBudget(growth) as budget:
                        saved = write_ordered_stream(batches(),
                            source.schema,pointer,partition_rows=grain,
                            source_identity={'contract':'finmind_history_working_rows_v3',
                                             'dataset':dataset,'data_id':data_id,'kind':kind},
                            write_budget=budget,before_commit=before_commit)
                    actual = Path(saved['immutable_manifest'])
                    archive = owner._working_root(root,task)/'receipt_history'/receipt_path.relative_to(
                        owner._working_root(root,task)/'receipts').with_suffix('')/(hashlib.sha256(before).hexdigest()+'.json')
                    if not archive.is_file():
                        atomic_write_bytes(archive,before,durable=True)
                    elif archive.read_bytes() != before:
                        raise ValueError('FinMind receipt history differs')
                    unchanged()
                    updated = {**receipt,'parquet_path':str(actual.relative_to(root)),
                        'parquet_size_bytes':actual.stat().st_size,'sha256':sha256_file(actual),
                        'storage_contract_version':3,'storage_format':saved['contract'],
                        'storage_schema_sha256':schema_hash,'logical_payload_bytes':saved['current_payload_bytes'],
                        'local_storage_migrated_at_utc':datetime.now(UTC).isoformat(),
                        'original_source_parquet':{'path':receipt['parquet_path'],'sha256':receipt['sha256'],
                                                   'bytes':receipt['parquet_size_bytes']}}
                    atomic_write_json(receipt_path,updated,durable=True)
                    index_finmind_receipt(root, receipt_path, updated,
                        archived=((archive, hashlib.sha256(before).hexdigest()),))
                    with connection:
                        connection.execute('UPDATE tasks SET bytes=? WHERE rowid=? AND receipt_path=?',
                                           (saved['current_payload_bytes'],rowid,relative))
                    result['migrated'].append({'dataset':dataset,'data_id':data_id,'partition':partition,
                        'receipt_path':relative,
                        'rows':source.rows,'input_bytes':receipt['parquet_size_bytes'],
                        'elapsed_seconds':time.monotonic()-item_started,
                        'new_payload_bytes':saved['written_payload_bytes']})
                with connection:
                    connection.execute('DELETE FROM working_storage_failures WHERE task_rowid=?',(rowid,))
            except _PriorityArrived:
                # Keep the prior receipt and cursor. The stream writer can
                # independently validate and reuse sealed parts on retry.
                result['yielded_to_priority'] = True
                result['yielded_during_table'] = True
                break
            except (OSError,ValueError,KeyError,TypeError) as error:
                result['issues'].append({'task_rowid':rowid,'error_type':type(error).__name__})
                # Do not lose the repair work just because the forward cursor
                # advances. The exact original receipt remains the authority.
                issue = root/'storage_migration_issues'/f'{rowid}.json'
                atomic_write_json(issue,{'contract':result['contract'],'task_rowid':rowid,
                    'receipt_path':relative,'error_type':type(error).__name__},durable=True)
                with connection:
                    connection.execute('INSERT OR REPLACE INTO working_storage_failures VALUES (?,?,?)',
                                       (rowid,time.time()+60,type(error).__name__))
            cursor = max(cursor,rowid)
            with connection:
                connection.execute('UPDATE working_storage_cursor SET last_rowid=? WHERE singleton=1',(cursor,))
        result['cursor'] = cursor
        result['remaining_candidates'] = connection.execute(
            "SELECT COUNT(*) FROM tasks WHERE rowid>? AND receipt_path IS NOT NULL "
            "AND kind='id_history' AND state IN ('complete','partial')",(cursor,)).fetchone()[0]
        result['retryable_migration_issues'] = connection.execute(
            "SELECT COUNT(*) FROM working_storage_failures WHERE error_type!='requires_idle_window'").fetchone()[0]
        result['waiting_for_longer_idle'] = connection.execute(
            "SELECT COUNT(*) FROM working_storage_failures WHERE error_type='requires_idle_window'").fetchone()[0]
    result['elapsed_seconds'] = time.monotonic()-started
    atomic_write_json(root/'local_storage_migration.json',result)
    return result
