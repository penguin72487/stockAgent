"""Pin known working heads to their producer's immutable generations.

No payload is copied or interpreted here. The canonical packer checks every
required member against its fully hashed inventory before committing a head.
Other raw JSON, Parquet sources and publisher contracts retain their fences.
"""
from __future__ import annotations

import base64
from datetime import date
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat

from downloader.tw_public_contract import DAILY_CLOSE_CORE_DATASETS, DAILY_CLOSE_OPTIONAL_DATASETS
from stockagent.data.working_parquet import MINUTE_TAIL_LAYOUT, MINUTE_TAIL_PARTITION_ROWS
from stockagent.data_sync.desync_snapshots import SnapshotError

CONTRACT = "finmind_immutable_row_head_v5"
FINLAB_CONTRACT = 'finlab_immutable_working_head_v1'
TAIFEX_CONTRACT = 'taifex_immutable_working_head_v1'
BYBIT_CONTRACT = 'bybit_immutable_hot_tail_head_v1'
CEX_PUBLIC_CONTRACT = 'public_cex_immutable_working_head_v1'
CEX_PUBLIC_ROOTS = {'binance': 'data_binance', 'bybit': 'data_bybit'}
CEX_PUBLIC_DIRECTORIES = ('1m', '15m', 'daily', '1m/_hot_tail', '15m/_hot_tail',
                          'daily/_hot_tail', 'funding', 'perpetual_daily', 'public_features')
TW_DAILY_CONTRACT = 'tw_public_immutable_daily_market_head_v1'
TW_DAILY_TABLES = DAILY_CLOSE_CORE_DATASETS | DAILY_CLOSE_OPTIONAL_DATASETS | {'tpex_day_trade_eligibility'}
TW_RESEARCH_TABLE = 'tw_public_research_wide_2014_v1.parquet'
FINMIND_OPTION_WINDOWS = 'complement/.option-history-windows'
TW_INDEX_FUTURES_CONTRACT = 'tw_index_futures_immutable_market_head_v1'
TW_INDEX_FUTURES_TABLES = ('all_futures_daily_sessions', 'day_session_contracts', 'day_session_front_month')
BYBIT_ATOMIC_CSV_ADDITIONS = ('15m/symbols.csv', 'daily/symbols.csv', 'funding/instruments.csv')
TAIFEX_TABLES = ('announcements', 'documents', 'document_links', 'parse_versions')
MAX_BYTES = 16 * 1024**2  # Same bound as the canonical partitioned reader.
MAX_MEMBERS = 4096
_HEAD = re.compile(
    r"(?P<owner>complement|sponsor)/(?:(?P<incremental>working_incremental_v1)/)?parquet/"
    r"(?P<dataset>[A-Za-z][A-Za-z0-9_]*)/(?P<identifier>[0-9a-f]{12}|all)/"
    r"(?P<partition>history|latest|[0-9]{4}(?:-[0-9]{2}-[0-9]{2})?)/"
    r"history(?:-schema-[0-9a-f]{64}(?:-r(?P<grain>[1-9][0-9]{0,6}))?)?\.parquet\.manifest\.json")
_FINLAB_HEAD = re.compile(r'datasets/(?P<stem>[A-Za-z0-9_-]{0,56}-[a-f0-9]{12})-'
                          r'(?P<schema>[a-f0-9]{24})(?:-r(?P<grain>[1-9][0-9]{0,6}))?\.parquet\.manifest\.json')
_TAIFEX_TABLE = '(?:' + '|'.join(TAIFEX_TABLES) + r')\.parquet'
_TAIFEX_HEAD = re.compile(r'rules/normalized/_working_incremental_v1/[a-f0-9]{24}/(?P<table>'
                          + _TAIFEX_TABLE + r')\.manifest\.json')
_TAIFEX_REFERENCE = re.compile(r'rules/normalized/(?P<table>' + _TAIFEX_TABLE + r')\.source\.json')
_BYBIT_PREFIX = r'(?:1m|15m|daily)/_hot_tail/'
_BYBIT_TABLE = r'[A-Za-z0-9._-]+_features\.parquet'
_BYBIT_HEAD = re.compile(_BYBIT_PREFIX + r'_working_incremental_v1/[a-f0-9]{24}/(?P<table>'
                        + _BYBIT_TABLE + r')\.manifest\.json')
_BYBIT_REFERENCE = re.compile(_BYBIT_PREFIX + r'(?P<table>' + _BYBIT_TABLE + r')\.source\.json')
_CEX_PREFIX = '(?P<directory>' + '|'.join(CEX_PUBLIC_DIRECTORIES) + ')/'
_CEX_TABLE = r'(?P<table>[A-Za-z0-9._-]+_(?:features|funding)\.parquet|bybit_venue_daily\.parquet)'
_CEX_HEAD = re.compile(_CEX_PREFIX + r'_working_incremental_v1/[a-f0-9]{24}/' + _CEX_TABLE + r'\.manifest\.json')
_CEX_REFERENCE = re.compile(_CEX_PREFIX + _CEX_TABLE + r'\.source\.json')
_CEX_LEGACY = re.compile(_CEX_PREFIX + _CEX_TABLE)
_CEX_REPORTS = frozenset({'.download.lock', 'download_report.csv', 'download_summary.json',
    'symbols.csv', 'progress.json', 'acquisition_capacity.json', 'download_receipt.json',
    'download_summary.candles_only.json', 'download_summary.historical_features.json',
    'historical_feature_report.csv', 'binance_historical_feature_catalog.json',
    'quality_priority_requests.json', 'gap_repair_report.csv', 'gap_repair_progress.json',
    'gap_repair_summary.json', 'funding_coverage.csv', 'funding_summary.json', 'instruments.csv',
    'materialize_report.csv', 'materialize_summary.json', 'bybit_venue_daily_summary.json',
    'bybit_venue_daily_quality.csv'})
# The close-time readiness set only selects daily market sources. The same
# working-table producer also publishes company, macro and snapshot families.
# Keep this matcher anchored at the provider root. A match still requires
# the producer identity, exact generation, reference and every member hash.
_TW_PUBLIC_OWNER = r'(?:twse|tpex|tw|cbc|dgbas|mof|mops|gcis|fsc|sitca|tdcc|taifex|yuanta|data_gov)'
_TW_DAILY_TABLE = _TW_PUBLIC_OWNER + r'_[a-z0-9][a-z0-9_]{0,125}\.parquet'
_TW_DAILY_HEAD = re.compile(r'_working_incremental_v1/[a-f0-9]{24}/(?P<table>' + _TW_DAILY_TABLE + r')\.manifest\.json')
_TW_DAILY_REFERENCE = re.compile(r'(?P<table>' + _TW_DAILY_TABLE + r')\.source\.json')
_TW_RESEARCH_HEAD = re.compile(r'features/_working_incremental_v1/(?P<schema>[a-f0-9]{24})/'
                               + re.escape(TW_RESEARCH_TABLE) + r'\.manifest\.json')
_TW_RESEARCH_REFERENCE = re.compile(r'features/(?P<table>' + re.escape(TW_RESEARCH_TABLE) + r')\.source\.json')
_FINMIND_OPTION_PLAN = re.compile(re.escape(FINMIND_OPTION_WINDOWS) + r'/(?P<task>[a-f0-9]{64})/plan\.json')
_TW_INDEX_FUTURES_TABLE = '(?:' + '|'.join(TW_INDEX_FUTURES_TABLES) + r')\.parquet'
_TW_INDEX_FUTURES_HEAD = re.compile(r'_working_incremental_v1/[a-f0-9]{24}/(?P<table>'
                                    + _TW_INDEX_FUTURES_TABLE + r')\.manifest\.json')
_TW_INDEX_FUTURES_REFERENCE = re.compile(r'(?P<table>' + _TW_INDEX_FUTURES_TABLE + r')\.source\.json')
_HEAD_PATTERNS = {CONTRACT: _HEAD, TAIFEX_CONTRACT: _TAIFEX_HEAD, BYBIT_CONTRACT: _BYBIT_HEAD,
                  TW_DAILY_CONTRACT: _TW_DAILY_HEAD, TW_INDEX_FUTURES_CONTRACT: _TW_INDEX_FUTURES_HEAD,
                  CEX_PUBLIC_CONTRACT: _CEX_HEAD, FINLAB_CONTRACT: _FINLAB_HEAD}
_REFERENCE_PATTERNS = {TAIFEX_CONTRACT: _TAIFEX_REFERENCE, BYBIT_CONTRACT: _BYBIT_REFERENCE,
                       TW_DAILY_CONTRACT: _TW_DAILY_REFERENCE, TW_INDEX_FUTURES_CONTRACT: _TW_INDEX_FUTURES_REFERENCE,
                       CEX_PUBLIC_CONTRACT: _CEX_REFERENCE}


def matches(name: str, contract=CONTRACT) -> bool:
    if contract == TW_DAILY_CONTRACT and _TW_RESEARCH_HEAD.fullmatch(name):
        return True
    pattern = _HEAD_PATTERNS.get(contract)
    match = pattern.fullmatch(name) if pattern is not None else None
    return match is not None and (contract != CONTRACT or match['incremental'] is None
                                  or match['dataset'] == 'USStockPriceMinute')


def working_reference(name: str, contract: str):
    if contract == TW_DAILY_CONTRACT and name.startswith('features/'):
        return _TW_RESEARCH_REFERENCE.fullmatch(name)
    return _REFERENCE_PATTERNS[contract].fullmatch(name)


def verify_finmind_option_checkpoint(entry, entries):
    match = _FINMIND_OPTION_PLAN.fullmatch(entry.path)
    if match is None:
        return
    if entry.read_path is None:
        raise SnapshotError('FinMind option checkpoint requires the fixed producer plan capture')
    raw, _ = _read(entry.read_path, require_readonly=False)
    try:
        plan = json.loads(raw)
        data_id = plan['data_id']
        windows = plan['windows']
        if (type(plan['version']) is not int or plan['version'] != 1 or plan['dataset'] != 'TaiwanOptionDaily'
                or not data_id
                or hashlib.sha256(data_id.encode()).hexdigest() != match['task']
                or hashlib.sha256(raw).hexdigest() != entry.sha256 or not isinstance(windows, list) or not windows):
            raise ValueError('plan identity differs')
        for window in windows:
            if not isinstance(window, dict):
                raise ValueError('window record differs')
            if 'rows' not in window:
                continue
            count = window['rows']
            if type(count) is not int or count < 0:
                raise ValueError('window row count differs')
            if count == 0:
                continue
            digest = window['sha256']
            if not re.fullmatch(r'[a-f0-9]{64}', digest):
                raise ValueError('window hash differs')
            name = (PurePosixPath(entry.path).parent / f'{digest}.parquet').as_posix()
            member = entries.lookup(name)
            if member is None or member.kind != 'file' or member.sha256 != digest or not member.storage:
                raise SnapshotError(f'FinMind option checkpoint member is missing or differs: {name}')
    except (ValueError, TypeError, KeyError, AttributeError) as error:
        raise SnapshotError(f'invalid FinMind option checkpoint {entry.path}: {error}') from error


def cex_control(name: str, *, legacy=False) -> bool:
    directory, _, leaf = name.rpartition('/')
    if directory not in CEX_PUBLIC_DIRECTORIES:
        return False
    return bool(leaf in _CEX_REPORTS or _CEX_REFERENCE.fullmatch(name)
                or (directory == 'perpetual_daily' and re.fullmatch(r'[A-Za-z0-9._-]+_features\.materialize\.json', leaf))
                or (legacy and _CEX_LEGACY.fullmatch(name)))


def cex_writer_temporary(name: str) -> bool:
    if not name.endswith('.tmp'):
        return False
    directory, _, leaf = name.rpartition('/')
    match = re.fullmatch(r'\.(?P<target>.+)\.[0-9]+\.[0-9]+\.tmp', leaf)
    if match is None:
        return False
    target = match['target']
    if directory.endswith('.manifest.json.parts') and re.fullmatch(r'generation_[0-9a-f]{64}\.json', target):
        return matches(directory.removesuffix('.parts'), CEX_PUBLIC_CONTRACT)
    return cex_control(f"{directory}/{target}", legacy=True)


def uncommitted_working_file(name: str, mode: int, *, contract: str) -> bool:
    """Exclude only the enrolled atomic writer's open named staging files."""
    prefix, _, leaf = name.rpartition('/')
    temporary = re.fullmatch(r'\.(.+\.parquet\.manifest\.json)\.[a-f0-9]{32}\.tmp', leaf) if leaf.endswith('.tmp') else None
    if temporary is not None:
        return matches(prefix+'/'+temporary[1], contract)
    if mode & 0o222 and prefix.endswith('.manifest.json.parts') and (
            re.fullmatch(r'p_[a-f0-9]{64}_[a-f0-9]{32}\.parquet', leaf)
            or re.fullmatch(r'generation_[a-f0-9]{64}\.json', leaf)):
        return matches(prefix.removesuffix('.parts'), contract)
    return False


def _finmind_daily_kind(dataset, data_id, kind):
    if data_id:
        return kind in {'id_day', 'derived'}
    if kind == 'id_day':
        # The supplemental scheduler calls its whole-market day tasks id_day;
        # their identifier is deliberately empty, including Sponsor objects.
        from downloader.finmind_supplemental import MARKET_DAY_DATASETS, OBJECT_FIRST

        return dataset in MARKET_DAY_DATASETS or dataset in OBJECT_FIRST
    return kind in {'day', 'market_day', 'derived'}


def _sponsor_period_start(dataset, kind, day):
    from downloader.finmind_scheduling import SOURCES

    spec = next((row for row in SOURCES if row.dataset == dataset and row.grain == kind),None)
    if spec is None or spec.first_date is None or day < spec.first_date:
        return False
    # The Sponsor queue starts a possibly partial first interval at first_date.
    # Later tasks open on the actual calendar start for their grain.
    return day == spec.first_date or day.day == 1 and (kind == 'month' or day.month == 1)


def _native_tail_grain(logical, identity, partition_rows):
    layout = identity.get('working_layout')
    if layout == MINUTE_TAIL_LAYOUT:
        return (logical.startswith('1m/_hot_tail/') and partition_rows == MINUTE_TAIL_PARTITION_ROWS
                and identity.get('partition_rows') == partition_rows)
    return layout == 'minute_hot_tail_v1' and partition_rows == 8192


def _source_identity_matches(logical, identity, partition_rows, rows, *, cex_root=None, schema=None):
    if cex_root is not None:
        match = _CEX_HEAD.fullmatch(logical)
        if match is None:
            return False
        table = match['table']
        contract = identity.get('contract')
        if contract == 'bybit_daily_materialization_v1':
            return cex_root == 'data_bybit' and match['directory'] == 'perpetual_daily' and partition_rows == 65536
        if contract == 'ohlcv_tail_compacted_into_base_v1':
            return (match['directory'].endswith('/_hot_tail') and identity.get('logical_name') == table
                    and partition_rows == 65536 and type(rows) is int and rows == 0)
        if contract == 'local_working_migration_v1':
            return (identity.get('provider') == cex_root.removeprefix('data_') and partition_rows == 65536
                    and re.fullmatch(r'[0-9a-f]{64}', str(identity.get('migration_original_sha256'))) is not None)
        layout = identity.get('working_layout')
        return (contract == 'provider_native_working_table_v1' and identity.get('root') == cex_root
                and identity.get('logical_name') == table and (
                    layout is None and partition_rows == 65536
                    or match['directory'].endswith('/_hot_tail') and _native_tail_grain(logical, identity, partition_rows)))
    if (match := _FINLAB_HEAD.fullmatch(logical)) is not None:
        from stockagent.data.finlab_acquisition_contract import INCREMENTAL_HISTORY_CONTRACT, safe_stem

        key = identity.get('dataset')
        grain = match['grain']
        return (identity.get('contract') == INCREMENTAL_HISTORY_CONTRACT and isinstance(key, str) and key
                and safe_stem(key) == match['stem'] and (grain is None or int(grain) == partition_rows)
                and isinstance(schema, str)
                and hashlib.sha256(base64.b64decode(schema, validate=True)).hexdigest()[:24] == match['schema'])
    if (match := _HEAD.fullmatch(logical)) is not None:
        if identity.get('dataset') != match['dataset'] or identity.get('contract') not in {
                'finmind_equity_working_rows_v3', 'finmind_history_working_rows_v3'}:
            return False
        partition, grain = match['partition'], match['grain']
        if match['owner'] == 'complement' and partition == 'history' and grain is None and match['incremental'] is None:
            return True  # Early Complement history heads predate task/identifier fields.
        if grain is not None and int(grain) != partition_rows:
            return False
        kind, data_id = identity.get('kind'), identity.get('data_id')
        if not isinstance(data_id, str):
            return False
        identifier = hashlib.sha256(data_id.encode()).hexdigest()[:12] if data_id else 'all'
        if identifier != match['identifier']:
            return False
        if len(partition) == 10:
            try:
                day = date.fromisoformat(partition)
            except ValueError:
                return False
            if match['owner'] == 'sponsor' and not data_id and kind in {'month', 'year'}:
                return _sponsor_period_start(match['dataset'],kind,day)
            return _finmind_daily_kind(match['dataset'], data_id, kind)
        expected_kind = {'history': 'id_history', 'latest': 'snapshot'}.get(partition, 'year')
        # Derived outputs inherit the task partition of their verified input.
        return kind in {expected_kind, 'derived'}
    if (match := _TAIFEX_HEAD.fullmatch(logical)) is not None:
        return (identity.get('contract') == 'provider_native_working_table_v1'
                and identity.get('root') == 'data_taifex_public_history' and identity.get('logical_name') == match['table'])
    if (match := _TW_RESEARCH_HEAD.fullmatch(logical)) is not None:
        research = identity == {'dataset': 'tw_public_research_features', 'version': 5}
        imported = (identity.get('contract') == 'local_working_migration_v1' and identity.get('provider') == 'tw_public'
                    and re.fullmatch(r'[a-f0-9]{64}', str(identity.get('migration_original_sha256'))) is not None)
        if not (research or imported) or partition_rows != 65536 or not isinstance(schema, str):
            return False
        import pyarrow as pa

        decoded = pa.ipc.read_schema(pa.BufferReader(base64.b64decode(schema, validate=True)))
        return hashlib.sha256(decoded.remove_metadata().serialize().to_pybytes()).hexdigest()[:24] == match['schema']
    if (match := _TW_DAILY_HEAD.fullmatch(logical)) is not None:
        if partition_rows != 65536:
            return False
        if identity.get('contract') == 'local_working_migration_v1':
            return (identity.get('provider') == 'tw_public'
                    and re.fullmatch('[a-f0-9]{64}', str(identity.get('migration_original_sha256'))) is not None)
        if identity.get('contract') == 'data_gov_dated_observations_v1':
            dataset = match['table'].removesuffix('.parquet')
            sources = {'tdcc_offshore_fund_market_by_category':'data.gov.tw / TDCC',
                       'sitca_domestic_fund_nav':'data.gov.tw / SITCA'}
            return (dataset in sources and identity.get('dataset') == dataset
                    and identity.get('provider') == sources[dataset] and identity.get('period_column') == 'date')
        if (identity.get('contract') != 'provider_native_working_table_v1'
                or identity.get('logical_name') != match['table']):
            return False
        # Two previously published forms. The working adapter's old root
        # search included the file's own data_ name. The issuer writer used
        # a two-field identity. Both still require a sealed matching reference.
        return (identity.get('root') == 'data_tw_public'
                or match['table'] == 'data_gov_tdcc_shareholding_distribution.parquet'
                   and identity.get('root') == match['table']
                or match['table'] == 'yuanta_passive_etf_daily_holdings.parquet'
                   and set(identity) == {'contract','logical_name'})
    if (match := _TW_INDEX_FUTURES_HEAD.fullmatch(logical)) is not None:
        if partition_rows != 65536:
            return False
        if match['table'] == 'all_futures_daily_sessions.parquet':
            return identity == {'dataset':'taifex_all_futures_daily_sessions','contract_version':'1'}
        if match['table'] == 'day_session_front_month.parquet' and identity.get('contract') == 'local_working_migration_v1':
            return (identity.get('provider') == 'tw_index_futures'
                    and re.fullmatch(r'[a-f0-9]{64}',str(identity.get('migration_original_sha256'))) is not None)
        return (identity.get('contract') == 'provider_native_working_table_v1'
                and identity.get('root') == 'data_tw_index_futures' and identity.get('logical_name') == match['table'])
    if (match := _BYBIT_HEAD.fullmatch(logical)) is not None:
        if identity.get('contract') == 'ohlcv_tail_compacted_into_base_v1':
            return (identity.get('logical_name') == match['table'] and partition_rows == 65536
                    and type(rows) is int and rows == 0)
        layout = identity.get('working_layout')
        native_layout = _native_tail_grain(logical, identity, partition_rows) or layout is None and partition_rows == 65536
        return ((identity.get('contract') == 'provider_native_working_table_v1'
                 and identity.get('root') == 'data_bybit' and identity.get('logical_name') == match['table']
                 and native_layout)
                or (identity.get('contract') == 'local_working_migration_v1' and identity.get('provider') == 'bybit'
                    and partition_rows == 65536
                    and re.fullmatch(r'[0-9a-f]{64}', str(identity.get('migration_original_sha256'))) is not None))
    return False


def _read(path: Path, *, require_readonly=True, maximum=MAX_BYTES):
    if path.resolve(strict=True) != path:
        raise SnapshotError("partitioned head or generation is redirected")
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb") as stream:
        before = os.fstat(stream.fileno())
        if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.geteuid()
                or (require_readonly and before.st_mode & 0o222) or before.st_size > maximum):
            raise SnapshotError("partitioned head is not a bounded owned readonly file")
        raw = stream.read(before.st_size + 1)
        after = os.fstat(stream.fileno())
    fields = ('st_dev', 'st_ino', 'st_mode', 'st_uid', 'st_size', 'st_mtime_ns', 'st_ctime_ns')
    if any(getattr(before, key) != getattr(after, key) for key in fields) or len(raw) != before.st_size:
        raise SnapshotError("partitioned head changed in place during observation")
    return raw, before


def _manifest(raw: bytes, logical: str, *, cex_root=None) -> dict:
    try:
        value = json.loads(raw)
        digest = hashlib.sha256(json.dumps({k: v for k, v in value.items()
            if k != "manifest_sha256"}, sort_keys=True, separators=(",", ":"),
            allow_nan=False).encode()).hexdigest()
        if (not _source_identity_matches(logical, value.get('source_identity', {}),
                                         value.get('partition_rows'), value.get('rows'), cex_root=cex_root,
                                         schema=value.get('schema'))
                or value.get("contract") != "ordered_row_parts_parquet_v1"
                or value.get("manifest_sha256") != digest or value.get("period") != "rows"
                or value.get("date_column") is not None
                or type(value.get("rows")) is not int or value["rows"] < 0
                or type(value.get("partition_rows")) is not int
                or not 1 <= value["partition_rows"] <= 1024**2
                or not isinstance(value.get("members"), list) or len(value["members"]) > MAX_MEMBERS):
            raise ValueError("head contract/identity mismatch")
        namespace = PurePosixPath(logical).name + ".parts/"
        total = 0
        for proof in value["members"]:
            if (proof.get("key") != f"{total:020d}" or type(proof.get("row_start")) is not int
                    or proof["row_start"] != total or type(proof.get("rows")) is not int
                    or proof["rows"] <= 0
                    or proof["rows"] != min(value["partition_rows"], value["rows"] - total)
                    or type(proof.get("bytes")) is not int or proof["bytes"] <= 0
                    or re.fullmatch(r"[a-f0-9]{64}", str(proof.get("sha256", ""))) is None
                    or re.fullmatch(r"[a-f0-9]{64}", str(proof.get("values_sha256", ""))) is None
                    or re.fullmatch(re.escape(namespace) + r"p_[a-f0-9]{64}_[a-f0-9]{32}\.parquet",
                                    str(proof.get("path", ""))) is None):
                raise ValueError("head member accounting/namespace mismatch")
            total += proof["rows"]
        if total != value["rows"]:
            raise ValueError("head total row accounting mismatch")
        return value
    except (ValueError, TypeError, KeyError, AttributeError) as error:
        raise SnapshotError(f"invalid partitioned head {logical}: {error}") from error


def capture(source: Path, logical: str, *, contract=CONTRACT):
    """Observe a complete head once, then address existing immutable bytes.

    The writer seals the generation and its members before replacing its head
    and retains prior generations. Atomic head advancement after open is fine;
    an in-place change, missing generation or mismatched archive is rejected.
    """
    if not matches(logical, contract):
        raise SnapshotError("partitioned head is outside its named producer scope")
    head = source / logical
    if head.with_name(head.name.removesuffix(".manifest.json")).exists():
        raise SnapshotError("ambiguous legacy/partitioned source")
    raw, opened = _read(head)
    value = _manifest(raw, logical, cex_root=source.name if contract == CEX_PUBLIC_CONTRACT else None)
    archive = head.parent / (head.name + ".parts") / f"generation_{value['manifest_sha256']}.json"
    archived, info = _read(archive)
    if archived != raw or stat.S_IMODE(opened.st_mode) != stat.S_IMODE(info.st_mode):
        raise SnapshotError("partitioned generation differs from the observed head")
    return archive, info


def verify_inventory(source: Path, entry, entries, *, contract=None) -> str:
    """Bind a captured head to the same sealed, fully hashed member inventory."""
    raw, _ = _read(entry.read_path)
    value = _manifest(raw, entry.path, cex_root=source.name if contract == CEX_PUBLIC_CONTRACT else None)
    archive = (PurePosixPath(entry.path).parent / (PurePosixPath(entry.path).name + ".parts")
               / f"generation_{value['manifest_sha256']}.json").as_posix()
    if entry.read_path != source / archive or entry.sha256 != hashlib.sha256(raw).hexdigest():
        raise SnapshotError("captured partitioned head identity changed")
    _verify_generation(value, entry.path, archive, entry.sha256, len(raw), entries)
    return value["manifest_sha256"]


def _verify_generation(value, head, archive, digest, size, entries):
    archived_entry = entries.lookup(archive)
    if (archived_entry is None or archived_entry.kind != "file" or not archived_entry.storage
            or archived_entry.sha256 != digest or archived_entry.size != size):
        raise SnapshotError("captured partitioned generation is absent from the sealed inventory")
    for proof in value["members"]:
        name = (PurePosixPath(head).parent / proof["path"]).as_posix()
        member = entries.lookup(name)
        if (member is None or member.kind != "file" or member.mode & 0o222 or not member.storage
                or member.size != proof["bytes"] or member.sha256 != proof["sha256"]):
            raise SnapshotError(f"partitioned head member is missing or differs from sealed inventory: {name}")


def verify_working_reference(source: Path, entry, entries, *, contract):
    """Check that the frozen producer table reference resolves after restore."""
    match = working_reference(entry.path, contract)
    if match is None:
        return
    from stockagent.data.working_parquet import CONTRACT as REFERENCE_CONTRACT

    if entry.read_path is None:
        raise SnapshotError('working reference needs a stable private capture')
    raw, _ = _read(entry.read_path, require_readonly=False, maximum=16384)
    try:
        record = json.loads(raw)
        selected = re.fullmatch(r'(?P<head>_working_incremental_v1/[a-f0-9]{24}/'
            + re.escape(match['table']) + r'\.manifest\.json)\.parts/generation_(?P<generation>[a-f0-9]{64})\.json',
            record['source_path'])
        if (selected is None or record['contract'] != REFERENCE_CONTRACT
                or record['logical_name'] != match['table'] or hashlib.sha256(raw).hexdigest() != entry.sha256):
            raise ValueError('reference identity differs')
        folder = PurePosixPath(entry.path).parent
        head, archive = (folder/selected['head']).as_posix(), (folder/record['source_path']).as_posix()
        archived, _ = _read(source/archive)
        value = _manifest(archived, head, cex_root=source.name if contract == CEX_PUBLIC_CONTRACT else None)
        digest = hashlib.sha256(archived).hexdigest()
        if (contract == TW_DAILY_CONTRACT and not entry.path.startswith('features/')
                and ('source_identity' in record or match['table'].removesuffix('.parquet') not in TW_DAILY_TABLES)
                and record.get('source_identity') != value['source_identity']):
            raise ValueError('TW working reference points to another producer')
        if (value['manifest_sha256'] != selected['generation'] or digest != record['source_sha256']
                or type(record['rows']) is not int or record['rows'] != value['rows']):
            raise ValueError('reference generation hash or rows differ')
        baseline = record.get('preserved_legacy')
        original = entries.lookup((folder/match['table']).as_posix())
        if original is not None and (not isinstance(baseline, dict) or baseline.get('path') != match['table']
                or baseline.get('bytes') != original.size or baseline.get('sha256') != original.sha256):
            raise ValueError('preserved baseline differs')
    except (ValueError, TypeError, KeyError, AttributeError) as error:
        raise SnapshotError(f'invalid working reference {entry.path}: {error}') from error
    _verify_generation(value, head, archive, digest, len(archived), entries)
