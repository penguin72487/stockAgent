"""Incremental, single-owner news frontier and durable body acceptance.

Original provider Parquet retains every stock association. The frontier stores
one URL and references the accepted source partition, not another copy of the
whole FinMind/FinLab dataset. Body batches are private, compressed and immutable.
"""

from __future__ import annotations

from collections import Counter
from contextlib import ExitStack, closing
from copy import deepcopy
import codecs
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import errno
import fcntl
from functools import lru_cache
import hashlib
import io
from itertools import islice
import json
import locale
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from urllib.parse import urlsplit
import uuid

import pyarrow as pa
import pyarrow.parquet as pq

from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file, table_from_records
from downloader.news_fulltext_metadata_index import initialize_metadata_index, register_accepted_metadata_head
from downloader.news_fulltext_metrics import (
    NewsMetrics, CNYES_NATIVE_BODY_FAILURE_STAGES, ETTODAY_ATTRIBUTION_FAILURE_STAGES,
    ARTICLE_RESPONSE_ENVELOPE_CONTRACT_VERSION,
)
from downloader.news_fulltext_policy import (CONTRACT_VERSION, ETTODAY_LAYOUT_VERSIONS, MAX_LAYOUT_VERSIONS, BASTILLE_LAYOUT_VERSIONS, NewsError, PolicyRegistry, normalize_url,
                                            REQUEST_DEFERRAL_CONTRACT_VERSION, REQUEST_DEFERRAL_CODES)
from stockagent.private_json import loads as decode_private_json
from downloader.news_receipt_io import (
    RECEIPT_CHUNK, RECEIPT_PROBE_STRIDE, adaptive_receipt_readers, receipt_input_chunks,
    receipt_parent_matches, RECEIPT_PREFETCH_MAX_CHUNKS, ADAPTIVE_RECEIPT_STRATEGY_VERSION,
    RECEIPT_PREFIX_IO_VERSION,
)
from downloader.news_fulltext_status import (
    STATUS_PROJECTION_CONTRACT_VERSION, STATUS_QUERY_TIMING_CONTRACT_VERSION,
    BULK_ERROR_COUNT_CONTRACT_VERSION, bulk_item_error_count, initialize_bulk_error_count,
    summarize_bulk_window_gaps, DISCOVERY_SUMMARY_CONTRACT_VERSION,
    discovery_summary, initialize_discovery_summary,
    ARTICLE_BODY_STATE_COUNTER_CONTRACT_VERSION, initialize_article_body_states,
    bulk_coverage_rows, initialize_bulk_coverage_summary, cnyes_local_replay_retries,
    cnyes_metadata_resource_waits, cnyes_metadata_index_progress, cnyes_metadata_large_replay,
)
from downloader.news_fulltext_metadata_ingest import METADATA_INGEST_CONTRACT_VERSION
from downloader.news_fulltext_metadata_current import current_origins_cte, unresolved_alias_count


ARTICLE_DISPATCH_CONTRACT_VERSION = 6
ARTICLE_REVALIDATION_LEASE_CONTRACT_VERSION = 2
ARTICLE_CLAIM_WITNESS_CONTRACT_VERSION = 1
ARTICLE_CAPTURE_COMMIT_CONTRACT_VERSION = 7
ARTICLE_CLAIM_HEAD_FIELDS = (
    'provider', 'url', 'parquet_path', 'body_sha256', 'body_bytes', 'captured_at_utc',
    'last_checked_at_utc', 'etag', 'last_modified', 'validator_url',
    'authorization_fingerprint', 'due', 'error_code', 'attempts',
)
UNLEASED_ARTICLE_HEAD_WITNESS_VERSION = 2
_UNLEASED_LEGACY_HEAD_WITNESS_VERSION = 1
_UNSPECIFIED_REQUEST_CLOCK = object()
UNLEASED_ARTICLE_HEAD_FIELDS = (*ARTICLE_CLAIM_HEAD_FIELDS, 'state', 'lease_owner', 'lease_until',
                                'lease_token', 'recovery_lease_token')
ARTICLE_READY_PROBE_SQL = (
    "SELECT 1 FROM articles INDEXED BY dispatch WHERE provider=? "
    "AND state IN ('pending','retry','retry_cooldown') AND due<=? LIMIT 1"
)
_ARTICLE_WAKE_BATCH_SIZE = 128
ACCEPTANCE_RECEIPT_IO_CONTRACT_VERSION = 2
_TRANSIENT_RECEIPT_READ_ERRNOS = frozenset((
    errno.EAGAIN, errno.EINTR, errno.EIO, errno.ESTALE, errno.ETIMEDOUT,
    errno.ECONNRESET, errno.EBUSY,
))


@lru_cache(maxsize=32)
def _article_wake_batch_sql(provider_count: int, after: bool) -> str:
    """Keep three indexed seeks per source, but use one SQLite round trip."""
    if not 1 <= provider_count <= _ARTICLE_WAKE_BATCH_SIZE:
        raise ValueError('bounded_article_wake_batch_required')
    due_filter = ' AND due>?' if after else ''
    columns = ','.join(
        "(SELECT due FROM articles INDEXED BY dispatch WHERE provider=e.provider "
        f"AND state='{state}'{due_filter} ORDER BY due LIMIT 1)"
        for state in ('pending', 'retry', 'retry_cooldown'))
    return ('WITH eligible(provider) AS (VALUES ' + ','.join('(?)' for _ in range(provider_count))
            + ') SELECT e.provider,' + columns + ' FROM eligible AS e')


CNYES_WINDOW_DISPATCH_CONTRACT_VERSION = 3
STORED_BODY_RETRY_FAIRNESS_CONTRACT_VERSION = 1
FAILURE_OBSERVATION_CONTRACT_VERSION = 2
DISCOVERY_FAILURE_OBSERVATION_CONTRACT_VERSION = 1
DISCOVERY_REQUEST_DEFERRAL_CONTRACT_VERSION = 1
DISCOVERY_STATUS_PROJECTION_CONTRACT_VERSION = 1
DISCOVERY_READINESS_PROBE_CONTRACT_VERSION = 2
DISCOVERY_PARSER_CONTRACT_INDEX_SQL = (
    "CREATE INDEX IF NOT EXISTS discovery_parser_contract ON discovery(provider,parser_fingerprint) "
    "WHERE kind='index' AND error_code IS NULL AND parser_fingerprint IS NOT NULL"
)
DISCOVERY_DUE_LOOKAHEAD_ROWS = 256
DISCOVERY_READINESS_PROBE_SQL = (
    "SELECT 1 FROM discovery INDEXED BY discovery_due_frontier "
    "WHERE provider=? AND due<=? AND superseded_by_windows_json IS NULL LIMIT "
    + str(DISCOVERY_DUE_LOOKAHEAD_ROWS + 1)
)
ARTICLE_RECHECK_DAY_CONTRACT_VERSION = 1
CNYES_UNKNOWN_BODY_RECHECK_CONTRACT_VERSION = 2
CNYES_UNKNOWN_IDENTITY_RECHECK_CONTRACT_VERSION = 1
CNYES_UNKNOWN_BODY_RECHECK_SECONDS = 300
CNYES_RETAINED_VALIDATION_RECHECK_CONTRACT_VERSION = 1
ARTICLE_PATH_ADMISSION_CONTRACT_VERSION = 1
PRISTINE_METADATA_FIELDS_SQL = (
    "attempts=0 AND due=0 AND body_sha256 IS NULL AND coalesce(body_bytes,0)=0 "
    "AND parquet_path IS NULL AND captured_at_utc IS NULL AND last_checked_at_utc IS NULL "
    "AND authorization_fingerprint IS NULL AND etag IS NULL AND last_modified IS NULL "
    "AND validator_url IS NULL AND lease_owner IS NULL AND lease_until IS NULL"
)
ACCEPTANCE_RECEIPT_DECODE_VERSION = 2
ACCEPTANCE_RECEIPT_INPUT_VERSION = 2
PARSER_REPAIR_IDENTITY_CONTRACT_VERSION = 1
ABANDONED_WORK_RECOVERY_SQL = (
    "UPDATE articles SET state='retry',due=0,recovery_lease_token=lease_token,"
    "lease_owner=NULL,lease_until=NULL,lease_token=NULL,"
    "error_code='owner_restart' WHERE state='inflight'"
)


def article_claim_witness(row):
    """Persist the exact claimed head with a live article response, if claimed."""
    token = row.get('_article_claim_token')
    if not token:
        return None
    owner = row.get('_article_claim_owner')
    if not isinstance(token, str) or not isinstance(owner, str):
        raise ValueError('invalid_article_claim_witness')
    return json.dumps({'contract_version': ARTICLE_CLAIM_WITNESS_CONTRACT_VERSION,
                       'lease_owner': owner, 'lease_token': token,
                       'head': {key: row[key] for key in ARTICLE_CLAIM_HEAD_FIELDS}},
                      ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def parse_article_claim_witness(record):
    raw = record.get('article_claim_witness_json')
    if raw is None:
        return None
    if not isinstance(raw, str) or len(raw) > 16384:
        raise ValueError('invalid_article_claim_witness')
    witness = json.loads(raw)
    if (not isinstance(witness, dict)
            or set(witness) != {'contract_version', 'lease_owner', 'lease_token', 'head'}
            or type(witness['contract_version']) is not int
            or witness['contract_version'] != ARTICLE_CLAIM_WITNESS_CONTRACT_VERSION
            or not isinstance(witness['head'], dict)
            or set(witness['head']) != set(ARTICLE_CLAIM_HEAD_FIELDS)
            or any(not isinstance(witness[key], str) or not re.fullmatch('[0-9a-f]{32}', witness[key])
                   for key in ('lease_owner', 'lease_token'))):
        raise ValueError('invalid_article_claim_witness')
    head = witness['head']
    text_fields = set(ARTICLE_CLAIM_HEAD_FIELDS) - {'body_bytes', 'due', 'attempts'}
    if (any(value is not None and not isinstance(value, str)
            for key, value in head.items() if key in text_fields)
            or type(head['attempts']) is not int or head['attempts'] < 0
            or head['body_bytes'] is not None and type(head['body_bytes']) is not int
            or type(head['due']) not in (int, float) or not math.isfinite(head['due'])
            or not head['url'] or head['url'] != record.get('requested_url')
            or head['provider'] != record.get('provider')
            or hashlib.sha256(head['url'].encode()).hexdigest() != record.get('article_id')):
        raise ValueError('invalid_article_claim_head')
    return witness


def parse_article_capture_witness(record):
    """Bind a lease witness to a retained-head witness when both exist."""
    witness = parse_article_claim_witness(record)
    if witness is None:
        return None
    retained = [key for key in ('reviewed_native_head_json', 'retained_failure_head_json',
                                'retained_supplement_head_json', 'retained_metadata_head_json')
                if record.get(key) is not None]
    if len(retained) > 1 or retained == ['retained_metadata_head_json']:
        raise ValueError('incompatible_article_capture_witnesses')
    if retained:
        raw = record[retained[0]]
        if not isinstance(raw, str) or len(raw) > 16384:
            raise ValueError('invalid_retained_article_head')
        observed = json.loads(raw)
        prior = witness['head']
        shared = ('url', 'provider', 'due', 'error_code', 'body_sha256', 'parquet_path',
                  'captured_at_utc', 'last_checked_at_utc', 'authorization_fingerprint')
        if (not isinstance(observed, dict) or observed.get('state') != 'inflight'
                or observed.get('lease_owner') != witness['lease_owner']
                or observed.get('attempts') != prior['attempts'] + 1
                or any(key not in observed or observed[key] != prior[key] for key in shared)):
            raise ValueError('incompatible_article_capture_witnesses')
    return witness


def unleased_article_head_witness(row, *, request_started_at_utc=_UNSPECIFIED_REQUEST_CLOCK):
    """Bind a bulk body to the exact unleased head observed by the owner."""
    head = {key: row[key] for key in UNLEASED_ARTICLE_HEAD_FIELDS}
    if (head['state'] == 'inflight' or head['lease_owner'] is not None
            or head['lease_until'] is not None or head['lease_token'] is not None):
        raise ValueError('bulk_article_head_is_leased')
    witness = {'contract_version': _UNLEASED_LEGACY_HEAD_WITNESS_VERSION, 'head': head}
    if request_started_at_utc is not _UNSPECIFIED_REQUEST_CLOCK:
        try:
            started = datetime.fromisoformat(request_started_at_utc.replace('Z', '+00:00'))
            if started.tzinfo is None or started.utcoffset() is None:
                raise ValueError('naive request clock')
        except (ValueError, TypeError, AttributeError, OverflowError):
            request_started_at_utc = None
        witness.update(contract_version=UNLEASED_ARTICLE_HEAD_WITNESS_VERSION,
                       request_started_at_utc=request_started_at_utc)
    return json.dumps(witness,
                      ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def parse_unleased_article_head_witness(record):
    raw = record.get('unleased_article_head_witness_json')
    if raw is None:
        return None
    if (not isinstance(raw, str) or len(raw) > 16384
            or any(record.get(key) is not None for key in ('article_claim_witness_json',
                   'reviewed_native_head_json', 'retained_failure_head_json',
                   'retained_supplement_head_json', 'retained_metadata_head_json'))):
        raise ValueError('invalid_unleased_article_head_witness')
    witness = json.loads(raw)
    if (not isinstance(witness, dict) or type(witness.get('contract_version')) is not int
            or witness['contract_version'] not in {_UNLEASED_LEGACY_HEAD_WITNESS_VERSION, UNLEASED_ARTICLE_HEAD_WITNESS_VERSION}
            or set(witness) != ({'contract_version', 'head'} if witness['contract_version'] == _UNLEASED_LEGACY_HEAD_WITNESS_VERSION
                                else {'contract_version', 'head', 'request_started_at_utc'})
            or not isinstance(witness['head'], dict)
            or set(witness['head']) != set(UNLEASED_ARTICLE_HEAD_FIELDS)):
        raise ValueError('invalid_unleased_article_head_witness')
    if witness['contract_version'] == UNLEASED_ARTICLE_HEAD_WITNESS_VERSION:
        started = witness['request_started_at_utc']
        if started is not None:
            try:
                parsed = datetime.fromisoformat(started.replace('Z', '+00:00'))
                if parsed.tzinfo is None or parsed.utcoffset() is None:
                    raise ValueError('naive request clock')
            except (ValueError, TypeError, AttributeError, OverflowError):
                raise ValueError('invalid_unleased_request_clock') from None
    head = witness['head']
    text_fields = set(UNLEASED_ARTICLE_HEAD_FIELDS) - {'body_bytes', 'due', 'attempts', 'lease_until'}
    if (any(value is not None and not isinstance(value, str)
            for key, value in head.items() if key in text_fields)
            or type(head['attempts']) is not int or head['attempts'] < 0
            or head['body_bytes'] is not None and type(head['body_bytes']) is not int
            or type(head['due']) not in (int, float) or not math.isfinite(head['due'])
            or not isinstance(head['state'], str) or not head['state'] or head['state'] == 'inflight'
            or head['lease_owner'] is not None or head['lease_until'] is not None or head['lease_token'] is not None
            or not head['url'] or head['url'] != record.get('requested_url')
            or head['provider'] != record.get('provider')
            or hashlib.sha256(head['url'].encode()).hexdigest() != record.get('article_id')):
        raise ValueError('invalid_unleased_article_head')
    return witness


def parser_repair_identity(source):
    """Attest only the registry's complete current capture, not a legacy alias."""
    if (source.data_fingerprint != source.parser_repair_capture_fingerprint
            or not re.fullmatch(r'[0-9a-f]{64}', source.data_fingerprint)
            or not re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_fingerprint)):
        return None
    return {'contract_version': PARSER_REPAIR_IDENTITY_CONTRACT_VERSION,
            'data_fingerprint': source.data_fingerprint,
            'parser_fingerprint': source.parser_repair_fingerprint}


def parser_repair_changed(source, previous_capture, previous_identity):
    """Suppress a replay only with matched, versioned old/new parser proofs.

    Pre-contract queues and replaced legacy capture identities retain the
    original repair behavior. Missing/malformed/mismatched evidence is never
    interpreted as proof that an actual parser change can be skipped.
    """
    if previous_capture == source.data_fingerprint:
        return False
    current = parser_repair_identity(source)
    if current and isinstance(previous_identity, str) and len(previous_identity) <= 512:
        try:
            old = json.loads(previous_identity)
        except (TypeError, ValueError):
            old = None
        if (isinstance(old, dict) and set(old) == set(current)
                and type(old['contract_version']) is int
                and old['contract_version'] == PARSER_REPAIR_IDENTITY_CONTRACT_VERSION
                and isinstance(previous_capture, str) and re.fullmatch(r'[0-9a-f]{64}', previous_capture)
                and old['data_fingerprint'] == previous_capture
                and old['parser_fingerprint'] == current['parser_fingerprint']):
            return False
    return True


def ftv_native_parser_repair(source, previous_capture):
    """The same complete FTV source contract, with only one native parser ABI."""
    # v6 adds only a negative provenance guard. It grants no old-head retries.
    return bool(source and source.allowed and source.provider == 'ftvnews'
        and source.embedded_article_layout in {'ftv_visible_article_v2', 'ftv_visible_article_v3', 'ftv_visible_article_v4', 'ftv_visible_article_v5', 'ftv_visible_article_v7'}
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ftv_paired_quote_parser_repair(source, previous_capture):
    """Retain the v2/v3 quote-specific public predicate for earlier repairs."""
    return bool(source and source.embedded_article_layout in {'ftv_visible_article_v2', 'ftv_visible_article_v3'}
        and ftv_native_parser_repair(source, previous_capture))


def ftnn_clock_only_parser_repair(source, previous_capture):
    """Exact prior capture: same source/auth/scope with only adapter v1 -> v2.

    Registry-normalized HTTP identity is the old complete capture payload,
    not an arbitrary permission alias. Unknown versions or changed scopes do
    not receive this special retry, nor skip ordinary future parser repairs.
    """
    return bool(source and source.allowed and source.provider == 'ftnn'
        and source.embedded_article_layout == 'ftnn_visible_article_v1'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.http_capacity_source_fingerprint)
        and previous_capture == source.http_capacity_source_fingerprint
        and previous_capture != source.data_fingerprint)


def ftnn_native_v2_parser_repair(source, previous_capture):
    """Only the attested v1/ABI2 -> v2/ABI3 native title/layout repair."""
    return bool(source and source.allowed and source.provider == 'ftnn'
        and source.embedded_article_layout == 'ftnn_visible_article_v2'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ftnn_native_v3_parser_repair(source, previous_capture):
    """Exact v2/ABI3 -> v3/ABI4; no scope, HTTP or refusal identity reset."""
    return bool(source and source.allowed and source.provider == 'ftnn'
        and source.embedded_article_layout == 'ftnn_visible_article_v3'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ftnn_native_v4_parser_repair(source, previous_capture):
    """Exact v3/ABI4 -> v4/ABI5; only the inspected hidden-asset failure."""
    return bool(source and source.allowed and source.provider == 'ftnn'
        and source.embedded_article_layout == 'ftnn_visible_article_v4'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ftnn_native_v5_parser_repair(source, previous_capture):
    """Exact v4/ABI5 -> v5/ABI6, only the inspected complete short report."""
    return bool(source and source.allowed and source.provider == 'ftnn'
        and source.embedded_article_layout == 'ftnn_visible_article_v5'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ftnn_native_v6_parser_repair(source, previous_capture):
    """Exact v5/ABI6 -> v6/ABI7; only inspected native prefix/flow failures."""
    return bool(source and source.allowed and source.provider == 'ftnn'
        and source.embedded_article_layout == 'ftnn_visible_article_v6'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


# This is a finite, independently inspected missing-body migration, not a
# parsing exception or URL-based identity/body acceptance. The normal native
# proof still applies to every fetched byte; all other failures stay untouched.
FTNN_NATIVE_V3_REPAIR_COHORT = {
    'https://www.ftnn.com.tw/news/561059': 'article_identity_not_verified',
    'https://www.ftnn.com.tw/news/547631': 'article_attribution_not_verified',
}
FTNN_NATIVE_V4_REPAIR_COHORT = {'https://www.ftnn.com.tw/news/520952': 'article_identity_not_verified'}
FTNN_NATIVE_V5_REPAIR_COHORT = {'https://www.ftnn.com.tw/news/254694': 'body_not_found'}
FTNN_NATIVE_V6_REPAIR_COHORT = {
    f'https://www.ftnn.com.tw/news/{number}': 'article_attribution_not_verified'
    for number in (544755, 548752, 551249, 556762, 556785, 556793,
                   560252, 560278, 560302, 568909, 577927)
}


def tvbs_native_v2_parser_repair(source, previous_capture):
    """Only the exact prior TVBS v1 capture, not changed rights/source scope."""
    return bool(source and source.allowed and source.provider == 'tvbs'
        and source.embedded_article_layout == 'tvbs_visible_article_v2'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.http_capacity_source_fingerprint)
        and previous_capture == source.http_capacity_source_fingerprint
        and previous_capture != source.data_fingerprint)


def tvbs_native_v3_parser_repair(source, previous_capture):
    """Only proved v2 failures, with unchanged authorization/HTTP ancestry."""
    return bool(source and source.allowed and source.provider == 'tvbs'
        and source.embedded_article_layout == 'tvbs_visible_article_v3'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.http_capacity_source_fingerprint)
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def tvbs_native_v4_parser_repair(source, previous_capture):
    """Exact v3 -> v4 native music-category proof, not a new HTTP budget."""
    return bool(source and source.allowed and source.provider == 'tvbs'
        and source.embedded_article_layout == 'tvbs_visible_article_v4'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.http_capacity_source_fingerprint)
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def _ettoday_native_parser_repair(source, previous_capture):
    """Exact native parser ancestry; unchanged source/scope/HTTP identity."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout in {'ettoday_visible_article_v2', 'ettoday_visible_article_v3',
            'ettoday_visible_article_v4', 'ettoday_visible_article_v5', 'ettoday_visible_article_v6'}
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.http_capacity_source_fingerprint)
        and (previous_capture == source.http_capacity_source_fingerprint
            or previous_capture in source.parser_repair_capture_history
            and re.fullmatch(r'[0-9a-f]{64}', previous_capture))
        and previous_capture != source.data_fingerprint)


def ettoday_clock_only_parser_repair(source, previous_capture):
    """Only v2-v4 clock migrations; v5 must not replay completed clock work."""
    return (_ettoday_native_parser_repair(source, previous_capture)
        and source.embedded_article_layout in {'ettoday_visible_article_v2', 'ettoday_visible_article_v3', 'ettoday_visible_article_v4'})


def ettoday_literal_value_parser_repair(source, previous_capture):
    """v5's lossless JSON values, not changed permission or a generic retry."""
    return (_ettoday_native_parser_repair(source, previous_capture)
        and source.embedded_article_layout == 'ettoday_visible_article_v5')


def native_body_only_layout(source):
    from downloader.news_fulltext_setn import INEWS_LAYOUT_VERSIONS
    return bool(source and (
        source.provider == 'gnn' and source.embedded_article_layout in {'gnn_native_credited_article_v2', 'gnn_native_written_article_v3', 'gnn_native_legacy_article_v4'}
        or source.provider == 'ettoday' and source.embedded_article_layout == 'ettoday_visible_article_v6'
        or source.provider == 'cmnews' and source.embedded_article_layout == 'cmnews_visible_article_v1'
        or source.provider == 'setn_inews_scope'
            and INEWS_LAYOUT_VERSIONS.get(source.embedded_article_layout, 0) >= 2
        or source.provider == 'policy_setn_fuhouse'
            and source.embedded_article_layout in {'setn_fuhouse_native_article_v2', 'setn_fuhouse_native_article_v3', 'setn_fuhouse_native_article_v4'}
        or source.provider == 'upmedia' and source.embedded_article_layout in {
            'upmedia_public_modern_article_v2', 'upmedia_public_modern_article_v3', 'upmedia_public_modern_article_v4'}))


_NATIVE_TEXT_REPAIR_SPECS = {
    'contentplatform': (frozenset({'contentplatform_native_article_v2', 'contentplatform_native_article_v3'}), ('article_identity_not_verified',)),
    'pocket': (frozenset({'pocket_visible_article_v2', 'pocket_visible_article_v3', 'pocket_visible_article_v4', 'pocket_visible_article_v5', 'pocket_visible_article_v6', 'pocket_visible_article_v7', 'pocket_visible_article_v8', 'pocket_visible_article_v9'}), ('article_identity_not_verified', 'invalid_bulk_publication_clock')),
    'watchmedia': (frozenset({'watchmedia_visible_article_v2', 'watchmedia_visible_article_v3'}), ('article_identity_not_verified',)),
    'pinview': (frozenset({'pinview_visible_article_v2'}), ('article_rights_or_scope_excluded',)),
    'peoplemedia': (frozenset({'peoplemedia_visible_article_v2', 'peoplemedia_visible_article_v3'}),
                   ('article_rights_or_scope_excluded', 'article_identity_not_verified')),
    'mitrade': (frozenset({'mitrade_visible_article_v3'}), ('article_identity_not_verified',)),
    'idn': (frozenset({'idn_visible_article_v2', 'idn_visible_article_v3'}),
            ('invalid_bulk_publication_clock', 'article_rights_or_scope_excluded')),
    'videoland': (frozenset({'videoland_visible_article_v2', 'videoland_visible_article_v3', 'videoland_visible_article_v4'}), ('article_attribution_not_verified',)),
    'bastillepost': (frozenset(k for k, v in BASTILLE_LAYOUT_VERSIONS.items() if v >= 2),
                     ('body_not_found', 'invalid_bulk_publication_clock', 'unsupported_article_path')),
}


def native_text_parser_repair(source, previous_capture):
    """Only an attested native predecessor, never a changed source scope."""
    spec = _NATIVE_TEXT_REPAIR_SPECS.get(source.provider) if source else None
    return bool(spec and source.allowed and source.embedded_article_layout in spec[0]
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def pocket_native_parser_repair(source, previous_capture):
    """Retained public predicate for the already accepted Pocket repair."""
    return bool(source and source.provider == 'pocket' and native_text_parser_repair(source, previous_capture))


def native_body_only_parser_repair(source, previous_capture):
    """Exact prior capture only; never a changed rights/scope or clock replay."""
    return bool(native_body_only_layout(source) and source.allowed
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def max_native_clock_parser_repair(source, previous_capture):
    """Only attested MAX native clock/body predecessors, never a policy reset."""
    return bool(source and source.allowed and source.provider == 'maxfinanciallife'
        and MAX_LAYOUT_VERSIONS.get(source.embedded_article_layout, 0) >= 2
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture in (source.parser_repair_capture_history or (source.parser_repair_prior_capture_fingerprint,))
        and previous_capture != source.data_fingerprint)


def ettoday_social_headline_parser_repair(source, previous_capture):
    """Only the attested v6-to-v7 title repair, with unchanged source scope."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v7'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_break_credit_parser_repair(source, previous_capture):
    """Only v7-to-v8 native direct-BR interpretation; not broader rights."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v8'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_static_imgur_parser_repair(source, previous_capture):
    """Exact v8-to-v9 parser ancestry; not new permission or a quota reset."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v9'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_static_threads_parser_repair(source, previous_capture):
    """Only attested v9-to-v10 native UI repair; unchanged rights and HTTP."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v10'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_caption_credit_only_parser_repair(source, previous_capture):
    """Only exact v10-to-v11 source-proved byline repair; no new permissions."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v11'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_two_threads_parser_repair(source, previous_capture):
    """Exact v11-to-v12 parser ancestry; same authorization and HTTP identity."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v12'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_split_reporter_parser_repair(source, previous_capture):
    """Exact v12-to-v13 literal-text repair; no whitespace/name inference."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v13'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_instagram_preview_parser_repair(source, previous_capture):
    """Exact v13-to-v14 native-UI repair; not a source or permission change."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v14'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_finance_query_parser_repair(source, previous_capture):
    """Exact v15-to-v16 query admission, never a permission/budget reset."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v16'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_source_redirect_parser_repair(source, previous_capture):
    """Exact v16-to-v17 transport repair, not a body/authorization reset."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v17'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_author_url_comment_parser_repair(source, previous_capture):
    """Exact v17-to-v18 lossless schema repair, not an access/budget reset."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v18'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_static_twitter_quote_parser_repair(source, previous_capture):
    """Exact v18-to-v19 native quote separation, not a permission reset."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v19'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_static_facebook_video_parser_repair(source, previous_capture):
    """Exact v19-to-v20 native preview repair; permission is unchanged."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v20'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_reporter_subset_parser_repair(source, previous_capture):
    """Exact v20-to-v21 author-subset repair, never a scope/rate reset."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v21'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_3c_channel_parser_repair(source, previous_capture):
    """Exact v21-to-v22 native label repair; never change source permission."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v22'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def ettoday_native_channel_parser_repair(source, previous_capture):
    """Exact v22-to-v23 source-field repair, never permission/rate reset."""
    return bool(source and source.allowed and source.provider == 'ettoday'
        and source.embedded_article_layout == 'ettoday_visible_article_v23'
        and source.data_fingerprint == source.parser_repair_capture_fingerprint
        and re.fullmatch(r'[0-9a-f]{64}', source.parser_repair_prior_capture_fingerprint)
        and previous_capture == source.parser_repair_prior_capture_fingerprint
        and previous_capture != source.data_fingerprint)


def discovery_selection_sql(statement, readiness_rows):
    """Same full selection, with a bounded sparse/dense physical plan choice.

    The probe has no eligibility filters: at most 256 due rows proves the
    complete ordered selection needs to sort at most 256, even after applying
    every scope/circuit/origin guard. Dense frontiers retain priority-first
    early LIMIT. Neither index changes the actual result or polling deadline.
    """
    if 0 < readiness_rows <= DISCOVERY_DUE_LOOKAHEAD_ROWS:
        return statement.replace(' INDEXED BY discovery_ready_order ',
                                 ' INDEXED BY discovery_due_frontier ', 1)
    return statement


def sorted_acceptance_receipt_paths(root: Path, *, strict_root=False):
    """Same direct-child *.json set/order, with bounded Path materialization.

    On this POSIX single-owner queue, sibling Path order equals filename
    order. Include hidden files, symlinks and even malformed .json directories
    as glob did: their original read/validation must still fail. Do not use
    entry type, size, mtime or filename as evidence that a receipt is valid.
    """
    directory = root / 'receipts'
    try:
        with os.scandir(directory) as children:
            names = sorted(child.name for child in children if child.name.endswith('.json'))
    except (FileNotFoundError, NotADirectoryError):
        if strict_root:
            raise
        return iter(())  # Same empty frontier as Path.glob, not a valid receipt.
    return (directory / name for name in names)


def read_acceptance_receipt_input(path: Path):
    """One full original read with exact default-text JSON input semantics.

    Normal UTF-8/ASCII receipts need no intermediate decoded string. Preserve
    universal newlines; NUL, non-ASCII and other locale encodings use the same
    strict default TextIO conversion on these captured bytes. In particular,
    do not newly admit BOM/UTF-16/invalid UTF-8 through JSON's byte sniffing.
    Every receipt, including committed ones, is still fully decoded below.
    """
    # FileIO.readall retains complete-input/EOF semantics without allocating
    # a BufferedReader for each tiny receipt. Keep Path.open and its context
    # so custom paths and read/close errors retain their original boundaries.
    with path.open('rb', buffering=0) as stream:
        raw = stream.read()
    return acceptance_receipt_input_from_bytes(raw)


def acceptance_receipt_input_from_bytes(raw):
    """Identical default-text conversion for one complete original input."""
    encoding = codecs.lookup(locale.getpreferredencoding(False)).name
    if encoding in {'utf-8', 'ascii'} and raw.isascii() and b'\x00' not in raw:
        return raw.replace(b'\r\n', b'\n').replace(b'\r', b'\n') if b'\r' in raw else raw
    with io.TextIOWrapper(io.BytesIO(raw), encoding=None, newline=None) as reader:
        return reader.read()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def order_day(value: str) -> str:
    """Sorting only. Never relabel this day as the observed publication clock."""
    if len(value) >= 10 and value[4] == "-" and value[7] == "-" and value[:4].isdigit():
        return value[:10]
    try:
        return parsedate_to_datetime(value).date().isoformat()
    except (ValueError, TypeError, OverflowError):
        return ""


def accepted_publication_sort_day(value) -> str:
    """UTC scheduling hint from an accepted source clock, never a capture day.

    Leave unknown/naive clocks unknown. This does not modify raw metadata or
    publication evidence, and cannot make an unaccepted response a success.
    """
    if not isinstance(value, str) or not value:
        return ''
    try:
        published = datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        try:
            published = parsedate_to_datetime(value)
        except (ValueError, TypeError, OverflowError):
            return ''
    try:
        return published.astimezone(timezone.utc).date().isoformat() if published.utcoffset() is not None else ''
    except (ValueError, OverflowError):
        return ''


def _resolved_source_paths(root: Path, relative: str) -> tuple[Path, Path]:
    try:
        candidate = (root / relative).resolve()
        resolved_root = root.resolve()
    except RuntimeError as error:
        # pathlib on Python 3.12 raises RuntimeError for ELOOP rather than an
        # OSError; treat the malformed path like any other unsafe artifact.
        raise ValueError('invalid source artifact path') from error
    except OSError as error:
        # Python versions may propagate ELOOP directly. Other local I/O errors
        # retain their original type so bounded replay can defer and retry.
        if error.errno == errno.ELOOP:
            raise ValueError('invalid source artifact path') from error
        raise
    return candidate, resolved_root


def source_path(root: Path, relative: str) -> Path:
    try:
        candidate, resolved_root = _resolved_source_paths(root, relative)
    except ValueError as error:
        raise ValueError('invalid or missing source artifact') from error
    if not candidate.is_relative_to(resolved_root) or not candidate.is_file():
        raise ValueError("invalid or missing source artifact")
    return candidate


def replay_source_path(root: Path, relative: str) -> Path:
    """Distinguish a transient local read failure from an invalid source path.

    Only bounded replay callers use this. Other readers retain the historical
    ``source_path`` error contract. Containment and regular-file checks remain
    mandatory; a missing or inaccessible file raises its original OSError.
    """
    candidate, resolved_root = _resolved_source_paths(root, relative)
    if not candidate.is_relative_to(resolved_root):
        raise ValueError('invalid source artifact path')
    if not stat.S_ISREG(candidate.stat().st_mode):
        raise ValueError('invalid source artifact file')
    return candidate


def summarize_discovery_status(db, now):
    """Exact transaction-derived counts; one shared clock, no source scan."""
    return discovery_summary(db, now)


def summarize_bulk_coverage(db, registry):
    """Read-only endpoint projection; SQLite retains the full scope graph."""
    endpoints = []
    for row in bulk_coverage_rows(db):
        item = dict(row)
        source = registry.sources.get(item["provider"])
        item["enabled"] = bool(source and source.allowed and item["leaf_scopes"]
                               and item["base_url"] in (*source.wordpress_apis, *source.cnyes_apis))
        endpoints.append(item)
    return endpoints


def _accepted_batch_frontier(db, scan_key, accepted):
    """Estimate the remaining registered paths in this local scan frontier.

    The checkpoint counts attempted paths, including failures. New registrations
    can change this estimate; it is neither a body nor a history completion rate.
    A concurrent checkpoint change invalidates the estimate for this heartbeat.
    """
    unknown = {'remaining_frontier_batches': None, 'estimated_frontier_batches': None}
    if not isinstance(accepted, dict) or accepted.get('scan_state') not in (
            'not_started', 'scanning', 'complete', 'local_retry_wait'):
        return unknown
    scanned, indexed = accepted.get('scanned_batches'), accepted.get('indexed_candidates')
    max_count = 2**53 - 1  # Public JSON must remain exact in the browser.
    if any(type(n) is not int or not 0 <= n <= max_count for n in (scanned, indexed)):
        return unknown
    try:
        before_row = db.execute('SELECT value FROM queue_settings WHERE key=?', (scan_key,)).fetchone()
        before = before_row[0] if before_row else None
        if before is None:
            if accepted['scan_state'] != 'not_started' or scanned or indexed:
                return unknown
            remaining = db.execute('SELECT count(*) FROM accepted_batches').fetchone()[0]
        else:
            state = json.loads(before)
            if (type(state) is not dict or type(state.get('version')) is not int or state['version'] != 1
                    or state.get('state') not in ('scanning', 'complete')
                    or type(state.get('path')) is not str or type(state.get('end_path')) is not str
                    or state['path'] > state['end_path']
                    or any(type(state.get(k)) is not int or state[k] < 0
                           for k in ('checked', 'indexed', 'attempts'))
                    or type(state.get('retry_after')) not in (int, float)
                    or not math.isfinite(state['retry_after']) or state['retry_after'] < 0
                    or state['checked'] != scanned or state['indexed'] != indexed):
                return unknown
            remaining = db.execute('SELECT count(*) FROM accepted_batches WHERE path>? AND path<=?',
                                   (state['path'], state['end_path'])).fetchone()[0]
        after_row = db.execute('SELECT value FROM queue_settings WHERE key=?', (scan_key,)).fetchone()
        after = after_row[0] if after_row else None
        if before != after or type(remaining) is not int or remaining < 0 or scanned + remaining > max_count:
            return unknown
        return {'remaining_frontier_batches': remaining, 'estimated_frontier_batches': scanned + remaining}
    except (sqlite3.Error, TypeError, ValueError, KeyError, OverflowError):
        return unknown


def _is_transient_sqlite_lock(error):
    code = getattr(error, 'sqlite_errorcode', None)
    if type(code) is int:
        return (code & 255) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}
    return str(error).lower() in {'database is locked', 'database table is locked', 'database is busy'}


class _ReceiptGenerations:
    """Private boot-local proof of an exact previously decoded committed pair.

    A candidate has to match BOTH the original regular file generation and the
    queue's current receipt/path binding. Never infer a commit from the name.
    Missing cache, non-native roots, or ambiguous bindings use normal recovery.
    No cache lives in the dataset, is needed for restore, or modifies the DB.
    """
    def __init__(self, directory, db, location, observation):
        self.directory, self.db, self.location = directory, db, location
        self.observation = observation
        self.pending = {}
        self.kept = bytearray()
        self.clock = time.time_ns()
        self.context = self._context()
        self.known = self._load()
        observation.update(generation_hits=0, generation_sealed=0)

    def _context(self):
        import sys
        from stockagent import private_json
        root = self.directory.parent
        state = []
        for path in (root, self.directory, root/'queue.sqlite3'):
            s = path.lstat()
            if (s.st_uid != os.geteuid() or s.st_mode & 0o022 or stat.S_ISLNK(s.st_mode)
                    or path.resolve(strict=True) != path):
                raise ValueError('untrusted receipt source')
            state.append((s.st_dev, s.st_ino, s.st_mode))
        return hashlib.sha256(repr((
            'committed-json-v1', str(root), state, Path('/proc/sys/kernel/random/boot_id').read_bytes(),
            sys.implementation.cache_tag, locale.getpreferredencoding(False),
            ACCEPTANCE_RECEIPT_INPUT_VERSION, ACCEPTANCE_RECEIPT_DECODE_VERSION,
            hashlib.sha256(Path(private_json.__file__).read_bytes()).digest(),
            hashlib.sha256(Path(__file__).read_bytes()).digest(),
        )).encode()).digest()

    def _load(self):
        try:
            s = self.location.lstat()
            if (not stat.S_ISREG(s.st_mode) or s.st_uid != os.geteuid()
                    or s.st_nlink != 1 or s.st_mode & 0o077 or s.st_size < 64
                    or s.st_size % 32 or s.st_size > 64 << 20):
                return set()
            raw = self.location.read_bytes()
            if (len(raw) != s.st_size or raw[:32] != self.context
                    or hashlib.sha256(memoryview(raw)[:-32]).digest() != raw[-32:]):
                return set()
            return {raw[n:n+32] for n in range(32, len(raw)-32, 32)}
        except OSError:
            return set()

    def _key(self, path, target):
        try:
            s = path.lstat()
            # Conservative age avoids a same-tick rewrite at enrollment.
            if (not stat.S_ISREG(s.st_mode) or s.st_uid != os.geteuid() or s.st_mode & 0o022
                    or s.st_nlink != 1 or not 0 < s.st_size <= (1 << 20)
                    or s.st_ctime_ns >= self.clock - 2_000_000_000):
                return None
            return hashlib.sha256(repr((path.name, target, s.st_dev, s.st_ino, s.st_mode,
                s.st_size, s.st_uid, s.st_gid, s.st_mtime_ns, s.st_ctime_ns)).encode()).digest()
        except OSError:
            return None

    def changed(self, paths):
        paths = iter(paths)
        while batch := list(islice(paths, RECEIPT_CHUNK)):
            names = ['receipts/' + p.name for p in batch]
            current = {}
            for name, target in self.db.execute(
                    'SELECT receipt_path,path FROM accepted_batches INDEXED BY accepted_batches_receipt_path '
                    'WHERE receipt_path IN (' + ','.join('?' for _ in names) + ')', names):
                current[name] = target if name not in current else None
            for name, path in zip(names, batch):
                target = current.get(name)
                key = self._key(path, target) if type(target) is str and target else None
                if key is not None and key in self.known:
                    self.observation['generation_hits'] += 1
                    self.kept.extend(key)
                    continue
                if key is not None:
                    self.pending[path] = target, key
                yield path

    def decoded(self, path, target):
        candidate = self.pending.pop(path, None)
        if candidate and candidate[0] == target and self._key(path, target) == candidate[1]:
            self.kept.extend(candidate[1])

    def seal(self):
        import tempfile
        if self.pending or self.context != self._context():
            return
        count = len(self.kept)//32
        if not self.observation['receipts_decoded'] and count == len(self.known):
            self.observation['generation_sealed'] = count
            return
        if len(self.kept) + 64 > 64 << 20:
            return
        dig = hashlib.sha256(self.context)
        dig.update(self.kept)
        with tempfile.NamedTemporaryFile(dir=self.location.parent, prefix='.news-generations-',delete=False) as f:
            f.write(self.context)
            f.write(self.kept)
            f.write(dig.digest())
        os.replace(f.name, self.location)
        self.observation['generation_sealed'] = count


def _native_receipt_cache(queue, directory, observation):
    root = Path(__file__).resolve().parents[1] / 'data_news_fulltext'
    if (getattr(queue, 'lifecycle', None) is None or queue.root != root or os.geteuid() != 0
            or not getattr(queue, 'owner_lock', None) or queue.owner_lock.closed):
        return None
    location = Path('/run/stockagent/news-committed-generations.v1')
    try:
        parent = location.parent.lstat()
        if (location.parent.resolve() != location.parent or not stat.S_ISDIR(parent.st_mode)
                or parent.st_uid or parent.st_mode & 0o022):
            return None
        return _ReceiptGenerations(directory, queue.db, location, observation)
    except (OSError, ValueError):
        return None


class NewsQueue:
    def __init__(self, root: Path, registry: PolicyRegistry, *, metrics: NewsMetrics | None = None,
                 defer_initial_finite_freeze: bool = False, lifecycle=None):
        try:
            self._initialize(root, registry, metrics=metrics,
                             defer_initial_finite_freeze=defer_initial_finite_freeze, lifecycle=lifecycle)
        except BaseException as startup_error:
            # Any phase after opening the owner lock can fail, including a
            # database open or schema migration. Tracebacks can retain self;
            # release resources now instead of relying on garbage collection.
            if getattr(self, 'owner_lock', None) is not None:
                try:
                    self.close(failed=True, error=startup_error)
                except BaseException as cleanup_error:
                    startup_error.add_note(f'news queue startup cleanup failed: {type(cleanup_error).__name__}')
            raise

    def _initialize(self, root: Path, registry: PolicyRegistry, *, metrics: NewsMetrics | None = None,
                    defer_initial_finite_freeze: bool = False, lifecycle=None):
        if type(defer_initial_finite_freeze) is not bool:
            raise ValueError('finite_cohort_freeze_switch_must_be_boolean')
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.root, self.registry = root, registry
        self.metrics = metrics or NewsMetrics()
        self.owner_lock = (root / "owner.lock").open("a")
        try:
            fcntl.flock(self.owner_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self.owner_lock.close()
            raise RuntimeError("news_fulltext_owner_already_running") from None
        # The original owner lock also fences the reviewed bodies handoff.
        # Refuse a C placeholder if the workspace mount has not recovered.
        from stockagent.data_sync.workspace_source_handoff import guard_path
        guard_path(root / 'bodies')
        self.owner = uuid.uuid4().hex
        self.lifecycle = lifecycle
        if lifecycle is not None:
            lifecycle.started(self.owner)
        self.metrics.owner_id = self.owner
        self.db = sqlite3.connect(root / "queue.sqlite3")
        # Discovery stores URLs rather than the article table's normalized
        # host. Register the HTTP-equivalent parser once; it is used only
        # while an evidenced exact-host circuit is active.
        from downloader.news_fulltext_host_circuit import discovery_request_host
        self.db.create_function('news_discovery_request_host', 1, discovery_request_host, deterministic=True)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS contract(version INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS articles(
                id BLOB PRIMARY KEY, url TEXT NOT NULL UNIQUE, host TEXT NOT NULL,
                provider TEXT NOT NULL, state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                due REAL NOT NULL DEFAULT 0, lease_until REAL, lease_owner TEXT,
                title TEXT, metadata_date_raw TEXT, metadata_order_day TEXT, first_seen_utc TEXT NOT NULL,
                last_seen_utc TEXT NOT NULL, error_code TEXT, captured_at_utc TEXT, last_checked_at_utc TEXT,
                body_bytes INTEGER DEFAULT 0, body_sha256 TEXT, parquet_path TEXT,
                etag TEXT, last_modified TEXT, authorization_fingerprint TEXT, validator_url TEXT,
                lease_token TEXT, recovery_lease_token TEXT
            );
            CREATE INDEX IF NOT EXISTS dispatch ON articles(provider,state,due,metadata_date_raw DESC);
            CREATE INDEX IF NOT EXISTS host_state ON articles(host,state);
            CREATE TABLE IF NOT EXISTS hosts(host TEXT PRIMARY KEY,provider TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS state_metrics(
                provider TEXT NOT NULL,state TEXT NOT NULL,articles INTEGER NOT NULL,body_bytes INTEGER NOT NULL,
                PRIMARY KEY(provider,state)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS origins(
                id INTEGER PRIMARY KEY, origin_key TEXT NOT NULL UNIQUE, provider TEXT NOT NULL,
                receipt_path TEXT NOT NULL, sha256 TEXT NOT NULL, rows INTEGER NOT NULL,
                invalid_urls INTEGER NOT NULL DEFAULT 0, imported_at_utc TEXT NOT NULL,
                parquet_path TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS source_links(
                article_id BLOB NOT NULL, origin_id INTEGER NOT NULL, association_rows INTEGER NOT NULL,
                PRIMARY KEY(article_id,origin_id)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS origin_errors(
                receipt_path TEXT PRIMARY KEY, error_code TEXT NOT NULL, checked_at_utc TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS receipt_heads(
                path TEXT PRIMARY KEY, mtime_ns INTEGER NOT NULL, bytes INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS metadata_current_origins(
                receipt_path TEXT PRIMARY KEY, origin_id INTEGER NOT NULL, selected_at_utc TEXT NOT NULL
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS metadata_receipt_alias_heads(
                provider TEXT NOT NULL, logical_path TEXT NOT NULL, target_path TEXT NOT NULL,
                observed_at_utc TEXT NOT NULL, PRIMARY KEY(provider,logical_path)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS metadata_receipt_alias_pending(
                provider TEXT NOT NULL, logical_path TEXT NOT NULL, old_target TEXT NOT NULL,
                new_target TEXT NOT NULL, observed_at_utc TEXT NOT NULL,
                PRIMARY KEY(provider,logical_path)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS metadata_receipt_alias_provisional(
                receipt_path TEXT PRIMARY KEY
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS metadata_retired_receipt_targets(
                receipt_path TEXT PRIMARY KEY, retired_at_utc TEXT NOT NULL, evidence_sha256 TEXT NOT NULL
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS metadata_receipt_alias_events(
                id INTEGER PRIMARY KEY, provider TEXT NOT NULL, logical_path TEXT NOT NULL,
                old_target TEXT, new_target TEXT NOT NULL, observed_at_utc TEXT NOT NULL,
                census_sha256 TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS metadata_receipt_alias_census_proofs(
                census_sha256 TEXT PRIMARY KEY, version INTEGER NOT NULL, raw_bytes INTEGER NOT NULL,
                payload_zlib BLOB NOT NULL, recorded_at_utc TEXT NOT NULL
            ) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS origins_by_receipt_id ON origins(receipt_path,id);
            CREATE TABLE IF NOT EXISTS metadata_ingest_progress(
                origin_id INTEGER PRIMARY KEY, expected_rows INTEGER NOT NULL,
                processed_rows INTEGER NOT NULL, link_column TEXT NOT NULL,
                state TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS metadata_ingest_state ON metadata_ingest_progress(state,origin_id);
            CREATE TABLE IF NOT EXISTS discovery(
                url TEXT PRIMARY KEY, kind TEXT NOT NULL, provider TEXT NOT NULL, due REAL NOT NULL DEFAULT 0,
                etag TEXT, last_modified TEXT, attempts INTEGER NOT NULL DEFAULT 0, error_code TEXT,
                priority INTEGER NOT NULL DEFAULT 100, response_sha256 TEXT, parser_fingerprint TEXT,
                last_checked_at_utc TEXT, superseded_by_windows_json TEXT
            );
            CREATE TABLE IF NOT EXISTS metadata_feed_heads(
                provider TEXT NOT NULL,feed_url TEXT NOT NULL,parser_fingerprint TEXT NOT NULL,
                response_sha256 TEXT NOT NULL,receipt_path TEXT NOT NULL,rows INTEGER NOT NULL,
                response_bytes INTEGER NOT NULL,checked_at_utc TEXT NOT NULL,
                first_publication_aware TEXT,last_publication_aware TEXT,
                PRIMARY KEY(provider,feed_url)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS metadata_feed_observations(
                provider TEXT NOT NULL,feed_url TEXT NOT NULL,parser_fingerprint TEXT NOT NULL,
                response_sha256 TEXT NOT NULL,receipt_path TEXT NOT NULL,rows INTEGER NOT NULL,
                processed_at_utc TEXT NOT NULL,
                PRIMARY KEY(provider,feed_url,parser_fingerprint,response_sha256)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS bulk_api_coverage(
                base_url TEXT PRIMARY KEY,provider TEXT NOT NULL,total_articles INTEGER NOT NULL,
                total_pages INTEGER NOT NULL,observed_at_utc TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS bulk_item_errors(
                request_url TEXT NOT NULL,item_number INTEGER NOT NULL,provider TEXT NOT NULL,
                article_url TEXT,error_code TEXT NOT NULL,observed_at_utc TEXT NOT NULL,
                PRIMARY KEY(request_url,item_number)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS bulk_adapter_cooldowns(
                provider TEXT PRIMARY KEY,data_fingerprint TEXT NOT NULL,not_before REAL NOT NULL,error_code TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS bulk_endpoint_cooldowns(
                provider TEXT NOT NULL,endpoint TEXT NOT NULL,data_fingerprint TEXT NOT NULL,
                not_before REAL NOT NULL,error_code TEXT NOT NULL,request_url TEXT NOT NULL,
                PRIMARY KEY(provider,endpoint)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS bulk_page_evidence(
                scope_url TEXT NOT NULL,page INTEGER NOT NULL,total INTEGER NOT NULL,ids_sha256 TEXT NOT NULL,
                observed_at_utc TEXT NOT NULL,PRIMARY KEY(scope_url,page)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS bulk_window_splits(
                scope_url TEXT PRIMARY KEY,provider TEXT NOT NULL,child_urls_json TEXT NOT NULL,
                observed_at_utc TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS bulk_window_gaps(
                scope_url TEXT PRIMARY KEY,provider TEXT NOT NULL,error_code TEXT NOT NULL,
                observed_at_utc TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS bulk_page_progress ON bulk_page_evidence(scope_url,total,ids_sha256,page);
            CREATE TABLE IF NOT EXISTS counters(key TEXT PRIMARY KEY,value INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS accepted_batches(path TEXT PRIMARY KEY,receipt_path TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS accepted_batches_receipt_path ON accepted_batches(receipt_path,path);
            CREATE TABLE IF NOT EXISTS queue_settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS finite_cohorts(
                provider TEXT PRIMARY KEY,urls INTEGER NOT NULL,urls_sha256 TEXT NOT NULL,
                created_at_utc TEXT NOT NULL,receipt_path TEXT NOT NULL,receipt_sha256 TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS finite_cohort_members(
                provider TEXT NOT NULL,article_id BLOB NOT NULL,url TEXT NOT NULL,
                PRIMARY KEY(provider,article_id),UNIQUE(provider,url)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS finite_capture_supplements(
                provider TEXT NOT NULL,scope_sha256 TEXT NOT NULL,urls INTEGER NOT NULL,
                receipt_path TEXT NOT NULL,receipt_sha256 TEXT NOT NULL,
                PRIMARY KEY(provider,scope_sha256)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS finite_supplement_members(
                provider TEXT NOT NULL,article_id BLOB NOT NULL,url TEXT NOT NULL,scope_sha256 TEXT NOT NULL,
                PRIMARY KEY(provider,article_id),UNIQUE(provider,url)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS finite_source_outcomes(
                article_id BLOB PRIMARY KEY,provider TEXT NOT NULL,outcome TEXT NOT NULL,
                observed_at_utc TEXT NOT NULL,recorded_at_utc TEXT NOT NULL,
                source_data_fingerprint TEXT NOT NULL,receipt_path TEXT NOT NULL,receipt_sha256 TEXT NOT NULL
            ) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS finite_source_outcomes_provider ON finite_source_outcomes(provider,article_id);
        """)
        contract = self.db.execute("SELECT version FROM contract").fetchone()
        if contract and contract[0] != CONTRACT_VERSION:
            raise ValueError("incompatible news fulltext queue; use a versioned root")
        if self.registry.sources.get('cnyes') and self.registry.sources['cnyes'].allowed:
            initialize_metadata_index(self.db)
        if not contract:
            self.db.execute("INSERT INTO contract VALUES (?)", (CONTRACT_VERSION,))
        if "metadata_order_day" not in {row[1] for row in self.db.execute("PRAGMA table_info(articles)")}:
            self.db.execute("ALTER TABLE articles ADD COLUMN metadata_order_day TEXT")
        # A capture-contract change repairs only missing valid metadata days.
        # host_state otherwise scans millions of already repaired/stored rows
        # on every parser update. Keep the tiny eligibility set indexed; row
        # values and the repair predicate remain exactly the same.
        with self.metrics.measure('metadata_order_repair_index_initialization'):
            self.db.execute("CREATE INDEX IF NOT EXISTS metadata_order_repair ON articles(host) "
                            "WHERE metadata_order_day IS NULL AND metadata_date_raw LIKE '____-__-__%'")
        if "last_checked_at_utc" not in {row[1] for row in self.db.execute("PRAGMA table_info(articles)")}:
            self.db.execute("ALTER TABLE articles ADD COLUMN last_checked_at_utc TEXT")
        if "validator_url" not in {row[1] for row in self.db.execute("PRAGMA table_info(articles)")}:
            # Additive cache metadata, not a source/body ABI change. Legacy
            # heads are bound lazily from sealed evidence when actually due.
            self.db.execute("ALTER TABLE articles ADD COLUMN validator_url TEXT")
        if "lease_token" not in {row[1] for row in self.db.execute("PRAGMA table_info(articles)")}:
            # Additive queue-only generation, never a source/body field.
            # Existing inflight leases are requeued by the owner recovery.
            self.db.execute("ALTER TABLE articles ADD COLUMN lease_token TEXT")
        if "recovery_lease_token" not in {row[1] for row in self.db.execute("PRAGMA table_info(articles)")}:
            self.db.execute("ALTER TABLE articles ADD COLUMN recovery_lease_token TEXT")
        if "priority" not in {row[1] for row in self.db.execute("PRAGMA table_info(discovery)")}:
            self.db.execute("ALTER TABLE discovery ADD COLUMN priority INTEGER NOT NULL DEFAULT 100")
        discovery_columns = {row[1] for row in self.db.execute("PRAGMA table_info(discovery)")}
        for column in ("response_sha256", "parser_fingerprint", "last_checked_at_utc", "superseded_by_windows_json"):
            if column not in discovery_columns:
                self.db.execute(f"ALTER TABLE discovery ADD COLUMN {column} TEXT")
        self.db.execute("CREATE INDEX IF NOT EXISTS dispatch_latest ON articles(provider,state,metadata_order_day DESC,due)")
        # Only runnable-state rows enter this partial index. Unknown sources
        # and already complete history do not enlarge every dispatch lookup.
        # Work kind precedes date: a newer stored recheck must not indefinitely
        # outrank an older missing body. Lease/due filters remain mandatory.
        self.db.execute("CREATE INDEX IF NOT EXISTS dispatch_work_kind ON articles(provider,state,"
                        "(body_sha256 IS NULL) DESC,metadata_order_day DESC,due) "
                        "WHERE state IN ('pending','retry','retry_cooldown')")
        # A small due-error lane, not another index of all complete history.
        # Old transient failures must not wait behind every newer pending URL.
        self.db.execute("CREATE INDEX IF NOT EXISTS dispatch_missing_retry ON articles(provider,due,metadata_order_day DESC) "
                        "WHERE body_sha256 IS NULL AND error_code IS NOT NULL AND state IN ('retry','retry_cooldown')")
        # Index only actual stored-body failures, not every complete body or
        # ordinary due=0 refresh. Recover oldest deadlines without a hot sort.
        with self.metrics.measure('stored_retry_index_initialization'):
            self.db.execute("CREATE INDEX IF NOT EXISTS dispatch_stored_retry ON articles(provider,due,metadata_order_day DESC) "
                            "WHERE body_sha256 IS NOT NULL AND error_code IS NOT NULL AND state IN ('retry','retry_cooldown')")
        # Preserve latest-first network recovery without scanning thousands of
        # newer parser failures; those use their bounded independent turn.
        self.db.execute("CREATE INDEX IF NOT EXISTS dispatch_nonparser_retry ON articles(provider,state,"
                        "(body_sha256 IS NULL) DESC,metadata_order_day DESC,due) "
                        "WHERE state IN ('retry','retry_cooldown') AND (error_code IS NULL OR "
                        "error_code NOT IN ('body_not_found','article_attribution_not_verified'))")
        self.db.execute("CREATE INDEX IF NOT EXISTS stored_bodies ON articles(provider) WHERE body_sha256 IS NOT NULL")
        # Ownership recovery is global, including unregistered providers.
        # Provider-leading dispatch indexes cannot satisfy state='inflight';
        # this small exact-state index avoids scanning every historical body
        # at each restart. First installation is a measured one-time scan.
        with self.metrics.measure('abandoned_work_index_initialization'):
            self.db.execute("CREATE INDEX IF NOT EXISTS abandoned_work ON articles(id) WHERE state='inflight'")
        self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES ('article_dispatch_contract_version',?)",
                        (str(ARTICLE_DISPATCH_CONTRACT_VERSION),))
        self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES ('article_revalidation_lease_contract_version',?)",
                        (str(ARTICLE_REVALIDATION_LEASE_CONTRACT_VERSION),))
        self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES ('article_capture_commit_contract_version',?)",
                        (str(ARTICLE_CAPTURE_COMMIT_CONTRACT_VERSION),))
        self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES ('article_request_deferral_contract_version',?)",
                        (str(REQUEST_DEFERRAL_CONTRACT_VERSION),))
        self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES ('discovery_request_deferral_contract_version',?)",
                        (str(DISCOVERY_REQUEST_DEFERRAL_CONTRACT_VERSION),))
        self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES ('article_recheck_day_contract_version',?)",
                        (str(ARTICLE_RECHECK_DAY_CONTRACT_VERSION),))
        self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES ('article_path_admission_contract_version',?)",
                        (str(ARTICLE_PATH_ADMISSION_CONTRACT_VERSION),))
        # Match dispatch order; avoid a full historical scan/sort per request.
        self.db.execute("CREATE INDEX IF NOT EXISTS discovery_ready_order ON discovery(provider,"
                        "(kind='feed') DESC,(kind IN ('wordpress_posts','cnyes_news','rss_fulltext')) DESC,priority,due,url) "
                        "WHERE superseded_by_windows_json IS NULL")
        # Ordering and readiness are different questions. The priority index
        # cannot range-seek due after its kind/priority prefixes; an idle
        # publisher would scan its entire historical frontier on every round.
        # This exact existence probe is not a metrics gauge or cached deadline.
        with self.metrics.measure('discovery_due_index_initialization'):
            self.db.execute("CREATE INDEX IF NOT EXISTS discovery_due_frontier ON discovery(provider,due) "
                            "WHERE superseded_by_windows_json IS NULL")
        # Parser invalidation includes superseded pages, unlike dispatch.
        # Seek only successful index pages instead of scanning every historical
        # bulk/feed job once per provider on each resident maintenance cycle.
        # Keep the original invalidation predicates and all retry clocks.
        with self.metrics.measure('discovery_parser_index_initialization'):
            self.db.execute(DISCOVERY_PARSER_CONTRACT_INDEX_SQL)
        # Range reconstruction reads every planned bulk page, including
        # refusals and archived parents. The URL primary key needs scattered
        # table reads for kind; a narrow covering index preserves all rows and
        # retry clocks while avoiding those reads on each owner/day refresh.
        from downloader.news_fulltext_cnyes_seed import PLANNED_SCOPE_INDEX_SQL
        with self.metrics.measure('cnyes_planned_scope_index_initialization'):
            self.db.execute(PLANNED_SCOPE_INDEX_SQL)
        with self.metrics.measure('article_body_state_counter_initialization'):
            initialize_article_body_states(self.db)
        if not self.db.execute("SELECT 1 FROM hosts LIMIT 1").fetchone():
            self.db.execute("INSERT INTO hosts SELECT host,provider FROM articles GROUP BY host")
        self.db.commit()
        from downloader.news_fulltext_cnyes_work import initialize as initialize_cnyes_work
        initialize_cnyes_work(self)
        self.initialize_stored_body_metrics()
        with self.metrics.measure('bulk_item_error_count_initialization'):
            initialize_bulk_error_count(self.db)
        with self.metrics.measure('discovery_summary_initialization'):
            initialize_discovery_summary(self.db)
        from downloader.news_fulltext_discovery_errors import initialize_discovery_errors
        with self.metrics.measure('discovery_error_rollup_initialization'):
            initialize_discovery_errors(self.db)
        self._discovery_error_rollup_pending = True
        self._discovery_error_rollup_needs_integrity_check = False
        with self.metrics.measure('bulk_coverage_summary_initialization'):
            initialize_bulk_coverage_summary(self.db)
        # Only after acquiring exclusive ownership can abandoned work be requeued.
        with self.metrics.measure('abandoned_work_recovery'):
            self.db.execute(ABANDONED_WORK_RECOVERY_SQL)
            self.db.commit()
        # A durable CNYES receipt can be replayed before the full history
        # migration. Its raw-reference index must exist in that transaction.
        from downloader.news_fulltext_cnyes_history import initialize_accepted_batch_candidates
        initialize_accepted_batch_candidates(self)
        from downloader.news_fulltext_cnyes_checkpoint import initialize as initialize_cnyes_checkpoints
        initialize_cnyes_checkpoints(self)
        from downloader.news_fulltext_metadata_checkpoint import initialize as initialize_metadata_checkpoints
        initialize_metadata_checkpoints(self)
        from downloader.news_fulltext_bulk_checkpoint import initialize as initialize_bulk_checkpoints
        initialize_bulk_checkpoints(self)
        if self.lifecycle is not None:
            self.lifecycle.phase('acceptance_recovery', receipts_decoded=0)
        self.recover_acceptance()
        from downloader.news_fulltext_cnyes_history import initialize as initialize_cnyes_history
        initialize_cnyes_history(self)
        from downloader.news_fulltext_cnyes_index import initialize as initialize_cnyes_index
        initialize_cnyes_index(self)
        if self.lifecycle is not None:
            self.lifecycle.phase('policy_reconciliation')
        self.reconcile_policy()
        self.reconcile_successful_feed_rechecks()
        # The first finite freeze may now admit a complete indexed snapshot of
        # retained original URLs. Initialize/reconcile its derived host summary
        # first, so a corrupt counter cannot block its existing repair owner.
        from downloader.news_fulltext_urls import initialize_original_urls
        initialize_original_urls(self)
        self.sync_finite_cohorts(freeze_new=not defer_initial_finite_freeze)
        self.migrate_cnyes_endpoint_circuits()
        from downloader.news_fulltext_references import initialize as initialize_publisher_references
        with self.metrics.measure('publisher_reference_recovery'):
            initialize_publisher_references(self)
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES ('current_owner_id',?)", (self.owner,))
        if self.registry.sources.get('cnyes') is not None:
            from downloader.news_fulltext_cnyes_index import install_owner_status_caches
            install_owner_status_caches(self)
        if self.lifecycle is not None:
            self.lifecycle.phase('awaiting_first_snapshot')

    def close(self, *, failed=False, error=None):
        # Close every registered resource even if an earlier cleanup fails;
        # finalize this owner's observation before releasing the flock, so a
        # delayed old-owner callback cannot overwrite its successor.
        with ExitStack() as cleanup:
            owner_lock = getattr(self, 'owner_lock', None)
            if owner_lock is not None:
                cleanup.callback(owner_lock.close)
            lifecycle = getattr(self, 'lifecycle', None)
            if callable(getattr(lifecycle, 'finish', None)):
                def finish_lifecycle(exc_type, exc_value, _traceback):
                    lifecycle.finish(failed=failed or exc_type is not None,
                        error=error if error is not None else exc_value)
                cleanup.push(finish_lifecycle)
            db = getattr(self, 'db', None)
            if db is not None:
                cleanup.callback(db.close)
            entries = getattr(self, '_cached_cnyes_inventory_entries', None)
            if entries is not None:
                cleanup.callback(entries.close)
                self._cached_cnyes_inventory_entries = None
            from downloader.news_fulltext_metadata_ingest import close_readers
            cleanup.callback(close_readers, self)
            large_job = getattr(self, '_large_metadata_job', None)
            if large_job is not None:
                cleanup.callback(large_job['job'].close)
                self._large_metadata_job = None
            from downloader.news_fulltext_metadata_legacy import close_scanner as close_metadata_legacy_scanner
            cleanup.callback(close_metadata_legacy_scanner, self)
            row_verifier = getattr(self, '_finlab_hint_row_verifier', None)
            if row_verifier is not None:
                cleanup.callback(row_verifier.close)
                self._finlab_hint_row_verifier = None

    def initialize_stored_body_metrics(self):
        """One transactional migration, then exact O(providers) head counts.

        Count stored URL heads, not versions or states: a failed recheck can
        still have a stored body, and replacing its SHA must not add a head.
        A crash rolls back both the seed and its version marker. Receipts and
        source rows are untouched; recovery subsequently updates the triggers.
        """
        existed = self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='stored_body_metrics'").fetchone()
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS stored_body_metrics(
                provider TEXT PRIMARY KEY,heads INTEGER NOT NULL CHECK(heads>=0)
            ) WITHOUT ROWID;
            CREATE TRIGGER IF NOT EXISTS stored_heads_insert AFTER INSERT ON articles
            WHEN NEW.body_sha256 IS NOT NULL BEGIN
                INSERT INTO stored_body_metrics VALUES (NEW.provider,1)
                ON CONFLICT(provider) DO UPDATE SET heads=heads+1;
            END;
            CREATE TRIGGER IF NOT EXISTS stored_heads_update AFTER UPDATE OF provider,body_sha256 ON articles
            WHEN OLD.provider!=NEW.provider OR (OLD.body_sha256 IS NULL)!=(NEW.body_sha256 IS NULL) BEGIN
                UPDATE stored_body_metrics SET heads=heads-1
                WHERE provider=OLD.provider AND OLD.body_sha256 IS NOT NULL;
                INSERT INTO stored_body_metrics SELECT NEW.provider,1 WHERE NEW.body_sha256 IS NOT NULL
                ON CONFLICT(provider) DO UPDATE SET heads=heads+1;
            END;
            CREATE TRIGGER IF NOT EXISTS stored_heads_delete AFTER DELETE ON articles
            WHEN OLD.body_sha256 IS NOT NULL BEGIN
                UPDATE stored_body_metrics SET heads=heads-1 WHERE provider=OLD.provider;
            END;
        """)
        with self.db:
            marker = self.db.execute("SELECT value FROM queue_settings WHERE key='stored_body_metrics_version'").fetchone()
            if not existed or not marker or marker[0] != '1':
                self.db.execute("DELETE FROM stored_body_metrics")
                self.db.execute("INSERT INTO stored_body_metrics SELECT provider,count(*) FROM articles "
                                "WHERE body_sha256 IS NOT NULL GROUP BY provider")
                self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES ('stored_body_metrics_version','1')")

    def sync_finite_cohorts(self, *, freeze_new=True):
        from downloader.news_fulltext_cohorts import sync_cohorts
        sync_cohorts(self, freeze_new=freeze_new)

    def migrate_cnyes_endpoint_circuits(self):
        """Retain old parser evidence/deadlines without blocking healthy categories.

        These are representation failures, NOT HTTP/source refusals. The latter
        remain in NewsHTTP's independent provider-wide persisted cooldowns.
        Migration runs once, rather than scanning discovery on every dispatch.
        """
        source = self.registry.sources.get("cnyes")
        if not source or self.db.execute("SELECT 1 FROM queue_settings WHERE key='cnyes_endpoint_circuits_v1'").fetchone():
            return
        with self.db:
            rows = self.db.execute("SELECT url,due,error_code FROM discovery WHERE provider='cnyes' AND kind='cnyes_news' "
                                   "AND error_code IN ('bulk_all_items_unusable','bulk_pagination_no_progress','bulk_pagination_totals_invalid') "
                                   "AND due>? ORDER BY due", (time.time(),)).fetchall()
            for row in rows:
                endpoint = row["url"].split("?", 1)[0]
                if endpoint in source.cnyes_apis:
                    self.db.execute("INSERT OR REPLACE INTO bulk_endpoint_cooldowns VALUES (?,?,?,?,?,?)",
                                    (source.provider, endpoint, source.data_fingerprint, row["due"], row["error_code"], row["url"]))
            self.db.execute("INSERT INTO queue_settings VALUES ('cnyes_endpoint_circuits_v1','1')")

    def bulk_allowed(self, source, now=None):
        if not (source.wordpress_apis or source.cnyes_apis or source.fulltext_feeds):
            return False
        if source.cnyes_apis:
            return True  # Indexed per-endpoint circuits filter BEFORE LIMIT.
        cooldown = self.db.execute("SELECT data_fingerprint,not_before FROM bulk_adapter_cooldowns WHERE provider=?",
                                   (source.provider,)).fetchone()
        return not cooldown or cooldown[0] != source.data_fingerprint or cooldown[1] <= (time.time() if now is None else now)

    def counter(self, key: str, value: int):
        self.db.execute("INSERT INTO counters VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=value+excluded.value",
                        (key, value))

    def gauge(self, key: str, value: int):
        self.db.execute("INSERT OR REPLACE INTO counters VALUES (?,?)", (key, value))

    def add_articles(self, rows: list[dict], *, origin_id: int | None = None):
        aggregated: dict[bytes, dict] = {}
        invalid = 0
        now = utc_now()
        host_policy = {}
        frozen_sources = {r[0] for r in self.db.execute("SELECT provider FROM finite_cohorts")}
        for row in rows:
            try:
                url, host, path = normalize_url(row.get("url"), include_host_path=True)
            except NewsError:
                invalid += 1
                continue
            key = hashlib.sha256(url.encode()).digest()
            if key in aggregated:
                aggregated[key]["associations"] += 1
                continue
            if host not in host_policy:
                host_policy[host] = self.registry.match(url)
            source = host_policy[host]
            # Match fetch_article's existing namespace gate before finite
            # membership can hide non-article metadata as unreviewed work.
            # Upserts below retain all existing states, deadlines and heads.
            path_excluded = bool(source and source.allowed and source.article_path_pattern
                                 and not re.search(source.article_path_pattern, path))
            aggregated[key] = {"key": key, "url": url, "host": host,
                               "provider": source.provider if source else "unregistered:" + host,
                               "state": ("unsupported_article_path" if path_excluded else
                                         "waiting_cohort" if source and source.allowed and source.acquisition_mode == "finite"
                                         and source.provider in frozen_sources else
                                         "pending" if source and source.allowed else "awaiting_authorization"),
                               "error": "unsupported_article_path" if path_excluded else None,
                               "title": str(row.get("title") or ""),
                               "date": str(row.get("date") or ""), "associations": 1}
        self.db.executemany("""
            INSERT INTO articles(id,url,host,provider,state,error_code,title,metadata_date_raw,metadata_order_day,first_seen_utc,last_seen_utc)
            VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
                last_seen_utc=excluded.last_seen_utc,
                metadata_date_raw=max(coalesce(articles.metadata_date_raw,''),excluded.metadata_date_raw),
                metadata_order_day=max(coalesce(articles.metadata_order_day,''),excluded.metadata_order_day),
                title=CASE WHEN excluded.title!='' THEN excluded.title ELSE articles.title END
        """, ((r["key"], r["url"], r["host"], r["provider"], r["state"], r["error"], r["title"], r["date"], order_day(r["date"]), now, now)
              for r in aggregated.values()))
        self.db.executemany("INSERT OR IGNORE INTO hosts VALUES (?,?)",
                            ((host, source.provider if source else "unregistered:" + host) for host, source in host_policy.items()))
        if origin_id is not None:
            self.db.executemany("INSERT INTO source_links VALUES (?,?,?) ON CONFLICT(article_id,origin_id) "
                                "DO UPDATE SET association_rows=association_rows+excluded.association_rows",
                                ((r["key"], origin_id, r["associations"]) for r in aggregated.values()))
        if 'news.google.com' in host_policy:
            from downloader.news_fulltext_urls import refresh_known_original_metadata
            refresh_known_original_metadata(self, aggregated.values())
        if {'m.cnyes.com', 'amp-news.cnyes.com', 'news.cnyes.com'} & host_policy.keys():
            from downloader.news_fulltext_cnyes_work import admit_native_lookup, classify
            for row in aggregated.values():
                if (row['host'] in {'m.cnyes.com', 'amp-news.cnyes.com'}
                        or row['host'] == 'news.cnyes.com' and row['url'].endswith('?exp=a')):
                    candidate = {'id': row['key'], 'url': row['url'], 'provider': row['provider']}
                    classify(self, candidate)
                    if row['host'] == 'amp-news.cnyes.com':
                        admit_native_lookup(self, candidate)
        return len(aggregated), invalid

    def ingest_receipt(self, root: Path, receipt_path: Path, *, provider: str, link_column: str,
                       maximum_wall_seconds=None, stop=None):
        from downloader.news_fulltext_metadata_ingest import ingest_receipt
        return ingest_receipt(self, root, receipt_path, provider=provider, link_column=link_column,
                              maximum_wall_seconds=maximum_wall_seconds, stop=stop)

    def ingest_local(self, finlab_root: Path, finmind_root: Path):
        return self.ingest_local_slice(finlab_root, finmind_root)['imported']

    def ingest_local_slice(self, finlab_root: Path, finmind_root: Path, *, maximum_wall_seconds=None, stop=None):
        from downloader.news_fulltext_metadata_ingest import ingest_local_slice
        return ingest_local_slice(self, finlab_root, finmind_root,
                                  maximum_wall_seconds=maximum_wall_seconds, stop=stop)

    def recheck_cnyes_mobile_identity_views(self, previous_fingerprint):
        """One pinned HTML repair, preserving failures/attempts and receipts."""
        from downloader.news_fulltext_publishers import (
            CNYES_MOBILE_CANONICAL_V1_CAPTURE_FINGERPRINT,
            CNYES_MOBILE_CANONICAL_V2_CAPTURE_FINGERPRINT,
            CNYES_MOBILE_CANONICAL_V5_CAPTURE_FINGERPRINT,
        )

        known_contracts = {
            CNYES_MOBILE_CANONICAL_V1_CAPTURE_FINGERPRINT: ('cnyes_completed_mobile_stream_repair_v1:', '', 'pinned_mobile_stream_identity_rechecks'),
            CNYES_MOBILE_CANONICAL_V2_CAPTURE_FINGERPRINT: ('cnyes_completed_mobile_stream_repair_v1:', '', 'pinned_mobile_stream_identity_rechecks'),
            CNYES_MOBILE_CANONICAL_V5_CAPTURE_FINGERPRINT: ('cnyes_mobile_query_view_repair_v1:', 'exp=a', 'pinned_mobile_query_identity_rechecks'),
        }
        source = self.registry.sources.get('cnyes')
        if (not source or not source.allowed
                or previous_fingerprint not in known_contracts
                or previous_fingerprint == source.data_fingerprint):
            return
        prefix, supported_query, counter = known_contracts[previous_fingerprint]
        marker = prefix + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        with self.db:
            rows = self.db.execute("SELECT id,url FROM articles INDEXED BY dispatch "
                                   "WHERE provider='cnyes' AND host='m.cnyes.com' "
                                   "AND state='article_identity_not_verified' "
                                   "AND error_code='article_identity_not_verified' "
                                   "AND body_sha256 IS NULL AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url").fetchall()
            selected = [(key, url) for key, url in rows
                        if re.fullmatch(r'/news/id/[0-9]+', urlsplit(url).path)
                        and urlsplit(url).netloc == 'm.cnyes.com'
                        and urlsplit(url).scheme in {'http', 'https'}
                        and urlsplit(url).query == supported_query and not urlsplit(url).fragment]
            # No stored head, lease, source refusal or retry deadline matches
            # this terminal parser-only cohort. Keep original error/attempt/
            # check clock; the current parser still has to accept each body.
            self.db.executemany("UPDATE articles SET state='pending',due=0 WHERE id=?",
                                ((key,) for key, _ in selected))
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'old_source_fingerprint': previous_fingerprint,
                'new_source_fingerprint': source.data_fingerprint,
                'previous_outcome': 'article_identity_not_verified', 'url_count': len(selected),
                'urls_sha256': hashlib.sha256('\n'.join(url for _, url in selected).encode()).hexdigest(),
                'observed_at_utc': utc_now(), 'stored_heads_or_source_refusals_reset': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count('cnyes', counter, len(selected))

    def recheck_cnyes_mobile_body_declarations(self, previous_fingerprint):
        from downloader.news_fulltext_publishers import (
            CNYES_MOBILE_CANONICAL_V3_CAPTURE_FINGERPRINT,
            CNYES_MOBILE_CANONICAL_V4_CAPTURE_FINGERPRINT,
        )
        known_contracts = {
            CNYES_MOBILE_CANONICAL_V3_CAPTURE_FINGERPRINT: ('paragraph_marker', 'pinned_mobile_paragraph_marker_rechecks'),
            CNYES_MOBILE_CANONICAL_V4_CAPTURE_FINGERPRINT: ('schema_caption', 'pinned_mobile_schema_caption_rechecks'),
        }
        source = self.registry.sources.get('cnyes')
        if (not source or not source.allowed or previous_fingerprint not in known_contracts
                or source.data_fingerprint == previous_fingerprint):
            return
        kind, counter = known_contracts[previous_fingerprint]
        marker = 'cnyes_mobile_' + kind + '_repair_v1:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        with self.db:
            rows = self.db.execute("SELECT id,url FROM articles INDEXED BY dispatch WHERE provider='cnyes' "
                                   "AND host='m.cnyes.com' AND state='body_not_found' AND error_code='body_not_found' "
                                   "AND body_sha256 IS NULL AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url").fetchall()
            selected = [(key, url) for key, url in rows if re.fullmatch(r'/news/id/[0-9]+', urlsplit(url).path)
                        and urlsplit(url).scheme in {'http', 'https'} and urlsplit(url).netloc == 'm.cnyes.com'
                        and not urlsplit(url).query and not urlsplit(url).fragment]
            self.db.executemany("UPDATE articles SET state='pending',due=0 WHERE id=?", ((key,) for key, _ in selected))
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'old_source_fingerprint': previous_fingerprint, 'new_source_fingerprint': source.data_fingerprint,
                'url_count': len(selected), 'observed_at_utc': utc_now(), 'accepted_as_bodies': False,
                'urls_sha256': hashlib.sha256('\n'.join(url for _, url in selected).encode()).hexdigest(),
                'attempts_errors_and_last_http_checks_preserved': True,
                'source_refusals_and_stored_heads_reset': False}, sort_keys=True)))
            self.metrics.count('cnyes', counter, len(selected))

    def recheck_cnyes_native_v6_views(self, previous_fingerprint):
        """One indexed parser-only cohort; retain every old failure witness."""
        from downloader.news_fulltext_publishers import (
            CNYES_MOBILE_CANONICAL_V5_CAPTURE_FINGERPRINT,
            CNYES_MOBILE_CANONICAL_V6_CAPTURE_FINGERPRINT,
            CNYES_MOBILE_CANONICAL_V7_CAPTURE_FINGERPRINT,
            cnyes_supported_native_alias_view,
        )
        source = self.registry.sources.get('cnyes')
        if not source or not source.allowed:
            return
        marker = 'cnyes_native_v6_view_repair_v1:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        cutoff = None
        if previous_fingerprint != CNYES_MOBILE_CANONICAL_V6_CAPTURE_FINGERPRINT:
            # Recover only the evidenced first v7 rollout that missed this
            # migration. Do not assume arbitrary old fingerprints equivalent.
            if not previous_fingerprint == source.data_fingerprint == CNYES_MOBILE_CANONICAL_V7_CAPTURE_FINGERPRINT:
                return
            legacy = self.db.execute('SELECT value FROM queue_settings WHERE key=?', (
                'cnyes_mobile_query_view_repair_v1:' + CNYES_MOBILE_CANONICAL_V6_CAPTURE_FINGERPRINT,)).fetchone()
            current = self.db.execute('SELECT value FROM queue_settings WHERE key=?', (
                'parser_repair_retry_lane_v1:cnyes:' + source.data_fingerprint + ':' + str(ARTICLE_DISPATCH_CONTRACT_VERSION),)).fetchone()
            try:
                legacy, current = json.loads(legacy[0]), json.loads(current[0])
                legacy_clock = datetime.fromisoformat(legacy['observed_at_utc'])
                clock = datetime.fromisoformat(current['observed_at_utc'])
                if (legacy['old_source_fingerprint'] != CNYES_MOBILE_CANONICAL_V5_CAPTURE_FINGERPRINT
                        or legacy['new_source_fingerprint'] != CNYES_MOBILE_CANONICAL_V6_CAPTURE_FINGERPRINT
                        or legacy['stored_heads_or_source_refusals_reset'] is not False
                        or legacy['accepted_as_bodies'] is not False
                        or current['source_fingerprint'] != source.data_fingerprint
                        or current['dispatch_contract_version'] != ARTICLE_DISPATCH_CONTRACT_VERSION
                        or current['original_error_clock_attempts_due_lease_and_body_preserved'] is not True
                        or current['http_refusals_or_unobserved_first_downloads_changed'] is not False
                        or legacy_clock.tzinfo is None or clock.tzinfo is None
                        or not legacy_clock < clock <= datetime.now(timezone.utc)):
                    return
                cutoff = current['observed_at_utc']
            except (TypeError, ValueError, KeyError, OverflowError):
                return
        elif source.data_fingerprint == previous_fingerprint:
            return
        with self.db:
            rows = self.db.execute("SELECT id,url FROM articles INDEXED BY dispatch "
                "WHERE provider='cnyes' AND host IN ('m.cnyes.com','news.cnyes.com') "
                "AND state IN ('body_not_found','article_identity_not_verified') AND error_code=state "
                "AND last_checked_at_utc IS NOT NULL AND body_sha256 IS NULL "
                "AND lease_owner IS NULL AND lease_until IS NULL "
                + ("AND julianday(last_checked_at_utc)<julianday(?) " if cutoff else '')
                + "ORDER BY url", (cutoff,) if cutoff else ()).fetchall()
            selected = [(key, url) for key, url in rows
                        if cnyes_supported_native_alias_view(urlsplit(url))]
            self.db.executemany("UPDATE articles SET state='retry',due=0 WHERE id=?",
                                ((key,) for key, _ in selected))
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'old_source_fingerprint': CNYES_MOBILE_CANONICAL_V6_CAPTURE_FINGERPRINT,
                'new_source_fingerprint': source.data_fingerprint,
                'previous_queue_fingerprint': previous_fingerprint,
                'recovered_missed_same_contract_rollout': cutoff is not None,
                'failures_before_utc': cutoff, 'target_state': 'retry',
                'url_count': len(selected), 'observed_at_utc': utc_now(),
                'urls_sha256': hashlib.sha256('\n'.join(url for _, url in selected).encode()).hexdigest(),
                'attempts_errors_and_last_http_checks_preserved': True,
                'source_refusals_and_stored_heads_reset': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count('cnyes', 'pinned_native_v6_parser_rechecks', len(selected))

    def recheck_cnyes_native_v7_titles(self, previous_fingerprint):
        """Recheck a pinned title-identity repair, never reset refusals/heads."""
        from downloader.news_fulltext_publishers import (
            CNYES_MOBILE_CANONICAL_V7_CAPTURE_FINGERPRINT, cnyes_supported_native_alias_view,
        )
        source = self.registry.sources.get('cnyes')
        if (not source or not source.allowed or previous_fingerprint != CNYES_MOBILE_CANONICAL_V7_CAPTURE_FINGERPRINT
                or source.data_fingerprint == previous_fingerprint):
            return
        marker = 'cnyes_native_v7_title_repair_v1:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        with self.db:
            rows = self.db.execute("SELECT id,url FROM articles INDEXED BY dispatch "
                "WHERE provider='cnyes' AND host IN ('m.cnyes.com','news.cnyes.com') "
                "AND state='article_identity_not_verified' AND error_code=state "
                "AND last_checked_at_utc IS NOT NULL AND body_sha256 IS NULL "
                "AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url").fetchall()
            selected = [(key, url) for key, url in rows if cnyes_supported_native_alias_view(urlsplit(url))]
            self.db.executemany("UPDATE articles SET state='retry',due=0 WHERE id=?", ((key,) for key, _ in selected))
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'old_source_fingerprint': previous_fingerprint, 'new_source_fingerprint': source.data_fingerprint,
                'previous_outcome': 'article_identity_not_verified', 'target_state': 'retry',
                'url_count': len(selected), 'observed_at_utc': utc_now(),
                'urls_sha256': hashlib.sha256('\n'.join(url for _, url in selected).encode()).hexdigest(),
                'attempts_errors_and_last_http_checks_preserved': True,
                'source_refusals_and_stored_heads_reset': False, 'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count('cnyes', 'pinned_native_v7_title_rechecks', len(selected))

    def recheck_cnyes_native_empty_signature(self, previous_fingerprint):
        """One pinned author-witness repair; not a refusal/deadline reset."""
        from downloader.news_fulltext_publishers import (
            CNYES_MOBILE_CANONICAL_V15_CAPTURE_FINGERPRINT, cnyes_supported_native_alias_view,
        )
        source = self.registry.sources.get('cnyes')
        if (not source or not source.allowed or previous_fingerprint != CNYES_MOBILE_CANONICAL_V15_CAPTURE_FINGERPRINT
                or source.data_fingerprint == previous_fingerprint):
            return
        marker = 'cnyes_native_v15_empty_signature_repair_v1:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        with self.db:
            rows = self.db.execute("SELECT id,url FROM articles INDEXED BY dispatch "
                "WHERE provider='cnyes' AND host IN ('m.cnyes.com','news.cnyes.com') "
                "AND state='article_attribution_not_verified' AND error_code=state "
                "AND last_checked_at_utc IS NOT NULL AND body_sha256 IS NULL AND due<=? "
                "AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url", (time.time(),)).fetchall()
            selected = [(key, url) for key, url in rows if cnyes_supported_native_alias_view(urlsplit(url))]
            self.db.executemany("UPDATE articles SET state='retry',due=0 WHERE id=?", ((key,) for key, _ in selected))
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'old_source_fingerprint': previous_fingerprint, 'new_source_fingerprint': source.data_fingerprint,
                'previous_outcome': 'article_attribution_not_verified', 'target_state': 'retry',
                'url_count': len(selected), 'observed_at_utc': utc_now(),
                'urls_sha256': hashlib.sha256('\n'.join(url for _, url in selected).encode()).hexdigest(),
                'attempts_errors_and_last_http_checks_preserved': True,
                'source_refusals_stored_heads_and_future_deadlines_reset': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count('cnyes', 'pinned_native_v15_empty_signature_rechecks', len(selected))

    def recheck_cnyes_native_v16_declarations(self, previous_fingerprint):
        """One pinned native parser/source-update recheck, never permission.

        Current public 5418903 proves the new list-marker comparison; 5463919
        now passes native identity without relaxing that gate. Retry eligible
        old negative declarations once, retaining failures, attempts, stored
        bodies, leases and all future source/circuit deadlines.
        """
        from downloader.news_fulltext_publishers import (
            CNYES_MOBILE_CANONICAL_V16_CAPTURE_FINGERPRINT, cnyes_supported_native_alias_view,
        )
        source = self.registry.sources.get('cnyes')
        if (not source or not source.allowed or previous_fingerprint != CNYES_MOBILE_CANONICAL_V16_CAPTURE_FINGERPRINT
                or source.data_fingerprint == previous_fingerprint):
            return
        marker = 'cnyes_native_v16_declaration_repair_v1:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        with self.db:
            rows = self.db.execute("SELECT id,url,state FROM articles INDEXED BY dispatch "
                "WHERE provider='cnyes' AND host IN ('m.cnyes.com','news.cnyes.com') "
                "AND state IN ('article_identity_not_verified','body_not_found') AND error_code=state "
                "AND last_checked_at_utc IS NOT NULL AND body_sha256 IS NULL AND due<=? "
                "AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url", (time.time(),)).fetchall()
            selected = [row for row in rows if cnyes_supported_native_alias_view(urlsplit(row['url']))]
            self.db.executemany("UPDATE articles SET state='retry',due=0 WHERE id=?", ((row['id'],) for row in selected))
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'old_source_fingerprint': previous_fingerprint, 'new_source_fingerprint': source.data_fingerprint,
                'previous_outcomes': ['article_identity_not_verified', 'body_not_found'], 'target_state': 'retry',
                'url_count': len(selected), 'observed_at_utc': utc_now(),
                'urls_sha256': hashlib.sha256('\n'.join(row['url'] for row in selected).encode()).hexdigest(),
                'attempts_errors_and_last_http_checks_preserved': True,
                'source_refusals_stored_heads_and_future_deadlines_reset': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count('cnyes', 'pinned_native_v16_declaration_rechecks', len(selected))

    def _activate_pristine_path_exclusions(self, host, source):
        """Admit locally excluded metadata when a reviewed path becomes eligible.

        Real source outcomes, clocks, leases and prior attempts are not reset.
        Finite sources retain their exact reviewed URL selection.
        """
        selected = frozenset(source.finite_article_urls)
        pattern = re.compile(source.article_path_pattern) if source.article_path_pattern else None
        rows = self.db.execute("SELECT id,url FROM articles WHERE host=? "
                               "AND state='unsupported_article_path' AND error_code='unsupported_article_path' "
                               "AND " + PRISTINE_METADATA_FIELDS_SQL, (host,)).fetchall()
        included = [(key,) for key, url in rows
                    if (not pattern or pattern.search(urlsplit(url).path))
                    and (not selected or url in selected)]
        self.db.executemany("UPDATE articles SET state='pending',error_code=NULL "
                            "WHERE id=? AND state='unsupported_article_path' "
                            "AND error_code='unsupported_article_path' AND "
                            + PRISTINE_METADATA_FIELDS_SQL, included)

    def migrate_readmo_pristine_namespace(self):
        """Reclassify this exact legacy host using the current ingress rule once.

        Older metadata predates the common path gate. Only never-requested,
        unleased rows are changed; no source result or retry is fabricated.
        """
        host = 'readmo.cmoney.tw'
        source = self.registry.match('https://' + host + '/')
        expected = r'^/(forum/article/[0-9]+|notes/note[.]aspx)'
        if (source is None or not source.allowed or source.provider != 'cmoney'
                or source.domains != ('cmoney.tw',) or source.article_path_pattern != expected):
            return
        marker = 'readmo_pristine_path_admission_v1'
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        with self.db:
            rows = self.db.execute("SELECT id,url FROM articles WHERE host=? AND provider=? "
                                   "AND state='pending' AND error_code IS NULL AND "
                                   + PRISTINE_METADATA_FIELDS_SQL, (host, source.provider)).fetchall()
            excluded = sorted((key, url) for key, url in rows
                              if not re.search(source.article_path_pattern, urlsplit(url).path))
            self.db.executemany("UPDATE articles SET state='unsupported_article_path', "
                                "error_code='unsupported_article_path' WHERE id=? AND state='pending' "
                                "AND error_code IS NULL AND " + PRISTINE_METADATA_FIELDS_SQL,
                                ((key,) for key, _ in excluded))
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 1, 'source_data_fingerprint': source.data_fingerprint,
                'host': host, 'excluded_heads': len(excluded),
                'urls_sha256': hashlib.sha256(''.join(url + '\n' for _, url in excluded).encode()).hexdigest(),
                'recorded_at_utc': utc_now(), 'source_requests': 0,
                'source_outcomes_or_stored_bodies_reset': False}, sort_keys=True)))
        self.metrics.count(source.provider, 'pristine_path_exclusions_migrated', len(excluded))

    def backfill_cmoney_note_detail_exclusions(self, *, limit=512, stop=None):
        """Reconcile legacy note-detail heads without consuming an HTTP attempt.

        New metadata already applies the same path gate. Old pending heads are
        visited in URL-index order in bounded, atomic slices after disk admission.
        Keep the cursor with the mutations so a restart never resets a source
        outcome, lease, accepted body, retry deadline or publication metadata.
        """
        if type(limit) is not int or not 1 <= limit <= 2048:
            raise ValueError('bounded_path_exclusion_slice_required')
        source = self.registry.match('https://www.cmoney.tw/notes/note-detail.aspx?nid=1')
        expected = r'^/(forum/article/[0-9]+|notes/note[.]aspx)'
        if (source is None or not source.allowed or not source.request_enabled
                or source.provider != 'cmoney' or source.domains != ('cmoney.tw',)
                or source.article_path_pattern != expected or source.acquisition_mode == 'finite'
                or source.finite_article_urls):
            return {'completed': True, 'classified': 0, 'publisher_requests': 0}
        if stop is not None and stop.is_set():
            return {'completed': False, 'classified': 0, 'publisher_requests': 0}

        prefixes = ('https://www.cmoney.tw/notes/note-detail.aspx?',
                    'http://www.cmoney.tw/notes/note-detail.aspx?')
        marker = 'cmoney_note_detail_pristine_path_v1:' + source.data_fingerprint
        initial = {'contract_version': 1, 'phase': 0, 'last_url': '', 'classified': 0}

        def valid(value):
            if (not isinstance(value, dict) or set(value) != set(initial)
                    or type(value['contract_version']) is not int or value['contract_version'] != 1
                    or type(value['phase']) is not int or not 0 <= value['phase'] <= len(prefixes)
                    or type(value['classified']) is not int or value['classified'] < 0
                    or not isinstance(value['last_url'], str) or len(value['last_url']) > 16384):
                return False
            if value['phase'] == len(prefixes):
                return not value['last_url']
            return not value['last_url'] or value['last_url'].startswith(prefixes[value['phase']])

        from downloader.news_fulltext_urls import _read_checkpoint
        with self.db:
            progress = _read_checkpoint(self, marker, initial, valid, manage_transaction=False)
            phase = progress['phase']
            if phase == len(prefixes):
                return {'completed': True, 'classified': 0, 'publisher_requests': 0}
            prefix = prefixes[phase]
            after = progress['last_url']
            operator = '>' if after else '>='
            # articles.url is UNIQUE in the canonical schema. Explicitly use
            # its range index rather than repeatedly scanning all pending rows.
            rows = self.db.execute(
                'SELECT id,url FROM articles INDEXED BY sqlite_autoindex_articles_2 '
                'WHERE url' + operator + '? AND url<? AND provider=? AND host=? '
                "AND state='pending' AND error_code IS NULL AND " + PRISTINE_METADATA_FIELDS_SQL
                + ' ORDER BY url LIMIT ?',
                (after or prefix, prefix + '\U0010ffff', source.provider, 'www.cmoney.tw', limit)).fetchall()
            if stop is not None and stop.is_set():
                return {'completed': False, 'classified': 0, 'publisher_requests': 0}
            changed = self.db.executemany(
                "UPDATE articles SET state='unsupported_article_path',error_code='unsupported_article_path' "
                "WHERE id=? AND state='pending' AND error_code IS NULL AND " + PRISTINE_METADATA_FIELDS_SQL,
                ((row['id'],) for row in rows)).rowcount
            next_phase = phase + 1 if len(rows) < limit else phase
            next_after = '' if next_phase != phase else rows[-1]['url']
            progress = {'contract_version': 1, 'phase': next_phase, 'last_url': next_after,
                        'classified': progress['classified'] + changed}
            self.db.execute('INSERT OR REPLACE INTO queue_settings VALUES (?,?)',
                            (marker, json.dumps(progress, sort_keys=True)))
        if changed:
            self.metrics.count('cmoney', 'pristine_note_detail_path_exclusions', changed)
        return {'completed': next_phase == len(prefixes), 'classified': changed, 'publisher_requests': 0}

    def _activate_authorized_metadata(self, host, source):
        """Apply the same namespace gate as new metadata, before dispatch.

        Enabling a provider must not temporarily turn its non-article links
        into missing-body work. Historical observations, stored heads, leases
        and failures are not pristine metadata and are never reclassified.
        Literal finite selections still grant no same-host bulk admission.
        The caller owns the policy-reconciliation transaction.
        """
        self._activate_pristine_path_exclusions(host, source)
        selection = source.finite_article_urls
        if not source.article_path_pattern:
            clause = (' AND url IN (' + ','.join('?' for _ in selection) + ')') if selection else ''
            self.db.execute("UPDATE articles SET state='pending',due=0,error_code=NULL "
                            "WHERE host=? AND state='awaiting_authorization'" + clause,
                            (host, *selection))
            return
        pattern = re.compile(source.article_path_pattern)
        selected = frozenset(selection)
        rows = self.db.execute("SELECT id,url FROM articles WHERE host=? AND state='awaiting_authorization'",
                               (host,)).fetchall()
        included, excluded = [], []
        for key, url in rows:
            if not pattern.search(urlsplit(url).path):
                excluded.append((key,))
            elif not selected or url in selected:
                included.append((key,))
        self.db.executemany("UPDATE articles SET state='pending',due=0,error_code=NULL WHERE id=?", included)
        # Keep every pre-existing capture/transport/failure fact. Only a
        # never-requested metadata head can get this local scope outcome.
        self.db.executemany("UPDATE articles SET state='unsupported_article_path',"
            "error_code='unsupported_article_path' WHERE id=? AND attempts=0 AND due=0 "
            "AND error_code IS NULL AND body_sha256 IS NULL AND coalesce(body_bytes,0)=0 "
            "AND parquet_path IS NULL AND captured_at_utc IS NULL AND last_checked_at_utc IS NULL "
            "AND authorization_fingerprint IS NULL AND etag IS NULL AND last_modified IS NULL "
            "AND validator_url IS NULL AND lease_owner IS NULL AND lease_until IS NULL", excluded)

    def reconcile_policy(self):
        self.migrate_cnyes_window_dispatch()
        self.migrate_readmo_pristine_namespace()
        # Policy/expiry is evaluated by the registry on every owner start.
        # Unchanged policy does not justify rescanning millions of URL rows.
        fingerprint = hashlib.sha256(json.dumps([
            (source.provider, source.allowed, source.domains, source.data_fingerprint)
            for source in self.registry.sources.values()
        ], sort_keys=True).encode()).hexdigest()
        previous = self.db.execute("SELECT value FROM queue_settings WHERE key='policy_fingerprint'").fetchone()
        prior_sources = dict(self.db.execute("SELECT key,value FROM queue_settings WHERE key LIKE 'source_capture_fingerprint:%'"))
        prior_allowed = dict(self.db.execute("SELECT key,value FROM queue_settings WHERE key LIKE 'source_capture_allowed:%'"))
        prior_parsers = dict(self.db.execute("SELECT key,value FROM queue_settings WHERE key LIKE 'source_parser_repair_fingerprint:%'"))
        parser_settings = []
        for provider, source in self.registry.sources.items():
            identity = parser_repair_identity(source)
            if identity is not None:
                key = 'source_parser_repair_fingerprint:' + provider
                value = json.dumps(identity, sort_keys=True)
                if prior_parsers.get(key) != value:
                    parser_settings.append((key, value))
        scheduling_only_changes = frozenset(
            provider for provider, source in self.registry.sources.items()
            if prior_sources.get('source_capture_fingerprint:' + provider) != source.data_fingerprint
            and not parser_repair_changed(source, prior_sources.get('source_capture_fingerprint:' + provider),
                                         prior_parsers.get('source_parser_repair_fingerprint:' + provider)))
        # Discovery migrations have separate versioned ABIs. Keep their
        # normal upgrade behavior, but do not treat scheduling/review-only
        # capture changes as a new XML/mixed-page parser to replay.
        self.recheck_rss_metadata_parser(skip_providers=scheduling_only_changes)
        self.recheck_cnyes_mobile_identity_views(prior_sources.get('source_capture_fingerprint:cnyes'))
        self.recheck_cnyes_mobile_body_declarations(prior_sources.get('source_capture_fingerprint:cnyes'))
        self.recheck_cnyes_native_v6_views(prior_sources.get('source_capture_fingerprint:cnyes'))
        self.recheck_cnyes_native_v7_titles(prior_sources.get('source_capture_fingerprint:cnyes'))
        self.recheck_cnyes_native_empty_signature(prior_sources.get('source_capture_fingerprint:cnyes'))
        self.recheck_cnyes_native_v16_declarations(prior_sources.get('source_capture_fingerprint:cnyes'))
        self.recheck_changed_cnyes_parser(prior_sources.get('source_capture_fingerprint:cnyes'),
                                         prior_parsers.get('source_parser_repair_fingerprint:cnyes'))
        self.recheck_ftnn_release_clocks(prior_sources.get('source_capture_fingerprint:ftnn'))
        self.recheck_ftnn_native_titles(prior_sources.get('source_capture_fingerprint:ftnn'))
        self.recheck_ftnn_native_layout(prior_sources.get('source_capture_fingerprint:ftnn'))
        self.recheck_ftv_native_parser(prior_sources.get('source_capture_fingerprint:ftvnews'))
        self.recheck_tvbs_native_credits_and_clocks(prior_sources.get('source_capture_fingerprint:tvbs'))
        self.recheck_tvbs_native_v3(prior_sources.get('source_capture_fingerprint:tvbs'))
        self.recheck_tvbs_native_music(prior_sources.get('source_capture_fingerprint:tvbs'))
        self.recheck_ettoday_independent_release_revision_clocks(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_literal_json_values(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_verified_native_bodies(prior_sources)
        self.recheck_mitrade_reviewed_profile_scope(prior_sources.get('source_capture_fingerprint:mitrade'))
        for provider in _NATIVE_TEXT_REPAIR_SPECS:
            self.recheck_native_text_parser(provider, prior_sources.get('source_capture_fingerprint:' + provider))
        self.recheck_pocket_article_request_routes(prior_sources.get('source_capture_fingerprint:pocket'))
        self.recheck_ettoday_social_headlines(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_break_credits(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_static_imgur(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_static_threads(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_caption_credit_only(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_two_threads(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_split_reporter(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_instagram_preview(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_finance_query(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_source_redirects(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_author_url_comment(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_static_twitter_quote(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_static_facebook_video(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_reporter_subset(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_3c_channel(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_native_channel(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_house_paths(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_ettoday_house_native(prior_sources.get('source_capture_fingerprint:ettoday'))
        self.recheck_changed_feed_parser(prior_sources, prior_parsers)
        self.recheck_taiwanhot_native_views(prior_sources.get('source_capture_fingerprint:taiwanhot'),
                                          prior_parsers.get('source_parser_repair_fingerprint:taiwanhot'))
        self.recheck_taiwanhot_route_metadata(prior_sources.get('source_capture_fingerprint:taiwanhot'),
                                            prior_parsers.get('source_parser_repair_fingerprint:taiwanhot'))
        self.recheck_restricted_bulk_pages(skip_providers=scheduling_only_changes)
        self.recheck_max_native_clocks(prior_sources.get('source_capture_fingerprint:maxfinanciallife'))
        if previous and previous[0] == fingerprint:
            if parser_settings:
                with self.db:
                    self.db.executemany('INSERT OR REPLACE INTO queue_settings VALUES (?,?)', parser_settings)
            if any(prior_sources.get("source_capture_fingerprint:" + p) != s.data_fingerprint
                   or prior_allowed.get("source_capture_allowed:" + p) != str(int(s.allowed))
                   for p, s in self.registry.sources.items()):
                with self.db:
                    self.db.executemany("INSERT OR REPLACE INTO queue_settings VALUES (?,?)",
                                        (("source_capture_fingerprint:" + p, s.data_fingerprint) for p, s in self.registry.sources.items()))
                    self.db.executemany("INSERT OR REPLACE INTO queue_settings VALUES (?,?)",
                                        (("source_capture_allowed:" + p, str(int(s.allowed))) for p, s in self.registry.sources.items()))
            self.migrate_parser_repair_lanes()
            self.migrate_unknown_cnyes_body_rechecks()
            self.migrate_unknown_cnyes_identity_rechecks()
            self.migrate_cnyes_retained_validation_rechecks()
            return
        hosts = self.db.execute("SELECT host,provider FROM hosts").fetchall()
        with self.metrics.measure("policy_reconciliation"), self.db:
            for host, provider in hosts:
                source = self.registry.match("https://" + host + "/")
                capture_changed = bool(source and prior_sources.get("source_capture_fingerprint:" + source.provider) != source.data_fingerprint)
                parser_changed = bool(source and parser_repair_changed(
                    source, prior_sources.get('source_capture_fingerprint:' + source.provider),
                    prior_parsers.get('source_parser_repair_fingerprint:' + source.provider)))
                target = source.provider if source else "unregistered:" + host
                # The outer-chart comparison changes the capture ABI but not
                # namespace admission, rights, scheduling or parser retry
                # policy. Its reconstructed predecessor pins every other
                # setting, so avoid a full host admission scan on that exact
                # upgrade. A changed authorization/scope still takes the
                # normal reconciliation path.
                chart_only_upgrade = bool(source and source.provider == 'cnyes'
                    and prior_sources.get('source_capture_fingerprint:cnyes')
                        == source.parser_repair_prior_capture_fingerprint
                    and not parser_changed
                    and prior_allowed.get('source_capture_allowed:cnyes') == str(int(source.allowed)))
                cmnews_clock_basis_only_upgrade = bool(source and source.provider == 'cmnews'
                    and source.embedded_article_layout == 'cmnews_visible_article_v1'
                    and prior_sources.get('source_capture_fingerprint:cmnews') in source.parser_repair_capture_history
                    and not parser_changed
                    and prior_allowed.get('source_capture_allowed:cmnews') == str(int(source.allowed)))
                if provider == target and (chart_only_upgrade or cmnews_clock_basis_only_upgrade):
                    continue
                if (provider == target and source and not capture_changed
                        and prior_allowed.get("source_capture_allowed:" + source.provider) == str(int(source.allowed))):
                    continue  # A different provider's configuration is not a frontier change here.
                if provider != target:
                    self.db.execute("UPDATE articles SET provider=? WHERE host=?", (target, host))
                    self.db.execute("UPDATE hosts SET provider=? WHERE host=?", (target, host))
                if source and source.allowed:
                    if source.finite_article_urls:
                        # A literal reviewed selection is not permission to
                        # activate all the same-host metadata or old failures.
                        self._activate_authorized_metadata(host, source)
                        continue
                    self.db.execute("UPDATE articles SET metadata_order_day=substr(metadata_date_raw,1,10) WHERE host=? "
                                    "AND metadata_order_day IS NULL AND metadata_date_raw LIKE '____-__-__%'", (host,))
                    if not ((source.provider == 'stockfeel'
                            and source.embedded_article_layout in {'stockfeel_visible_original_v2', 'stockfeel_visible_original_v3', 'stockfeel_visible_original_v4', 'stockfeel_visible_original_v5', 'stockfeel_visible_original_v6', 'stockfeel_visible_original_v7'})
                            or (source.provider == 'taiwannews'
                                and source.embedded_article_layout in {'taiwannews_completed_public_original_v2', 'taiwannews_completed_public_original_v3'})
                            or (source.provider == 'managertoday'
                                and source.embedded_article_layout in {'manager_public_written_article_v2', 'manager_public_written_article_v3', 'manager_public_written_article_v4', 'manager_public_written_article_v5'})
                            or (source.provider == 'gnn' and source.embedded_article_layout in {'gnn_native_credited_article_v2', 'gnn_native_written_article_v3', 'gnn_native_legacy_article_v4'})):
                        # Role separation grants no new access/authorization.
                        # Only an explicitly witnessed missing-head repair may
                        # enter the shared mailbox, never every old failure.
                        self._activate_authorized_metadata(host, source)
                    if (parser_changed and source.provider not in {'cnyes', 'moneyweekly'}
                            and not (source.provider == 'managertoday'
                                and source.embedded_article_layout in {'manager_public_written_article_v2', 'manager_public_written_article_v3', 'manager_public_written_article_v4', 'manager_public_written_article_v5'})
                            # Moneyweekly short-prose repairs use the explicit
                            # missing-head mailbox and reviewed retained original.
                            # A new byline/parser must not reset unrelated failed
                            # heads, attempts, deadlines or stored observations.
                            # Static/native body revisions grant no bulk
                            # reset of historical failure/permission state.
                            and not (source.provider == 'taiwannews'
                                     and source.embedded_article_layout in {'taiwannews_completed_public_original_v2', 'taiwannews_completed_public_original_v3'})
                            and not (source.provider == 'stockfeel'
                                     and source.embedded_article_layout in {'stockfeel_visible_original_v2', 'stockfeel_visible_original_v3', 'stockfeel_visible_original_v4', 'stockfeel_visible_original_v5', 'stockfeel_visible_original_v6', 'stockfeel_visible_original_v7'})
                            and not ftnn_clock_only_parser_repair(source, prior_sources.get('source_capture_fingerprint:ftnn'))
                            and not (source.provider == 'ftnn'
                                     and source.embedded_article_layout in {'ftnn_visible_article_v2', 'ftnn_visible_article_v3', 'ftnn_visible_article_v4', 'ftnn_visible_article_v5', 'ftnn_visible_article_v6'})
                            and not tvbs_native_v2_parser_repair(source, prior_sources.get('source_capture_fingerprint:tvbs'))
                            and not (source.provider == 'tvbs' and source.embedded_article_layout in {'tvbs_visible_article_v3', 'tvbs_visible_article_v4'})
                            and not (source.provider == 'ftvnews' and source.embedded_article_layout in {'ftv_visible_article_v2', 'ftv_visible_article_v3', 'ftv_visible_article_v4', 'ftv_visible_article_v5', 'ftv_visible_article_v6', 'ftv_visible_article_v7'})
                            and not ettoday_clock_only_parser_repair(source, prior_sources.get('source_capture_fingerprint:ettoday'))
                            and not ettoday_literal_value_parser_repair(source, prior_sources.get('source_capture_fingerprint:ettoday'))
                            and not native_body_only_layout(source)
                            and not (source.provider == 'gvm'
                                     and source.embedded_article_layout in {'gvm_public_native_article_v2', 'gvm_public_native_article_v3', 'gvm_public_native_article_v4', 'gvm_public_native_article_v5', 'gvm_public_native_article_v6', 'gvm_public_native_article_v7', 'gvm_public_native_article_v8', 'gvm_public_native_article_v9', 'gvm_public_native_article_v10', 'gvm_public_native_article_v11'})
                            and not (source.provider == 'knews'
                                     and source.embedded_article_layout in {'knews_public_native_article_v2', 'knews_public_native_article_v3', 'knews_public_native_article_v4', 'knews_public_native_article_v5', 'knews_public_native_article_v6', 'knews_public_native_article_v7', 'knews_public_native_article_v8', 'knews_public_native_article_v9', 'knews_public_native_article_v10'})
                            and not (source.provider in _NATIVE_TEXT_REPAIR_SPECS
                                     and source.embedded_article_layout in _NATIVE_TEXT_REPAIR_SPECS[source.provider][0])
                            and not (source.provider == 'pocket'
                                     and source.embedded_article_layout in {'pocket_visible_article_v10', 'pocket_visible_article_v11', 'pocket_visible_article_v12'})
                            and not (source.provider == 'maxfinanciallife'
                                     and MAX_LAYOUT_VERSIONS.get(source.embedded_article_layout, 0) >= 2)
                            and not (source.provider == 'ettoday'
                                     and ETTODAY_LAYOUT_VERSIONS.get(source.embedded_article_layout, 0) >= 7)
                            and not (source.provider == 'taiwanhot'
                                     and source.embedded_article_layout == 'taiwanhot_visible_article_v3')):
                        # Retry parser failures only after a parser repair,
                        # not changed scheduling/review prose. Access and the
                        # complete capture contract are evaluated separately.
                        # TWH v3's pinned migration above owns its observation
                        # cohort; the generic reset would erase leased/head
                        # failures and their attempts/deadlines afterwards.
                        self.db.execute("UPDATE articles SET state='pending',due=0,attempts=0 "
                                        "WHERE host=? AND state IN ('body_not_found','article_attribution_not_verified',"
                                        "'article_title_not_verified')", (host,))
                    if parser_changed and source.provider == 'nownews' and source.embedded_article_layout == 'nownews_visible_article_v1':
                        from downloader.news_fulltext_public_originals import NOWNEWS_V1_CAPTURE_FINGERPRINT
                        if prior_sources.get('source_capture_fingerprint:nownews') == NOWNEWS_V1_CAPTURE_FINGERPRINT:
                            # Only this pinned parser concatenated the current
                            # publication and revision labels. Preserve prior
                            # error codes as evidence; no source denial, clock
                            # from another provider or stored head is reset.
                            failures = self.db.execute("SELECT id,url FROM articles WHERE host=? AND state='invalid_bulk_publication_clock' "
                                                       "AND body_sha256 IS NULL ORDER BY url", (host,)).fetchall()
                            self.db.executemany("UPDATE articles SET state='pending',due=0,attempts=0 WHERE id=?",
                                                ((key,) for key, _ in failures))
                            self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES (?,?)", (
                                'nownews_v1_published_updated_clock_repair', json.dumps({
                                    'old_source_fingerprint': NOWNEWS_V1_CAPTURE_FINGERPRINT,
                                    'new_source_fingerprint': source.data_fingerprint,
                                    'previous_outcome': 'invalid_bulk_publication_clock', 'url_count': len(failures),
                                    'urls_sha256': hashlib.sha256('\n'.join(url for _, url in failures).encode()).hexdigest(),
                                    'observed_at_utc': utc_now(), 'source_refusals_or_stored_heads_reset': False}, sort_keys=True)))
                            self.metrics.count(source.provider, 'pinned_v1_published_updated_clock_rechecked', len(failures))
                    if parser_changed and source.provider == "cnews" and source.embedded_article_layout == "cnews_visible_article_v1":
                        from downloader.news_fulltext_cnews_cmmedia import (
                            CNEWS_V1_SCOPE_CLASSIFICATION_FINGERPRINT,
                            CNEWS_V2_CREDIT_CLASSIFICATION_FINGERPRINT,
                            CNEWS_V2_REVIEWED_ORIGINAL_URL_SHA256,
                        )
                        if prior_sources.get("source_capture_fingerprint:cnews") == CNEWS_V1_SCOPE_CLASSIFICATION_FINGERPRINT:
                            # The pinned v1 parser emitted this outcome for a
                            # header/body attribution mismatch, including the
                            # verified editorial-account originals. Re-evaluate
                            # that exact version once, preserving its evidence;
                            # do not reset any refusal, paywall, absence, stored
                            # head or another version/provider's rights result.
                            failures = self.db.execute("SELECT id,url FROM articles WHERE host=? AND state='article_rights_or_scope_excluded'", (host,)).fetchall()
                            self.db.executemany("UPDATE articles SET state='pending',due=0,attempts=0 WHERE id=?", ((key,) for key, _ in failures))
                            self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES (?,?)", (
                                "cnews_editorial_byline_v2_repair", json.dumps({
                                    "old_source_fingerprint": CNEWS_V1_SCOPE_CLASSIFICATION_FINGERPRINT,
                                    "new_source_fingerprint": source.data_fingerprint,
                                    "previous_outcome": "article_rights_or_scope_excluded",
                                    "url_count": len(failures),
                                    "urls_sha256": hashlib.sha256("\n".join(sorted(url for _, url in failures)).encode()).hexdigest(),
                                    "observed_at_utc": utc_now(),
                                    "source_refusals_or_stored_heads_reset": False}, sort_keys=True)))
                            self.metrics.count(source.provider, "pinned_v1_byline_outcomes_rechecked", len(failures))
                        elif prior_sources.get("source_capture_fingerprint:cnews") == CNEWS_V2_CREDIT_CLASSIFICATION_FINGERPRINT:
                            # Three live-reviewed originals only: legacy credit
                            # formats were misclassified by this pinned parser.
                            # Preserve every other scope failure and all paid,
                            # refused, absent or already stored article states.
                            failures = [(key, url) for key, url in self.db.execute(
                                "SELECT id,url FROM articles WHERE host=? AND state='article_rights_or_scope_excluded'", (host,))
                                if hashlib.sha256(url.encode()).hexdigest() in CNEWS_V2_REVIEWED_ORIGINAL_URL_SHA256]
                            self.db.executemany("UPDATE articles SET state='pending',due=0,attempts=0 WHERE id=?", ((key,) for key, _ in failures))
                            self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES (?,?)", (
                                "cnews_original_credit_v3_repair", json.dumps({
                                    "old_source_fingerprint": CNEWS_V2_CREDIT_CLASSIFICATION_FINGERPRINT,
                                    "new_source_fingerprint": source.data_fingerprint,
                                    "previous_outcome": "article_rights_or_scope_excluded",
                                    "url_count": len(failures),
                                    "urls_sha256": hashlib.sha256("\n".join(sorted(url for _, url in failures)).encode()).hexdigest(),
                                    "observed_at_utc": utc_now(),
                                    "source_refusals_or_stored_heads_reset": False}, sort_keys=True)))
                            self.metrics.count(source.provider, "pinned_v2_original_credit_outcomes_rechecked", len(failures))
                    if parser_changed and source.embedded_article_layout == "einfo_next_post_v1":
                        # v2 verifies the old source's explicit reporter role
                        # and matching visible names. Do not retry exclusions,
                        # missing CC markers, paywalls or outside writers.
                        self.db.execute("UPDATE articles SET state='pending',due=0,attempts=0 "
                                        "WHERE host=? AND state='article_rights_not_verified'", (host,))
                    if parser_changed and source.provider == "fed_board" and source.pdf_path_pattern:
                        # Independently verified PDF Accept negotiation fixes
                        # only this representation-specific 406. Preserve the
                        # old outcome as error_code until acceptance; source
                        # access denials/paywalls are never reclassified.
                        failures = self.db.execute("SELECT id,url FROM articles WHERE host=? AND state IN ('http_406','response_too_large')", (host,)).fetchall()
                        for key, url in failures:
                            if re.fullmatch(source.pdf_path_pattern, urlsplit(url).path):
                                self.db.execute("UPDATE articles SET state='pending',due=0,attempts=0 WHERE id=?", (key,))
                    if (parser_changed and source.provider != 'moneyweekly'
                            and (source.provider == 'inside' or source.source_not_found_paths or source.allow_short_configured_body)
                            and not (source.provider == 'taiwanhot'
                                     and source.embedded_article_layout == 'taiwanhot_visible_article_v3')):
                        # Reviewed namespace/soft-404 and exact short-body
                        # parser repairs only, not a source-error reset.
                        # Preserve all source refusals, paywalls, missing URLs
                        # and their cooldowns; no wholesale failure replay.
                        repaired_states = ['unsupported_article_path', 'redirect_not_article']
                        if source.allow_short_configured_body:
                            repaired_states.append('body_not_found')
                        failures = self.db.execute("SELECT id,url FROM articles WHERE host=? AND state IN ("
                                                   + ','.join('?' for _ in repaired_states) + ')', (host, *repaired_states)).fetchall()
                        for key, url in failures:
                            if source.article_path_pattern and re.search(source.article_path_pattern, urlsplit(url).path):
                                self.db.execute("UPDATE articles SET state='pending',due=0,attempts=0 WHERE id=?", (key,))
                    if parser_changed and source.provider == "cnyes" and source.cnyes_apis:
                        # Policy changes repair only these verified parser/path
                        # outcomes, never source denials, rights or paywalls.
                        failures = self.db.execute("SELECT id,url,state,body_sha256 FROM articles WHERE host=? AND state IN "
                                                   "('unsupported_article_path','body_not_found','article_attribution_not_verified')", (host,)).fetchall()
                        for key, url, state, body_sha256 in failures:
                            # The bounded unknown-body migration owns ongoing
                            # reviewed native routes. A parser rollout must not
                            # reset their original due/attempt/error/lease before
                            # that migration can record and preserve evidence.
                            if state == 'body_not_found' and (body_sha256 is not None
                                    or self.unknown_cnyes_body_recheck_allowed(
                                        source, {'provider': 'cnyes', 'url': url, 'body_sha256': None})):
                                # Saved validation failures have their own
                                # bounded migration. Incomplete saved heads
                                # must not get an unfenced attempts/due reset.
                                continue
                            if state == "article_attribution_not_verified" and (host not in {"news.cnyes.com", "m.cnyes.com"}
                                    or not re.fullmatch(r"/news/print/[0-9]+", urlsplit(url).path)):
                                continue
                            if re.search(source.article_path_pattern, urlsplit(url).path):
                                self.db.execute("UPDATE articles SET state='pending',due=0,attempts=0 WHERE id=?", (key,))
                                self.metrics.count(source.provider, "policy_requeued_" + state)
                else:
                    self.db.execute("UPDATE articles SET state='awaiting_authorization' "
                                    "WHERE host=? AND state IN ('pending','retry','retry_cooldown','inflight')", (host,))
            cnyes_source = self.registry.sources.get('cnyes')
            if (cnyes_source and cnyes_source.allowed
                    and (prior_sources.get('source_capture_fingerprint:cnyes') != cnyes_source.data_fingerprint
                         or prior_allowed.get('source_capture_allowed:cnyes') != '1')):
                # A formerly excluded candidate can become eligible when the
                # source contract changes without changing its article head.
                # Revisit only the bounded AMP scan; authorization is checked
                # afresh by its existing admission function.
                from downloader.news_fulltext_cnyes_work import AMP_CURSOR
                self.db.execute('DELETE FROM queue_settings WHERE key=?', (AMP_CURSOR,))
            self.db.execute("INSERT OR REPLACE INTO queue_settings VALUES ('policy_fingerprint',?)", (fingerprint,))
            self.db.executemany("INSERT OR REPLACE INTO queue_settings VALUES (?,?)",
                                (("source_capture_fingerprint:" + p, s.data_fingerprint) for p, s in self.registry.sources.items()))
            self.db.executemany("INSERT OR REPLACE INTO queue_settings VALUES (?,?)",
                                (("source_capture_allowed:" + p, str(int(s.allowed))) for p, s in self.registry.sources.items()))
            self.db.executemany('INSERT OR REPLACE INTO queue_settings VALUES (?,?)', parser_settings)
        self.migrate_parser_repair_lanes()
        self.migrate_unknown_cnyes_body_rechecks()
        self.migrate_unknown_cnyes_identity_rechecks()
        self.migrate_cnyes_retained_validation_rechecks()

    def recheck_max_native_clocks(self, previous_capture):
        source = self.registry.sources.get('maxfinanciallife')
        if not max_native_clock_parser_repair(source, previous_capture):
            return
        version = source.embedded_article_layout.rsplit('_v', 1)[1]
        marker = 'max_native_clock_parser_repair:v' + version + ':' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        with self.db:
            rows = self.db.execute("SELECT id,url,attempts,due,error_code,last_checked_at_utc FROM articles "
                "INDEXED BY dispatch WHERE provider=? AND state='article_identity_not_verified' "
                "AND body_sha256 IS NULL AND due<=? AND lease_owner IS NULL AND lease_until IS NULL",
                (source.provider, time.time())).fetchall()
            deferred = []
            if version in {'7', '8'}:
                from downloader.news_fulltext_max import MAX_V7_DEFERRED_EMBED_PATHS
                deferred = [row for row in rows if urlsplit(row['url']).path in MAX_V7_DEFERRED_EMBED_PATHS]
                rows = [row for row in rows if urlsplit(row['url']).path not in MAX_V7_DEFERRED_EMBED_PATHS]
            self.db.executemany("UPDATE articles SET state='retry' WHERE id=?", ((row['id'],) for row in rows))
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'old_source_fingerprint': previous_capture, 'new_source_fingerprint': source.data_fingerprint,
                'source_observation': ('exact native connection hints and non-executed chart/video reference metadata; no external payload fetched or inferred as article prose'
                    if version == '9' else 'native HTML5 header is article introduction prose below the verified body container; external embed heads remain excluded from this retry'
                    if version == '8' else 'reviewed exact native presentation sheets and literal same-graph title variants; observed unimplemented embed heads excluded from this retry'
                    if version == '7' else 'two exact reviewed native presentation CSS sheets are not article prose; source numbers tables and all original clocks remain unchanged'
                    if version == '6' else 'native unchanged post repeats published clock in hidden header template; actual visible publication and equal schema revision remain authoritative'
                    if version == '5' else 'native post omits head revision tag; equal source schema clocks and hidden theme update retained separately'
                    if version in {'3', '4'} else 'native unmodified post omits visible revision label'),
                'previous_outcome': 'article_identity_not_verified', 'target_state': 'retry',
                'url_count': len(rows), 'observed_at_utc': utc_now(),
                **({'known_unimplemented_embed_heads_deferred': len(deferred),
                    'deferred_urls_sha256': hashlib.sha256('\n'.join(row['url'] for row in deferred).encode()).hexdigest()}
                   if version in {'7', '8'} else {}),
                'urls_sha256': hashlib.sha256('\n'.join(row['url'] for row in rows).encode()).hexdigest(),
                'attempts_errors_due_and_last_http_checks_preserved': True,
                'source_refusals_stored_heads_future_deadlines_and_budgets_reset': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_clock_v' + version + '_parser_rechecks', len(rows))

    def recheck_ftnn_release_clocks(self, previous_capture):
        """One retry of exact old native clock failures; never erase evidence.

        Only unleased, genuinely missing terminal clock failures from the
        unchanged prior source/scope enter the existing retry lane. Attempts,
        due, validators, original errors/observation clocks and all healthy or
        unrelated failures remain intact. The durable marker prevents loops
        after restart, and an unresolved source mismatch becomes terminal again.
        """
        source = self.registry.sources.get('ftnn')
        if not ftnn_clock_only_parser_repair(source, previous_capture):
            return
        self._recheck_native_release_revision_clocks(source, previous_capture,
            'ftnn_native_release_revision_recheck_v1:',
            lambda url: bool(re.fullmatch(r'https://www[.]ftnn[.]com[.]tw/news/[1-9][0-9]*', url)))

    def recheck_ftnn_native_titles(self, previous_capture):
        """One normal retry of missing identities, never old credit failures.

        Native trailing whitespace explains an identity cohort, not every
        identity failure. An inspected photo-first credit still failed source
        scope checks; no signature failure is reopened on that evidence.
        Saved bodies, leases, rights/refusals, attempts, due and original
        error/observation clocks stay intact. Acceptance still owns proof.
        """
        source = self.registry.sources.get('ftnn')
        if not ftnn_native_v2_parser_repair(source, previous_capture):
            return
        marker = 'ftnn_native_title_recheck_v2:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        repaired = []
        with self.db:
            rows = self.db.execute(
                'SELECT id,url,state,error_code,attempts,due,last_checked_at_utc FROM articles '
                "WHERE provider='ftnn' AND state='article_identity_not_verified' "
                'AND state=error_code AND body_sha256 IS NULL AND parquet_path IS NULL '
                'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL '
                'ORDER BY url').fetchall()
            for row in rows:
                if not re.fullmatch(r'https://www[.]ftnn[.]com[.]tw/news/[1-9][0-9]*', row['url']):
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > time.time() + 2:
                        continue
                except (TypeError, ValueError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ftnn_identity_changed_during_title_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 1, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'saved_heads_leases_refusals_clock_and_other_signature_cohorts_changed': False,
                'all_failures_assumed_repairable': False, 'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_title_rechecks_v2', len(repaired))

    def recheck_ftnn_native_layout(self, previous_capture):
        """Reopen only a version's proved residuals, not accepted older cohorts.

        A full prior capture pin, exact URL/error pair, observed aware clock,
        missing head and no lease are required. Preserve every field except
        state and save the original evidence once; never assume acceptance.
        """
        source = self.registry.sources.get('ftnn')
        if ftnn_native_v3_parser_repair(source, previous_capture):
            version, cohort = 3, FTNN_NATIVE_V3_REPAIR_COHORT
        elif ftnn_native_v4_parser_repair(source, previous_capture):
            version, cohort = 4, FTNN_NATIVE_V4_REPAIR_COHORT
        elif ftnn_native_v5_parser_repair(source, previous_capture):
            version, cohort = 5, FTNN_NATIVE_V5_REPAIR_COHORT
        elif ftnn_native_v6_parser_repair(source, previous_capture):
            version, cohort = 6, FTNN_NATIVE_V6_REPAIR_COHORT
        else:
            return
        marker = f'ftnn_native_layout_recheck_v{version}:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        repaired = []
        placeholders = ','.join('?' for _ in cohort)
        with self.db:
            rows = self.db.execute(
                'SELECT id,url,state,error_code,attempts,due,last_checked_at_utc FROM articles '
                "WHERE provider='ftnn' AND url IN (" + placeholders + ') '
                "AND state IN ('article_identity_not_verified','article_attribution_not_verified','body_not_found') "
                'AND state=error_code AND body_sha256 IS NULL AND parquet_path IS NULL '
                'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL '
                'ORDER BY url', tuple(cohort)).fetchall()
            for row in rows:
                if row['error_code'] != cohort[row['url']]:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > time.time() + 2:
                        continue
                except (TypeError, ValueError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ftnn_residual_changed_during_native_layout_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 1, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'saved_heads_leases_refusals_and_other_failure_cohorts_changed': False,
                'all_failures_assumed_repairable': False, 'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, f'native_layout_rechecks_v{version}', len(repaired))

    def recheck_pocket_article_request_routes(self, previous_capture):
        """Once-only witnessed route/body repair, not an authority reset.

        Retain attempts, due dates, clocks, failures and all completed bodies.
        Only the finite observed, previously unsaved source-ID requests may
        re-enter normal dispatch. Aliases of local originals stay lower-priority
        unresolved URLs; no metadata observation is itself body acceptance.
        """
        source = self.registry.sources.get('pocket')
        if (not source or not source.allowed
                or source.embedded_article_layout not in {'pocket_visible_article_v10', 'pocket_visible_article_v11', 'pocket_visible_article_v12'}
                or source.data_fingerprint != source.parser_repair_capture_fingerprint
                or not isinstance(previous_capture, str) or not re.fullmatch(r'[0-9a-f]{64}', previous_capture)
                or previous_capture != source.parser_repair_prior_capture_fingerprint
                or previous_capture == source.data_fingerprint):
            return
        from downloader.news_fulltext_pocket import (
            POCKET_V10_NEW_ARTICLE_REQUESTS, POCKET_V11_NEW_ARTICLE_REQUESTS,
            POCKET_V12_NEW_BODY_REQUESTS, pocket_article_id,
        )
        version = int(source.embedded_article_layout.rsplit('_v', 1)[1])
        urls = {10: POCKET_V10_NEW_ARTICLE_REQUESTS, 11: POCKET_V11_NEW_ARTICLE_REQUESTS,
                12: POCKET_V12_NEW_BODY_REQUESTS}[version]
        kind = {10: 'numeric', 11: 'literal_opaque', 12: 'native_linked_figure_clock'}[version]
        marker = f'pocket_{kind}_request_recheck_v{version}:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        repaired, now = [], time.time()
        with self.db:
            saved_ids = {pocket_article_id(row['validator_url'] or row['url'], requested=True,
                                          adapter_contract_version=version)
                         for row in self.db.execute('SELECT url,validator_url FROM articles '
                             "WHERE provider='pocket' AND body_sha256 IS NOT NULL")}
            for url in urls:
                identity = pocket_article_id(url, requested=True, adapter_contract_version=version)
                if identity is None or identity in saved_ids:
                    continue
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE provider='pocket' AND host='www.pocket.tw' AND url=? "
                    "AND error_code=state AND attempts>0 AND due<=? "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND lease_owner IS NULL '
                    'AND lease_until IS NULL AND last_checked_at_utc IS NOT NULL', (url, now)).fetchone()
                if row is None:
                    continue
                allowed_errors = (('article_identity_not_verified',) if url in POCKET_V12_NEW_BODY_REQUESTS[:2]
                    else ('unsupported_article_path', 'invalid_bulk_publication_clock')) if version == 12 else ('unsupported_article_path',)
                if row['state'] not in allowed_errors:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.utcoffset() is None or observed.timestamp() > now + 2:
                        continue
                except (TypeError, ValueError, OverflowError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('pocket_article_request_head_changed_during_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': version, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': ('per_exact_URL_native_body_or_clock_failure' if version == 12
                    else 'unsupported_article_path'), 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'reviewed_numeric_request_scope_not_a_body_parser_retry': version == 10,
                'reviewed_literal_opaque_scope_not_a_numeric_alias': version == 11,
                'reviewed_exact_original_linked_figure_and_calendar_only': version == 12,
                'already_saved_article_ID_aliases_requeued': False,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, f'{kind}_request_rechecks_v{version}', len(repaired))

    def recheck_native_text_parser(self, provider, previous_capture):
        """Retry the source's declared missing native predecessor failures once.

        Accepted bodies, leases, access refusals, unreviewed routes, attempts,
        deadlines and original failure/observation evidence remain untouched.
        A normal canonical fetch must still establish and commit the body.
        """
        source = self.registry.sources.get(provider)
        if not native_text_parser_repair(source, previous_capture):
            return
        if provider == 'contentplatform' and source.embedded_article_layout == 'contentplatform_native_article_v3':
            # Its exact retained h3 witness is materialized locally. Other
            # identity failures have different, still-unproved header/body
            # causes; a parser upgrade must not re-fetch that whole cohort.
            # Keep them for explicit reviewed work, without changing deadlines.
            return
        if (provider == 'bastillepost' and BASTILLE_LAYOUT_VERSIONS.get(source.embedded_article_layout, 0) >= 3
                and BASTILLE_LAYOUT_VERSIONS[source.embedded_article_layout] != 4):
            # These repairs select only the reviewed unfinished cohort via the
            # EXISTING reviewed-repair mailbox. Do not retry the known double
            # container/unretained shape or erase attempts through a generic
            # parser reset. New ordinary incremental articles use the current ABI.
            return
        if provider == 'contentplatform':
            from downloader.news_fulltext_contentplatform import contentplatform_article_id as article_id
        elif provider == 'pocket':
            from downloader.news_fulltext_pocket import pocket_article_id as article_id
        elif provider == 'pinview':
            from downloader.news_fulltext_pinview import pinview_article_id as article_id
        elif provider == 'peoplemedia':
            from downloader.news_fulltext_peoplemedia import peoplemedia_v2_repair_article_id, peoplemedia_v3_repair_article_id
            article_id = (peoplemedia_v3_repair_article_id if source.embedded_article_layout == 'peoplemedia_visible_article_v3'
                          else peoplemedia_v2_repair_article_id)
        elif provider == 'mitrade':
            from downloader.news_fulltext_mitrade import mitrade_article_id as article_id
        elif provider == 'idn':
            from downloader.news_fulltext_idn import idn_article_id as article_id
        elif provider == 'videoland':
            from downloader.news_fulltext_videoland import videoland_article_id as article_id
        elif provider == 'bastillepost':
            from downloader.news_fulltext_bastillepost import bastillepost_article_id
            bastille_version = BASTILLE_LAYOUT_VERSIONS[source.embedded_article_layout]
            def article_id(url, requested=False):
                if bastille_version == 4 and bastillepost_article_id(
                        url, requested=requested, adapter_contract_version=3) is not None:
                    return None  # v4 automatic repair is only newly recognized literal query views.
                return bastillepost_article_id(url, requested=requested, adapter_contract_version=bastille_version)
        else:
            from downloader.news_fulltext_watchmedia import watchmedia_article_id as article_id
        errors = _NATIVE_TEXT_REPAIR_SPECS[provider][1]
        if provider == 'idn' and source.embedded_article_layout == 'idn_visible_article_v3':
            errors = ('article_attribution_not_verified',)
        elif provider == 'bastillepost' and source.embedded_article_layout == 'bastillepost_visible_article_v4':
            # Short prose uses the explicit reviewed mailbox. Only a due,
            # empty newly recognized literal category URL retries at cutover.
            errors = ('unsupported_article_path',)
        elif provider == 'videoland' and source.embedded_article_layout == 'videoland_visible_article_v3':
            errors = ('body_not_found',)
        elif provider == 'videoland' and source.embedded_article_layout == 'videoland_visible_article_v4':
            errors = ('article_identity_not_verified',)
        elif provider == 'pocket' and source.embedded_article_layout == 'pocket_visible_article_v3':
            # The witnessed repair is five inner calendar-label grammars, not
            # an author, identity, rights, HTTP or already-saved body retry.
            errors = ('invalid_bulk_publication_clock',)
        elif provider == 'pocket' and source.embedded_article_layout == 'pocket_visible_article_v4':
            # Native nonprose/media/embedded block boundaries only. Neither
            # missing clocks, paths nor rights/refusal states are a v4 retry.
            errors = ('article_identity_not_verified',)
        elif provider == 'pocket' and source.embedded_article_layout in {'pocket_visible_article_v5', 'pocket_visible_article_v6', 'pocket_visible_article_v7', 'pocket_visible_article_v8', 'pocket_visible_article_v9'}:
            # Native heading/adjacent-account-CTA interpretation only. Observed
            # identity errors may retry; clocks, paths and refusals stay intact.
            errors = ('article_identity_not_verified',)
        version = int(source.embedded_article_layout.rsplit('_v', 1)[1])
        marker = provider + f'_native_parser_recheck_v{version}:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        repaired = []
        with self.db:
            # Only the attested native defect can reconsider a still-empty,
            # due Bastille head. Neither the unknown active
            # body shapes nor a stored/partially-written/future head is replayed.
            extra_guard = (' AND body_bytes=0 AND captured_at_utc IS NULL AND due<=?'
                           if provider == 'bastillepost' else '')
            rows = self.db.execute(
                'SELECT id,url,state,error_code,attempts,due,last_checked_at_utc FROM articles INDEXED BY dispatch '
                'WHERE provider=? AND state IN (' + ','.join('?' for _ in errors) + ') '
                'AND error_code=state AND body_sha256 IS NULL AND parquet_path IS NULL '
                'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL '
                + extra_guard + ' ORDER BY url',
                (provider, *errors, *((time.time(),) if extra_guard else ()))).fetchall()
            for row in rows:
                if article_id(row['url'], requested=True) is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > time.time() + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],))
                repaired.append({key: value for key, value in dict(row).items() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 1, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                **({'stored_heads_leases_refusals_or_unreviewed_paths_changed': False,
                    'only_reviewed_literal_current_cat_view_route_reconsidered': True,
                    'numeric_id_hint_is_not_body_equivalence': True}
                   if provider == 'bastillepost' else
                   {'stored_heads_leases_refusals_unsupported_paths_changed': False}),
                'all_failures_assumed_repairable': False, 'accepted_as_bodies': False}, sort_keys=True)))
        self.metrics.count(provider, f'native_parser_rechecks_v{version}', len(repaired))

    def recheck_mitrade_reviewed_team_scope(self, previous_capture):
        """Compatibility entrypoint for the accepted v2 team-scope repair."""
        source = self.registry.sources.get('mitrade')
        if source and source.embedded_article_layout == 'mitrade_visible_article_v2':
            self.recheck_mitrade_reviewed_profile_scope(previous_capture)

    def recheck_mitrade_reviewed_profile_scope(self, previous_capture):
        """One pinned, reviewed profile extension, not a generic rights retry.

        Primary native declarations document each added locale/profile pair.
        Only its exact production predecessor can re-evaluate an unsaved native
        exclusion; original attempts, deadline, error and observation survive.
        Access refusals, complete bodies and active leases are never cleared.
        """
        from downloader.news_fulltext_mitrade import (
            MITRADE_V2_SCOPE_REPAIR_IDENTITY, MITRADE_V4_SCOPE_REPAIR_IDENTITY,
            MITRADE_V5_SCOPE_REPAIR_IDENTITY, MITRADE_V6_SCOPE_REPAIR_IDENTITY,
            MITRADE_V7_SCOPE_REPAIR_IDENTITY, MITRADE_V6_REPAIR_COHORT, MITRADE_V7_REPAIR_COHORT, mitrade_article_id,
        )
        source = self.registry.sources.get('mitrade')
        specs = {
            'mitrade_visible_article_v2': (2, MITRADE_V2_SCOPE_REPAIR_IDENTITY,
                'mitrade_reviewed_team_scope_v2:', 'mitrade-editor',
                'one exact publisher-declared analysis-team/profile pair; not a verified person',
                'reviewed_native_team_scope_rechecks_v2'),
            'mitrade_visible_article_v4': (4, MITRADE_V4_SCOPE_REPAIR_IDENTITY,
                'mitrade_reviewed_profile_scope_v4:', 'insights',
                'exact zh Insights/insights native profile pair; not an independently verified person',
                'reviewed_native_profile_scope_rechecks_v4'),
            'mitrade_visible_article_v5': (5, MITRADE_V5_SCOPE_REPAIR_IDENTITY,
                'mitrade_reviewed_profile_scope_v5:', 'alison-ho',
                'exact zh Alison Ho/alison-ho and Tony Chou/tony pairs; publisher declarations, not independently verified people',
                'reviewed_native_profile_scope_rechecks_v5'),
            'mitrade_visible_article_v6': (6, MITRADE_V6_SCOPE_REPAIR_IDENTITY,
                'mitrade_reviewed_profile_scope_v6:', 'Invest',
                'exact zh 投資-槓把子/Invest pair; publisher pen-name declaration, not an independently verified person; only two inspected missing originals',
                'reviewed_native_profile_scope_rechecks_v6'),
            'mitrade_visible_article_v7': (7, MITRADE_V7_SCOPE_REPAIR_IDENTITY,
                'mitrade_reviewed_profile_scope_v7:', 'mitrade-team',
                'one inspected zh company author/reviewer pair and separate AI-assisted proofreading notice; not verified people or fact-checks',
                'reviewed_native_profile_scope_rechecks_v7'),
        }
        spec = specs.get(source.embedded_article_layout) if source else None
        if (not source or not source.allowed or not source.known_url_only or not spec
                or (previous_capture, source.data_fingerprint) != spec[1]):
            return
        version, _, marker_prefix, profile, change, metric = spec
        predecessor = self.db.execute("SELECT value FROM queue_settings WHERE key='source_capture_fingerprint:mitrade'").fetchone()
        if predecessor is None or predecessor[0] != previous_capture:
            return
        marker = marker_prefix+source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        repaired = []
        with self.db:
            for row in self.db.execute("SELECT id,url,state,error_code,attempts,due,last_checked_at_utc "
                    "FROM articles INDEXED BY dispatch WHERE provider='mitrade' "
                    "AND state='article_rights_or_scope_excluded' AND error_code=state "
                    "AND body_sha256 IS NULL AND parquet_path IS NULL "
                    "AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url").fetchall():
                if mitrade_article_id(row['url']) is None:
                    continue
                if version == 6 and row['url'] not in MITRADE_V6_REPAIR_COHORT:
                    continue
                if version == 7 and row['url'] not in MITRADE_V7_REPAIR_COHORT:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'])
                    if observed.utcoffset() is None or observed.timestamp() > time.time():
                        continue
                except (TypeError, ValueError, OverflowError):
                    continue
                self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],))
                repaired.append({key: value for key, value in dict(row).items() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': version, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'primary_profile': 'https://www.mitrade.com/zh/insights/profile/'+profile,
                **({'additional_primary_profiles': ['https://www.mitrade.com/zh/insights/profile/tony']}
                   if version == 5 else {}),
                'reviewed_change': change,
                'rows': repaired, 'attempts_due_error_observation_preserved': True,
                'http_refusals_leases_stored_bodies_or_diagnostic_budgets_reset': False,
                'all_old_exclusions_assumed_repairable': False, 'accepted_as_bodies': False}, sort_keys=True)))
        self.metrics.count('mitrade', metric, len(repaired))

    def recheck_verified_native_bodies(self, prior_sources):
        """Requeue only observed, unsaved, unleased native missing bodies.

        Older repaired clocks/JSON, healthy heads and source refusals must not
        repeat. Preserve attempts, deadlines, error and the original observation;
        the normal source HTTP/writer must still verify and durably commit.
        """
        for provider in ('cmnews', 'ettoday'):
            source = self.registry.sources.get(provider)
            previous_capture = prior_sources.get('source_capture_fingerprint:' + provider)
            if not native_body_only_parser_repair(source, previous_capture):
                continue
            marker = 'verified_native_body_recheck_v1:' + provider + ':' + source.data_fingerprint
            if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
                continue
            with self.db:
                rows = [dict(row) for row in self.db.execute(
                    'SELECT id,url,state,error_code,attempts,due,last_checked_at_utc FROM articles '
                    "WHERE provider=? AND state='body_not_found' AND error_code='body_not_found' "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND last_checked_at_utc IS NOT NULL '
                    'AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url', (provider,))]
                for row in rows:
                    if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                        raise ValueError('native_missing_body_changed_during_repair')
                self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                    'contract_version': 1, 'provider': provider, 'old_source_fingerprint': previous_capture,
                    'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                    'previous_state': 'body_not_found', 'target_state': 'retry',
                    'rows': [{key: value for key, value in row.items() if key != 'id'} for row in rows],
                    'attempts_due_error_and_observation_preserved': True,
                    'stored_heads_source_refusals_leases_old_clock_or_identity_cohorts_changed': False,
                    'accepted_as_bodies': False}, sort_keys=True)))
                self.metrics.count(provider, 'verified_native_body_rechecks_v1', len(rows))

    def recheck_ettoday_social_headlines(self, previous_capture):
        """One normal retry of observed missing identities, never saved bodies.

        Only literal finance/www routes in the exact preceding source contract
        qualify. Preserve attempts, deadlines, errors and observation clocks;
        refusals, signatures, old clock repairs and healthy heads do not reopen.
        A retry is not evidence that every old identity failure was a title.
        """
        from downloader.news_fulltext_ettoday import ettoday_request_identity

        source = self.registry.sources.get('ettoday')
        if not ettoday_social_headline_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_social_headline_recheck_v1:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        repaired = []
        with self.db:
            candidates = self.db.execute(
                'SELECT id,url,state,error_code,attempts,due,last_checked_at_utc FROM articles INDEXED BY dispatch '
                "WHERE provider='ettoday' AND state='article_identity_not_verified' "
                "AND error_code='article_identity_not_verified' AND body_sha256 IS NULL AND parquet_path IS NULL "
                'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL '
                'ORDER BY url').fetchall()
            for row in candidates:
                if not ettoday_request_identity(row['url'], requested=True):
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > time.time() + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_identity_changed_during_title_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 1, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'saved_heads_leases_refusals_signature_or_clock_cohorts_changed': False,
                'all_failures_assumed_to_be_titles': False, 'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_social_headline_identity_rechecks_v1', len(repaired))

    def recheck_ettoday_break_credits(self, previous_capture):
        """Reopen only the one observed missing signature, preserving history.

        Thousands of other signature failures have not been proved to use this
        layout. Neither an organization schema nor a parser version proves a
        byline. No completed head, access refusal, lease or prior retry resets.
        """
        source = self.registry.sources.get('ettoday')
        if not ettoday_break_credit_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_break_credit_recheck_v8:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V8_PROVED_BREAK_CREDIT_URLS
        placeholders = ','.join('?' for _ in ETTODAY_V8_PROVED_BREAK_CREDIT_URLS)
        repaired = []
        with self.db:
            rows = self.db.execute(
                'SELECT id,url,state,error_code,attempts,due,last_checked_at_utc FROM articles '
                'WHERE url IN (' + placeholders + ") AND provider='ettoday' "
                "AND state='article_attribution_not_verified' AND error_code='article_attribution_not_verified' "
                'AND body_sha256 IS NULL AND parquet_path IS NULL AND last_checked_at_utc IS NOT NULL '
                'AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url', ETTODAY_V8_PROVED_BREAK_CREDIT_URLS).fetchall()
            for row in rows:
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > time.time() + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_signature_changed_during_break_credit_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 1, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_attribution_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_break_credit_url_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_break_credit_rechecks_v8', len(repaired))

    def recheck_ettoday_static_imgur(self, previous_capture):
        """Retry only the two proved empty-declaration failures, once.

        Saved heads and unrelated identity/attribution failures are not this
        cohort. Preserve every original attempt, due time, error and clock;
        future deadlines remain future deadlines even after this migration.
        """
        source = self.registry.sources.get('ettoday')
        if not ettoday_static_imgur_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_static_imgur_recheck_v9:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V9_PROVED_STATIC_IMGUR_URLS
        placeholders = ','.join('?' for _ in ETTODAY_V9_PROVED_STATIC_IMGUR_URLS)
        repaired = []
        with self.db:
            rows = self.db.execute(
                'SELECT id,url,state,error_code,attempts,due,last_checked_at_utc FROM articles '
                'WHERE url IN (' + placeholders + ") AND provider='ettoday' "
                "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                'AND body_sha256 IS NULL AND parquet_path IS NULL AND last_checked_at_utc IS NOT NULL '
                'AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url', ETTODAY_V9_PROVED_STATIC_IMGUR_URLS).fetchall()
            for row in rows:
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > time.time() + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_static_imgur_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 1, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_static_imgur_urls_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_static_imgur_rechecks_v9', len(repaired))

    def recheck_ettoday_static_threads(self, previous_capture):
        """Reopen only two source-proved missing heads, once, state only.

        Do not repeat older repaired articles or assume other identity errors
        share these templates. Even future due times and original errors stay
        intact; no source refusal, quota, lease or successful head is reset.
        """
        source = self.registry.sources.get('ettoday')
        if not ettoday_static_threads_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_static_threads_recheck_v10:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V10_PROVED_THREADS_URLS
        placeholders = ','.join('?' for _ in ETTODAY_V10_PROVED_THREADS_URLS)
        repaired = []
        with self.db:
            rows = self.db.execute(
                'SELECT id,url,state,error_code,attempts,due,last_checked_at_utc FROM articles '
                'WHERE url IN (' + placeholders + ") AND provider='ettoday' "
                "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                'AND body_sha256 IS NULL AND parquet_path IS NULL AND last_checked_at_utc IS NOT NULL '
                'AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url', ETTODAY_V10_PROVED_THREADS_URLS).fetchall()
            for row in rows:
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > time.time() + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_static_threads_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 1, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_static_threads_urls_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_static_threads_rechecks_v10', len(repaired))

    def recheck_ettoday_caption_credit_only(self, previous_capture):
        """One attested missing, due and unleased head; state-only, once.

        The other attribution failures are not evidence of this source shape.
        Never reset their errors, clocks, budgets, deadlines or saved bodies.
        """
        source = self.registry.sources.get('ettoday')
        if not ettoday_caption_credit_only_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_caption_credit_only_recheck_v11:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V11_PROVED_CAPTION_CREDIT_URLS
        placeholders = ','.join('?' for _ in ETTODAY_V11_PROVED_CAPTION_CREDIT_URLS)
        repaired = []
        with self.db:
            rows = self.db.execute(
                'SELECT id,url,state,error_code,attempts,due,last_checked_at_utc FROM articles '
                'WHERE url IN (' + placeholders + ") AND provider='ettoday' "
                "AND state='article_attribution_not_verified' AND error_code='article_attribution_not_verified' "
                'AND body_sha256 IS NULL AND parquet_path IS NULL AND last_checked_at_utc IS NOT NULL '
                'AND lease_owner IS NULL AND lease_until IS NULL AND due<=? ORDER BY url',
                (*ETTODAY_V11_PROVED_CAPTION_CREDIT_URLS, time.time())).fetchall()
            for row in rows:
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > time.time() + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_caption_credit_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 1, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_attribution_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_caption_credit_url_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_caption_credit_only_rechecks_v11', len(repaired))

    def recheck_ettoday_two_threads(self, previous_capture):
        """Reopen only the attested missing identity once, not healthy heads."""
        source = self.registry.sources.get('ettoday')
        if not ettoday_two_threads_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_two_threads_recheck_v12:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V12_PROVED_TWO_THREADS_URLS
        repaired = []
        now = time.time()
        with self.db:
            for url in ETTODAY_V12_PROVED_TWO_THREADS_URLS:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE url=? AND provider='ettoday' "
                    "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                    'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (url, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_two_threads_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 12, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_two_threads_url_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_two_threads_rechecks_v12', len(repaired))

    def recheck_ettoday_split_reporter(self, previous_capture):
        """Reopen one observed missing byline, not completed or leased heads."""
        source = self.registry.sources.get('ettoday')
        if not ettoday_split_reporter_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_split_reporter_recheck_v13:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V13_PROVED_SPLIT_REPORTER_URLS
        repaired = []
        now = time.time()
        with self.db:
            for url in ETTODAY_V13_PROVED_SPLIT_REPORTER_URLS:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE url=? AND provider='ettoday' "
                    "AND state='article_attribution_not_verified' AND error_code='article_attribution_not_verified' "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                    'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (url, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_split_reporter_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 13, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_attribution_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_split_reporter_url_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_split_reporter_rechecks_v13', len(repaired))

    def recheck_ettoday_instagram_preview(self, previous_capture):
        """Retry only the observed missing head; preserve all prior evidence."""
        source = self.registry.sources.get('ettoday')
        if not ettoday_instagram_preview_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_instagram_preview_recheck_v14:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V14_PROVED_INSTAGRAM_PREVIEW_URLS
        repaired, now = [], time.time()
        with self.db:
            for url in ETTODAY_V14_PROVED_INSTAGRAM_PREVIEW_URLS:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE url=? AND provider='ettoday' "
                    "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                    'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (url, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_instagram_preview_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 14, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_instagram_preview_url_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_instagram_preview_rechecks_v14', len(repaired))

    def recheck_ettoday_finance_query(self, previous_capture):
        """One-time retry of observed, due missing heads on the proved route.

        Identical numeric IDs are not body equivalence. Complete/saved heads,
        other queries, source refusals, attempts and all observation clocks
        remain untouched. The normal parser must still verify every article.
        """
        source = self.registry.sources.get('ettoday')
        if not ettoday_finance_query_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_finance_query_recheck_v16:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        repaired, now = [], time.time()
        with self.db:
            rows = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                "FROM articles INDEXED BY dispatch WHERE provider='ettoday' "
                "AND state='unsupported_article_path' AND error_code='unsupported_article_path' "
                'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (now,)).fetchall()
            for row in rows:
                if not re.fullmatch(r'https://finance[.]ettoday[.]net/news/[1-9][0-9]*[?]redirect=1', row['url']):
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_finance_query_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 16, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'unsupported_article_path', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'saved_heads_leases_refusals_or_other_queries_changed': False,
                'numeric_id_hint_is_not_body_equivalence': True, 'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_finance_query_rechecks_v16', len(repaired))

    def recheck_ettoday_source_redirects(self, previous_capture):
        """One retry for missing identity failures after source-chain repair.

        A candidate is NOT an attested alias or accepted body. Each live
        request must still supply its real connected redirects and pass all
        native checks. Only state changes; saved heads, attempts, clocks,
        leases, refusal budgets and future deadlines remain untouched.
        """
        source = self.registry.sources.get('ettoday')
        if not ettoday_source_redirect_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_source_redirect_recheck_v17:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ettoday_request_identity
        repaired, now = [], time.time()
        with self.db:
            rows = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                "FROM articles INDEXED BY dispatch WHERE provider='ettoday' "
                "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (now,)).fetchall()
            for row in rows:
                if ettoday_request_identity(row['url'], requested=True, allow_finance_redirect_query=True) is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.utcoffset() is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError, OverflowError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_source_redirect_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 17, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'saved_heads_leases_refusals_or_other_failures_changed': False,
                'aliases_require_new_actual_source_chain_and_native_validation': True,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_source_redirect_rechecks_v17', len(repaired))

    def recheck_ettoday_author_url_comment(self, previous_capture):
        """One state-only retry of the independently witnessed schema defect.

        Do not reopen the earlier 259 transport candidates or any saved head.
        Original attempts, future deadlines, errors, clocks and leases stay
        authoritative; a retry still needs a new complete native validation.
        """
        source = self.registry.sources.get('ettoday')
        if not ettoday_author_url_comment_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_author_url_comment_recheck_v18:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V18_PROVED_AUTHOR_URL_COMMENT_URLS
        repaired, now = [], time.time()
        with self.db:
            for url in ETTODAY_V18_PROVED_AUTHOR_URL_COMMENT_URLS:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE url=? AND provider='ettoday' "
                    "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                    'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (url, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.utcoffset() is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError, OverflowError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_author_url_comment_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 18, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_author_url_comment_url_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_author_url_comment_rechecks_v18', len(repaired))

    def recheck_ettoday_static_twitter_quote(self, previous_capture):
        """Retry only the witnessed missing native report, once, state only.

        Keep saved bodies, error/attempt/clock evidence, future deadlines,
        leases, learned pacing, refusals and diagnostic budgets unchanged.
        The retry itself proves neither a quote nor a whole article captured.
        """
        source = self.registry.sources.get('ettoday')
        if not ettoday_static_twitter_quote_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_static_twitter_quote_recheck_v19:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V19_PROVED_STATIC_TWITTER_URLS
        repaired, now = [], time.time()
        with self.db:
            for url in ETTODAY_V19_PROVED_STATIC_TWITTER_URLS:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE url=? AND provider='ettoday' "
                    "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                    'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (url, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.utcoffset() is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError, OverflowError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_static_twitter_quote_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 19, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_static_twitter_quote_url_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_static_twitter_quote_rechecks_v19', len(repaired))

    def recheck_ettoday_static_facebook_video(self, previous_capture):
        """Once, state only, for the sole source-proved missing video preview.

        Saved heads, attempts, deadlines, clocks, leases and refusal/diagnostic
        budgets are not cleared. A retry is not evidence of article capture.
        """
        source = self.registry.sources.get('ettoday')
        if not ettoday_static_facebook_video_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_static_facebook_video_recheck_v20:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V20_PROVED_STATIC_FACEBOOK_URLS
        repaired, now = [], time.time()
        with self.db:
            for url in ETTODAY_V20_PROVED_STATIC_FACEBOOK_URLS:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE url=? AND provider='ettoday' "
                    "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                    'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (url, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.utcoffset() is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError, OverflowError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_static_facebook_video_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 20, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_static_facebook_video_url_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_static_facebook_video_rechecks_v20', len(repaired))

    def recheck_ettoday_reporter_subset(self, previous_capture):
        """State-only retry of the one proved missing author-subset report."""
        source = self.registry.sources.get('ettoday')
        if not ettoday_reporter_subset_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_reporter_subset_recheck_v21:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V21_PROVED_REPORTER_SUBSET_URLS
        repaired, now = [], time.time()
        with self.db:
            for url in ETTODAY_V21_PROVED_REPORTER_SUBSET_URLS:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE url=? AND provider='ettoday' "
                    "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                    'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (url, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.utcoffset() is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError, OverflowError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_reporter_subset_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 21, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_reporter_subset_url_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_reporter_subset_rechecks_v21', len(repaired))

    def recheck_ettoday_3c_channel(self, previous_capture):
        """State-only retry of two proved missing native 3C channel reports."""
        source = self.registry.sources.get('ettoday')
        if not ettoday_3c_channel_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_3c_channel_recheck_v22:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V22_PROVED_3C_CHANNEL_URLS
        repaired, now = [], time.time()
        with self.db:
            for url in ETTODAY_V22_PROVED_3C_CHANNEL_URLS:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE url=? AND provider='ettoday' "
                    "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                    'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (url, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.utcoffset() is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError, OverflowError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_3c_channel_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 22, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_3c_channel_urls_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_3c_channel_rechecks_v22', len(repaired))

    def recheck_ettoday_native_channel(self, previous_capture):
        """Retry four source-proved missing heads; retain all original evidence."""
        source = self.registry.sources.get('ettoday')
        if not ettoday_native_channel_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_native_channel_recheck_v23:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V23_PROVED_NATIVE_CHANNEL_URLS
        repaired, now = [], time.time()
        with self.db:
            for url in ETTODAY_V23_PROVED_NATIVE_CHANNEL_URLS:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE url=? AND provider='ettoday' "
                    "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                    'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (url, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.utcoffset() is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError, OverflowError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_head_changed_during_native_channel_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 23, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'only_observed_native_channel_urls_selected': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_channel_rechecks_v23', len(repaired))

    def recheck_ettoday_house_native(self, previous_capture):
        """Retry only two source-proved v24 failures; preserve all evidence."""
        source = self.registry.sources.get('ettoday')
        if (not source or not source.allowed or source.embedded_article_layout != 'ettoday_visible_article_v25'
                or source.reviewed_article_subsites != ('house.ettoday.net',)
                or source.data_fingerprint != source.parser_repair_capture_fingerprint
                or not isinstance(previous_capture, str) or not re.fullmatch(r'[0-9a-f]{64}', previous_capture)
                or previous_capture != source.parser_repair_prior_capture_fingerprint
                or previous_capture == source.data_fingerprint):
            return
        marker = 'ettoday_house_native_recheck_v25:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V25_PROVED_HOUSE_NATIVE_FAILURES
        repaired, now = [], time.time()
        with self.db:
            for url, error in ETTODAY_V25_PROVED_HOUSE_NATIVE_FAILURES:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE url=? AND provider='ettoday' AND host='house.ettoday.net' "
                    'AND state=? AND error_code=? AND attempts>0 AND due<=? '
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND lease_owner IS NULL '
                    'AND lease_until IS NULL AND last_checked_at_utc IS NOT NULL', (url, error, error, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.utcoffset() is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError, OverflowError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_native_house_head_changed_during_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 25, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'target_state': 'retry', 'rows': repaired, 'accepted_as_bodies': False,
                'attempts_due_error_and_observation_preserved': True,
                'unproved_attribution_failures_esg_redirect_or_healthy_heads_reopened': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'house_native_rechecks_v25', len(repaired))

    def recheck_ettoday_house_paths(self, previous_capture):
        """Once-only admission of newly reviewed missing native house routes.

        This is a new explicit scope, not a same-authority parser alias. Only
        the earlier local pre-HTTP path rejection is retryable. Never reopen
        rights/identity/source failures, known redirects, stored bodies or
        deadlines/leases. The current extractor still verifies every article.
        """
        source = self.registry.sources.get('ettoday')
        if (not source or not source.allowed or source.embedded_article_layout != 'ettoday_visible_article_v24'
                or source.reviewed_article_subsites != ('house.ettoday.net',)
                or source.data_fingerprint != source.parser_repair_capture_fingerprint
                or not isinstance(previous_capture, str) or not re.fullmatch(r'[0-9a-f]{64}', previous_capture)
                or previous_capture == source.data_fingerprint):
            return
        marker = 'ettoday_house_path_recheck_v24:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ettoday_request_identity
        repaired, now = [], time.time()
        with self.db:
            rows = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                "FROM articles INDEXED BY dispatch WHERE provider='ettoday' AND host='house.ettoday.net' "
                "AND state='unsupported_article_path' AND error_code=state AND attempts>0 "
                'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL '
                'ORDER BY url', (now,)).fetchall()
            for row in rows:
                identity = ettoday_request_identity(row['url'], requested=True, allow_house=True)
                if identity is None or identity[0] != 'house.ettoday.net':
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.utcoffset() is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError, OverflowError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('ettoday_house_head_changed_during_admission')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 24, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'unsupported_article_path', 'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'scope_was_explicitly_reviewed_not_an_authority_fingerprint_alias': True,
                'saved_heads_leases_refusals_or_unproved_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'house_path_rechecks_v24', len(repaired))

    def recheck_ettoday_literal_json_values(self, previous_capture):
        """Retry only three source-proved, missing/unleased identity failures.

        The old clock cohort is already repaired: do not reopen its thousands
        of healthy heads or assume all other identity errors are this defect.
        Preserve attempts/deadlines/errors/clocks and every previous receipt.
        """
        source = self.registry.sources.get('ettoday')
        if not ettoday_literal_value_parser_repair(source, previous_capture):
            return
        marker = 'ettoday_literal_json_value_recheck_v5:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_ettoday import ETTODAY_V5_PROVED_LITERAL_CONTROL_URLS
        placeholders = ','.join('?' for _ in ETTODAY_V5_PROVED_LITERAL_CONTROL_URLS)
        with self.db:
            rows = [dict(row) for row in self.db.execute(
                'SELECT id,url,state,error_code,attempts,due,last_checked_at_utc FROM articles '
                "WHERE provider='ettoday' AND url IN (" + placeholders + ') '
                "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                'AND body_sha256 IS NULL AND parquet_path IS NULL AND last_checked_at_utc IS NOT NULL '
                'AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url', ETTODAY_V5_PROVED_LITERAL_CONTROL_URLS)]
            for row in rows:
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('exact_ettoday_literal_value_failure_changed_during_repair')
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 1, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'article_identity_not_verified', 'target_state': 'retry',
                'rows': [{key: value for key, value in row.items() if key != 'id'} for row in rows],
                'attempts_due_error_and_observation_preserved': True,
                'refusals_leases_stored_heads_old_clock_cohorts_or_unrelated_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count('ettoday', 'literal_json_value_rechecks_v5', len(rows))

    def recheck_ettoday_independent_release_revision_clocks(self, previous_capture):
        source = self.registry.sources.get('ettoday')
        if not ettoday_clock_only_parser_repair(source, previous_capture):
            return
        from downloader.news_fulltext_ettoday import ettoday_request_identity
        version = int(source.embedded_article_layout.rsplit('_v', 1)[1])
        self._recheck_native_release_revision_clocks(source, previous_capture,
            f'ettoday_independent_release_revision_recheck_v{version}:',
            lambda url: ettoday_request_identity(url, requested=True) is not None)

    def _recheck_native_release_revision_clocks(self, source, previous_capture, marker_prefix, admitted_url):
        """Same one-time clock repair for exact, unchanged approved scopes.

        Keep each original attempts/due/error/clock, every body, refusal and
        lease. A replayed marker does no work; only real normal HTTP acceptance
        can turn a retry into a stored article. This grants no new raw budget.
        """
        marker = marker_prefix + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        with self.db:
            rows = [dict(row) for row in self.db.execute('SELECT id,url,attempts,due,last_checked_at_utc '
                'FROM articles INDEXED BY dispatch WHERE provider=? '
                "AND state='invalid_bulk_publication_clock' AND error_code='invalid_bulk_publication_clock' "
                'AND body_sha256 IS NULL AND parquet_path IS NULL AND last_checked_at_utc IS NOT NULL '
                'AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url', (source.provider,))]
            repaired = []
            for row in rows:
                if not admitted_url(row['url']):
                    continue
                count = self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount
                if count != 1:
                    raise ValueError('exact_native_clock_failure_changed_during_repair')
                repaired.append({key: value for key, value in row.items() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 1, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'previous_state': 'invalid_bulk_publication_clock', 'target_state': 'retry',
                'rows': repaired, 'attempts_due_error_and_observation_preserved': True,
                'refusals_leases_stored_heads_finite_cohorts_or_unrelated_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_release_revision_clock_rechecks', len(repaired))

    def recheck_tvbs_native_credits_and_clocks(self, previous_capture):
        """One normal retry of proved v1 parser defects, preserving evidence.

        Unknown rights outcomes are not bulk-reopened: only the one original
        whose native translator credit was actually inspected joins the
        clock/attribution cohort. Bodies, leases, denies, future deadlines,
        other failures and every original observation remain untouched.
        """
        source = self.registry.sources.get('tvbs')
        if not tvbs_native_v2_parser_repair(source, previous_capture):
            return
        marker = 'tvbs_native_credit_clock_recheck_v2:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_tvbs import tvbs_request_identity
        with self.db:
            rows = [dict(row) for row in self.db.execute('SELECT id,url,state,attempts,due,last_checked_at_utc '
                "FROM articles INDEXED BY dispatch WHERE provider='tvbs' AND state=error_code "
                "AND (state IN ('invalid_bulk_publication_clock','article_attribution_not_verified') "
                "OR state='article_rights_or_scope_excluded' AND url='https://news.tvbs.com.tw/money/4033506') "
                'AND body_sha256 IS NULL AND parquet_path IS NULL AND last_checked_at_utc IS NOT NULL '
                'AND lease_owner IS NULL AND lease_until IS NULL ORDER BY url')]
            repaired = []
            for row in rows:
                identity = tvbs_request_identity(row['url'], requested=True)
                if identity is None or identity[0] != 'news.tvbs.com.tw' or identity[1].startswith('/exhibition/'):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('exact_tvbs_native_failure_changed_during_repair')
                repaired.append({key: value for key, value in row.items() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 2, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'unknown_rights_refusals_leases_stored_heads_finite_cohorts_or_unrelated_failures_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count('tvbs', 'native_credit_clock_rechecks_v2', len(repaired))

    def recheck_ftv_native_parser(self, previous_capture):
        """Retry only source-proved missing heads once; preserve all evidence."""
        source = self.registry.sources.get('ftvnews')
        if not ftv_native_parser_repair(source, previous_capture):
            return
        version = int(source.embedded_article_layout.rsplit('_v', 1)[1])
        repair = {4: 'literal_tab', 5: 'subsite_headline', 7: 'standalone_credit'}.get(version, 'paired_quote')
        marker = f'ftv_{repair}_recheck_v{version}:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        urls = {2: ('https://www.ftvnews.com.tw/news/detail/2026A13W0651',),
            3: ('https://www.ftvnews.com.tw/news/detail/2024730W0063',
                'https://www.ftvnews.com.tw/news/detail/2025829W0721',
                'https://www.ftvnews.com.tw/news/detail/2025903W0076'),
            4: ('https://finance.ftvnews.com.tw/news/detail/2026501W0287',
                'https://finance.ftvnews.com.tw/news/detail/2026507W0200',
                'https://finance.ftvnews.com.tw/news/detail/2026510W0129'),
            5: ('https://finance.ftvnews.com.tw/news/detail/2026610W0400',),
            7: ('https://www.ftvnews.com.tw/news/detail/2021309W0100',
                'https://www.ftvnews.com.tw/news/detail/2021316W0196')}[version]
        failure_code = 'article_attribution_not_verified' if version == 7 else 'article_identity_not_verified'
        now = time.time()
        repaired = []
        with self.db:
            for url in urls:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE provider='ftvnews' AND url=? AND state=? "
                    "AND error_code=state AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? "
                    'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL',
                    (url, failure_code, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    valid_clock = observed.tzinfo is not None and observed.timestamp() <= now + 2
                except (ValueError, TypeError):
                    valid_clock = False
                if valid_clock:
                    if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                        raise ValueError('ftv_exact_native_failure_changed_during_repair')
                    repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': version, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'unproved_failures_saved_heads_leases_refusals_or_diagnostic_budgets_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count('ftvnews', f'{repair}_rechecks_v{version}', len(repaired))

    def recheck_tvbs_native_v3(self, previous_capture):
        """A single retry for six inspected heads; never reset refusal or due.

        Every other TVBS head, including healthy bodies and old failures, stays
        untouched. A source/parser upgrade is not a fresh diagnostic budget.
        """
        source = self.registry.sources.get('tvbs')
        if not tvbs_native_v3_parser_repair(source, previous_capture):
            return
        marker = 'tvbs_native_remaining_recheck_v3:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_tvbs import TVBS_V3_PROVED_FAILURES
        repaired = []
        with self.db:
            for url, error in TVBS_V3_PROVED_FAILURES.items():
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE provider='tvbs' AND url=? AND state=? AND error_code=? "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND last_checked_at_utc IS NOT NULL '
                    'AND lease_owner IS NULL AND lease_until IS NULL', (url, error, error)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > time.time() + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('tvbs_exact_remaining_failure_changed_during_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 3, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'unproved_failures_saved_heads_leases_refusals_or_diagnostic_budgets_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count('tvbs', 'native_remaining_rechecks_v3', len(repaired))

    def recheck_tvbs_native_music(self, previous_capture):
        """One due source-proved missing identity; preserve all failure evidence."""
        source = self.registry.sources.get('tvbs')
        if not tvbs_native_v4_parser_repair(source, previous_capture):
            return
        marker = 'tvbs_native_music_recheck_v4:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        from downloader.news_fulltext_tvbs import TVBS_V4_PROVED_MUSIC_URLS
        repaired = []
        now = time.time()
        with self.db:
            for url in TVBS_V4_PROVED_MUSIC_URLS:
                row = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                    "FROM articles WHERE provider='tvbs' AND url=? "
                    "AND state='article_identity_not_verified' AND error_code='article_identity_not_verified' "
                    'AND body_sha256 IS NULL AND parquet_path IS NULL AND due<=? '
                    'AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL', (url, now)).fetchone()
                if row is None:
                    continue
                try:
                    observed = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if observed.tzinfo is None or observed.timestamp() > now + 2:
                        continue
                except (ValueError, TypeError):
                    continue
                if self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],)).rowcount != 1:
                    raise ValueError('tvbs_exact_music_failure_changed_during_repair')
                repaired.append({key: row[key] for key in row.keys() if key != 'id'})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 4, 'old_source_fingerprint': previous_capture,
                'new_source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'target_state': 'retry', 'rows': repaired,
                'attempts_due_error_and_observation_preserved': True,
                'unproved_failures_saved_heads_leases_refusals_or_diagnostic_budgets_changed': False,
                'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count('tvbs', 'native_music_rechecks_v4', len(repaired))

    def recheck_taiwanhot_native_views(self, previous_capture, previous_identity):
        """Pinned v1 URI admission defects, not body failures/source refusals.

        Keep attempts, due, error/observation clocks and raw/head evidence.
        Move only newly admitted missing/unleased literal views to the bounded
        retry lane. Unknown old parsers and unchanged owner starts do no scan.
        """
        from downloader.news_fulltext_public_originals import (
            TAIWANHOT_V1_NATIVE_VIEW_REPAIR_IDENTITY, taiwanhot_article_id)
        source = self.registry.sources.get('taiwanhot')
        old_capture, old_parser = TAIWANHOT_V1_NATIVE_VIEW_REPAIR_IDENTITY
        if (source is None or not source.allowed or source.embedded_article_layout != 'taiwanhot_visible_article_v2'
                or previous_capture != old_capture or not isinstance(previous_identity, str)):
            return
        try:
            old_identity = json.loads(previous_identity)
        except (ValueError, TypeError):
            return
        if old_identity != {'contract_version': 1, 'data_fingerprint': old_capture, 'parser_fingerprint': old_parser}:
            return
        marker = 'taiwanhot_native_view_identity_repair_v2:' + old_capture + ':' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        with self.metrics.measure('native_view_identity_repair', source.provider), self.db:
            candidates = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                'FROM articles INDEXED BY dispatch WHERE provider=? AND state IN '
                "('article_identity_not_verified','unsupported_article_path') AND body_sha256 IS NULL "
                'AND lease_owner IS NULL AND lease_until IS NULL', (source.provider,)).fetchall()
            repaired = []
            for row in candidates:
                if row['error_code'] != row['state'] or taiwanhot_article_id(row['url'], requested=True, native_view=True) is None:
                    continue
                bare_identity = (row['state'] == 'article_identity_not_verified'
                    and urlsplit(row['url']).netloc == 'taiwanhot.net'
                    and taiwanhot_article_id(row['url'], requested=True) is not None)
                new_query_view = (row['state'] == 'unsupported_article_path'
                                  and taiwanhot_article_id(row['url'], requested=True) is None)
                if not (bare_identity or new_query_view):
                    continue
                self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],))
                repaired.append({k: row[k] for k in ('url', 'state', 'error_code', 'attempts', 'due', 'last_checked_at_utc')})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 2, 'old_capture': old_capture, 'old_parser': old_parser,
                'new_capture': source.data_fingerprint, 'new_parser': source.parser_repair_fingerprint,
                'observed_at_utc': utc_now(), 'rows_moved': len(repaired), 'rows': repaired,
                'target_state': 'retry', 'attempts_due_errors_clocks_and_bodies_preserved': True,
                'source_refusals_leases_and_stored_heads_reset': False, 'accepted_as_bodies': False}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_view_identity_failures_scheduled_for_recheck', len(repaired))

    def recheck_taiwanhot_route_metadata(self, previous_capture, previous_identity):
        """Pinned route observation or verified whole-short-prose repair.

        A short/old focus path can now be validated. Other still-unidentified
        public responses need the newly bounded failure metadata once, not an
        unproven body-complete verdict. Preserve leases/heads/source refusals
        and original attempts, due and clocks; normal retry fairness applies.
        A separate pinned v3 short-prose opt-in moves only missing bodies;
        other identity errors and diagnostic budgets are never reset.
        """
        from downloader.news_fulltext_public_originals import (
            TAIWANHOT_V2_ROUTE_REPAIR_IDENTITY, TAIWANHOT_V3_SHORT_PROSE_REPAIR_IDENTITY,
            taiwanhot_request_ids)
        source = self.registry.sources.get('taiwanhot')
        if (source is None or not source.allowed or source.embedded_article_layout != 'taiwanhot_visible_article_v3'
                or not isinstance(previous_identity, str)):
            return
        short_prose = (source.allow_short_configured_body
                       and previous_capture == TAIWANHOT_V3_SHORT_PROSE_REPAIR_IDENTITY[0])
        old_capture, old_parser = (TAIWANHOT_V3_SHORT_PROSE_REPAIR_IDENTITY if short_prose else
                                   TAIWANHOT_V2_ROUTE_REPAIR_IDENTITY)
        if previous_capture != old_capture:
            return
        try:
            old = json.loads(previous_identity)
        except (ValueError, TypeError):
            return
        if old != {'contract_version': 1, 'data_fingerprint': old_capture, 'parser_fingerprint': old_parser}:
            return
        marker = ('taiwanhot_complete_short_prose_repair_v3:' if short_prose else
                  'taiwanhot_route_metadata_observation_v3:') + old_capture + ':' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        with self.metrics.measure('route_metadata_recheck', source.provider), self.db:
            candidates = self.db.execute('SELECT id,url,state,error_code,attempts,due,last_checked_at_utc '
                'FROM articles INDEXED BY dispatch WHERE provider=? AND state IN '
                + ("('body_not_found')" if short_prose else
                   "('unsupported_article_path','article_identity_not_verified','body_not_found')")
                + ' AND body_sha256 IS NULL AND lease_owner IS NULL AND lease_until IS NULL', (source.provider,)).fetchall()
            rows = []
            for row in candidates:
                if row['error_code'] != row['state'] or not taiwanhot_request_ids(row['url']):
                    continue
                self.db.execute("UPDATE articles SET state='retry' WHERE id=?", (row['id'],))
                rows.append({k: row[k] for k in ('url','state','error_code','attempts','due','last_checked_at_utc')})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': 3, 'old_capture': old_capture, 'old_parser': old_parser,
                'new_capture': source.data_fingerprint, 'new_parser': source.parser_repair_fingerprint,
                'observed_at_utc': utc_now(), 'rows_moved': len(rows), 'rows': rows,
                'target_state': 'retry', 'attempts_due_errors_clocks_and_bodies_preserved': True,
                'source_refusals_leases_and_stored_heads_reset': False,
                'accepted_as_bodies': False, 'metadata_observation_is_not_a_body_repair': not short_prose,
                'whole_configured_short_prose_with_native_metadata_optin': short_prose}, sort_keys=True)))
            self.metrics.count(source.provider, 'native_route_or_unknown_metadata_rechecks_scheduled', len(rows))

    @staticmethod
    def unknown_cnyes_body_recheck_allowed(source, row):
        """An unidentified missing body is not proof of permanent absence.

        Only already registered public native article routes, missing heads
        and ongoing enabled scope qualify. Source absence, empty templates,
        access/rights failures and finite cohorts remain distinct outcomes.
        """
        if (source is None or not source.allowed or source.provider != 'cnyes'
                or source.acquisition_mode == 'finite' or row.get('provider') != 'cnyes'
                or row.get('body_sha256') is not None):
            return False
        try:
            from downloader.news_fulltext_publishers import cnyes_supported_native_alias_view

            parts = urlsplit(row['url'])
            return bool(parts.scheme == 'https' and parts.netloc in {'news.cnyes.com', 'm.cnyes.com'}
                        and any(parts.hostname == domain or parts.hostname.endswith('.' + domain) for domain in source.domains)
                        and (not parts.query or cnyes_supported_native_alias_view(parts)) and not parts.fragment
                        and re.fullmatch(r'/news/id/[1-9][0-9]*', parts.path)
                        and source.article_path_pattern and re.search(source.article_path_pattern, parts.path))
        except (KeyError, TypeError, ValueError):
            return False

    def migrate_unknown_cnyes_body_rechecks(self):
        self._migrate_unknown_cnyes_parser_rechecks(
            error_code='body_not_found', lane='body', version=CNYES_UNKNOWN_BODY_RECHECK_CONTRACT_VERSION)

    @staticmethod
    def cnyes_retained_validation_recheck_allowed(source, row):
        """A saved article is not proof that its latest failed check is final.

        Reuse the ongoing native-route gate, without widening the missing-only
        ABI. Require a complete saved reference under the current authorization.
        This is scheduling eligibility, not body durability or freshness proof;
        the real subsequent response must pass the normal extractor/writer.
        """
        if not NewsQueue.unknown_cnyes_body_recheck_allowed(source, {**row, 'body_sha256': None}):
            return False
        try:
            captured = datetime.fromisoformat(row['captured_at_utc'].replace('Z', '+00:00'))
            checked = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
            return bool(isinstance(row['body_sha256'], str) and re.fullmatch('[0-9a-f]{64}', row['body_sha256'])
                and type(row['body_bytes']) is int and row['body_bytes'] > 0
                and type(row['attempts']) is int and row['attempts'] >= 0
                and isinstance(row['parquet_path'], str)
                and re.fullmatch(r'bodies/[0-9]{8}/[0-9]{8}T[0-9]{12}Z-[0-9a-f]{8}[.]parquet', row['parquet_path'])
                and row['authorization_fingerprint'] == source.authorization_fingerprint
                and captured.tzinfo is not None and checked.tzinfo is not None
                and captured <= checked and checked.timestamp() <= time.time())
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            return False

    def migrate_cnyes_retained_validation_rechecks(self):
        """Recover only terminal saved-body parser checks, once per source ABI.

        Search the failure-state index, never millions of complete/pending
        articles. Keep old errors, attempts, deadlines, source clocks, body
        references and authorization; do not re-materialize an old body or
        turn a review into a new observation. Source/rights refusals stay final.
        """
        source = self.registry.sources.get('cnyes')
        if not source or not source.allowed or source.acquisition_mode == 'finite':
            return
        version = CNYES_RETAINED_VALIDATION_RECHECK_CONTRACT_VERSION
        marker = f'retained_cnyes_validation_rechecks_v{version}:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        now = time.time()
        with self.metrics.measure('retained_validation_recheck_migration', 'cnyes'), self.db:
            candidates = self.db.execute(
                "SELECT * FROM articles INDEXED BY dispatch WHERE provider='cnyes' "
                "AND state IN ('body_not_found','article_identity_not_verified') AND state=error_code "
                "AND body_sha256 IS NOT NULL AND last_checked_at_utc IS NOT NULL "
                "AND lease_owner IS NULL AND lease_until IS NULL").fetchall()
            repaired = []
            for candidate in candidates:
                row = dict(candidate)
                if not self.cnyes_retained_validation_recheck_allowed(source, row):
                    continue
                previous_due = row['due']
                if type(previous_due) not in (int, float) or not 0 <= previous_due < float('inf'):
                    continue
                clock = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                due = max(now, previous_due, clock.timestamp() + CNYES_UNKNOWN_BODY_RECHECK_SECONDS)
                self.db.execute("UPDATE articles SET state='retry_cooldown',due=? WHERE id=?", (due, row['id']))
                repaired.append({'url': row['url'], 'previous_state': row['state'],
                    'previous_error_code': row['error_code'], 'previous_due': previous_due, 'due': due,
                    'previous_last_checked_at_utc': row['last_checked_at_utc'], 'attempts_preserved': row['attempts'],
                    'stored_head': {key: row[key] for key in ('body_sha256', 'body_bytes', 'parquet_path',
                        'captured_at_utc', 'etag', 'last_modified', 'validator_url', 'authorization_fingerprint')}})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': version, 'source_fingerprint': source.data_fingerprint,
                'authorization_fingerprint': source.authorization_fingerprint, 'observed_at_utc': utc_now(),
                'target_state': 'retry_cooldown', 'recheck_minimum_seconds': CNYES_UNKNOWN_BODY_RECHECK_SECONDS,
                'rows': repaired, 'accepted_as_bodies': False, 'source_freshness_verified': False,
                'body_payloads_references_and_original_clocks_changed': False,
                'source_refusals_leases_and_finite_cohorts_changed': False}, sort_keys=True)))
            self.metrics.count('cnyes', 'retained_validation_failures_scheduled_for_recheck', len(repaired))

    def migrate_unknown_cnyes_identity_rechecks(self):
        # A current native page may later recover its own declarations. Keep
        # a mismatch negative until a new complete response passes every gate;
        # four real terminal failures recovered unchanged in v75 probes.
        self._migrate_unknown_cnyes_parser_rechecks(
            error_code='article_identity_not_verified', lane='identity',
            version=CNYES_UNKNOWN_IDENTITY_RECHECK_CONTRACT_VERSION)

    def _migrate_unknown_cnyes_parser_rechecks(self, *, error_code, lane, version):
        """Once per source/repair ABI, preserve old observations in a retry lane.

        The failure-state index limits this to the old missing-body cohort,
        not the millions of pending or saved articles. No publisher request,
        source refusal, lease, body, original clock or attempt count is reset.
        """
        source = self.registry.sources.get('cnyes')
        if not source or not source.allowed or source.acquisition_mode == 'finite':
            return
        marker = f'unknown_cnyes_{lane}_rechecks_v{version}:' + source.data_fingerprint
        if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
            return
        now = time.time()
        with self.metrics.measure(f'unknown_{lane}_recheck_migration', 'cnyes'), self.db:
            candidates = self.db.execute(
                "SELECT id,provider,url,body_sha256,due,attempts,last_checked_at_utc "
                "FROM articles INDEXED BY dispatch WHERE provider='cnyes' AND state=? "
                "AND error_code=? AND body_sha256 IS NULL AND last_checked_at_utc IS NOT NULL "
                "AND lease_owner IS NULL AND lease_until IS NULL", (error_code, error_code)).fetchall()
            repaired = []
            for candidate in candidates:
                row = dict(candidate)
                if not self.unknown_cnyes_body_recheck_allowed(source, row):
                    continue
                try:
                    clock = datetime.fromisoformat(row['last_checked_at_utc'].replace('Z', '+00:00'))
                    if clock.tzinfo is None:
                        continue
                    due = max(now, row['due'], clock.timestamp() + CNYES_UNKNOWN_BODY_RECHECK_SECONDS)
                except (TypeError, ValueError, OverflowError):
                    continue
                self.db.execute("UPDATE articles SET state='retry_cooldown',due=? WHERE id=?", (due, row['id']))
                repaired.append({'url': row['url'], 'previous_last_checked_at_utc': row['last_checked_at_utc'],
                                 'attempts_preserved': row['attempts'], 'previous_due': row['due'], 'due': due})
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'contract_version': version,
                'source_fingerprint': source.data_fingerprint, 'observed_at_utc': utc_now(),
                'target_state': 'retry_cooldown', 'original_error_code': error_code,
                'recheck_minimum_seconds': CNYES_UNKNOWN_BODY_RECHECK_SECONDS,
                'rows': repaired, 'accepted_as_bodies': False,
                'source_refusals_leases_stored_heads_and_finite_cohorts_changed': False}, sort_keys=True)))
            self.metrics.count('cnyes', f'unknown_{lane}_failures_scheduled_for_recheck', len(repaired))

    def migrate_parser_repair_lanes(self):
        """Keep previously observed parser repairs out of first-download work.

        Once per source capture/dispatch ABI, move only unleased pending rows
        with a real previous parser-failure clock to the bounded retry lane.
        No due time, attempt count, original error/clock, stored head or source
        refusal is reset. A later parser change gets its own one-time marker;
        unchanged owner starts never rescan pending history for this migration.
        """
        for source in self.registry.sources.values():
            if not source.allowed:
                continue
            marker = ('parser_repair_retry_lane_v1:' + source.provider + ':'
                      + source.data_fingerprint + ':' + str(ARTICLE_DISPATCH_CONTRACT_VERSION))
            if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
                continue
            predicate = ("provider=? AND state='pending' AND error_code IN "
                         "('body_not_found','article_attribution_not_verified') "
                         "AND last_checked_at_utc IS NOT NULL AND lease_owner IS NULL AND lease_until IS NULL")
            with self.metrics.measure('parser_repair_lane_migration', source.provider), self.db:
                count, stored = self.db.execute('SELECT count(*),coalesce(sum(body_sha256 IS NOT NULL),0) '
                                                'FROM articles WHERE ' + predicate, (source.provider,)).fetchone()
                self.db.execute("UPDATE articles SET state='retry' WHERE " + predicate, (source.provider,))
                self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                    'dispatch_contract_version': ARTICLE_DISPATCH_CONTRACT_VERSION,
                    'source_fingerprint': source.data_fingerprint, 'rows_moved': count,
                    'stored_body_rechecks_preserved': stored, 'observed_at_utc': utc_now(),
                    'previous_state': 'pending', 'target_state': 'retry',
                    'previous_parser_outcomes': ['body_not_found', 'article_attribution_not_verified'],
                    'original_error_clock_attempts_due_lease_and_body_preserved': True,
                    'http_refusals_or_unobserved_first_downloads_changed': False}, sort_keys=True)))
                self.metrics.count(source.provider, 'observed_parser_repairs_moved_to_retry_lane', count)

    def record_scheduling_only_discovery_guard(self, marker, source, parser, error):
        """Durably skip the unchanged parser across later owner restarts.

        The current discovery ABI remains part of the marker: a real later
        XML/envelope ABI upgrade still gets its original migration. No source
        request, successful parse or body acceptance is asserted here.
        """
        previous = self.db.execute('SELECT value FROM queue_settings WHERE key=?',
            ('source_capture_fingerprint:' + source.provider,)).fetchone()
        identity = self.db.execute('SELECT value FROM queue_settings WHERE key=?',
            ('source_parser_repair_fingerprint:' + source.provider,)).fetchone()
        if (not previous or not identity or previous[0] == source.data_fingerprint
                or parser_repair_changed(source, previous[0], identity[0])):
            raise ValueError('proven_scheduling_only_discovery_migration_required')
        with self.db:
            self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                'new_discovery_fingerprint': parser, 'jobs': [], 'previous_error': error,
                'old_source_fingerprint': previous[0], 'new_source_fingerprint': source.data_fingerprint,
                'parser_repair_identity_before': json.loads(identity[0]),
                'parser_repair_identity_after': parser_repair_identity(source),
                'scheduling_only_capture_change': True, 'source_capture_contract_changed': True,
                'source_requests_or_acceptance_asserted': False, 'article_or_source_outcomes_reset': False,
                'http_refusals_requeued': False, 'observed_at_utc': utc_now()}, sort_keys=True)))

    def record_feed_body_only_discovery_guard(self, prefix, source, parser, error):
        """Do not replay an already-applied XML/rights migration for RSS prose.

        Compatibility is derived from the same exact source/rights payload,
        with only the reviewed body ABI added. A real XML/envelope contract
        change alters both discovery digests and cannot find this old guard.
        """
        from downloader.news_fulltext import fulltext_feed_discovery_fingerprints

        if not source.prior_fulltext_feed_data_fingerprint:
            return False
        for previous in fulltext_feed_discovery_fingerprints(source)[1:]:
            old_marker = prefix + source.provider + ':' + previous
            if not self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (old_marker,)).fetchone():
                continue
            marker = prefix + source.provider + ':' + parser
            with self.db:
                self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                    'new_discovery_fingerprint': parser, 'previous_migration_marker': old_marker,
                    'jobs': [], 'previous_error': error, 'feed_body_only_capture_change': True,
                    'xml_and_bulk_rights_contracts_unchanged': True,
                    'source_capture_contract_changed': False, 'source_requests_or_acceptance_asserted': False,
                    'article_or_source_outcomes_reset': False, 'http_refusals_requeued': False,
                    'observed_at_utc': utc_now()}, sort_keys=True)))
            return True
        return False

    def recheck_rss_metadata_parser(self, *, skip_providers=()):
        """One retry of registered invalid XML jobs under the new discovery ABI.

        The article capture contract did not change: do not re-fetch already
        saved bodies or reset a publisher's refusal/cooldown to fix discovery.
        Preserve the previous failure and deadline in the independent audit.
        """
        from downloader.news_fulltext import discovery_fingerprint
        from downloader.news_fulltext_feed import feed_page

        for source in self.registry.sources.values():
            if not source.allowed or not source.fulltext_feeds or source.acquisition_mode == 'finite':
                continue
            parser = discovery_fingerprint(source)
            marker = 'rss_xml_controls_parser_recheck:' + source.provider + ':' + parser
            if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
                continue
            if self.record_feed_body_only_discovery_guard('rss_xml_controls_parser_recheck:',
                    source, parser, 'invalid_feed'):
                continue
            if source.provider in skip_providers:
                self.record_scheduling_only_discovery_guard(marker, source, parser, 'invalid_feed')
                continue
            repaired = []
            with self.db:
                for row in self.db.execute("SELECT url,due,attempts,parser_fingerprint FROM discovery WHERE provider=? "
                    "AND kind='rss_fulltext' AND error_code='invalid_feed'", (source.provider,)).fetchall():
                    if row['url'].split('?', 1)[0] not in source.fulltext_feeds or row['parser_fingerprint'] == parser:
                        continue
                    try:
                        feed_page(row['url'])
                    except NewsError:
                        continue
                    self.db.execute('UPDATE discovery SET due=0,etag=NULL,last_modified=NULL,parser_fingerprint=NULL WHERE url=?', (row['url'],))
                    repaired.append(dict(row))
                self.db.execute('INSERT OR REPLACE INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                    'new_discovery_fingerprint': parser, 'jobs': repaired, 'previous_error': 'invalid_feed',
                    'source_capture_contract_changed': False, 'http_refusals_requeued': False,
                    'observed_at_utc': utc_now()}, sort_keys=True)))
                self.counter('rss_xml_controls_parser_jobs_requeued', len(repaired))

    def recheck_restricted_bulk_pages(self, *, skip_providers=()):
        """Once per discovery ABI, resume a mixed page's permitted identities.

        Keep the old outcome/deadline/attempts as evidence. No body policy,
        article state, source cooldown, HTTP refusal or removed endpoint is
        reset. A current mixed-page metadata checkpoint stays on its own due
        time; this only repairs older jobs that could strand the page chain.
        """
        from downloader.news_fulltext import discovery_fingerprint
        from downloader.news_fulltext_bulk import wordpress_base, wordpress_page
        from downloader.news_fulltext_feed import feed_page

        for source in self.registry.sources.values():
            bases = {'rss_fulltext': source.fulltext_feeds, 'wordpress_posts': source.wordpress_apis,
                     'cnyes_news': source.cnyes_apis}
            if not source.allowed or source.acquisition_mode == 'finite' or not any(bases.values()):
                continue
            parser = discovery_fingerprint(source)
            marker = 'mixed_bulk_scope_continuation:' + source.provider + ':' + parser
            if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
                continue
            if self.record_feed_body_only_discovery_guard('mixed_bulk_scope_continuation:',
                    source, parser, 'bulk_response_contains_restricted_text'):
                continue
            if source.provider in skip_providers:
                self.record_scheduling_only_discovery_guard(marker, source, parser, 'bulk_response_contains_restricted_text')
                continue
            repaired = []
            with self.db:
                rows = self.db.execute("SELECT url,kind,due,attempts,parser_fingerprint FROM discovery "
                    "WHERE provider=? AND error_code='bulk_response_contains_restricted_text'",
                    (source.provider,)).fetchall()
                for row in rows:
                    if (row['due'] == 0 or row['parser_fingerprint'] == parser
                            or wordpress_base(row['url']) not in bases.get(row['kind'], ())):
                        continue
                    try:
                        page = feed_page(row['url']) if row['kind'] == 'rss_fulltext' else wordpress_page(row['url'])
                        if not 1 <= page <= (30 if row['kind'] == 'cnyes_news' else 100000):
                            continue
                    except (NewsError, ValueError, TypeError):
                        continue
                    self.db.execute('UPDATE discovery SET due=0,etag=NULL,last_modified=NULL,parser_fingerprint=NULL WHERE url=?',
                                    (row['url'],))
                    repaired.append(dict(row))
                self.db.execute('INSERT INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                    'new_discovery_fingerprint': parser, 'jobs': repaired,
                    'previous_error': 'bulk_response_contains_restricted_text',
                    'source_capture_contract_changed': False, 'article_or_source_outcomes_reset': False,
                    'http_refusals_requeued': False, 'observed_at_utc': utc_now()}, sort_keys=True)))
                self.counter('mixed_bulk_scope_pages_requeued', len(repaired))

    def recheck_changed_feed_parser(self, prior_sources, prior_parsers=None):
        """Re-evaluate failed RSS rights parsing once per changed contract.

        A prose word such as 'paywall' used to reject a whole public feed page.
        Only its exact registered RSS parser job is requeued. Preserve prior
        item errors/deadlines in an audit record and never reset HTTP refusals,
        provider rate limits, healthy pages or article leases.
        """
        from downloader.news_fulltext_feed import feed_page

        for source in self.registry.sources.values():
            previous = prior_sources.get('source_capture_fingerprint:' + source.provider)
            if (not source.allowed or not source.fulltext_feeds or not previous
                    or not parser_repair_changed(source, previous,
                        (prior_parsers or {}).get('source_parser_repair_fingerprint:' + source.provider))):
                continue
            marker = 'rss_parser_recheck:' + source.provider + ':' + source.data_fingerprint
            if self.db.execute('SELECT 1 FROM queue_settings WHERE key=?', (marker,)).fetchone():
                continue
            repaired = []
            with self.db:
                rows = self.db.execute('SELECT url,due,attempts FROM discovery WHERE provider=? '
                    "AND kind='rss_fulltext' AND error_code='bulk_response_contains_restricted_text'",
                    (source.provider,)).fetchall()
                for row in rows:
                    url = row['url']
                    if url.split('?', 1)[0] not in source.fulltext_feeds:
                        continue
                    try:
                        feed_page(url)
                    except NewsError:
                        continue
                    self.db.execute('UPDATE discovery SET due=0,etag=NULL,last_modified=NULL,parser_fingerprint=NULL WHERE url=?', (url,))
                    repaired.append({'url': url, 'previous_error': 'bulk_response_contains_restricted_text',
                                     'previous_deadline': row['due'], 'previous_attempts': row['attempts']})
                self.db.execute('INSERT OR REPLACE INTO queue_settings VALUES (?,?)', (marker, json.dumps({
                    'old_source_fingerprint': previous, 'new_source_fingerprint': source.data_fingerprint,
                    'jobs': repaired, 'http_refusals_requeued': False, 'observed_at_utc': utc_now()}, sort_keys=True)))
                self.counter('rss_changed_parser_jobs_requeued', len(repaired))

    def reconcile_successful_feed_rechecks(self):
        """Retire stale RSS error projections after proven parser recovery.

        Older successful RSS parses did not clear item errors. Only an exact
        job previously requeued by this source's changed-contract record, now
        successfully checked under the current parser, can retire old errors.
        Archive them in the queue audit; do not erase a subsequent item failure.
        """
        from downloader.news_fulltext import discovery_fingerprint

        for source in self.registry.sources.values():
            marker = 'rss_parser_recheck:' + source.provider + ':' + source.data_fingerprint
            saved = self.db.execute('SELECT value FROM queue_settings WHERE key=?', (marker,)).fetchone()
            if not source.allowed or not source.fulltext_feeds or not saved:
                continue
            recovery = json.loads(saved[0])
            for job in recovery['jobs']:
                url, recovery_time = job['url'], recovery['observed_at_utc']
                proof = self.db.execute('SELECT error_code,last_checked_at_utc,parser_fingerprint,response_sha256 '
                                       'FROM discovery WHERE url=? AND provider=? AND kind=\'rss_fulltext\'',
                                       (url, source.provider)).fetchone()
                if (not proof or proof['error_code'] or not proof['response_sha256']
                        or proof['parser_fingerprint'] != discovery_fingerprint(source)
                        or not proof['last_checked_at_utc'] or proof['last_checked_at_utc'] <= recovery_time):
                    continue
                old = [dict(row) for row in self.db.execute('SELECT * FROM bulk_item_errors WHERE request_url=? '
                    'AND provider=? AND observed_at_utc<?', (url, source.provider, recovery_time))]
                if not old:
                    continue
                with self.db:
                    self.db.execute('INSERT OR REPLACE INTO queue_settings VALUES (?,?)', (
                        'rss_resolved_item_errors:' + hashlib.sha256((marker + url).encode()).hexdigest(),
                        json.dumps({'source_recovery_marker': marker, 'current_source_response_sha256': proof['response_sha256'],
                            'successful_check_at_utc': proof['last_checked_at_utc'], 'retired_projection': old,
                            'observed_at_utc': utc_now(), 'article_or_source_outcomes_reset': False}, sort_keys=True)))
                    self.db.execute('DELETE FROM bulk_item_errors WHERE request_url=? AND provider=? AND observed_at_utc<?',
                                    (url, source.provider, recovery_time))
                    self.counter('rss_resolved_stale_item_errors', len(old))

    def recheck_changed_cnyes_parser(self, previous_fingerprint, previous_parser_identity=None):
        """One retry of old parser failures; preserve source refusal evidence.

        Only an old circuit's exact failed job is due under a genuinely changed
        source contract. Keep its old errors/deadlines in the circuit table.
        Unchanged restarts cannot erase rate limits, leases or retry outcomes.
        """
        source = self.registry.sources.get('cnyes')
        if (not source or not source.allowed or not previous_fingerprint
                or not parser_repair_changed(source, previous_fingerprint, previous_parser_identity)):
            return
        repaired = []
        with self.db:
            for row in self.db.execute('SELECT request_url,error_code,not_before FROM bulk_endpoint_cooldowns '
                "WHERE provider='cnyes' AND data_fingerprint!=? "
                "AND error_code IN ('bulk_all_items_unusable','bulk_pagination_totals_invalid')", (source.data_fingerprint,)).fetchall():
                url = row['request_url']
                if url.split('?', 1)[0] not in source.cnyes_apis:
                    continue
                count = self.db.execute('UPDATE discovery SET due=0,etag=NULL,last_modified=NULL,parser_fingerprint=NULL '
                    "WHERE provider='cnyes' AND kind='cnyes_news' AND url=? AND error_code=? AND superseded_by_windows_json IS NULL",
                    (url, row['error_code'])).rowcount
                if count:
                    repaired.append({'url': url, 'previous_error': row['error_code'], 'previous_endpoint_deadline': row['not_before']})
            self.db.execute('INSERT OR REPLACE INTO queue_settings VALUES (?,?)', (
                'cnyes_parser_recheck:' + source.data_fingerprint,
                json.dumps({'old_source_fingerprint': previous_fingerprint,
                            'new_source_fingerprint': source.data_fingerprint, 'jobs': repaired,
                            'http_refusals_requeued': False, 'observed_at_utc': utc_now()}, sort_keys=True)))
            self.counter('cnyes_changed_parser_jobs_requeued', len(repaired))

    @staticmethod
    def cnyes_partition_retry_deadline(jobs):
        from urllib.parse import parse_qs
        return max((row[1] for row in jobs if row[2] is not None and not (
            row[2] == 'discovery_http_422' and int(parse_qs(urlsplit(row[0]).query).get('page', ['1'])[0]) > 30)), default=0)

    def observe_bulk_coverage(self, base_url, provider, total_articles, total_pages, observed_at_utc):
        """Preserve the source clock and update counts in the caller's transaction."""
        self.db.execute('''INSERT INTO bulk_api_coverage VALUES (?,?,?,?,?)
            ON CONFLICT(base_url) DO UPDATE SET provider=excluded.provider,
                total_articles=excluded.total_articles,total_pages=excluded.total_pages,
                observed_at_utc=excluded.observed_at_utc''',
            (base_url, provider, total_articles, total_pages, observed_at_utc))

    def partition_cnyes_window(self, url, pages, source, *, existing_jobs=None):
        """Schedule exact source-date children, not a history-completeness proof.

        Keep every old page, outcome, cache validator, attempt and deadline.
        Failed parent pages defer new children until their existing deadline;
        only the obsolete page>30 input error is not an access prohibition.
        Old source totals/pages/gaps remain inspectable after retirement. The
        caller supplies actual validated pagination, live or retained.
        Migration passes its one-walk job index, avoiding one category scan per
        dense day. A single live split uses the existing exact endpoint seek.
        """
        from downloader.news_fulltext_bulk import cnyes_history_priority, cnyes_scope, cnyes_window_partitions, wordpress_base
        from urllib.parse import parse_qs

        children = cnyes_window_partitions(url, pages)
        if not children:
            return []
        endpoint, scope = wordpress_base(url), cnyes_scope(url)
        if not source.allowed or endpoint not in source.cnyes_apis:
            raise NewsError('cnyes_window_partition_unregistered_endpoint')
        previous = self.db.execute('SELECT child_urls_json FROM bulk_window_splits WHERE scope_url=?', (scope,)).fetchone()
        if previous:
            if json.loads(previous[0]) != children:
                raise NewsError('cnyes_window_partition_conflict')
            from downloader.news_fulltext_cnyes_history import index_children
            index_children(self, scope, source.provider, children)
            return children
        if existing_jobs is None:
            query = parse_qs(urlsplit(url).query)
            existing_jobs = self.db.execute(
                "SELECT url,due,error_code,superseded_by_windows_json FROM discovery "
                "WHERE url>=? AND url<? AND kind='cnyes_news' "
                "AND instr(replace(url,'?','&')||'&',?)>0 AND instr(replace(url,'?','&')||'&',?)>0",
                (endpoint + '?', endpoint + '@', '&startAt=' + query['startAt'][0] + '&',
                 '&endAt=' + query['endAt'][0] + '&')).fetchall()
        owned = [row for row in existing_jobs if cnyes_scope(row[0]) == scope]
        deferred_until = self.cnyes_partition_retry_deadline(owned)
        split_json = json.dumps(children)
        self.db.execute('INSERT INTO bulk_window_splits VALUES (?,?,?,?)', (scope, source.provider, split_json, utc_now()))
        from downloader.news_fulltext_cnyes_history import index_children
        index_children(self, scope, source.provider, children)
        self.db.executemany('UPDATE discovery SET superseded_by_windows_json=? WHERE url=?',
                            ((split_json, row[0]) for row in owned))
        self.db.executemany("INSERT INTO discovery(url,kind,provider,priority,due) VALUES (?,'cnyes_news',?,?,?) "
                            'ON CONFLICT(url) DO UPDATE SET due=max(discovery.due,excluded.due) '
                            'WHERE discovery.superseded_by_windows_json IS NULL AND discovery.due<excluded.due',
                            ((child, source.provider, cnyes_history_priority(child), deferred_until) for child in children))
        # Scheduling is not acquisition: never erase an old gap merely because
        # its replacement pages are queued. Child coverage is verified later.
        self.db.execute('INSERT OR IGNORE INTO bulk_window_gaps VALUES (?,?,?,?)',
                        (scope, source.provider, 'cnyes_publication_day_partition_pending', utc_now()))
        return children

    def migrate_cnyes_window_dispatch(self):
        """Once per scheduler/bulk ABI, repair legacy UTC-day cap scopes.

        Actual retained first-page evidence can directly seed date children;
        no redundant parent fetch, source-body ABI change or refusal reset.
        Without that evidence require one real parent response. Genuine
        single source dates retain the old cap and permitted-page recovery.
        """
        from downloader.news_fulltext_bulk import (CNYES_WINDOW_PARTITION_CONTRACT_VERSION,
            cnyes_history_priority, cnyes_scope, cnyes_url, cnyes_window_partitions, wordpress_base)
        from downloader.news_fulltext_policy import cnyes_bulk_fingerprint
        from urllib.parse import parse_qs

        for source in self.registry.sources.values():
            if not source.allowed or not source.cnyes_apis:
                continue
            marker = f'cnyes_window_dispatch_v{CNYES_WINDOW_DISPATCH_CONTRACT_VERSION}:' + source.provider
            fingerprint = cnyes_bulk_fingerprint(source) + ':calendar-v' + str(CNYES_WINDOW_PARTITION_CONTRACT_VERSION)
            previous = self.db.execute('SELECT value FROM queue_settings WHERE key=?', (marker,)).fetchone()
            if previous and previous[0] == fingerprint:
                continue
            scopes = {r[0]: r[1] for r in self.db.execute(
                'SELECT b.base_url,b.total_pages FROM bulk_api_coverage b '
                'LEFT JOIN bulk_window_splits s ON b.base_url=s.scope_url '
                'WHERE b.provider=? AND b.total_pages>30 AND s.scope_url IS NULL', (source.provider,))}
            jobs = {}
            first_pages = set()
            if scopes:
                # One indexed provider walk, not one endpoint-wide scan per
                # dense day, and no scan of millions of article bodies.
                for row in self.db.execute('SELECT url,due,error_code,superseded_by_windows_json FROM discovery '
                                           'WHERE provider=? AND kind=\'cnyes_news\'', (source.provider,)):
                    scope = cnyes_scope(row[0])
                    if scope in scopes:
                        jobs.setdefault(scope, []).append(tuple(row))
                first_pages = {row[0] for row in self.db.execute(
                    'SELECT p.scope_url FROM bulk_page_evidence p JOIN bulk_api_coverage c ON c.base_url=p.scope_url '
                    'LEFT JOIN bulk_window_splits s ON c.base_url=s.scope_url '
                    'WHERE c.provider=? AND c.total_pages>30 AND s.scope_url IS NULL '
                    'AND p.page=1 AND p.total=c.total_articles', (source.provider,))}
            with self.db:
                for scope, pages in scopes.items():
                    endpoint = wordpress_base(scope)
                    query = parse_qs(urlsplit(scope).query)
                    if endpoint not in source.cnyes_apis or not {'startAt', 'endAt'} <= query.keys():
                        continue  # Never expand a retired/undeclared endpoint.
                    low, high = int(query['startAt'][0]), int(query['endAt'][0])
                    if high < low:
                        continue
                    parent = cnyes_url(endpoint, start=low, end=high)
                    owned_retirement = json.dumps({'pending_partition_scope': scope})
                    partitions = cnyes_window_partitions(parent, pages)
                    if partitions and scope in first_pages:
                        self.partition_cnyes_window(parent, pages, source, existing_jobs=jobs.get(scope, []))
                        self.counter('cnyes_window_v3_retained_scopes_partitioned', 1)
                        self.counter('cnyes_window_v3_new_publication_day_children', len(partitions))
                        continue
                    if not partitions:
                        for url, due, error, retirement in jobs.get(scope, []):
                            page = int(parse_qs(urlsplit(url).query).get('page', ['1'])[0])
                            if 2 <= page <= 30 and retirement == owned_retirement:
                                self.db.execute('UPDATE discovery SET superseded_by_windows_json=NULL WHERE url=?', (url,))
                                self.counter('cnyes_window_v3_permitted_jobs_restored', 1)
                        # Retain the actual source cap, not fake hourly slices
                        # or a completeness assertion from the first 900 rows.
                        self.db.execute('INSERT OR IGNORE INTO bulk_window_gaps VALUES (?,?,?,?)',
                                        (scope, source.provider, 'cnyes_single_day_page_cap', utc_now()))
                        observed = {r[0] for r in self.db.execute(
                            'SELECT page FROM bulk_page_evidence WHERE scope_url=?', (scope,))}
                        if 1 in observed:
                            first_missing = next((p for p in range(2, min(pages, 30) + 1) if p not in observed), None)
                            if first_missing is not None:
                                child = cnyes_url(endpoint, first_missing, start=low, end=high)
                                result = self.db.execute('INSERT OR IGNORE INTO discovery(url,kind,provider,priority) '
                                    'VALUES (?,\'cnyes_news\',?,?)', (child, source.provider, cnyes_history_priority(child)))
                                self.counter('cnyes_window_v3_missing_pages_seeded', result.rowcount)
                        continue  # Leave page-1 validators and due untouched.
                    retry_deadline = self.cnyes_partition_retry_deadline(jobs.get(scope, []))
                    for url, due, error, retirement in jobs.get(scope, []):
                        page = int(parse_qs(urlsplit(url).query).get('page', ['1'])[0])
                        if page == 1 and error is None:
                            self.db.execute('UPDATE discovery SET due=?,etag=NULL,last_modified=NULL WHERE url=?', (retry_deadline, url))
                            self.counter('cnyes_window_v3_missing_evidence_reobservations', 1)
                        elif page > 1 and retirement is None:
                            self.db.execute('UPDATE discovery SET superseded_by_windows_json=? WHERE url=?',
                                            (owned_retirement, url))
                    self.db.execute('INSERT OR IGNORE INTO discovery(url,kind,provider,priority,due) VALUES '
                                    '(?,\'cnyes_news\',?,?,?)', (parent, source.provider, cnyes_history_priority(parent), retry_deadline))
                self.db.execute('INSERT OR REPLACE INTO queue_settings VALUES (?,?)', (marker, fingerprint))

    @staticmethod
    def article_dispatch_statement(*, stored_only: bool = False, undated_only: bool = False,
                                   exclude_parser_repairs: bool = False):
        # Equality precedes the partial-index predicate; current SQLite would
        # otherwise sort the entire ready state. The stored lane has constant
        # work kind and only needs date ordering. Benchmarks reuse this SQL.
        if stored_only and undated_only:
            raise ValueError('stored recheck and undated missing-body lanes are distinct')
        if undated_only:
            # SQLite does not range-seek an OR over '' / NULL through this
            # expression index. Two fixed equality seeks merge the same order
            # without scanning every dated missing body or adding another index.
            # Numbered binds keep the public three-parameter query contract.
            base = ("SELECT * FROM articles INDEXED BY dispatch_work_kind "
                    "WHERE provider=?1 AND state=?2 AND due<=?3 "
                    "AND (body_sha256 IS NULL)=1 "
                    "AND state IN ('pending','retry','retry_cooldown') ")
            return (base + "AND metadata_order_day='' UNION ALL "
                    + base + "AND metadata_order_day IS NULL ORDER BY metadata_order_day DESC LIMIT 1")
        index = 'dispatch_nonparser_retry' if exclude_parser_repairs else 'dispatch_work_kind'
        parser_filter = ("AND state IN ('retry','retry_cooldown') AND (error_code IS NULL OR "
                         "error_code NOT IN ('body_not_found','article_attribution_not_verified')) "
                         if exclude_parser_repairs else '')
        return ("SELECT * FROM articles INDEXED BY " + index + " "
                "WHERE provider=? AND state=? AND due<=? "
                + parser_filter
                + ("AND (body_sha256 IS NULL)=0 " if stored_only else "")
                + "AND state IN ('pending','retry','retry_cooldown') "
                + ("ORDER BY metadata_order_day DESC LIMIT 1" if stored_only else
                   "ORDER BY (body_sha256 IS NULL) DESC,metadata_order_day DESC LIMIT 1"))

    @staticmethod
    def retry_dispatch_statement():
        return ("SELECT * FROM articles INDEXED BY dispatch_missing_retry WHERE provider=? AND due<=? "
                "AND body_sha256 IS NULL AND error_code IS NOT NULL AND state IN ('retry','retry_cooldown') "
                "ORDER BY due,metadata_order_day DESC LIMIT 1")

    @staticmethod
    def stored_retry_dispatch_statement():
        return ("SELECT * FROM articles INDEXED BY dispatch_stored_retry WHERE provider=? AND due<=? "
                "AND body_sha256 IS NOT NULL AND error_code IS NOT NULL AND state IN ('retry','retry_cooldown') "
                "ORDER BY due,metadata_order_day DESC LIMIT 1")

    def claim(self, provider: str, lease_seconds: int, *, missing_body_burst: int = 8,
              dated_body_burst: int = 8, pending_body_burst: int = 8, cnyes_primary_body_burst: int = 8,
              stored_body_retry_burst: int = 8,
              excluded_hosts=(), excluded_origins=()):
        """Prefer missing bodies, with bounded service for stored-body rechecks.

        An independent per-provider burst survives scheduling cycles of this
        owner. Dated missing bodies retain latest-first ordering; periodically
        serve an undated missing body without inventing a publication clock.
        Stored-body rechecks and due missing-body failures each keep separate
        bounded service. The retry lane is oldest-due, not newest-publication;
        a continuously growing pending frontier cannot starve recovery. Conversely,
        regular work prefers first downloads over newer known parser repairs;
        those repairs receive their bounded independent turn. Due network
        retries retain latest-first service instead of being demoted with
        parser failures. A due access refusal yields to ready first downloads
        in the regular lane, but keeps the oldest-due retry lane's bounded turn.
        This changes no source cooldown, per-row deadline or access policy.
        A regular-lane retry must not reset the oldest-due
        lane's independent service credit; only selecting that lane does.
        Within an already awarded stored-body slot, a separate burst serves
        the oldest due failed recheck. This does not borrow missing-body work
        or let ordinary latest-first rechecks starve a stored-body failure.
        Retry deadlines
        and leases remain mandatory in every lane. Bursts are dispatch fairness,
        not publisher quotas or a completeness proof. Cnyes additionally prefers
        missing bodies without a known canonical candidate, while periodically
        serving candidate mobile views. This is not alias or field acceptance.
        """
        if type(missing_body_burst) is not int or not 1 <= missing_body_burst <= 128:
            raise ValueError('invalid missing-body recheck burst')
        if type(dated_body_burst) is not int or not 1 <= dated_body_burst <= 128:
            raise ValueError('invalid dated-body undated burst')
        if type(pending_body_burst) is not int or not 1 <= pending_body_burst <= 128:
            raise ValueError('invalid pending-body retry burst')
        if type(cnyes_primary_body_burst) is not int or not 1 <= cnyes_primary_body_burst <= 128:
            raise ValueError('invalid cnyes primary-body candidate burst')
        if type(stored_body_retry_burst) is not int or not 1 <= stored_body_retry_burst <= 128:
            raise ValueError('invalid stored-body retry burst')
        source = self.registry.sources[provider]
        if source.acquisition_mode == "finite" and not self.db.execute("SELECT 1 FROM finite_cohorts WHERE provider=?", (provider,)).fetchone():
            return None
        if not source.allowed:
            return None  # A metadata-only capability never leases article bodies.
        bursts = getattr(self, '_missing_body_dispatch_bursts', {})
        dated_bursts = getattr(self, '_dated_body_dispatch_bursts', {})
        pending_bursts = getattr(self, '_pending_body_dispatch_bursts', {})
        stored_retry_bursts = getattr(self, '_stored_retry_dispatch_bursts', {})
        recheck_turn = bursts.get(provider, 0) >= missing_body_burst
        undated_turn = dated_bursts.get(provider, 0) >= dated_body_burst
        retry_turn = pending_bursts.get(provider, 0) >= pending_body_burst
        value_burst = getattr(self, '_cnyes_primary_body_burst', 0)
        candidate_turn = provider == 'cnyes' and value_burst >= cnyes_primary_body_burst
        now = time.time()
        from downloader.news_fulltext_host_circuit import host_filtered_query
        def lookup(statement, parameters):
            statement, parameters = host_filtered_query(statement, parameters, excluded_hosts, excluded_origins=excluded_origins)
            row = self.db.execute(statement, parameters).fetchone()
            if row is not None and provider == 'cnyes':
                from downloader.news_fulltext_cnyes_work import fresh_dispatch_row
                return fresh_dispatch_row(self, row)
            return row
        with self.metrics.measure("article_dispatch"), self.db:
            # A conservative existence check uses the already-maintained
            # covering index. Empty/future-only providers need none of the
            # fairness/order lanes below. No cache or new deadline: inserts,
            # rollback and a due-clock boundary are visible on the next call.
            # A positive result still runs every original scope/host filter.
            if not self.db.execute(ARTICLE_READY_PROBE_SQL, (provider, now)).fetchone():
                self.metrics.count(provider, 'frontier_no_due_work_selections')
                return None
            lanes = (['stored'] if recheck_turn else [])
            if undated_turn:
                lanes.append('undated')
            if retry_turn:
                lanes.append('retry')
            lanes.append('regular')
            candidates = []
            for lane in lanes:
                if lane == 'retry':
                    candidate = lookup(self.retry_dispatch_statement(), (provider, now))
                    if candidate:
                        candidates.append(candidate)
                else:
                    fresh_missing_ready = False
                    for state in ("pending", "retry", "retry_cooldown"):
                        if provider == 'cnyes' and lane == 'regular':
                            from downloader.news_fulltext_cnyes_work import candidate as cnyes_candidate
                            candidate = cnyes_candidate(self, state, now, candidate_turn,
                                exclude_parser_repairs=fresh_missing_ready and state != 'pending',
                                excluded_hosts=excluded_hosts, excluded_origins=excluded_origins)
                        else:
                            candidate = None
                        if candidate is None:
                            candidate = lookup(self.article_dispatch_statement(stored_only=lane == 'stored',
                                                    undated_only=lane == 'undated',
                                                    exclude_parser_repairs=lane == 'regular' and fresh_missing_ready and state != 'pending'),
                                                    (provider, state, now))
                        if candidate:
                            candidates.append(candidate)
                            if state == 'pending' and candidate['body_sha256'] is None:
                                fresh_missing_ready = True
                if candidates:
                    break  # A lane without due work never consumes an idle slot.
            # The newer refused URL otherwise wins after every source cooldown
            # and starves older first downloads. Use the already-found, bounded
            # candidates: no new query/index, due reset or publisher request.
            # An awarded retry/stored/undated turn retains its original share.
            if lane == 'regular' and any(r['state'] == 'pending' and r['body_sha256'] is None
                                         and r['error_code'] is None for r in candidates):
                ready = [r for r in candidates if not (r['body_sha256'] is None
                         and r['state'] in {'retry', 'retry_cooldown'}
                         and r['error_code'] == 'source_access_denied')]
                if len(ready) < len(candidates):
                    self.metrics.count(provider, 'frontier_access_refusal_fairness_deferrals')
                    candidates = ready
            row = max(candidates, key=lambda r: (r['body_sha256'] is None,
                (r['cnyes_known_body_candidate'] == candidate_turn) if provider == 'cnyes' and lane == 'regular' else True,
                r["metadata_order_day"] or "")) if candidates else None
            if row is None:
                return None
            # Replace only a slot already awarded to stored-body work. Missing
            # body, undated and missing retry quotas retain exactly their share.
            # This also applies when stored work falls through the regular lane
            # because no missing bodies are due. Empty/paused failure lanes
            # preserve credit and never idle an ordinary refresh.
            oldest_stored_retry = False
            if row['body_sha256'] is not None and stored_retry_bursts.get(provider, 0) >= stored_body_retry_burst:
                failed = lookup(self.stored_retry_dispatch_statement(), (provider, now))
                if failed is not None:
                    row, oldest_stored_retry = failed, True
            claim_token = uuid.uuid4().hex
            self.db.execute("UPDATE articles SET state='inflight',attempts=attempts+1,lease_owner=?,lease_until=?,lease_token=?,recovery_lease_token=NULL WHERE id=?",
                            (self.owner, now + lease_seconds, claim_token, row["id"]))
        bursts[provider] = min(missing_body_burst, bursts.get(provider, 0) + 1) if row['body_sha256'] is None else 0
        self._missing_body_dispatch_bursts = bursts
        if row['body_sha256'] is None:
            dated_bursts[provider] = (min(dated_body_burst, dated_bursts.get(provider, 0) + 1)
                                      if row['metadata_order_day'] else 0)
            due_retry = row['state'] in {'retry', 'retry_cooldown'} and row['error_code'] is not None
            pending_bursts[provider] = (0 if lane == 'retry' else
                min(pending_body_burst, pending_bursts.get(provider, 0) + 1))
            if due_retry:
                self.metrics.count(provider, "frontier_due_missing_retry_dispatches")
                if lane == 'retry':
                    self.metrics.count(provider, 'frontier_oldest_due_retry_dispatches')
        self._dated_body_dispatch_bursts = dated_bursts
        self._pending_body_dispatch_bursts = pending_bursts
        if row['body_sha256'] is not None:
            stored_retry_bursts[provider] = (0 if oldest_stored_retry else
                min(stored_body_retry_burst, stored_retry_bursts.get(provider, 0) + 1))
            if row['state'] in {'retry', 'retry_cooldown'} and row['error_code'] is not None:
                self.metrics.count(provider, 'frontier_due_stored_retry_dispatches')
            if oldest_stored_retry:
                self.metrics.count(provider, 'frontier_oldest_due_stored_retry_dispatches')
        self._stored_retry_dispatch_bursts = stored_retry_bursts
        self.metrics.count(provider, "frontier_attempts_started")
        if provider == 'cnyes' and row['body_sha256'] is None:
            known = row['cnyes_known_body_candidate'] == 1
            self._cnyes_primary_body_burst = 0 if known else min(cnyes_primary_body_burst, value_burst + 1)
            self.metrics.count(provider, 'frontier_existing_body_candidate_dispatches' if known
                               else 'frontier_no_known_body_candidate_dispatches')
        self.metrics.count(provider, "frontier_missing_body_dispatches" if row['body_sha256'] is None else "frontier_stored_recheck_dispatches")
        if row['body_sha256'] is None and not row['metadata_order_day']:
            self.metrics.count(provider, "frontier_undated_missing_body_dispatches")
        claimed = dict(row)
        claimed['_article_claim_token'] = claim_token
        claimed['_article_claim_owner'] = self.owner
        return self._bind_saved_validators(claimed)

    @staticmethod
    def discovery_dispatch_filter(source, bulk_allowed=True, *, include_circuits=True, now=None):
        """Removed endpoints remain evidence, never an implicitly enabled job.

        Filter before LIMIT: skipping old jobs after selection could otherwise
        starve the registered RSS/API at the front of the same publisher queue.
        """
        if not source.allowed:
            feeds = source.metadata_feeds
            if not feeds:
                return "0", []
            return ("kind='metadata_feed' AND url IN (" + ','.join('?' for _ in feeds) + ") "
                    "AND NOT EXISTS (SELECT 1 FROM metadata_feed_interrupted_checkpoints AS checkpoint "
                    "WHERE checkpoint.request_url=discovery.url AND checkpoint.state='pending')", list(feeds))
        if source.acquisition_mode == "finite" or source.known_url_only:
            return "0", []  # Retain old discovery receipts, never poll them.
        clauses = ["kind NOT IN ('wordpress_posts','cnyes_news','rss_fulltext','metadata_feed')"]
        parameters = []
        if source.metadata_feeds:
            clauses.append("(kind='metadata_feed' AND url IN (" + ','.join('?' for _ in source.metadata_feeds) + "))")
            parameters.extend(source.metadata_feeds)
        if bulk_allowed:
            for kind, bases in (("wordpress_posts", source.wordpress_apis), ("cnyes_news", source.cnyes_apis),
                                ("rss_fulltext", source.fulltext_feeds)):
                if bases:
                    clauses.append("(kind=? AND substr(url,1,instr(url||'?','?')-1) IN (" + ','.join('?' for _ in bases) + "))")
                    parameters.extend((kind, *bases))
        result = '(' + ' OR '.join(clauses) + ')'
        if source.metadata_feeds:
            result += (" AND (kind!='metadata_feed' OR NOT EXISTS "
                       "(SELECT 1 FROM metadata_feed_interrupted_checkpoints AS checkpoint "
                       "WHERE checkpoint.request_url=discovery.url AND checkpoint.state='pending'))")
        if source.fulltext_feeds or source.wordpress_apis:
            result += (" AND (kind NOT IN ('rss_fulltext','wordpress_posts') OR NOT EXISTS "
                       "(SELECT 1 FROM bulk_interrupted_page_checkpoints AS checkpoint "
                       "WHERE checkpoint.request_url=discovery.url AND checkpoint.state='pending'))")
        if source.provider == 'cnyes':
            # A durable source body can outlive a crash before its list-page
            # checkpoint. Give that exact URL's bounded local recovery first
            # opportunity, without pausing other pages or publishers.
            result += (" AND (kind NOT IN ('cnyes_news','index') OR NOT EXISTS "
                       "(SELECT 1 FROM cnyes_interrupted_page_checkpoints AS checkpoint "
                       "WHERE checkpoint.request_url=discovery.url AND checkpoint.state='pending'))")
            from downloader.news_fulltext_cnyes_index import ENDPOINT, request_failure_scope_guard
            if getattr(source,'cnyes_index_api',''):
                from downloader.news_fulltext_cnyes_index import compatible_fingerprints
                versions = compatible_fingerprints(source)
                scope_guard, scope_parameters = request_failure_scope_guard(source)
                result += (" AND (kind!='index' OR substr(url,1,instr(url||'?','?')-1)!=? OR NOT EXISTS "
                           "(SELECT 1 FROM bulk_endpoint_cooldowns AS circuit WHERE circuit.provider=? "
                           "AND circuit.endpoint=? AND circuit.data_fingerprint IN ("
                           + ','.join('?' for _ in versions) + ") AND circuit.not_before>?"
                           + scope_guard + "))")
                parameters.extend((ENDPOINT,source.provider,ENDPOINT,*versions,
                                   time.time() if now is None else now))
                parameters.extend(scope_parameters)
                # A verified smaller source list may retire only its old page
                # pointers. Keep their jobs/errors and suppress those exact
                # URLs until a later first page advertises them again.
                result += (" AND (kind!='index' OR NOT EXISTS (SELECT 1 FROM cnyes_index_revision_retired AS retired "
                           "WHERE retired.url=discovery.url AND retired.index_fingerprint=? "
                           "AND retired.authorization_fingerprint=? AND retired.active=1))")
                parameters.extend((source.cnyes_index_data_fingerprint, source.authorization_fingerprint))
                # A page response may not be usable in every revision phase.
                # Filter before LIMIT and wake calculation: a due old page
                # must not spin while the new first-page anchor is waiting.
                scope_expr = ("(? || '?endAt=' || substr(discovery.url,instr(discovery.url,'&endAt=')+7) "
                              "|| '&limit=30&startAt=' || substr(discovery.url,instr(discovery.url,'&startAt=')+9, "
                              "instr(discovery.url,'&endAt=')-instr(discovery.url,'&startAt=')-9))")
                page_expr = ("CAST(substr(discovery.url,instr(discovery.url,'&page=')+6,"
                             "instr(discovery.url,'&startAt=')-instr(discovery.url,'&page=')-6) AS INTEGER)")
                valid_anchor = ("typeof(revision.anchor_total)='integer' AND revision.anchor_total>=0 "
                    "AND typeof(revision.anchor_pages)='integer' AND revision.anchor_pages BETWEEN 1 AND 100000 "
                    "AND typeof(revision.anchor_ids_sha256)='text' AND length(revision.anchor_ids_sha256)=64 "
                    "AND revision.anchor_ids_sha256 NOT GLOB '*[^a-f0-9]*' "
                    "AND typeof(revision.anchor_response_sha256)='text' AND length(revision.anchor_response_sha256)=64 "
                    "AND revision.anchor_response_sha256 NOT GLOB '*[^a-f0-9]*'")
                result += (" AND (kind!='index' OR substr(url,1,instr(url||'?','?')-1)!=? OR NOT EXISTS "
                           "(SELECT 1 FROM cnyes_index_revision_rounds AS revision WHERE revision.scope_url="
                           + scope_expr + " AND revision.index_fingerprint=? AND revision.authorization_fingerprint=? "
                           "AND CASE WHEN typeof(revision.round_id)!='text' OR length(revision.round_id)!=64 "
                           "OR revision.round_id GLOB '*[^a-f0-9]*' OR typeof(revision.recheck_id)!='text' "
                           "OR length(revision.recheck_id)!=64 OR revision.recheck_id GLOB '*[^a-f0-9]*' THEN 1 "
                           "WHEN revision.phase='anchor' THEN " + page_expr + "!=1 "
                           "WHEN revision.phase='verify' AND " + valid_anchor + " THEN " + page_expr + "!=1 "
                           "WHEN revision.phase='pages' AND " + valid_anchor + " THEN (" + page_expr + "<2 OR " + page_expr
                           + ">revision.anchor_pages) ELSE 1 END))")
                parameters.extend((ENDPOINT, ENDPOINT, source.cnyes_index_data_fingerprint,
                                   source.authorization_fingerprint))
            else:
                result += " AND (kind!='index' OR substr(url,1,instr(url||'?','?')-1)!=?)"
                parameters.append(ENDPOINT)
        if source.cnyes_apis and bulk_allowed and include_circuits:
            result += (" AND (kind!='cnyes_news' OR NOT EXISTS (SELECT 1 FROM bulk_endpoint_cooldowns AS circuit "
                       "WHERE circuit.provider=? AND circuit.endpoint=substr(discovery.url,1,instr(discovery.url||'?','?')-1) "
                       "AND circuit.data_fingerprint=? AND circuit.not_before>?))")
            parameters.extend((source.provider, source.data_fingerprint,
                               time.time() if now is None else now))
        return result, parameters

    @staticmethod
    def discovery_candidates_query(source, limit, *, bulk_allowed=True, excluded_origins=(), excluded_hosts=()):
        """Apply origin filters only to the outer row before its bounded LIMIT.

        Endpoint cooldowns contain correlated WHEREs and literal question
        marks. Never run the article-lane bind/filter rewrite over those guards.
        """
        from downloader.news_fulltext_host_circuit import host_filtered_query
        # SQLite cannot prove a partial-index predicate once the finite-scope
        # WHERE 0 is constant-folded. Keep that explicit no-discovery query
        # free of an index hint; it must remain a no-work result, not a crash.
        index_hint = '' if (source.acquisition_mode == 'finite' or source.known_url_only
                            or not source.request_enabled) else ' INDEXED BY discovery_ready_order'
        statement, binds = host_filtered_query(
            'SELECT * FROM discovery' + index_hint +
            ' WHERE provider=? AND due<=? AND superseded_by_windows_json IS NULL',
            (source.provider, time.time()), excluded_hosts, excluded_origins=excluded_origins, discovery_url=True)
        dispatch_filter, parameters = NewsQueue.discovery_dispatch_filter(source, bulk_allowed)
        statement += (" AND " + dispatch_filter + " ORDER BY kind='feed' DESC,"
                      "kind IN ('wordpress_posts','cnyes_news','rss_fulltext') DESC,priority,due,url LIMIT ?")
        return statement, (*binds, *parameters, limit)

    def discovery_candidates(self, source, limit, *, bulk_allowed=True, excluded_origins=(), excluded_hosts=()):
        statement, binds = self.discovery_candidates_query(source, limit, bulk_allowed=bulk_allowed,
                                                           excluded_origins=excluded_origins, excluded_hosts=excluded_hosts)
        with self.metrics.measure('discovery_dispatch', source.provider):
            cache = getattr(self, '_cnyes_revision_empty_selection', None)
            if cache is not None and cache.hit(source, limit, bulk_allowed, excluded_origins, excluded_hosts):
                self.metrics.count(source.provider, 'discovery_revision_empty_cache_hits')
                return []
            readiness_rows = len(self.db.execute(DISCOVERY_READINESS_PROBE_SQL, binds[:2]).fetchall())
            if not readiness_rows:
                self.metrics.count(source.provider, 'discovery_idle_index_skips')
                return []
            # Any due row is only a reason to run the original selection. It
            # does not grant permission: endpoint circuits, origin exclusions,
            # finite scope, stable priority/ties and LIMIT still apply there.
            statement = discovery_selection_sql(statement, readiness_rows)
            self.metrics.count(source.provider, 'discovery_sparse_due_index_selections'
                if readiness_rows <= DISCOVERY_DUE_LOOKAHEAD_ROWS else 'discovery_dense_priority_index_selections')
            rows = self.db.execute(statement, binds).fetchall()
            if not rows and source.provider == 'cnyes':
                from downloader.news_fulltext_cnyes_dispatch_cache import maybe_record
                maybe_record(self, source, limit, bulk_allowed, excluded_origins, excluded_hosts)
            return rows

    def discovery_cooldown_deadline(self, source, bulk_allowed, now, excluded_origins=(), excluded_hosts=()):
        """Conservatively wake when a current discovery gate can change.

        This scans the provider's small cooldown tables, not its discovery
        frontier. A deadline is only a reason to re-evaluate the canonical
        dispatch/permission filters; it never clears a gate or sends a request.
        A stale circuit without a job may cause one harmless early wake, not a
        repeating spin, because only future deadlines are included.
        """
        if not source.allowed or source.acquisition_mode == 'finite' or source.known_url_only:
            return None
        deadlines = []
        if (not bulk_allowed and not source.cnyes_apis
                and (source.wordpress_apis or source.fulltext_feeds)):
            row = self.db.execute(
                'SELECT not_before FROM bulk_adapter_cooldowns '
                'WHERE provider=? AND data_fingerprint=? AND not_before>?',
                (source.provider, source.data_fingerprint, now)).fetchone()
            if row and type(row[0]) in (int, float) and math.isfinite(row[0]):
                deadlines.append(row[0])
        if source.cnyes_apis or (source.provider == 'cnyes' and source.cnyes_index_api):
            from downloader.news_fulltext_cnyes_index import ENDPOINT, compatible_fingerprints
            index_versions = set(compatible_fingerprints(source)) if source.provider == 'cnyes' and source.cnyes_index_api else set()
            api_endpoints = frozenset(source.cnyes_apis) if bulk_allowed else frozenset()
            for endpoint, fingerprint, deadline in self.db.execute(
                    'SELECT endpoint,data_fingerprint,not_before FROM bulk_endpoint_cooldowns '
                    'WHERE provider=? AND not_before>?', (source.provider, now)):
                index_gate = endpoint == ENDPOINT and fingerprint in index_versions
                api_gate = endpoint in api_endpoints and fingerprint == source.data_fingerprint
                if ((index_gate or api_gate) and type(deadline) in (int, float) and math.isfinite(deadline)
                        and urlsplit(endpoint).hostname not in excluded_hosts
                        and not any(endpoint.startswith(origin + '/') for origin in excluded_origins)):
                    deadlines.append(deadline)
        return min(deadlines) if deadlines else None

    def _unscoped_article_wake_deadlines(self, providers, dispatch_after):
        """Read indexed article deadlines for unscoped sources in bounded batches."""
        deadlines = {}
        for start in range(0, len(providers), _ARTICLE_WAKE_BATCH_SIZE):
            chunk = providers[start:start + _ARTICLE_WAKE_BATCH_SIZE]
            bindings = (*chunk, *((dispatch_after,) * 3 if dispatch_after is not None else ()))
            statement = _article_wake_batch_sql(len(chunk), dispatch_after is not None)
            for provider, pending, retry, retry_cooldown in self.db.execute(statement, bindings):
                due = min((item for item in (pending, retry, retry_cooldown) if item is not None), default=None)
                if due is not None:
                    deadlines[provider] = due
        return deadlines

    def next_wake_delay(self, provider_cooldowns: dict, maximum: float = 60, *, request_scope_cooldowns=None,
                        provider_ids=None, include_articles=True, include_discovery=True, include_local=True,
                        dispatch_after=None) -> float:
        """Use indexed deadlines; optional filters describe a dispatch opportunity.

        ``dispatch_after`` excludes work already offered to this dispatcher.
        A deadline crossing during that offer is still included, even if it has
        passed by the time this method reads it. Such a row may cause one more
        dispatch round, but an unclaimable old row cannot cause a hot loop.
        """
        now, deadlines, eligible = time.time(), [], []
        for provider, source in self.registry.sources.items():
            if not source.request_enabled or provider_ids is not None and provider not in provider_ids:
                continue
            scopes = (request_scope_cooldowns or {}).get(provider, {})
            hosts = {host: until for host, until in scopes.get('hosts', {}).items() if until > now}
            origins = {origin: until for origin, until in scopes.get('origins', {}).items() if until > now}
            eligible.append((provider, source, hosts, origins))
        unscoped = [provider for provider, source, hosts, origins in eligible
                    if include_articles and source.allowed and not hosts and not origins]
        article_deadlines = self._unscoped_article_wake_deadlines(unscoped, dispatch_after)
        for provider, source, hosts, origins in eligible:
            # Expiration permits an actual policy/request probe, not success.
            # Paused rows with due=0 must not create repeated empty cycles.
            earliest = list(hosts.values()) + list(origins.values())
            from downloader.news_fulltext_host_circuit import host_filtered_query
            if include_articles and source.allowed:
                if not hosts and not origins:
                    due = article_deadlines.get(provider)
                    if due is not None:
                        earliest.append(due)
                else:
                    for state in ("pending", "retry", "retry_cooldown"):
                        after_sql = ' AND due>?' if dispatch_after is not None else ''
                        parameters = (provider, state, dispatch_after) if dispatch_after is not None else (provider, state)
                        statement, binds = host_filtered_query(
                            'SELECT due FROM articles INDEXED BY dispatch WHERE provider=? AND state=?' + after_sql
                            + ' ORDER BY due LIMIT 1', parameters, tuple(hosts), excluded_origins=tuple(origins))
                        row = self.db.execute(statement, binds).fetchone()
                        if row:
                            earliest.append(row[0])
            if include_discovery:
                bulk_allowed = self.bulk_allowed(source, now)
                # An unusable bulk adapter must not hold HTML/RSS behind its timer.
                cache = getattr(self, '_cnyes_revision_empty_selection', None)
                cache_deadline = (cache.wake_deadline(source, bulk_allowed, tuple(origins), tuple(hosts))
                                  if cache is not None else None)
                if cache_deadline is not None:
                    if dispatch_after is None or cache_deadline > dispatch_after:
                        earliest.append(cache_deadline)
                else:
                    dispatch_filter, parameters = self.discovery_dispatch_filter(source, bulk_allowed, now=now)
                    after_sql = ' AND due>?' if dispatch_after is not None else ''
                    wake_parameters = (provider, dispatch_after) if dispatch_after is not None else (provider,)
                    statement, binds = host_filtered_query(
                        'SELECT min(due) FROM discovery WHERE provider=? AND superseded_by_windows_json IS NULL' + after_sql,
                        wake_parameters, tuple(hosts), excluded_origins=tuple(origins), discovery_url=True)
                    row = self.db.execute(statement + ' AND ' + dispatch_filter, (*binds, *parameters)).fetchone()
                    if row and row[0] is not None:
                        earliest.append(row[0])
                    cooldown_deadline = self.discovery_cooldown_deadline(source, bulk_allowed, now, tuple(origins), tuple(hosts))
                    if cooldown_deadline is not None:
                        earliest.append(cooldown_deadline)
            if earliest:
                deadlines.append(max(min(earliest), provider_cooldowns.get(provider, 0)))
        source = self.registry.sources.get('cnyes')
        if include_local and source and source.request_enabled:
            # This is disk-only work and must not inherit a publisher cooldown.
            local = self.db.execute("SELECT min(not_before) FROM cnyes_interrupted_page_checkpoints "
                                    "WHERE state='pending'").fetchone()[0]
            if local is not None:
                deadlines.append(local)
        return min(maximum, max(0.0, min(deadlines) - now)) if deadlines else maximum

    def claim_url(self, url: str, lease_seconds: int, *, refresh: bool = False,
                  expected_missing_head: dict | None = None, reviewed_native_record: dict | None = None,
                  retained_failure_replay: bool = False):
        """Respect retry deadlines and an optional exact retained-original fence."""
        url = normalize_url(url)
        source = self.registry.require(url)
        if (type(retained_failure_replay) is not bool
                or retained_failure_replay and (expected_missing_head is None or reviewed_native_record is not None
                                                or source.provider != 'cnyes' or source.acquisition_mode == 'finite')):
            raise ValueError('invalid retained failure claim')
        reviewed_title = False
        if reviewed_native_record is not None:
            from downloader.news_fulltext_retained_native import reviewed_native_missing_head_allowed
            reviewed_title = reviewed_native_missing_head_allowed(self, reviewed_native_record, expected_missing_head)
            if not reviewed_title:
                raise ValueError('invalid reviewed native missing-head claim')
        if expected_missing_head is not None:
            from downloader.news_fulltext_cohorts import RETAINED_SUPPLEMENT_HEAD_FIELDS
            if (not isinstance(expected_missing_head, dict)
                    or set(expected_missing_head) != set(RETAINED_SUPPLEMENT_HEAD_FIELDS)
                    or expected_missing_head['url'] != url or expected_missing_head['provider'] != source.provider
                    or (expected_missing_head['state'] not in {'pending', 'retry', 'retry_cooldown'}
                        and not reviewed_title
                        and not (retained_failure_replay and expected_missing_head['state'] == 'body_not_found'))
                    or expected_missing_head['body_sha256'] is not None or refresh):
                raise ValueError('invalid exact missing-head claim fence')
        if source.acquisition_mode == "finite":
            original = self.db.execute("SELECT 1 FROM finite_cohort_members WHERE provider=? AND url=?", (source.provider, url)).fetchone()
            supplement = source.allow_reviewed_supplements and self.db.execute(
                "SELECT 1 FROM finite_supplement_members WHERE provider=? AND url=?", (source.provider, url)).fetchone()
            if not original and not supplement:
                return None
        now = time.time()
        with self.db:
            row = self.db.execute("SELECT * FROM articles WHERE url=?", (url,)).fetchone()
            if row is None or row["due"] > now or row["state"] in {"inflight", "waiting_cohort"}:
                return None
            if row["body_sha256"] and row["state"] == "complete" and not refresh:
                return None
            conditions, expected_values = '', ()
            if expected_missing_head is not None:
                if any(row[key] != value for key, value in expected_missing_head.items()):
                    return None
                # The UPDATE itself fences intervening writes, not only the
                # earlier SELECT. Never consume an attempt over a new refusal.
                conditions = ''.join(' AND '+field+' IS ?' for field in RETAINED_SUPPLEMENT_HEAD_FIELDS)
                expected_values = tuple(expected_missing_head[field] for field in RETAINED_SUPPLEMENT_HEAD_FIELDS)
            claim_token = uuid.uuid4().hex
            changed = self.db.execute("UPDATE articles SET state='inflight',attempts=attempts+1,lease_owner=?,lease_until=?,lease_token=?,recovery_lease_token=NULL WHERE id=?"+conditions,
                            (self.owner, now + lease_seconds, claim_token, row["id"], *expected_values)).rowcount
            if changed != 1:
                return None
        self.metrics.count(row["provider"], "frontier_attempts_started")
        claimed = dict(row)
        claimed['_article_claim_token'] = claim_token
        claimed['_article_claim_owner'] = self.owner
        return self._bind_saved_validators(claimed)

    def schedule_recent_rechecks(self, seconds: int, days: int):
        now = datetime.now(timezone.utc)
        cutoff = (now - timedelta(seconds=seconds)).isoformat()
        start_day = (now - timedelta(days=days)).date().isoformat()
        with self.db:
            for source in self.registry.sources.values():
                if source.allowed and source.acquisition_mode != "finite":
                    self.db.execute("UPDATE articles SET state='retry',due=0,attempts=0,error_code=NULL "
                                    "WHERE provider=? AND state='complete' AND metadata_order_day>=? "
                                    "AND coalesce(last_checked_at_utc,captured_at_utc)<?", (source.provider, start_day, cutoff))

    def failed(self, row: dict, error: NewsError, max_attempts: int, *, _fence=None,
               _clear_validators=False):
        implicit_fence = _fence is None and bool(row.get('_article_claim_token'))
        if implicit_fence:
            _fence = self._revalidation_fence(row)
        fence_sql, fence_values = _fence if _fence is not None else ('', ())
        clear_validators = ',etag=NULL,last_modified=NULL,validator_url=NULL' if _clear_validators else ''
        deferred = (getattr(error, 'request_deferred', False) is True and error.retry is True
                    and error.code in REQUEST_DEFERRAL_CODES)
        if deferred:
            # This hop was never sent. Preserve the last article outcome and
            # check clock, and return ordinary work to its original fairness
            # lane. A directly requested completed/terminal head still needs
            # a retry lane so its explicit refresh cannot be silently dropped.
            # Earlier redirect or robots requests remain in HTTP telemetry.
            state = row['state'] if row['state'] in {'pending', 'retry', 'retry_cooldown'} else 'retry'
            with self.db:
                changed = self.db.execute('UPDATE articles SET state=?,due=max(due,?),attempts=?,'
                                'lease_owner=NULL,lease_until=NULL,lease_token=NULL,recovery_lease_token=NULL' + clear_validators + ' WHERE id=?' + fence_sql,
                                (state, time.time() + max(0, error.delay), row['attempts'], row['id'], *fence_values)).rowcount
                if changed != 1:
                    if implicit_fence:
                        self.counter('article_attempts_finished', 1)
                        self.counter('article_failure_superseded', 1)
                        self.metrics.count(row['provider'], 'frontier_failure_superseded')
                    return False
                # Preserve the existing dispatch-outcome counters for readers
                # of old snapshots; this additional counter identifies gates
                # observed under this version, not all historical deferrals.
                self.counter('article_attempts_finished', 1)
                self.counter('article_failures', 1)
                self.counter('article_gate_deferrals', 1)
            self.metrics.count(row['provider'], 'frontier_attempts_failed')
            self.metrics.count(row['provider'], 'frontier_error_' + error.code)
            self.metrics.count(row['provider'], 'frontier_source_gate_deferrals')
            self.metrics.count(row['provider'], 'frontier_deferred_' + error.code)
            return True
        attempts = row["attempts"] + 1
        unknown_body = (error.code == 'body_not_found' and self.unknown_cnyes_body_recheck_allowed(
            self.registry.sources.get(row['provider']), row))
        unknown_identity = (error.code == 'article_identity_not_verified' and self.unknown_cnyes_body_recheck_allowed(
            self.registry.sources.get(row['provider']), row))
        retained_validation = (error.code in {'body_not_found', 'article_identity_not_verified'}
            and self.cnyes_retained_validation_recheck_allowed(self.registry.sources.get(row['provider']), row))
        recoverable = error.retry or unknown_body or unknown_identity or retained_validation
        retry = recoverable and attempts < max_attempts
        # Bound immediate retries, not the lifetime of a recoverable network
        # failure. Exhausted bursts cool down for an hour, then start a new
        # bounded burst. Permanent source/rights outcomes are not reset.
        cooldown = recoverable and not retry
        state = "retry" if retry else "retry_cooldown" if cooldown else error.code
        delay = max(error.delay, CNYES_UNKNOWN_BODY_RECHECK_SECONDS if unknown_body or unknown_identity or retained_validation else 0,
                    3600 if cooldown else min(900, 15 * 2 ** min(attempts, 6)))
        with self.db:
            changed = self.db.execute("UPDATE articles SET state=?,error_code=?,due=?,last_checked_at_utc=?,"
                            "attempts=CASE WHEN ? THEN 0 ELSE attempts END,"
                            "lease_owner=NULL,lease_until=NULL,lease_token=NULL,recovery_lease_token=NULL" + clear_validators + " WHERE id=?" + fence_sql,
                            (state, error.code, time.time() + delay if recoverable else 0, utc_now(),
                             cooldown, row["id"], *fence_values)).rowcount
            if changed != 1:
                if implicit_fence:
                    self.counter('article_attempts_finished', 1)
                    self.counter('article_failure_superseded', 1)
                    self.metrics.count(row['provider'], 'frontier_failure_superseded')
                return False
            self.counter("article_attempts_finished", 1)
            self.counter("article_failures", 1)
            if row['provider'] == 'cmnews' and error.code == 'article_identity_not_verified':
                from downloader.news_fulltext_original_declarations import record_failure
                record_failure(self, row, error)
        self.metrics.count(row["provider"], "frontier_attempts_failed")
        self.metrics.count(row["provider"], "frontier_error_" + error.code)
        if (row['provider'] == 'ftvnews' and error.code == 'article_rights_or_scope_excluded'
                and getattr(error, 'ftv_native_scope_witness', None) == 'standalone_visible_CNA_credit_v1'):
            self.metrics.count('ftvnews', 'native_standalone_CNA_credit_exclusions_v1')
        stage = getattr(error, 'cnyes_native_body_failure_stage', None)
        if (row['provider'] == 'cnyes' and error.code == 'body_not_found'
                and type(stage) is str and stage in CNYES_NATIVE_BODY_FAILURE_STAGES):
            # Reuse the failed extractor's static branch witness. No body,
            # arbitrary metric names, extra parse, file or HTTP request. The
            # original error/deadline and diagnostic daily budget stay intact.
            self.metrics.count('cnyes', 'native_body_failure_stage_' + stage)
        stage = getattr(error, 'ettoday_attribution_failure_stage', None)
        if (row['provider'] == 'ettoday' and error.code == 'article_attribution_not_verified'
                and type(stage) is str and stage in ETTODAY_ATTRIBUTION_FAILURE_STAGES):
            # Static extractor branch only: no source text, extra parse, SQL,
            # file or request, and no refill of bounded metadata witnesses.
            self.metrics.count('ettoday', 'native_attribution_failure_stage_' + stage)
        if unknown_body:
            self.metrics.count('cnyes', 'unknown_body_failure_rechecks_deferred')
        if unknown_identity:
            self.metrics.count('cnyes', 'unknown_identity_failure_rechecks_deferred')
        if retained_validation:
            self.metrics.count('cnyes', 'retained_validation_failure_rechecks_deferred')
        if getattr(error, 'failure_response', None) is not None:
            from downloader.news_fulltext_diagnostics import retain_failure_response
            retain_failure_response(self, row, error)
        return True

    def _revalidation_fence(self, row):
        """Match the observed head and, for a claimed request, its unique lease."""
        fields = ('provider', 'url', 'parquet_path', 'body_sha256', 'body_bytes',
                  'captured_at_utc', 'last_checked_at_utc', 'etag', 'last_modified',
                  'validator_url', 'authorization_fingerprint', 'due', 'error_code')
        sql = ''.join(' AND ' + key + ' IS ?' for key in fields)
        values = tuple(row.get(key) for key in fields)
        token = row.get('_article_claim_token')
        if token:
            return (sql + " AND state='inflight' AND lease_owner IS ? AND lease_token IS ? AND attempts IS ?",
                    (*values, self.owner, token, row['attempts'] + 1))
        # Discovery's same-body reuse is based on an unleased current head;
        # it cannot finish another request simply by presenting its snapshot.
        if row.get('state') == 'inflight':
            return ' AND 0', ()
        other = ('state', 'lease_owner', 'lease_until', 'lease_token', 'recovery_lease_token', 'attempts')
        return (sql + ''.join(' AND ' + key + ' IS ?' for key in other),
                (*values, *(row.get(key) for key in other)))

    def _note_superseded_revalidation(self, row):
        with self.db:
            self.counter('article_attempts_finished', 1)
            self.counter('article_revalidation_superseded', 1)
        self.metrics.count(row['provider'], 'frontier_revalidation_superseded')

    def _saved_body_record(self, row, *, validators=False):
        """Verify the sealed batch and select this head using metadata only.

        A valid batch for another article is not evidence for this head. Body
        and raw-response columns are not decoded for conditional revalidation.
        """
        accepted = self.db.execute('SELECT receipt_path FROM accepted_batches WHERE path=?',
                                   (row['parquet_path'],)).fetchone()
        if accepted is None:
            raise ValueError('saved_body_batch_not_committed')
        receipt = json.loads(source_path(self.root, accepted[0]).read_text())
        target = verify_immutable_body_receipt(self.root, receipt,
                                               expected_parquet_path=row['parquet_path'])
        if (not isinstance(row.get('url'), str)
                or hashlib.sha256(row['url'].encode()).digest() != row['id']):
            raise ValueError('saved_body_head_identity_mismatch')
        columns = ('article_id', 'requested_url', 'contract_version', 'body_sha256', 'body_bytes',
                   'source_request_url', 'etag', 'last_modified', 'authorization_fingerprint')
        batch = pq.ParquetFile(target)
        if batch.metadata.num_rows != receipt['rows']:
            raise ValueError('parquet_row_count_mismatch')
        required = {'article_id', 'requested_url', 'contract_version', 'body_sha256', 'body_bytes'}
        if not required.issubset(batch.schema_arrow.names):
            raise ValueError('saved_body_identity_metadata_missing')
        records = batch.read(columns=[key for key in columns if key in batch.schema_arrow.names]).to_pylist()
        matches = [record for record in records if record.get('article_id') == row['id'].hex()
                   and record.get('requested_url') == row['url']
                   and record.get('contract_version') == receipt['contract_version']
                   and record.get('body_sha256') == row['body_sha256']
                   and record.get('body_bytes') == row['body_bytes']
                   and (not validators or all(record.get(key) == row.get(key)
                        for key in ('etag', 'last_modified', 'authorization_fingerprint')))]
        if not matches or validators and len({r.get('source_request_url') for r in matches}) != 1:
            raise ValueError('saved_body_head_not_verified')
        return matches[-1]

    def _bind_saved_validators(self, row):
        if (row.get('validator_url') or not row.get('body_sha256') or not row.get('parquet_path')
                or not (row.get('etag') or row.get('last_modified'))):
            return row
        try:
            with self.metrics.measure('saved_validator_binding', row['provider']):
                record = self._saved_body_record(row, validators=True)
                bound_url = normalize_url(record['source_request_url'])
        except (OSError, ValueError, TypeError, KeyError, NewsError, pa.ArrowException):
            self.metrics.count(row['provider'], 'saved_validator_binding_unavailable')
            return row  # No guessing from article URL, canonical tag or API item ID.
        fence_sql, fence_values = self._revalidation_fence(row)
        with self.db:
            changed = self.db.execute(
                'UPDATE articles SET validator_url=? WHERE id=? AND validator_url IS NULL' + fence_sql,
                (bound_url, row['id'], *fence_values)).rowcount
        if changed != 1:
            self.metrics.count(row['provider'], 'saved_validator_binding_head_changed')
            return row  # Do not send an old conditional header after a lost compare-and-set.
        row['validator_url'] = bound_url
        self.metrics.count(row['provider'], 'saved_validator_binding_recovered')
        return row

    def unchanged(self, row: dict, max_attempts: int = 6, *, observed_at_utc: str | None = None,
                  request_started_at_utc=_UNSPECIFIED_REQUEST_CLOCK):
        if request_started_at_utc is not _UNSPECIFIED_REQUEST_CLOCK and observed_at_utc is None:
            with self.db:
                self.counter('bulk_revalidation_unverified_clock', 1)
            self.metrics.count(row['provider'], 'bulk_revalidation_unverified_clock')
            return
        if observed_at_utc is not None:
            try:
                observed = datetime.fromisoformat(observed_at_utc.replace('Z', '+00:00'))
                if observed.tzinfo is None or observed.utcoffset() is None:
                    raise ValueError('unverified_bulk_revalidation_clock')
                ordering_clock = observed
                if request_started_at_utc is not _UNSPECIFIED_REQUEST_CLOCK:
                    ordering_clock = datetime.fromisoformat(request_started_at_utc.replace('Z', '+00:00'))
                    if (ordering_clock.tzinfo is None or ordering_clock.utcoffset() is None
                            or ordering_clock > observed):
                        raise ValueError('unverified_bulk_request_clock')
                if row.get('body_sha256') and not row.get('captured_at_utc'):
                    raise ValueError('unverified_bulk_revalidation_body_clock')
                for last_checked in (row.get('last_checked_at_utc'), row.get('captured_at_utc')):
                    if last_checked is not None:
                        checked = datetime.fromisoformat(last_checked.replace('Z', '+00:00'))
                        if checked.tzinfo is None or checked.utcoffset() is None:
                            raise ValueError('unverified_bulk_revalidation_clock')
                        if checked >= ordering_clock:
                            with self.db:
                                self.counter('bulk_revalidation_older_source', 1)
                            self.metrics.count(row['provider'], 'bulk_revalidation_older_source')
                            return
            except (ValueError, AttributeError, TypeError, OverflowError):
                with self.db:
                    self.counter('bulk_revalidation_unverified_clock', 1)
                self.metrics.count(row['provider'], 'bulk_revalidation_unverified_clock')
                return
        fence = self._revalidation_fence(row)
        if not row.get("parquet_path") or not row.get("body_sha256"):
            if not self.failed(row, NewsError("unverifiable_not_modified"), 1, _fence=fence):
                self._note_superseded_revalidation(row)
            return
        try:
            self._saved_body_record(row)
        except (OSError, ValueError, TypeError, KeyError, pa.ArrowException):
            if not self.failed(row, NewsError("saved_body_unavailable", retry=True, delay=1), max_attempts,
                               _fence=fence, _clear_validators=True):
                self._note_superseded_revalidation(row)
            return
        fence_sql, fence_values = fence
        with self.db:
            changed = self.db.execute("UPDATE articles SET state='complete',last_checked_at_utc=?,lease_owner=NULL,lease_until=NULL,"
                            "lease_token=NULL,recovery_lease_token=NULL,error_code=NULL WHERE id=?" + fence_sql,
                            (observed_at_utc or utc_now(), row["id"], *fence_values)).rowcount
            if changed:
                self.counter("article_attempts_finished", 1)
                self.counter("not_modified", 1)
        if changed:
            self.metrics.count(row["provider"], "frontier_not_modified")
        else:
            self._note_superseded_revalidation(row)

    def accept_live_article_batch(self, records: list[dict], *, stop, should_stop):
        """Keep a live article receipt while retrying a transient SQLite lock."""
        if getattr(self, '_live_acceptance_retry', None) is not None:
            raise RuntimeError('nested_live_acceptance_retry')
        if any(row.get('retained_metadata_head_json') is not None for row in records):
            raise ValueError('live_article_retry_cannot_accept_metadata_replay')
        self._live_acceptance_retry = (stop, should_stop)
        try:
            # Keep the canonical accept entrypoint observable by callers and
            # tests; the retry applies only to this owner's direct captures.
            return self.accept(records)
        finally:
            del self._live_acceptance_retry
            lifecycle = self.lifecycle
            if (lifecycle is not None and lifecycle.record is not None
                    and lifecycle.record.get('phase') == 'waiting_local_sqlite'):
                # This is a retry boundary, not a new data snapshot. The next
                # successful status publication will acknowledge that snapshot.
                lifecycle.phase('local_sqlite_retry_finished')

    def _commit_acceptance(self, records, relative, receipt_relative, receipt):
        retry = getattr(self, '_live_acceptance_retry', None)
        if retry is None:
            return self._accept_records(records, relative, receipt_relative)
        stop, should_stop = retry
        delay = .05
        providers = None
        initial_evidence_checked = False
        next_wait_heartbeat = 0.

        def verify_original_evidence():
            expected = (json.dumps(receipt, ensure_ascii=False, indent=2) + '\n').encode('utf-8')
            if source_path(self.root, receipt_relative).read_bytes() != expected:
                raise ValueError('live_acceptance_receipt_changed')
            verify_immutable_body_receipt(self.root, receipt, expected_parquet_path=relative)

        while True:
            try:
                return self._accept_records(records, relative, receipt_relative)
            except sqlite3.OperationalError as error:
                if not _is_transient_sqlite_lock(error) or self.db.in_transaction:
                    raise
                if providers is None:
                    providers = {record['provider'] for record in records}
                for provider in providers:
                    self.metrics.count(provider, 'local_sqlite_busy_commit_events')
                while True:
                    if should_stop():
                        raise error
                    if self.lifecycle is not None and time.monotonic() >= next_wait_heartbeat:
                        from stockagent.data.news_worker_lifecycle import LOCAL_SQLITE_WAIT_HEARTBEAT_SECONDS
                        # The lifecycle contains no source, body or URL data.
                        # Telemetry errors remain nonfatal to the durable batch.
                        self.lifecycle.phase('waiting_local_sqlite')
                        next_wait_heartbeat = time.monotonic() + LOCAL_SQLITE_WAIT_HEARTBEAT_SECONDS
                    stop.wait(delay)
                    if should_stop():
                        raise error
                    try:
                        # Catch already-changed evidence immediately, even if
                        # another writer keeps the database locked indefinitely.
                        checked_now = False
                        if not initial_evidence_checked:
                            verify_original_evidence()
                            initial_evidence_checked = checked_now = True
                        committed = self.db.execute('SELECT receipt_path FROM accepted_batches WHERE path=?',
                                                    (relative,)).fetchone()
                        if committed is None:
                            # WAL permits reads while another connection owns
                            # the writer lock. Check that a write can start
                            # before rehashing the immutable batch; release
                            # the probe transaction immediately and retain the
                            # normal acceptance transaction and lease fences.
                            # A new writer can still race after this probe: the
                            # actual commit remains authoritative and retries.
                            self.db.execute('BEGIN IMMEDIATE')
                            self.db.rollback()
                        # A prior check may precede a long lock wait. Verify
                        # again immediately before accepting the original
                        # batch or recognizing its already committed identity.
                        if not checked_now:
                            verify_original_evidence()
                        if committed is not None:
                            if committed[0] != receipt_relative:
                                raise ValueError('live_acceptance_receipt_identity_conflict')
                            # The commit may have succeeded even if its caller
                            # observed an error. The unique path is the exact
                            # original batch, so do not write or commit it twice.
                            record_ids = {bytes.fromhex(row['article_id']) for row in records}
                            adopted = set()
                            keys = list(record_ids)
                            for offset in range(0, len(keys), 500):
                                chunk = keys[offset:offset + 500]
                                adopted.update(row[0] for row in self.db.execute(
                                    'SELECT id FROM articles WHERE parquet_path=? AND id IN ('
                                    + ','.join('?' for _ in chunk) + ')', (relative, *chunk)))
                            return 0, adopted
                        break
                    except sqlite3.OperationalError as probe_error:
                        if not _is_transient_sqlite_lock(probe_error) or self.db.in_transaction:
                            raise
                        error = probe_error
                        delay = min(delay * 2, 2.)
                delay = min(delay * 2, 2.)

    def accept(self, records: list[dict], *, return_adopted=False, return_batch=False):
        if not records:
            return None if return_batch else (0, set()) if return_adopted else None
        for record in records:
            if record.get('reviewed_native_head_json') is not None:
                from downloader.news_fulltext_retained_native import reviewed_native_head_matches
                if not reviewed_native_head_matches(self, record):
                    raise ValueError('reviewed_native_head_changed_before_acceptance')
            if record.get('retained_metadata_head_json') is not None and not self._metadata_head_matches(record):
                raise ValueError('retained_metadata_head_changed_before_acceptance')
            if record.get('retained_supplement_head_json') is not None and not self._supplement_head_matches(record):
                raise ValueError('retained_supplement_head_changed_before_acceptance')
            if record.get('retained_failure_head_json') is not None and not self._failure_replay_head_matches(record):
                raise ValueError('retained_failure_head_changed_before_acceptance')
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "-" + uuid.uuid4().hex[:8]
        relative = f"bodies/{stamp[:8]}/{stamp}.parquet"
        target = self.root / relative
        with self.metrics.measure("batch_build"):
            table = table_from_records(records)
        with self.metrics.measure("parquet_compress_fsync"):
            atomic_write_parquet(target, table, compression="zstd", compression_level=9, durable=True)
        receipt_relative = "receipts/" + stamp + ".json"
        with self.metrics.measure("receipt_hash_fsync"):
            receipt = {
                "contract_version": CONTRACT_VERSION, "parquet_path": relative, "sha256": sha256_file(target),
                "rows": len(records), "text_bytes": sum(r["body_bytes"] for r in records),
                "raw_response_bytes": sum(len(r.get("raw_response_body") or b"") + len(r.get("url_resolution_response_body") or b"") for r in records),
                "canonical_resolution_response_bytes": sum(len(r.get("url_resolution_response_body") or b"") for r in records),
                "accepted_at_utc": utc_now(), "publish": False, "historical_point_in_time": False,
            }
            atomic_write_json(self.root / receipt_relative, receipt)
        with self.metrics.measure("acceptance_sqlite_commit"):
            # Count new URL heads separately from revisions/rechecks, using a
            # single indexed lookup per bounded chunk, not a full lake scan.
            ids = {bytes.fromhex(row["article_id"]): row["provider"] for row in records}
            from downloader.news_fulltext_metrics import record_workload
            workloads = {bytes.fromhex(row["article_id"]): record_workload(row) for row in records}
            new_heads = Counter()
            new_workload_heads = Counter()
            previously_missing = set()
            keys = list(ids)
            for offset in range(0, len(keys), 500):
                chunk = keys[offset:offset + 500]
                for row in self.db.execute("SELECT id FROM articles WHERE body_sha256 IS NULL AND id IN ("
                                           + ",".join("?" for _ in chunk) + ")", chunk):
                    previously_missing.add(row[0])
            try:
                metadata_heads, adopted_ids = self._commit_acceptance(records, relative, receipt_relative, receipt)
            except (OSError, sqlite3.Error):
                if return_batch:
                    # The original and receipt are already durable, but their
                    # SQLite transaction did not finish. Keep a bounded
                    # source-page intent so the owner can validate and adopt
                    # this exact orphan receipt without rescanning all files.
                    from downloader.news_fulltext_cnyes_checkpoint import register as register_cnyes_checkpoint
                    from downloader.news_fulltext_bulk_checkpoint import register as register_bulk_checkpoint
                    try:
                        with self.db:
                            register_cnyes_checkpoint(self, records, relative, receipt_relative)
                            register_bulk_checkpoint(self, records, relative, receipt_relative)
                            self.db.execute("UPDATE cnyes_interrupted_page_checkpoints "
                                            "SET outcome='acceptance_receipt_pending' "
                                            "WHERE parquet_path=? AND state='pending'", (relative,))
                            self.db.execute("UPDATE bulk_interrupted_page_checkpoints "
                                            "SET outcome='acceptance_receipt_pending' "
                                            "WHERE parquet_path=? AND state='pending'", (relative,))
                    except (OSError, sqlite3.Error):
                        # The durable receipt still belongs to normal startup
                        # recovery if this same database is unavailable.
                        pass
                raise
            for key in previously_missing & adopted_ids:
                new_heads[ids[key]] += 1
                new_workload_heads[(ids[key], workloads[key])] += 1
        for provider, count in Counter(row["provider"] for row in records).items():
            self.metrics.count(provider, "durably_accepted_versions", count)
        for provider, count in Counter(row['provider'] for row in records
                                       if row.get('acquisition_transport') == 'retained_raw_reparse').items():
            self.metrics.count(provider, 'durably_accepted_cached_versions', count)
        for provider, count in new_heads.items():
            self.metrics.count(provider, "durably_accepted_new_url_heads", count)
        for (provider, workload), count in new_workload_heads.items():
            self.metrics.count(provider, "durable_workload_" + workload + "_new_heads", count)
            if workload == 'cached_source_reparse':
                self.metrics.count(provider, 'durably_accepted_cached_new_url_heads', count)
        if return_batch:
            return {'metadata_heads': metadata_heads, 'adopted_ids': adopted_ids,
                    'parquet_path': relative, 'receipt_path': receipt_relative}
        return (metadata_heads, adopted_ids) if return_adopted else metadata_heads

    def _metadata_head_matches(self, record):
        from downloader.news_fulltext_metadata_replay import HEAD_FIELDS, METADATA_REPLAY_VERSION
        version = record.get('metadata_replay_contract_version')
        if (type(version) is not int or version not in {1, 2, METADATA_REPLAY_VERSION}
                or record.get('acquisition_transport') != 'retained_raw_reparse'
                or record.get('replay_preserves_last_http_check') is not True):
            raise ValueError('invalid retained metadata acceptance contract')
        expected = json.loads(record['retained_metadata_head_json'])
        if (set(expected) != set(HEAD_FIELDS) or expected['state'] != 'complete'
                or expected['lease_owner'] is not None or expected['lease_until'] is not None
                or expected['captured_at_utc'] != record['captured_at_utc']):
            raise ValueError('invalid retained metadata head witness')
        head = self.db.execute('SELECT * FROM articles WHERE id=?',
                               (bytes.fromhex(record['article_id']),)).fetchone()
        return head is not None and all(head[key] == expected[key] for key in HEAD_FIELDS)

    def _supplement_head_matches(self, record):
        """A crash-replayed diagnostic cannot overwrite a later HTTP/refusal head."""
        from downloader.news_fulltext_cohorts import RETAINED_SUPPLEMENT_HEAD_FIELDS, RETAINED_SUPPLEMENT_REPLAY_VERSION
        if (record.get('reviewed_supplement_replay_contract_version') != RETAINED_SUPPLEMENT_REPLAY_VERSION
                or record.get('acquisition_transport') != 'retained_raw_reparse'):
            raise ValueError('invalid retained supplement acceptance contract')
        expected = json.loads(record['retained_supplement_head_json'])
        if (set(expected) != set(RETAINED_SUPPLEMENT_HEAD_FIELDS) or expected['state'] != 'inflight'
                or expected['body_sha256'] is not None or not expected['lease_owner']
                or expected['url'] != record['requested_url'] or expected['provider'] != record['provider']):
            raise ValueError('invalid retained supplement missing-head witness')
        try:
            source = self.registry.require(record['requested_url'])
        except NewsError:
            return False
        if (not source.allow_reviewed_supplements or source.data_fingerprint != record['data_fingerprint']
                or source.authorization_fingerprint != record['authorization_fingerprint']
                or not self.db.execute('SELECT 1 FROM finite_supplement_members WHERE provider=? AND url=? AND scope_sha256=?',
                    (source.provider, record['requested_url'], record['reviewed_supplement_scope_sha256'])).fetchone()):
            return False
        head = self.db.execute('SELECT * FROM articles WHERE id=?', (bytes.fromhex(record['article_id']),)).fetchone()
        if head is None:
            return False
        if all(head[key] == expected[key] for key in RETAINED_SUPPLEMENT_HEAD_FIELDS):
            return True
        # The exclusive owner's startup only releases its abandoned lease.
        # All source checks, HTTP clocks, attempts and metadata must still match.
        restart_fields = {'state', 'due', 'error_code', 'lease_owner', 'lease_until'}
        return (head['state'] == 'retry' and head['due'] == 0 and head['error_code'] == 'owner_restart'
                and head['lease_owner'] is None and head['lease_until'] is None
                and all(head[key] == expected[key] for key in RETAINED_SUPPLEMENT_HEAD_FIELDS if key not in restart_fields))

    def _failure_replay_head_matches(self, record):
        """A retained normal response cannot restore a superseded URL head."""
        from downloader.news_fulltext_cohorts import RETAINED_SUPPLEMENT_HEAD_FIELDS
        from downloader.news_fulltext_replay import RETAINED_FAILURE_REPLAY_VERSION
        if (record.get('retained_failure_replay_contract_version') != RETAINED_FAILURE_REPLAY_VERSION
                or record.get('acquisition_transport') != 'retained_raw_reparse'):
            raise ValueError('invalid retained failure acceptance contract')
        expected = json.loads(record['retained_failure_head_json'])
        if (set(expected) != set(RETAINED_SUPPLEMENT_HEAD_FIELDS) or expected['state'] != 'inflight'
                or expected['body_sha256'] is not None or not expected['lease_owner']
                or expected['url'] != record['requested_url'] or expected['provider'] != 'cnyes'):
            raise ValueError('invalid retained failure missing-head witness')
        source = self.registry.require(record['requested_url'])
        if (not source.allowed or source.provider != 'cnyes' or source.acquisition_mode == 'finite'
                or source.data_fingerprint != record['data_fingerprint']
                or source.authorization_fingerprint != record['authorization_fingerprint']):
            return False
        if not self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='failure_evidence_focus_attempts'").fetchone():
            return False
        head = self.db.execute('SELECT * FROM articles WHERE id=?', (bytes.fromhex(record['article_id']),)).fetchone()
        ledger = self.db.execute('''SELECT 1 FROM failure_evidence_focus_attempts WHERE provider='cnyes'
            AND url_sha256=? AND attempt_number=? AND cohort_id=? AND receipt_path=? AND response_sha256=? AND outcome='raw_saved' ''',
            (bytes.fromhex(record['article_id']), record['retained_failure_attempt_number'],
             record['retained_failure_scope_id'], record['replay_source_receipt'], record['response_sha256'])).fetchone()
        if head is None or ledger is None:
            return False
        if all(head[key] == expected[key] for key in RETAINED_SUPPLEMENT_HEAD_FIELDS):
            return True
        restart_fields = {'state', 'due', 'error_code', 'lease_owner', 'lease_until'}
        return (head['state'] == 'retry' and head['due'] == 0 and head['error_code'] == 'owner_restart'
                and head['lease_owner'] is None and head['lease_until'] is None
                and all(head[key] == expected[key] for key in RETAINED_SUPPLEMENT_HEAD_FIELDS if key not in restart_fields))

    def _legacy_article_recovery_fence(self, record):
        """Replay old unfenced receipts only when their observation is newer.

        This does not reconstruct a missing lease; newer checks, active leases,
        unresolved clocks and future cooldowns leave the current head intact.
        The immutable receipt is still registered as a historical version.
        """
        def clock(value):
            if not isinstance(value, str):
                raise ValueError('invalid_legacy_capture_clock')
            parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
            if parsed.tzinfo is None:
                raise ValueError('invalid_legacy_capture_clock')
            return parsed.astimezone(timezone.utc)

        try:
            captured = clock(record['captured_at_utc'])
            requested = record['requested_url']
            if (not isinstance(requested, str) or hashlib.sha256(requested.encode()).hexdigest() != record['article_id']):
                return ' AND 0', ()
            current = self.db.execute('SELECT * FROM articles WHERE id=?',
                                      (bytes.fromhex(record['article_id']),)).fetchone()
            if current is None:
                return ' AND 0', ()
            head = dict(current)
            if (head['url'] != requested or head['provider'] != record['provider']
                    or head['state'] not in {'pending', 'retry', 'retry_cooldown', 'complete'}
                    or head['lease_owner'] is not None or head['lease_until'] is not None
                    or head['lease_token'] is not None or head['recovery_lease_token'] is not None
                    or head['state'] in {'retry', 'retry_cooldown'} and head['due'] > time.time()):
                return ' AND 0', ()
            for key in ('captured_at_utc', 'last_checked_at_utc'):
                if head[key] is not None and clock(head[key]) >= captured:
                    return ' AND 0', ()
            fields = (*ARTICLE_CLAIM_HEAD_FIELDS, 'state', 'lease_owner', 'lease_until', 'lease_token', 'recovery_lease_token')
            return ''.join(' AND ' + key + ' IS ?' for key in fields), tuple(head[key] for key in fields)
        except (ValueError, TypeError, KeyError, OverflowError):
            return ' AND 0', ()

    def _article_capture_commit_fence(self, record, *, recovering, unleased=None):
        if unleased is not None:
            head = unleased['head']
            return (''.join(' AND ' + key + ' IS ?' for key in UNLEASED_ARTICLE_HEAD_FIELDS),
                    tuple(head[key] for key in UNLEASED_ARTICLE_HEAD_FIELDS))
        witness = parse_article_capture_witness(record)
        if witness is None:
            return self._legacy_article_recovery_fence(record) if recovering else None
        head = witness['head']
        fields = tuple(key for key in ARTICLE_CLAIM_HEAD_FIELDS
                       if key != 'attempts' and (not recovering or key not in {'due', 'error_code'}))
        sql = ''.join(' AND ' + key + ' IS ?' for key in fields)
        values = tuple(head[key] for key in fields)
        if recovering:
            # Startup converted only abandoned inflight work to this exact
            # state before replaying the durable, pre-commit receipt.
            sql += (" AND state='retry' AND error_code='owner_restart' AND due=0 "
                    "AND lease_owner IS NULL AND lease_until IS NULL AND lease_token IS NULL "
                    "AND recovery_lease_token IS ? AND attempts IS ?")
            return sql, (*values, witness['lease_token'], head['attempts'] + 1)
        sql += " AND state='inflight' AND lease_owner IS ? AND lease_token IS ? AND attempts IS ?"
        return sql, (*values, witness['lease_owner'], witness['lease_token'], head['attempts'] + 1)

    def _accept_records(self, records: list[dict], relative: str, receipt_relative: str, *, recovering=False):
        from downloader.news_fulltext_retained_native import FAILURE_NATIVE_REPLAY_VERSION
        metadata_heads, http_attempts, adopted_ids = 0, 0, set()
        with self.db:
            for record in records:
                try:
                    unleased = parse_unleased_article_head_witness(record)
                except (ValueError, TypeError, KeyError):
                    self.counter('article_capture_witness_invalid', 1)
                    http_attempts += 1
                    continue
                if (record.get('article_claim_witness_json') is not None
                        and record.get('retained_metadata_head_json') is not None):
                    self.counter('article_capture_witness_invalid', 1)
                    http_attempts += 1
                    continue
                if record.get('reviewed_native_head_json') is not None:
                    from downloader.news_fulltext_retained_native import reviewed_native_head_matches
                    if not reviewed_native_head_matches(self, record):
                        self.counter('reviewed_native_superseded_at_commit', 1)
                        continue
                if record.get('retained_failure_head_json') is not None and not self._failure_replay_head_matches(record):
                    self.counter('retained_failure_superseded_at_commit', 1)
                    continue
                if record.get('retained_supplement_head_json') is not None and not self._supplement_head_matches(record):
                    self.counter('retained_supplement_superseded_at_commit', 1)
                    continue
                if record.get('retained_metadata_head_json') is not None:
                    # A durable derived receipt can survive a crash before its
                    # SQLite commit. Never restore it over a newer HTTP head,
                    # active lease, refusal, or changed retry/check state.
                    if not self._metadata_head_matches(record):
                        self.counter('retained_metadata_superseded_at_commit', 1)
                        continue
                    self.db.execute('UPDATE articles SET body_bytes=?,body_sha256=?,parquet_path=? WHERE id=?',
                                    (record['body_bytes'], record['body_sha256'], relative,
                                     bytes.fromhex(record['article_id'])))
                    adopted_ids.add(bytes.fromhex(record['article_id']))
                    metadata_heads += 1
                    continue
                try:
                    retained_head = any(record.get(key) is not None for key in (
                        'reviewed_native_head_json', 'retained_failure_head_json',
                        'retained_supplement_head_json'))
                    # Retained-source evidence needs both its own source/head
                    # checks and the unique claim. Pre-token receipts may only
                    # recover a head that has no modern active/recovery token.
                    if retained_head and record.get('article_claim_witness_json') is None:
                        fence = (' AND lease_token IS NULL AND recovery_lease_token IS NULL', ())
                    else:
                        fence = self._article_capture_commit_fence(record, recovering=recovering, unleased=unleased)
                    preserve_newer_check = False
                    if unleased is not None:
                        head = unleased['head']
                        legacy_recovery_without_request_clock = (
                            recovering and unleased['contract_version'] == _UNLEASED_LEGACY_HEAD_WITNESS_VERSION)
                        if ((unleased['contract_version'] == UNLEASED_ARTICLE_HEAD_WITNESS_VERSION
                             or legacy_recovery_without_request_clock)
                                and head['last_checked_at_utc'] is None
                                and (head['error_code'] is not None or head['state'] not in {'pending', 'complete'})):
                            # A non-pristine status without a check clock is
                            # not proof that a bulk response may clear it.
                            preserve_newer_check = True
                        ordering_clock = None
                        if head['last_checked_at_utc'] is not None or head['body_sha256'] is not None:
                            if not isinstance(record.get('captured_at_utc'), str):
                                raise ValueError('unverified_bulk_capture_clock')
                            captured = datetime.fromisoformat(record['captured_at_utc'].replace('Z', '+00:00'))
                            if captured.tzinfo is None or captured.utcoffset() is None:
                                raise ValueError('unverified_bulk_capture_clock')
                            if (unleased['contract_version'] == _UNLEASED_LEGACY_HEAD_WITNESS_VERSION
                                    and not legacy_recovery_without_request_clock):
                                ordering_clock = captured
                            elif (unleased['contract_version'] == UNLEASED_ARTICLE_HEAD_WITNESS_VERSION
                                  and unleased['request_started_at_utc'] is not None):
                                started = datetime.fromisoformat(unleased['request_started_at_utc'].replace('Z', '+00:00'))
                                if started <= captured:
                                    ordering_clock = started
                            if ordering_clock is None:
                                # Keep recent failure state; an exact body
                                # version can still be retained as evidence.
                                preserve_newer_check = preserve_newer_check or bool(head['last_checked_at_utc'] or head['error_code'])
                                if head['body_sha256'] is not None:
                                    fence = (' AND 0', ())
                            elif head['last_checked_at_utc'] is not None:
                                checked = datetime.fromisoformat(head['last_checked_at_utc'].replace('Z', '+00:00'))
                                if checked.tzinfo is None or checked.utcoffset() is None:
                                    raise ValueError('unverified_bulk_check_clock')
                                # A late live response, just like a retained
                                # replay, cannot erase a newer HTTP outcome.
                                preserve_newer_check = preserve_newer_check or checked >= ordering_clock
                            if ordering_clock is not None and head['body_sha256'] is not None:
                                body_clock = head['captured_at_utc']
                                if body_clock is None:
                                    fence = (' AND 0', ())  # No ordering proof for the current body.
                                else:
                                    current_body = datetime.fromisoformat(body_clock.replace('Z', '+00:00'))
                                    if current_body.tzinfo is None or current_body.utcoffset() is None:
                                        raise ValueError('unverified_bulk_body_clock')
                                    if current_body >= ordering_clock:
                                        fence = (' AND 0', ())  # Keep the newer head; retain this immutable version.
                except (ValueError, TypeError, KeyError, OverflowError):
                    self.counter('article_capture_witness_invalid', 1)
                    http_attempts += 1
                    continue
                fence_sql, fence_values = fence if fence is not None else ('', ())
                if preserve_newer_check:
                    # An older source observation proves a body, not a new
                    # publisher check or clearance of a later failure.
                    updated = self.db.execute("""UPDATE articles SET captured_at_utc=?,body_bytes=?,body_sha256=?,parquet_path=?,
                        metadata_order_day=CASE WHEN coalesce(metadata_order_day,'')='' THEN ? ELSE metadata_order_day END
                        WHERE id=?""" + fence_sql,
                        (record['captured_at_utc'], record['body_bytes'], record['body_sha256'], relative,
                         accepted_publication_sort_day(record.get('published_at_raw')),
                         bytes.fromhex(record['article_id']), *fence_values))
                else:
                    updated = self.db.execute("""UPDATE articles SET state='complete',error_code=NULL,captured_at_utc=?,last_checked_at_utc=?,body_bytes=?,
                    body_sha256=?,parquet_path=?,etag=?,last_modified=?,authorization_fingerprint=?,validator_url=?,
                    metadata_order_day=CASE WHEN coalesce(metadata_order_day,'')='' THEN ? ELSE metadata_order_day END,
                    lease_owner=NULL,lease_until=NULL,lease_token=NULL,recovery_lease_token=NULL WHERE id=?""" + fence_sql,
                    (record["captured_at_utc"], (json.loads(record['retained_failure_head_json'])['last_checked_at_utc']
                        if record.get('retained_failure_head_json') is not None else
                        json.loads(record['reviewed_native_head_json'])['last_checked_at_utc']
                        if record.get('reviewed_native_replay_contract_version') == FAILURE_NATIVE_REPLAY_VERSION else record["captured_at_utc"]), record["body_bytes"], record["body_sha256"], relative,
                     record.get("etag"), record.get("last_modified"), record["authorization_fingerprint"],
                     record.get('source_request_url') if record.get('etag') or record.get('last_modified') else None,
                     accepted_publication_sort_day(record.get('published_at_raw')),
                     bytes.fromhex(record["article_id"]), *fence_values))
                if not updated.rowcount and fence is not None:
                    self.counter('article_capture_superseded_at_commit', 1)
                if updated.rowcount:
                    adopted_ids.add(bytes.fromhex(record['article_id']))
                if updated.rowcount and record.get('provider') == 'cnyes':
                    # The checkpoint and accepted source head commit together.
                    # This never sends a request or changes the source clock.
                    register_accepted_metadata_head(self.db, self.registry.sources.get('cnyes'),
                                                    record, relative, now=utc_now)
                http_attempts += 1
            self.db.execute("INSERT INTO accepted_batches VALUES (?,?)", (relative, receipt_relative))
            from downloader.news_fulltext_cnyes_history import register_accepted_body_batch
            register_accepted_body_batch(self, records, relative, receipt_relative)
            from downloader.news_fulltext_cnyes_checkpoint import register as register_cnyes_checkpoint
            register_cnyes_checkpoint(self, records, relative, receipt_relative)
            from downloader.news_fulltext_bulk_checkpoint import register as register_bulk_checkpoint
            register_bulk_checkpoint(self, records, relative, receipt_relative)
            self.counter("article_attempts_finished", http_attempts)
            self.counter("accepted_versions", len(records))
            if metadata_heads:
                self.counter('retained_metadata_versions', metadata_heads)
        return metadata_heads, adopted_ids

    def recover_acceptance(self, *, receipt_paths=None, read_ahead_workers=None):
        # Only small commit receipts, not a recursive raw-data scan. Replay files
        # written before a crash between durable receipt and SQLite commit.
        # Previously decoded, unchanged committed pairs may reuse a generation. A
        # covering indexed seek in bounded chunks replaces one SQL round trip
        # per historical receipt. Never skip orphan digest/row validation or
        # use filename/mtime as proof. Explicit paths serve read-only benchmarks.
        receipt_directory = self.root / 'receipts'
        self._receipt_generations = None
        if read_ahead_workers is not None and (type(read_ahead_workers) is not int or not 0 <= read_ahead_workers <= 2):
            raise ValueError('bounded_batched_receipt_readers_required')
        observation = {'contract_version': ACCEPTANCE_RECEIPT_IO_CONTRACT_VERSION,
            'mode': 'adaptive' if read_ahead_workers is None else 'explicit',
            'adaptive_strategy_version': ADAPTIVE_RECEIPT_STRATEGY_VERSION,
            'prefix_io_contract_version': RECEIPT_PREFIX_IO_VERSION,
            'chosen_readers': read_ahead_workers or 0, 'probes_checked': 0, 'last_probe': None,
            'receipts_decoded': 0, 'prefetched_inputs': 0, 'synchronous_inputs': 0, 'completed': False,
            'transient_read_retries': 0, 'transient_read_retry_successes': 0,
            'started_readers_after_receipts': 0 if read_ahead_workers else None,
            'reader_mode_switches': 0, 'prefetch_slices': 0,
            'adaptive_prefetch_slice_receipts': RECEIPT_CHUNK * RECEIPT_PREFETCH_MAX_CHUNKS,
            # The owner can still hold its prior chunk while this iterator
            # transfers the next and two workers fill bounded pending chunks.
            'maximum_prefetch_raw_bytes': 4 * (1 << 20) + 2,
            # Joining multiple short raw reads can temporarily retain their
            # inputs beside the joined bytes, at most one prefix per reader.
            # These are byte payload bounds, not whole-process/object RSS.
            'maximum_prefix_join_scratch_bytes': 2 * ((1 << 20) + 1),
            'all_json_and_replay_on_owner': True}
        self.acceptance_receipt_io = observation
        process_cpu_start = time.process_time()

        def inputs():
            if read_ahead_workers is not None:
                with closing(receipt_input_chunks(paths, readers=read_ahead_workers, root=self.root)) as remaining:
                    yield from remaining
                return
            chunk_number = 0
            while chunk := list(islice(paths, RECEIPT_CHUNK)):
                probe = ({'receipts': 0, 'wall_seconds': 0., 'cpu_seconds': 0.}
                    if chunk_number % RECEIPT_PROBE_STRIDE == 0 else None)
                self._acceptance_read_probe = probe
                yield [(path, None, None) for path in chunk]
                self._acceptance_read_probe = None
                chunk_number += 1
                if probe is not None:
                    observation['probes_checked'] += 1
                    observation['last_probe'] = probe
                    chosen = adaptive_receipt_readers(probe)
                    observation['reader_mode_switches'] += chosen != observation['chosen_readers']
                    observation['chosen_readers'] = chosen
                    if chosen:
                        if observation['started_readers_after_receipts'] is None:
                            observation['started_readers_after_receipts'] = observation['receipts_decoded']
                        observation['prefetch_slices'] += 1
                        # Exhaust this bounded slice and join every reader
                        # before the next synchronous probe. Closing a live,
                        # unbounded iterator here would drop prefetched inputs.
                        prefetched = islice(paths, RECEIPT_CHUNK * RECEIPT_PREFETCH_MAX_CHUNKS)
                        with closing(receipt_input_chunks(prefetched, readers=chosen, root=self.root)) as remaining:
                            yield from remaining
                        chunk_number = 0

        try:
            if receipt_paths is None:
                try:
                    paths = sorted_acceptance_receipt_paths(self.root, strict_root=True)
                    observation['receipt_directory_state'] = 'scanned'
                    if read_ahead_workers is None:
                        self._receipt_generations = _native_receipt_cache(self, receipt_directory, observation)
                        if self._receipt_generations is not None:
                            paths = self._receipt_generations.changed(paths)
                except FileNotFoundError:
                    observation['receipt_directory_state'] = 'absent'
                    # A brand-new or idle legacy queue may have no directory
                    # until the first body is accepted. Once a committed batch
                    # exists, an absent root is a local storage failure, not an
                    # empty frontier. This does not prove individual receipts
                    # are present; the independent verifier still checks them.
                    if self.db.execute('SELECT 1 FROM accepted_batches LIMIT 1').fetchone():
                        raise
                    paths = iter(())
            else:
                paths = iter(sorted(receipt_paths))
                observation['receipt_directory_state'] = 'explicit_paths'
            with self.metrics.measure('acceptance_recovery'), closing(inputs()) as input_batches:
                for input_chunk in input_batches:
                    self._recover_acceptance_chunk(input_chunk, receipt_directory, observation)
                    if getattr(self, 'lifecycle', None) is not None:
                        self.lifecycle.phase('acceptance_recovery',
                            receipts_decoded=observation['receipts_decoded'], throttle=True)
            if self._receipt_generations is not None:
                try:
                    self._receipt_generations.seal()
                except (OSError, ValueError):
                    observation['generation_cache_write_failed'] = True
            observation['completed'] = True
            if getattr(self, 'lifecycle', None) is not None:
                self.lifecycle.phase('acceptance_recovery',
                    receipts_decoded=observation['receipts_decoded'])
        finally:
            self._receipt_generations = None
            self._acceptance_read_probe = None
            observation['process_cpu_seconds'] = time.process_time() - process_cpu_start

    def _recover_acceptance_chunk(self, input_chunk, receipt_directory, observation):
        """One canonical covering lookup; ordered decode/replay on the owner."""
        chunk = [path for path, _, _ in input_chunk]
        # Glob supplies direct children of this exact directory. Avoid
        # Python 3.12 relative_to walking ancestor paths for each one;
        # nonstandard explicit paths keep the original guarded route.
        relative_receipts = [('receipts/' + path.name if receipt_parent_matches(path, receipt_directory)
                              else str(path.relative_to(self.root))) for path in chunk]
        committed = {tuple(row) for row in self.db.execute('SELECT receipt_path,path FROM accepted_batches '
            'INDEXED BY accepted_batches_receipt_path WHERE receipt_path IN ('
            + ','.join('?' for _ in chunk) + ')', relative_receipts)}
        for (receipt_path, raw, error), receipt_relative in zip(input_chunk, relative_receipts):
            if error is not None:
                # A worker has not decoded or committed this input. Retry a
                # transient read once on the owner, at this exact position;
                # never repeat the already-replayed prefix of the history.
                if not isinstance(error, OSError) or error.errno not in _TRANSIENT_RECEIPT_READ_ERRNOS:
                    raise error
                observation['synchronous_inputs'] += 1
                self._recover_acceptance_receipt(receipt_path, receipt_relative, committed,
                    receipt_text=self._retry_acceptance_receipt_read(receipt_path))
            elif raw is None:
                observation['synchronous_inputs'] += 1
                self._recover_acceptance_receipt(receipt_path, receipt_relative, committed)
            else:
                observation['prefetched_inputs'] += 1
                self._recover_acceptance_receipt(receipt_path, receipt_relative, committed,
                    receipt_text=acceptance_receipt_input_from_bytes(raw))
            observation['receipts_decoded'] += 1

    def _retry_acceptance_receipt_read(self, receipt_path):
        """One bounded reread, with all acceptance still performed by the owner."""
        self.acceptance_receipt_io['transient_read_retries'] += 1
        receipt_text = read_acceptance_receipt_input(receipt_path)
        self.acceptance_receipt_io['transient_read_retry_successes'] += 1
        return receipt_text

    def _recover_acceptance_receipt(self, receipt_path, receipt_relative, committed, *, receipt_text=None):
        # I/O may supply a complete bounded original input. JSON decoding,
        # SQLite and all orphan validation always remain on this owner thread.
        # Decode every cache miss in full, including unmatched committed receipts. Reuse
        # the optional private-cache decoder; its stdlib fallback preserves
        # legacy JSON values/errors. Default-text input semantics, replay order and orphan
        # digest/row/contract verification are unchanged.
        if receipt_text is None:
            probe = getattr(self, '_acceptance_read_probe', None)
            if probe is not None:
                cpu, wall = time.process_time(), time.perf_counter()
            try:
                receipt_text = read_acceptance_receipt_input(receipt_path)
            except OSError as error:
                if error.errno not in _TRANSIENT_RECEIPT_READ_ERRNOS:
                    raise
                receipt_text = self._retry_acceptance_receipt_read(receipt_path)
            if probe is not None:
                probe['wall_seconds'] += time.perf_counter() - wall
                probe['cpu_seconds'] += time.process_time() - cpu
                probe['receipts'] += 1
        receipt = decode_private_json(receipt_text)
        relative = receipt["parquet_path"]
        generations = getattr(self, '_receipt_generations', None)
        if generations is not None:
            generations.decoded(receipt_path, relative)
        if ((receipt_relative, relative) in committed
                or self.db.execute("SELECT 1 FROM accepted_batches WHERE path=?", (relative,)).fetchone()):
            return
        target = source_path(self.root, relative)
        if receipt["contract_version"] != CONTRACT_VERSION or sha256_file(target) != receipt["sha256"]:
            raise ValueError("news_acceptance_recovery_digest_mismatch")
        table = pq.read_table(target)
        if table.num_rows != receipt["rows"]:
            raise ValueError("news_acceptance_recovery_rows_mismatch")
        self._accept_records(table.to_pylist(), relative, receipt_relative, recovering=True)

    def advance_discovery_error_rollup(self):
        """Do one low-priority local slice; a dashboard failure cannot stop capture."""
        from downloader.news_fulltext_discovery_errors import (advance_discovery_errors,
            initialize_discovery_errors, reset_discovery_errors)
        try:
            if self._discovery_error_rollup_needs_integrity_check:
                if self.db.in_transaction:
                    return
                initialize_discovery_errors(self.db)
                self._discovery_error_rollup_needs_integrity_check = False
            expected = self.db.execute('SELECT active_errors FROM discovery_static_counts WHERE singleton=1').fetchone()
            if expected is None:
                self._discovery_error_rollup_pending = True
                return
            with self.metrics.measure('discovery_error_rollup_slice'):
                result = advance_discovery_errors(self.db, expected_active_errors=expected[0])
                if result['state'] == 'unavailable':
                    reset_discovery_errors(self.db)
            self._discovery_error_rollup_pending = result['state'] != 'ready'
        except (sqlite3.Error, OSError, ValueError):
            self._discovery_error_rollup_pending = True
            if not self.db.in_transaction:
                try:
                    initialize_discovery_errors(self.db)
                except (sqlite3.Error, OSError, ValueError, RuntimeError):
                    pass  # The status remains unknown; capture keeps its own failure policy.

    def status(self, *, requests_by_provider: dict | None = None, response_bytes: int | None = None,
               run_seconds: float = 0, accepted_this_run: int = 0, activity: str = "idle",
               provider_cooldowns: dict | None = None, publish: bool = True,
               cycle: dict | None = None) -> dict:
        from downloader.news_fulltext_urls import original_source_inventory, original_url_progress
        from downloader.news_fulltext_url_metadata import inbox_progress as url_metadata_inbox_progress
        from downloader.news_fulltext_finlab_priority import priority_progress as finlab_cnyes_priority_progress
        from downloader.news_fulltext_candidate_diagnostics import candidate_progress
        from downloader.news_fulltext_cohorts import NONBODY_SCOPE_PROGRESS_QUERY_VERSION
        from downloader.news_fulltext_cnyes_work import CONTRACT_VERSION as work_version, LOOKUP_DISCOVERY_VERSION
        # A metadata slice can publish between service heartbeats. Retain only
        # this owner's previously completed cycle, explicitly labeled as such;
        # its historical counts do not imply ongoing downloads or throughput.
        inventory_cycle = (getattr(self, '_service_last_completed_cycle', None)
                           if activity == 'inventorying' and cycle is None else None)
        if inventory_cycle is not None:
            cycle = deepcopy(inventory_cycle['cycle'])
        # Inventory status uses the same live owner counters as collection.
        # Omitted fields mean "sample current traffic", not "reset to zero";
        # explicit {} / 0 still override, and a new owner starts at zero.
        traffic = getattr(self, 'http_traffic_snapshot', None)
        if callable(traffic) and (requests_by_provider is None or response_bytes is None):
            current_requests, current_bytes = traffic()
            if requests_by_provider is None:
                requests_by_provider = current_requests
            if response_bytes is None:
                response_bytes = current_bytes
        requests_by_provider = dict(requests_by_provider or {})
        response_bytes = 0 if response_bytes is None else response_bytes
        if provider_cooldowns is None and hasattr(self, 'provider_cooldown_snapshot'):
            provider_cooldowns = self.provider_cooldown_snapshot()
        provider_cooldowns = dict(provider_cooldowns or {})
        providers = {}
        for provider, state, count, body_bytes, stored in self.db.execute(
                "SELECT provider,state,articles,body_bytes,stored_body_urls FROM state_metrics WHERE articles>0"):
            item = providers.setdefault(provider, {"states": {}, "text_bytes": 0,
                "body_state_counts": {"missing": {}, "stored": {}}})
            item["states"][state] = count
            item["text_bytes"] += body_bytes or 0
            if stored:
                item['body_state_counts']['stored'][state] = stored
            if count > stored:
                item['body_state_counts']['missing'][state] = count - stored
        # Transactional head counters are O(providers), not an articles-table
        # scan per heartbeat. Rechecks/failures retain old bodies and must not
        # make their stored-body progress vanish with the complete state.
        stored_heads = dict(self.db.execute("SELECT provider,heads FROM stored_body_metrics"))
        with self.metrics.measure('status_original_source_inventory'):
            original_sources = original_source_inventory(self.db, self.registry)
        from downloader.news_fulltext_references import progress as publisher_reference_progress
        with self.metrics.measure('status_publisher_references'):
            publisher_references = publisher_reference_progress(self.db, self.registry)
        for provider, evidence in original_sources['sources'].items():
            item = providers.setdefault(provider, {"states": {}, "text_bytes": 0})
            item['original_metadata'] = {
                'contract_version': original_sources['contract_version'],
                'literal_metadata_links': evidence['literal_metadata_links'],
                'original_hosts': len(evidence['hosts']),
            }
        for provider, item in providers.items():
            source = self.registry.sources.get(provider)
            item["stored_body_urls"] = stored_heads.get(provider, 0)
            if provider in publisher_references:
                item['publisher_body_references'] = publisher_references[provider]
            item.setdefault('body_state_counts', {'missing': {}, 'stored': {}})
            item["configured"] = source is not None
            item["acquisition_mode"] = source.acquisition_mode if source else "unreviewed"
            if source and source.acquisition_mode == "finite":
                from downloader.news_fulltext_cohorts import cohort_progress
                item["finite_cohort"] = cohort_progress(self.db, provider)
                from downloader.news_fulltext_cohorts import supplement_progress
                item["finite_supplements"] = supplement_progress(self.db, provider)
            item["automatic_fulltext_allowed"] = bool(source and source.allowed)
            item["authorization_kind"] = source.authorization.get("kind") if source else "unreviewed"
            item["automatic_collection_enabled"] = bool(source and source.request_enabled)
            if source and source.metadata_feeds:
                from downloader.news_fulltext_metadata_feeds import progress
                item['metadata_feed_progress'] = progress(self.db, source)
            item["rights_status"] = ("not_cleared_for_reuse" if source and source.authorization.get("kind") == "personal_research"
                                     else "source_license_scope_only" if source and source.allowed else "unreviewed_or_restricted")
        totals = Counter()
        for item in providers.values():
            totals.update(item["states"])
        eligible_remaining = sum(totals[s] for s in ("pending", "retry", "retry_cooldown", "inflight"))
        eligible_missing = sum(item['body_state_counts']['missing'].get(state, 0) for item in providers.values()
                               for state in ('pending', 'retry', 'retry_cooldown', 'inflight'))
        rate = accepted_this_run / run_seconds if run_seconds > 0 and accepted_this_run >= 3 else None
        aliases_pending = unresolved_alias_count(self.db)
        origins = self.db.execute(current_origins_cte(self.db) +
                                  "SELECT count(*),coalesce(sum(rows),0),coalesce(sum(invalid_urls),0) "
                                  "FROM current_metadata").fetchone()
        metadata_pending = self.db.execute("SELECT count(*),coalesce(sum(processed_rows),0),coalesce(sum(expected_rows),0) "
                                           "FROM metadata_ingest_progress WHERE state='pending'").fetchone()
        metadata_errors = self.db.execute(
            "SELECT count(*),coalesce(sum(CASE WHEN substr(error_code,1,18)='finmind_source_db:' "
            "THEN 1 ELSE 0 END),0),coalesce(sum(CASE WHEN substr(error_code,1,22)='finlab_source_catalog:' "
            "THEN 1 ELSE 0 END),0) FROM origin_errors e WHERE NOT EXISTS "
            "(SELECT 1 FROM metadata_retired_receipt_targets r WHERE r.receipt_path=e.receipt_path) OR EXISTS "
            "(SELECT 1 FROM metadata_receipt_alias_pending p WHERE p.old_target=e.receipt_path "
            "OR p.new_target=e.receipt_path)").fetchone()
        # The current-origin CTE above has already checked every explicit
        # pointer; count its active selections without building it twice.
        explicit_selections = self.db.execute(
            "SELECT count(*) FROM metadata_current_origins h WHERE NOT EXISTS "
            "(SELECT 1 FROM metadata_retired_receipt_targets r WHERE r.receipt_path=h.receipt_path)").fetchone()[0]
        origin_versions = self.db.execute("SELECT count(*) FROM origins").fetchone()[0]
        counters = dict(self.db.execute("SELECT key,value FROM counters"))
        with self.metrics.measure('status_cnyes_local_replay_retries'):
            local_replay_retries = cnyes_local_replay_retries(
                self.db, self.registry.sources.get('cnyes'), getattr(self, 'failure_diagnostic_focus', None))
        with self.metrics.measure('status_cnyes_metadata_resource_waits'):
            metadata_resource_waits = cnyes_metadata_resource_waits(self.db, self.registry.sources.get('cnyes'))
        with self.metrics.measure('status_cnyes_metadata_large_replay'):
            metadata_large_replay = cnyes_metadata_large_replay(
                self.db, self.registry.sources.get('cnyes'), getattr(self, '_large_metadata_job', None))
        with self.metrics.measure('status_cnyes_metadata_index_progress'):
            metadata_index_progress = cnyes_metadata_index_progress(self.db, self.registry.sources.get('cnyes'))
        with self.metrics.measure('status_metrics_snapshot'):
            performance = self.metrics.snapshot()
        elapsed = performance["owner_elapsed_seconds"]
        if 'cnyes' in providers:
            from downloader.news_fulltext_cnyes_work import (
                lookup_recheck_progress, progress as cnyes_work_progress,
            )
            providers['cnyes']['body_work_progress'] = cnyes_work_progress(self.db)
            with self.metrics.measure('status_cnyes_lookup_recheck_progress'):
                providers['cnyes']['native_lookup_recheck_progress'] = lookup_recheck_progress(self.db)
            from downloader.news_fulltext_cnyes_history import (
                accepted_batch_scan_key, progress as cnyes_history_progress,
            )
            source = self.registry.sources.get('cnyes')
            history = cnyes_history_progress(self.db, source, rows_caches=getattr(self, '_cnyes_history_rows', None))
            history['original_priority_admission'] = getattr(self, '_cnyes_original_priority_view', None)
            from downloader.news_fulltext_cnyes_priority import progress as original_priority_progress
            history['original_priority_audit'] = original_priority_progress(self)
            if source is not None:
                with self.metrics.measure('status_cnyes_accepted_frontier_projection'):
                    history['accepted_body_batch_scan'].update(_accepted_batch_frontier(
                        self.db, accepted_batch_scan_key(source), history['accepted_body_batch_scan']))
            providers['cnyes']['history_list_progress'] = history
            from downloader.news_fulltext_cnyes_index import PublicIndexRowsCache, progress as cnyes_index_progress
            index_rows_cache = getattr(self, '_cnyes_public_index_rows_cache', None)
            if index_rows_cache is None:
                index_rows_cache = self._cnyes_public_index_rows_cache = PublicIndexRowsCache()
            index_clock = datetime.fromisoformat(performance['snapshot_at_utc']).timestamp()
            with self.metrics.measure('status_cnyes_public_index_projection'):
                providers['cnyes']['public_index_progress'] = cnyes_index_progress(
                    self.db, self.registry.sources.get('cnyes'), owner_start_epoch=index_clock - elapsed,
                    now_epoch=index_clock, activity=activity, rows_cache=index_rows_cache)
        for provider, item in providers.items():
            observed = performance["providers"].get(provider, {}).get("counts", {}).get("durably_accepted_new_url_heads", 0)
            owner_rate = observed / elapsed if observed >= 10 and elapsed >= 60 else None
            remaining = sum(item['body_state_counts']['missing'].get(state, 0)
                            for state in ('pending', 'retry', 'retry_cooldown', 'inflight'))
            item["observed_owner_articles_per_second"] = owner_rate
            item["remaining_eligible_estimate_seconds"] = remaining / owner_rate if owner_rate else None
            item["eta_basis"] = "queued missing bodies / new stored URL heads per owner wall time; retained-body rechecks excluded; includes waits, failures, ingestion and idle"
        eligible_provider_etas = [item["remaining_eligible_estimate_seconds"] for item in providers.values()
                                 if any(item['body_state_counts']['missing'].get(state, 0)
                                        for state in ('pending', 'retry', 'retry_cooldown', 'inflight'))]
        eta = max(eligible_provider_etas) if eligible_provider_etas and all(value is not None for value in eligible_provider_etas) else None
        enabled_bulk_pages, registered_bulk_pages = 0, 0
        # Project all scopes once per real endpoint, not one heartbeat entry per
        # history window plus its full child list. The authoritative scopes,
        # split graph and receipts remain unchanged in SQLite. This bounds the
        # JSON projection by source endpoints rather than years of partitions.
        bulk_endpoints = summarize_bulk_coverage(self.db, self.registry)
        for source in self.registry.sources.values():
            if not source.allowed or not (source.wordpress_apis or source.cnyes_apis or source.fulltext_feeds):
                continue
            for active in (False, True):
                clause, params = self.discovery_dispatch_filter(source, self.bulk_allowed(source) if active else True,
                                                                include_circuits=active)
                count = self.db.execute("SELECT count(*) FROM discovery WHERE provider=? "
                                        "AND kind IN ('wordpress_posts','cnyes_news','rss_fulltext') "
                                        "AND superseded_by_windows_json IS NULL AND due<=? AND " + clause,
                                        (source.provider, time.time(), *params)).fetchone()[0]
                if active:
                    enabled_bulk_pages += count
                else:
                    registered_bulk_pages += count
        with self.metrics.measure('status_discovery_projection'):
            discovery_pending, discovery_errors, discovery_superseded, discovery_archived_errors, all_bulk_pages = summarize_discovery_status(self.db, time.time())
            from downloader.news_fulltext_discovery_errors import discovery_errors as discovery_error_progress
            discovery_error_rollup = discovery_error_progress(self.db, expected_active_errors=discovery_errors)
            self._discovery_error_rollup_pending = discovery_error_rollup['state'] != 'ready'
            self._discovery_error_rollup_needs_integrity_check = discovery_error_rollup['state'] == 'unavailable'
        from downloader.news_fulltext_diagnostics import FAILURE_DIAGNOSTIC_BUDGET_CONTRACT_VERSION
        from downloader.news_fulltext_bulk import CNYES_WINDOW_PARTITION_CONTRACT_VERSION, CNYES_QUERY_DAY_OFFSET_SECONDS
        from downloader.news_fulltext_cnyes_index import (
            FAILURE_SCOPE_CONTRACT_VERSION, FAILURE_DEADLINE_CONTRACT_VERSION,
            FAILURE_DIAGNOSTIC_CONTRACT_VERSION as INDEX_FAILURE_DIAGNOSTIC_VERSION,
        )
        gap_samples, gap_projection = summarize_bulk_window_gaps(self.db)
        with self.metrics.measure('status_bulk_item_error_count'):
            item_errors = bulk_item_error_count(self.db)
        with self.metrics.measure('status_http_capacity_snapshot'):
            capacity = self.http_capacity_snapshot() if hasattr(self, 'http_capacity_snapshot') else None
        if 'cnyes' in providers:
            from downloader.news_fulltext_cnyes_index import source_gate_progress
            providers['cnyes']['public_index_progress']['source_gate'] = source_gate_progress(
                self.db, self.registry.sources.get('cnyes'),
                (capacity or {}).get('providers', {}).get('cnyes'), now_epoch=time.time())
            from downloader.news_fulltext_cnyes_work import request_scope_progress
            item = providers['cnyes']
            with self.metrics.measure('status_cnyes_request_scope_progress'):
                scope_work = request_scope_progress(self.db, item['body_work_progress'],
                    (capacity or {}).get('providers', {}).get('cnyes'), now_epoch=time.time())
            item['body_work_progress']['request_scope_progress'] = scope_work
            rechecks = scope_work['pending_source_rechecks']
            if (item['body_work_progress']['active_missing_body_urls']
                    and (not scope_work['available'] or scope_work['source_paused_missing_body_urls']
                         or not rechecks['available'] or rechecks['unverified_missing_body_urls'])):
                # This estimate covers every queued missing URL, not just the
                # healthy desktop/API lane. Expiry permits a real probe only.
                item['remaining_eligible_estimate_seconds'] = None
                eta = None
        result = {
            "contract_version": CONTRACT_VERSION, "updated_at_utc": utc_now(), "activity": activity,
            **({'disk_admission': dict(self.disk_admission)} if hasattr(self, 'disk_admission') else {}),
            "status_projection_contract_version": STATUS_PROJECTION_CONTRACT_VERSION,
            "status_query_timing_contract_version": STATUS_QUERY_TIMING_CONTRACT_VERSION,
            "bulk_item_error_count_contract_version": BULK_ERROR_COUNT_CONTRACT_VERSION,
            "status_json_encoding": "compact_utf8",
            "provider_stored_body_counter_contract_version": 1,
            "provider_body_state_counter_contract_version": ARTICLE_BODY_STATE_COUNTER_CONTRACT_VERSION,
            "original_source_inventory": {key: value for key, value in original_sources.items() if key != 'sources'},
            "article_failure_observation_contract_version": FAILURE_OBSERVATION_CONTRACT_VERSION,
            "failure_diagnostic_budget_contract_version": FAILURE_DIAGNOSTIC_BUDGET_CONTRACT_VERSION,
            **({'failure_diagnostic_focus': self.failure_diagnostic_focus.progress()}
               if getattr(self, 'failure_diagnostic_focus', None) is not None else {}),
            "acceptance_receipt_decode_version": ACCEPTANCE_RECEIPT_DECODE_VERSION,
            "acceptance_receipt_input_version": ACCEPTANCE_RECEIPT_INPUT_VERSION,
            **({'acceptance_receipt_io': dict(self.acceptance_receipt_io)}
               if hasattr(self, 'acceptance_receipt_io') else {}),
            "nonbody_scope_progress_query_version": NONBODY_SCOPE_PROGRESS_QUERY_VERSION,
            "article_dispatch_contract_version": ARTICLE_DISPATCH_CONTRACT_VERSION,
            "cnyes_window_dispatch_contract_version": CNYES_WINDOW_DISPATCH_CONTRACT_VERSION,
            "cnyes_window_partition_contract_version": CNYES_WINDOW_PARTITION_CONTRACT_VERSION,
            "cnyes_query_day_offset_seconds": CNYES_QUERY_DAY_OFFSET_SECONDS,
            "article_request_deferral_contract_version": REQUEST_DEFERRAL_CONTRACT_VERSION,
            "article_response_envelope_contract_version": ARTICLE_RESPONSE_ENVELOPE_CONTRACT_VERSION,
            "stored_body_retry_fairness_contract_version": STORED_BODY_RETRY_FAIRNESS_CONTRACT_VERSION,
            "discovery_failure_observation_contract_version": DISCOVERY_FAILURE_OBSERVATION_CONTRACT_VERSION,
            "discovery_request_deferral_contract_version": DISCOVERY_REQUEST_DEFERRAL_CONTRACT_VERSION,
            "discovery_status_projection_contract_version": DISCOVERY_STATUS_PROJECTION_CONTRACT_VERSION,
            "discovery_summary_contract_version": DISCOVERY_SUMMARY_CONTRACT_VERSION,
            "discovery_readiness_probe_contract_version": DISCOVERY_READINESS_PROBE_CONTRACT_VERSION,
            "article_recheck_day_contract_version": ARTICLE_RECHECK_DAY_CONTRACT_VERSION,
            "cnyes_unknown_body_recheck_contract_version": CNYES_UNKNOWN_BODY_RECHECK_CONTRACT_VERSION,
            "cnyes_unknown_identity_recheck_contract_version": CNYES_UNKNOWN_IDENTITY_RECHECK_CONTRACT_VERSION,
            "cnyes_retained_validation_recheck_contract_version": CNYES_RETAINED_VALIDATION_RECHECK_CONTRACT_VERSION,
            "cnyes_work_dispatch_contract_version": work_version,
            "cnyes_index_failure_scope_contract_version": FAILURE_SCOPE_CONTRACT_VERSION,
            "cnyes_index_failure_deadline_contract_version": FAILURE_DEADLINE_CONTRACT_VERSION,
            "cnyes_index_failure_diagnostic_contract_version": INDEX_FAILURE_DIAGNOSTIC_VERSION,
            "cnyes_native_lookup_discovery_contract_version": LOOKUP_DISCOVERY_VERSION,
            "owner_id": self.owner,
            "unique_articles": sum(totals.values()), "states": dict(totals), "providers": providers,
            "accepted_text_bytes": sum(p["text_bytes"] for p in providers.values()),
            "articles_with_stored_body": sum(stored_heads.values()),
            "metadata_partitions": origins[0] if not aliases_pending else None,
            "metadata_association_rows": origins[1] if not aliases_pending else None,
            "invalid_metadata_urls": origins[2] if not aliases_pending else None,
            "metadata_inventory": {"contract_version": METADATA_INGEST_CONTRACT_VERSION, "partial_partitions": metadata_pending[0],
                                   "partial_rows_imported": metadata_pending[1], "partial_rows_expected": metadata_pending[2],
                                   "finmind_catalog_errors": metadata_errors[1],
                                   "finlab_catalog_errors": metadata_errors[2],
                                   "receipt_alias_retargets_pending": aliases_pending,
                                   "complete_receipts_only_in_metadata_totals": True,
                                   "explicit_current_origins": explicit_selections if not aliases_pending else None,
                                   "legacy_inferred_origins": origins[0] - explicit_selections if not aliases_pending else None},
            "metadata_partition_versions_retained": origin_versions,
            "metadata_association_basis": "current completed version per receipt; verified alias census excludes unreferenced targets; legacy entries inferred from latest completed origin id",
            "url_metadata_inbox": url_metadata_inbox_progress(self),
            "finlab_cnyes_priority": finlab_cnyes_priority_progress(self),
            "retained_link_handoff": getattr(self, '_retained_link_handoff_status', None),
            "candidate_diagnostic_progress": candidate_progress(self),
            "cnyes_local_replay_retries": local_replay_retries,
            "cnyes_metadata_resource_waits": metadata_resource_waits,
            "cnyes_metadata_large_replay": metadata_large_replay,
            "cnyes_metadata_index_progress": metadata_index_progress,
            "original_url_resolution": original_url_progress(self),
            "metadata_partition_errors": metadata_errors[0],
            "discovery_pending": discovery_pending,
            "discovery_errors": discovery_errors,
            "discovery_error_rollup": discovery_error_rollup,
            "discovery_superseded": discovery_superseded,
            "discovery_archived_errors": discovery_archived_errors,
            "bulk_api_observed_articles": sum(item["total_articles"] for item in bulk_endpoints),
            "bulk_api_observed_articles_basis": "sum of source totals in leaf scopes; overlapping dates/latest feed may duplicate; not unique or a complete historical inventory",
            "bulk_historical_window_gaps": gap_samples,
            "bulk_gap_projection": gap_projection,
            "bulk_api_endpoints": bulk_endpoints,
            "bulk_coverage_projection": {
                "contract_version": 2, "grain": "provider and source endpoint; leaf scope totals may overlap",
                "coverage_scopes": sum(item["coverage_scopes"] for item in bulk_endpoints),
                "leaf_scopes": sum(item["leaf_scopes"] for item in bulk_endpoints),
                "superseded_scopes": sum(item["superseded_scopes"] for item in bulk_endpoints),
                "all_scope_details_retained": True, "detail_authority": "SQLite bulk_api_coverage and bulk_window_splits",
            },
            "bulk_api_pages_waiting": enabled_bulk_pages,
            "bulk_api_pages_disabled": all_bulk_pages - registered_bulk_pages,
            "bulk_api_pages_temporarily_blocked": registered_bulk_pages - enabled_bulk_pages,
            "bulk_item_errors": item_errors,
            "bulk_adapter_cooldowns": [dict(r) for r in self.db.execute("SELECT * FROM bulk_adapter_cooldowns WHERE provider!='cnyes' AND not_before>?", (time.time(),))],
            "bulk_endpoint_cooldowns": [dict(r) for r in self.db.execute("SELECT * FROM bulk_endpoint_cooldowns WHERE not_before>?", (time.time(),))
                                        if r["provider"] in self.registry.sources and r["data_fingerprint"] == self.registry.sources[r["provider"]].data_fingerprint],
            "counters": counters, "http_requests_this_run": requests_by_provider or {},
            "http_response_bytes_this_run": response_bytes,
            "eligible_remaining_articles": eligible_remaining, "observed_accepted_articles_per_second": rate,
            "eligible_missing_body_articles": eligible_missing,
            "eligible_stored_body_recheck_articles": eligible_remaining - eligible_missing,
            "eligible_eta_seconds": eta, "all_sources_eta_seconds": None,
            "eta_basis": "maximum conditional provider ETA using full owner wall time; unavailable when any eligible source lacks measured throughput",
            "historical_completeness_verified": False, "publish": False, "remote_training_export": False,
            "collection_purpose": "personal_research", "fair_use_legally_determined": False,
            "training_injection_enabled": False,
            "provider_next_attempt_utc": {p: datetime.fromtimestamp(t, timezone.utc).isoformat()
                                          for p, t in (provider_cooldowns or {}).items() if t > time.time()},
            "performance": performance,
            "http_capacity": capacity,
        }
        if cycle is not None:
            result['cycle'] = cycle
            result['http_counters_basis'] = 'since current owner started; cycle contains separate deltas'
            if inventory_cycle is not None:
                result['cycle_snapshot_role'] = 'last_completed_before_inventory'
                result['cycle_completed_at_utc'] = inventory_cycle['completed_at_utc']
        if publish:
            self.publish_status(result)
        return result

    def publish_status(self, result: dict) -> None:
        """Publish a complete view, then acknowledge that exact snapshot.

        Cycle finalization adds its deltas before this call. The ordinary
        status() path keeps its existing immediate publication semantics.
        Neither projection nor a failed write acknowledges a new heartbeat.
        """
        with self.metrics.measure('status_json_publication'):
            atomic_write_json(self.root / "status.json", result, durable=False, compact=True)
        if getattr(self, 'lifecycle', None) is not None:
            self.lifecycle.snapshot_written()


def verify_bodies(root: Path) -> dict:
    """Verify immutable receipts against one consistent SQLite snapshot.

    A live owner may accept more batches while verification reads large files.
    Pin the database generation before enumerating receipts, so later heads
    cannot be misreported as missing source evidence. No writer is blocked.
    """
    database = root / "queue.sqlite3"
    db = sqlite3.connect(f"file:{database.resolve()}?mode=ro", uri=True) if database.is_file() else None
    snapshot_at = utc_now()
    try:
        if db is not None:
            db.execute("BEGIN")
            # BEGIN alone is deferred; the first read actually pins WAL state.
            db.execute("SELECT count(*) FROM accepted_batches").fetchone()
        return _verify_bodies_snapshot(root, db, snapshot_at)
    finally:
        if db is not None:
            db.close()


def _verification_receipt_inputs(root: Path, db):
    """Match exact committed receipt identities in bounded indexed chunks.

    A duplicate or a receipt written after the pinned snapshot is still read
    and checked, but cannot provide evidence for a committed queue head. Old
    snapshots without the owner-created index use one legacy set rather than
    repeatedly scanning the entire acceptance table for each chunk.
    """
    paths = iter(sorted_acceptance_receipt_paths(root))
    indexed = db is not None and db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='index' AND name='accepted_batches_receipt_path'"
    ).fetchone() is not None
    legacy = None if db is None or indexed else {
        tuple(row) for row in db.execute('SELECT receipt_path,path FROM accepted_batches')}
    directory = root / 'receipts'
    while chunk := list(islice(paths, RECEIPT_CHUNK)):
        relatives = [('receipts/' + path.name if receipt_parent_matches(path, directory)
                      else str(path.relative_to(root))) for path in chunk]
        committed = ({tuple(row) for row in db.execute('SELECT receipt_path,path FROM accepted_batches '
            'INDEXED BY accepted_batches_receipt_path WHERE receipt_path IN ('
            + ','.join('?' for _ in chunk) + ')', relatives)} if indexed else legacy)
        for path, relative in zip(chunk, relatives):
            yield path, relative, committed


BODY_BATCH_VERIFICATION_CONTRACT_VERSION = 5


def verify_immutable_body_receipt(root: Path, receipt: dict, *, expected_parquet_path=None) -> Path:
    """Verify the common immutable receipt envelope without decoding body columns."""
    relative = receipt['parquet_path']
    if expected_parquet_path is not None and relative != expected_parquet_path:
        raise ValueError('receipt_parquet_path_mismatch')
    target = source_path(root, relative)
    if receipt['contract_version'] != CONTRACT_VERSION or sha256_file(target) != receipt['sha256']:
        raise ValueError('parquet_digest_or_contract_mismatch')
    return target


def verify_immutable_body_batch(root: Path, receipt: dict, *, expected_parquet_path=None,
                                include_references=True) -> dict:
    """Validate one whole receipt and every immutable body/raw envelope.

    The caller establishes whether the receipt is the committed identity in
    its pinned queue snapshot. Identical raw bytes from distinct response IDs
    remain distinct source observations; a shared response ID is hashed once.
    """
    from downloader.news_fulltext_public_originals import verify_resolution_response
    relative = receipt['parquet_path']
    target = verify_immutable_body_receipt(root, receipt, expected_parquet_path=expected_parquet_path)
    try:
        table = pq.read_table(target)
    except pa.ArrowException as error:
        raise ValueError('parquet_decode_error:' + type(error).__name__ + ':' + str(error)[:120]) from error
    if table.num_rows != receipt['rows']:
        raise ValueError('parquet_row_count_mismatch')
    records = table.to_pylist()
    raw_envelopes = {r['article_id']: r['raw_response_body'] for r in records if r['raw_response_body'] is not None}
    source_bytes, text_bytes = sum(map(len, raw_envelopes.values())), 0
    raw_digests, references = {}, {}
    for record in records:
        if record.get('contract_version') != receipt['contract_version']:
            raise ValueError('record_contract_version_mismatch')
        requested_url = record.get('requested_url')
        if (not isinstance(requested_url, str) or not requested_url
                or hashlib.sha256(requested_url.encode()).hexdigest() != record.get('article_id')):
            raise ValueError('record_requested_url_identity_mismatch')
        parse_article_capture_witness(record)
        parse_unleased_article_head_witness(record)
        source_bytes += verify_resolution_response(record)
        response_id = record.get('source_response_article_id') or record['article_id']
        raw = raw_envelopes.get(response_id)
        if raw is None:
            raise ValueError('missing_shared_raw_response')
        body = record['body'].encode()
        if hashlib.sha256(body).hexdigest() != record['body_sha256']:
            raise ValueError('body_digest_mismatch')
        if response_id not in raw_digests:
            raw_digests[response_id] = hashlib.sha256(raw).hexdigest()
        if raw_digests[response_id] != record['response_sha256']:
            raise ValueError('raw_response_digest_mismatch')
        if len(body) != record['body_bytes'] or len(raw) != record['http_response_bytes']:
            raise ValueError('byte_count_mismatch')
        if record['historical_point_in_time'] or record['publish'] or record['remote_training_export']:
            raise ValueError('unapproved_publication_or_pit_claim')
        if record.get('capture_policy_version', 1) >= 2:
            if record.get('collection_purpose') != 'personal_research' or record.get('fair_use_legally_determined') is not False:
                raise ValueError('unsupported_capture_purpose_or_rights_claim')
            if record.get('commercial_use_enabled') is not False or record.get('training_injection_enabled') is not False:
                raise ValueError('unapproved_downstream_use')
            if record.get('collection_basis') == 'personal_research' and record.get('rights_status') != 'not_cleared_for_reuse':
                raise ValueError('personal_research_is_not_a_license')
        if include_references:
            references[(relative, record['article_id'])] = record['body_sha256']
        text_bytes += record['body_bytes']
    if receipt['raw_response_bytes'] != source_bytes or receipt['text_bytes'] != text_bytes:
        raise ValueError('receipt_byte_count_mismatch')
    return {'records': records, 'references': references, 'raw_response_bytes': source_bytes,
            'text_bytes': text_bytes, 'distinct_source_responses_hashed': len(raw_digests)}


def _verify_bodies_snapshot(root: Path, db, snapshot_at: str) -> dict:
    source_bytes, text_bytes, versions, errors, referenced = 0, 0, 0, [], {}
    committed_total = db.execute('SELECT count(*) FROM accepted_batches').fetchone()[0] if db is not None else None
    committed_verified = committed_versions = uncommitted_versions = 0
    uncommitted_observed = 0
    for receipt_path, receipt_relative, committed in _verification_receipt_inputs(root, db):
        try:
            receipt = json.loads(receipt_path.read_text())
            is_committed = db is None or (receipt_relative, receipt["parquet_path"]) in committed
            if not is_committed:
                uncommitted_observed += 1
            batch = verify_immutable_body_batch(root, receipt)
            records = batch['records']
            if is_committed:
                referenced.update(batch['references'])
                if db is not None:
                    committed_verified += 1
                    committed_versions += len(records)
            elif db is not None:
                uncommitted_versions += len(records)
            versions += len(records)
            text_bytes += batch['text_bytes']
            source_bytes += batch['raw_response_bytes']
        except (OSError, ValueError, KeyError, TypeError, pa.ArrowException) as error:
            errors.append({"receipt": str(receipt_path.relative_to(root)), "error": type(error).__name__ + ":" + str(error)[:160]})
    complete_heads = complete_heads_checked = 0
    stored_heads = verified_stored_heads = noncomplete_stored_heads = verified_noncomplete_stored_heads = 0
    stored_counter_verified = None
    if db is not None:
        if committed_verified != committed_total:
            errors.append({"error": "committed_receipt_missing_or_invalid",
                           "count": committed_total - committed_verified})
        for key, path, digest, state in db.execute("SELECT id,parquet_path,body_sha256,state FROM articles "
                "WHERE state='complete' OR body_sha256 IS NOT NULL OR parquet_path IS NOT NULL"):
            stored = path is not None or digest is not None
            valid = bool(path and digest and referenced.get((path, key.hex())) == digest)
            complete_heads_checked += state == 'complete'
            complete_heads += state == 'complete' and valid
            stored_heads += stored
            verified_stored_heads += stored and valid
            noncomplete_stored_heads += state != 'complete' and stored
            verified_noncomplete_stored_heads += state != 'complete' and stored and valid
            if not valid:
                errors.append({"article_id": key.hex(), "error": "queue_head_missing_verified_body"})
        has_stored_counter = any(row[1] == 'stored_body_urls' for row in db.execute('PRAGMA table_info(state_metrics)'))
        if has_stored_counter:
            actual = dict(((p, s), (n, b, stored)) for p, s, n, b, stored in db.execute(
                "SELECT provider,state,count(*),coalesce(sum(body_bytes),0),sum(body_sha256 IS NOT NULL) "
                "FROM articles GROUP BY provider,state"))
            metrics = dict(((p, s), (n, b, stored)) for p, s, n, b, stored in db.execute(
                "SELECT provider,state,articles,body_bytes,stored_body_urls FROM state_metrics WHERE articles>0"))
            stored_counter_verified = ({key: value[2] for key, value in actual.items()}
                                       == {key: value[2] for key, value in metrics.items()})
        else:
            actual = dict(((p, s), (n, b)) for p, s, n, b in db.execute(
                "SELECT provider,state,count(*),coalesce(sum(body_bytes),0) FROM articles GROUP BY provider,state"))
            metrics = dict(((p, s), (n, b)) for p, s, n, b in db.execute(
                "SELECT provider,state,articles,body_bytes FROM state_metrics WHERE articles>0"))
        if actual != metrics:
            errors.append({"error": "incremental_progress_metrics_mismatch"})
    return {"contract_version": CONTRACT_VERSION, "verification_contract_version": 6,
            "body_batch_verification_contract_version": BODY_BATCH_VERIFICATION_CONTRACT_VERSION,
            "verified_at_utc": utc_now(), "accepted": not errors,
            "body_versions_verified": versions, "complete_queue_heads_verified": complete_heads,
            "committed_body_versions_verified": committed_versions if db is not None else None,
            "uncommitted_body_versions_verified": uncommitted_versions if db is not None else None,
            "body_versions_and_bytes_basis": "valid receipt rows including duplicate or uncommitted receipts; committed versions are separately counted",
            "complete_queue_heads_checked": complete_heads_checked,
            "stored_body_queue_heads_checked": stored_heads,
            "stored_body_queue_heads_verified": verified_stored_heads,
            "noncomplete_stored_body_queue_heads_checked": noncomplete_stored_heads,
            "noncomplete_stored_body_queue_heads_verified": verified_noncomplete_stored_heads,
            "stored_body_counter_verified": stored_counter_verified,
            "committed_batches_in_snapshot": committed_total,
            "committed_batches_verified": committed_verified if db is not None else None,
            "uncommitted_receipts_observed": uncommitted_observed if db is not None else None,
            "raw_response_bytes": source_bytes, "text_bytes": text_bytes, "errors": errors,
            "historical_completeness_verified": False, "publish": False,
            "database_snapshot_at_utc": snapshot_at, "verification_scope": "immutable receipts and all stored or complete heads in a consistent read-only queue snapshot; not future writes or all source history"}
