"""Bind retained TEJ listing facts to already observed physical lives.

The retrospective snapshot does not create an earlier lifetime, a historical
feature, or an execution permission. It corroborates the first observed day
and exposes conflicts before financial compilation.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import gzip
import hashlib
import json
from pathlib import Path
import re
import tempfile

import polars as pl
from stockagent.data.polars_io import read_parquet as read_source_parquet

from downloader.artifact_io import sha256_file

CONTRACT = 'tej_retrospective_listing_first_observation_bound_v1'
_KEYS = ['physical_contract', 'first_observed_date']
_COMPARED = {'listed_on_first_observation', 'listed_before_first_observation'}
ADJUSTMENT_REVIEW_CONTRACT = 'official_adjustment_first_observation_review_v1'
OFFICIAL_DAY_REVIEW_CONTRACT = 'official_day_first_observation_corroboration_v1'
I5F_LISTING_SCHEDULE_CONTRACT = 'i5f_dated_listing_schedule_and_original_daily_reconciliation_v1'
_OFFICIAL_ADJUSTMENT = 'official_adjustment_on_first_observation'
_OFFICIAL_OBSERVATION = 'official_contract_present_on_first_observation'
ACCEPTED_CORROBORATIONS = _COMPARED | {_OFFICIAL_ADJUSTMENT, _OFFICIAL_OBSERVATION}


def _digest(frame: pl.DataFrame) -> str:
    return hashlib.sha256(json.dumps(frame.sort(_KEYS).to_dicts(), default=str,
        sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


@dataclass(frozen=True)
class FuturesListingEvidence:
    rows: pl.DataFrame
    fingerprint: str
    pinned_files: tuple[tuple[Path, str], ...]
    rows_sha256: str
    contracts: tuple[str, ...] = (CONTRACT,)

    def verify(self) -> None:
        if any(sha256_file(path) != digest for path, digest in self.pinned_files):
            raise ValueError('listing evidence original or implementation changed')
        if _digest(self.rows) != self.rows_sha256:
            raise ValueError('listing evidence rows changed')


def load_listing_evidence(report: Path, *, workspace: Path,
                          adjustment_review: Path | None = None,
                          official_day_review: Path | None = None,
                          official_i5f_schedule: Path | None = None) -> FuturesListingEvidence:
    workspace = workspace.resolve()
    report = report.resolve(strict=True)
    if not report.is_relative_to(workspace / 'artifacts/markets'):
        raise ValueError('source-bound market listing audit required')
    document = json.loads(report.read_bytes())
    proof = document.get('listing_evidence', {})
    if (document.get('contract') != 'tw_futures_tej_first_observation_snapshot_audit_v1'
            or proof.get('contract') != CONTRACT or proof.get('membership_widened') is not False
            or proof.get('usable_as_historical_feature') is not False
            or document.get('historical_point_in_time_verified') is not False
            or document.get('financial_or_training_auto_adopted') is not False
            or document.get('vendor_tasks_rejected') != []):
        raise ValueError('unsupported or rejected listing evidence')
    pins = {report: sha256_file(report), Path(__file__).resolve(): sha256_file(Path(__file__))}
    for relative, digest in {**document['input_sha256'], proof['path']: proof['sha256']}.items():
        path = (workspace / relative).resolve(strict=True)
        if (Path(relative).is_absolute() or not path.is_relative_to(workspace)
                or not re.fullmatch('[0-9a-f]{64}', digest or '') or sha256_file(path) != digest):
            raise ValueError('listing source path or hash differs')
        pins[path] = digest
    producer = workspace / 'scripts/audit_tw_futures_tej_listing_snapshots.py'
    if producer not in pins:
        raise ValueError('listing producer implementation is not pinned')
    rows = read_source_parquet(workspace / proof['path'])
    required = {'product', 'contract', *_KEYS, 'vendor_listed_date',
                'listing_evidence_state', 'vendor_source_task_ids'}
    if (not required <= set(rows.columns) or rows.is_empty() or rows.height != proof['rows']
            or rows.select(_KEYS).is_duplicated().any()
            or rows.select(pl.any_horizontal(pl.col(_KEYS).is_null()).any()).item()
            or rows.filter(~pl.col('physical_contract').str.contains(
                r'^[A-Z0-9]{2,8}:\d{6}(?:W[1-5])?(?:@(?:\d{4}-\d{2}-\d{2}|unsettled)(?:#generation=\d+)?)?$')
                | (pl.col('physical_contract').str.split('@').list.first()
                   != pl.concat_str('product','contract',separator=':'))).height):
        raise ValueError('invalid listing evidence identities')
    valid = rows.filter(pl.col('listing_evidence_state').is_in(_COMPARED))
    if valid.filter(pl.col('vendor_listed_date').is_null()
            | (pl.col('vendor_listed_date') > pl.col('first_observed_date'))).height:
        raise ValueError('listing date conflicts with first source observation')
    if adjustment_review is not None:
        rows = _bind_adjustment_review(rows, adjustment_review, workspace=workspace, pins=pins)
    if official_day_review is not None:
        rows = _bind_official_day_review(rows, official_day_review, workspace=workspace, pins=pins)
    if official_i5f_schedule is not None:
        rows = _bind_official_i5f_schedule(rows, official_i5f_schedule, workspace=workspace, pins=pins)
    contracts = (CONTRACT, *((ADJUSTMENT_REVIEW_CONTRACT,) if adjustment_review else ()),
                 *((OFFICIAL_DAY_REVIEW_CONTRACT,) if official_day_review else ()),
                 *((I5F_LISTING_SCHEDULE_CONTRACT,) if official_i5f_schedule else ()))
    fingerprint = hashlib.sha256(json.dumps({
        'source_contracts':contracts,
        'inputs': {str(path.relative_to(workspace)): digest for path, digest in sorted(pins.items())
                   if path.is_relative_to(workspace)},
        'implementation_sha256': sha256_file(Path(__file__)),
    }, sort_keys=True).encode()).hexdigest()
    source = FuturesListingEvidence(rows, fingerprint, tuple(sorted(pins.items())), _digest(rows), contracts)
    source.verify()
    return source


def _bind_adjustment_review(rows: pl.DataFrame, review: Path, *, workspace: Path,
                            pins: dict[Path, str]) -> pl.DataFrame:
    """Resolve vendor-date conflicts for exact, visually reviewed adjustments.

    A transformed carried contract exists on the official effective day even
    when the vendor records its first subsequent trade. Preserve the vendor
    date/state and the observed lifetime. This proves no trade, price or fill.
    Review keys include the full instance and expected conflicting vendor date;
    a later generation or refreshed vendor fact cannot inherit the override.
    """
    review = review.resolve(strict=True)
    if not review.is_relative_to(workspace / 'data_tw_index_futures/preparation_sources'):
        raise ValueError('official listing adjustment requires retained source review')
    document = json.loads(review.read_bytes())
    if (document.get('contract') != ADJUSTMENT_REVIEW_CONTRACT
            or document.get('membership_widened') is not False
            or document.get('usable_as_historical_feature') is not False
            or document.get('execution_permission_granted') is not False
            or not document.get('facts')):
        raise ValueError('unsupported listing adjustment review')
    pins[review] = sha256_file(review)
    sources = {}
    for source in document.get('sources', []):
        path = (workspace / source['path']).resolve(strict=True)
        if (Path(source['path']).is_absolute()
                or not path.is_relative_to(workspace / 'data_tw_index_futures')
                or sha256_file(path) != source['sha256']):
            raise ValueError('listing adjustment original path or hash differs')
        with gzip.open(path, 'rb') as stream:
            content = stream.read(32 * 1024 * 1024 + 1)
        digest = hashlib.sha256(content).hexdigest()
        if (len(content) > 32 * 1024 * 1024 or not content.startswith(b'%PDF-')
                or digest != source['content_sha256'] or digest in sources
                or not source['url'].startswith('https://www.taifex.com.tw/file/taifex/')):
            raise ValueError('listing adjustment PDF original differs')
        sources[digest] = source
        pins[path] = source['sha256']
    updates = []
    for fact in document['facts']:
        origin = sources.get(fact['source_content_sha256'])
        observed = date.fromisoformat(fact['first_observed_date'])
        vendor = (None if fact['expected_vendor_listed_date'] is None else
                  date.fromisoformat(fact['expected_vendor_listed_date']))
        expected_state = ('vendor_symbol_not_observed' if vendor is None else
                          'listed_after_first_observation_conflict')
        if (origin is None or fact['effective_date'] != str(observed)
                or fact['product'] != fact['to_product'] or fact['from_product'] == fact['to_product']
                or not re.fullmatch(r'[A-Z0-9]{2,8}', fact['from_product'])
                or fact['contract'] not in fact['reviewed_contract_months']
                or type(fact['reviewed_pdf_page']) is not int or fact['reviewed_pdf_page'] < 1
                or (vendor is not None and vendor <= observed)):
            raise ValueError('listing adjustment does not prove this first-observation boundary')
        exact = rows.filter((pl.col('physical_contract') == fact['physical_contract'])
                            & (pl.col('first_observed_date') == observed))
        if (exact.height != 1 or exact['product'][0] != fact['product']
                or exact['contract'][0] != fact['contract'] or exact['vendor_listed_date'][0] != vendor
                or exact['listing_evidence_state'][0] != expected_state):
            raise ValueError('listing adjustment selected instance or vendor fact changed')
        updates.append(dict(physical_contract=fact['physical_contract'], first_observed_date=observed,
            official_adjustment_date=observed, official_adjustment_source_sha256=origin['content_sha256'],
            _adjustment_admission_state=_OFFICIAL_ADJUSTMENT))
    corrections = pl.DataFrame(updates)
    if corrections.select(_KEYS).is_duplicated().any():
        raise ValueError('duplicate listing adjustment instance')
    return rows.join(corrections, on=_KEYS, how='left', validate='1:1').with_columns(
        pl.coalesce('_adjustment_admission_state', 'listing_evidence_state').alias(
            'listing_admission_state')).drop('_adjustment_admission_state')


def _bind_official_day_review(rows: pl.DataFrame, review: Path, *, workspace: Path,
                              pins: dict[Path, str]) -> pl.DataFrame:
    """Corroborate existence on a day, without claiming its first listing time.

    A primary exchange row is sufficient evidence that this physical month
    was reported on that day. A zero-volume row still is no executable trade.
    Rebuild the exact records with the canonical official reader; a cache's
    flag or a vendor's missing symbol is never an existence/absence proof.
    """
    from stockagent.data.tw_stock_futures_repair import official_day_evidence

    def pin(relative, digest):
        path = (workspace/relative).resolve(strict=True)
        if (Path(relative).is_absolute()
                or not path.is_relative_to(workspace/'data_tw_index_futures')
                or sha256_file(path)!=digest):
            raise ValueError('official first-observation source path or hash differs')
        pins[path]=digest
        return path

    review=review.resolve(strict=True)
    if not review.is_relative_to(workspace/'data_tw_index_futures/preparation_sources'):
        raise ValueError('retained official first-observation review required')
    document=json.loads(review.read_bytes())
    if (document.get('contract')!=OFFICIAL_DAY_REVIEW_CONTRACT or not document.get('facts')
            or any(document.get(key) is not False for key in ('membership_widened',
                'usable_as_historical_feature','execution_permission_granted',
                'historical_first_listing_date_claimed'))):
        raise ValueError('unsupported official first-observation review')
    pins[review]=sha256_file(review)
    source=pin(document['source_manifest']['path'],document['source_manifest']['sha256'])
    scoped=json.loads(source.read_bytes())
    parent=Path(scoped['parent_manifest']).resolve(strict=True)
    if (not parent.is_relative_to(workspace/'data_tw_index_futures')
            or sha256_file(parent)!=scoped['parent_manifest_sha256']
            or scoped.get('declared_subset_for_listing_corroboration_only') is not True):
        raise ValueError('official first-observation original manifest differs')
    pins[parent]=scoped['parent_manifest_sha256']
    originals=json.loads(parent.read_bytes())['receipts']
    for item in scoped['receipts']:
        raw=Path(item['path']).resolve(strict=True)
        matches=[entry for entry in originals if entry['sha256']==item['sha256']]
        if len(matches)!=1:
            raise ValueError('official first-observation original receipt is ambiguous')
        original=dict(matches[0]);path=Path(original.pop('path'))
        original_path=(path if path.is_absolute() else parent.parent.parent/path).resolve(strict=True)
        if (raw!=original_path or any(item.get(k)!=v for k,v in original.items())
                or not raw.is_relative_to(workspace/'data_tw_index_futures')
                or sha256_file(raw)!=item['sha256']):
            raise ValueError('official first-observation original receipt or CSV differs')
        pins[raw]=item['sha256']
    retained=pin(document['evidence']['path'],document['evidence']['sha256'])
    evidence=read_source_parquet(retained)
    keys=[]
    for fact in document['facts']:
        day=date.fromisoformat(fact['first_observed_date'])
        exact=rows.filter((pl.col('physical_contract')==fact['physical_contract'])
            & (pl.col('first_observed_date')==day))
        if (exact.height!=1 or exact['product'][0]!=fact['product']
                or exact['contract'][0]!=fact['contract'] or exact['vendor_listed_date'][0] is not None
                or exact['listing_evidence_state'][0]!='vendor_symbol_not_observed'):
            raise ValueError('official first-observation selected instance or vendor fact differs')
        keys.append(dict(date=day,physical_contract=f"{fact['product']}:{fact['contract']}"))
    target=pl.DataFrame(keys)
    if target.is_duplicated().any():
        raise ValueError('duplicate official first-observation source key')
    with tempfile.TemporaryDirectory(prefix='stockagent-listing-day-') as temporary:
        rebuilt=official_day_evidence(source,target,Path(temporary),allow_unreported_volume=True)
    if not rebuilt.sort('date','physical_contract').equals(evidence.sort('date','physical_contract')):
        raise ValueError('official first-observation cache differs from original CSV')
    updates=[]
    for fact,key in zip(document['facts'],keys,strict=True):
        native=rebuilt.filter((pl.col('date')==key['date'])
            & (pl.col('physical_contract')==key['physical_contract']))
        if (native.height!=1 or not native['official_source_sha256'][0]
                or native['official_source_sha256'][0] not in {p['sha256'] for p in scoped['receipts']}):
            raise ValueError('no exact official first-observation contract record')
        updates.append(dict(physical_contract=fact['physical_contract'],first_observed_date=key['date'],
            official_first_observation_source_sha256=native['official_source_sha256'][0],
            _official_day_admission_state=_OFFICIAL_OBSERVATION))
    for name in ('tw_stock_futures_repair.py','tw_index_futures.py'):
        path=Path(__file__).with_name(name);pins[path]=sha256_file(path)
    previous='listing_admission_state' if 'listing_admission_state' in rows.columns else 'listing_evidence_state'
    return rows.join(pl.DataFrame(updates),on=_KEYS,how='left',validate='1:1').with_columns(
        pl.coalesce('_official_day_admission_state',previous).alias('listing_admission_state')
    ).drop('_official_day_admission_state')


def _bind_official_i5f_schedule(rows: pl.DataFrame, report: Path, *, workspace: Path,
                               pins: dict[Path, str]) -> pl.DataFrame:
    """Retain the reviewed listing clock for the same 31 physical I5F lives."""
    report = report.resolve(strict=True)
    if not report.is_relative_to(workspace / 'artifacts/markets'):
        raise ValueError('I5F schedule requires a retained market audit')
    raw = report.read_bytes()
    review = json.loads(raw)
    if (review.get('contract') != I5F_LISTING_SCHEDULE_CONTRACT
            or review.get('rule_and_observation_matched') is not True
            or review.get('physical_lifetimes_reviewed') != 31
            or review.get('unverified_dated_listing_keys') != []
            or review.get('actual_first_print_time_or_fill_inferred') is not False):
        raise ValueError('I5F listing schedule is incomplete or has inferred trades')
    pins[report] = hashlib.sha256(raw).hexdigest()
    originals = review['source_originals']
    for key in ('specification', 'launch_notice', 'closure_2017', 'delist_notice'):
        item = originals[key]
        digest = item['content_sha256']
        path = (workspace / item['raw_path']).resolve(strict=True)
        if (not path.is_relative_to(workspace / 'data_taifex_public_history/rules/raw')
                or item['native_state'] != 'complete'
                or not item['url'].startswith('https://www.taifex.com.tw/')
                or not re.fullmatch('[0-9a-f]{64}', digest)):
            raise ValueError('I5F listing schedule requires original TAIFEX notices')
        compressed = path.read_bytes()
        pdf = gzip.decompress(compressed)
        if not pdf.startswith(b'%PDF-') or hashlib.sha256(pdf).hexdigest() != digest:
            raise ValueError('I5F listing notice original differs from the audit')
        pins[path] = hashlib.sha256(compressed).hexdigest()
    path = (workspace / review['data_path']).resolve(strict=True)
    if (not path.is_relative_to(workspace / 'data_tw_index_futures/preparation_sources')
            or sha256_file(path) != review['data_sha256']):
        raise ValueError('I5F listing schedule records differ from the audit')
    pins[path] = review['data_sha256']
    source = read_source_parquet(path)
    required = {'product', 'contract', 'physical_instance', 'date', 'official_row_observed',
                'scheduled_listing_at', 'dated_rules_source_sha256'}
    if (not required <= set(source.columns) or source.height != 31
            or source['physical_instance'].n_unique() != 31
            or not source.select((
                (pl.col('product') == 'I5F') & pl.col('official_row_observed')
                & (pl.col('dated_rules_source_sha256') == originals['specification']['content_sha256'])
                & (pl.col('scheduled_listing_at') ==
                   pl.concat_str(pl.col('date').cast(pl.String), pl.lit('T08:45:00+08:00')))
            ).fill_null(False).all()).item()):
        raise ValueError('I5F listing schedule contains invalid clocks, rules or identities')
    schedule = source.select(
        pl.col('physical_instance').alias('physical_contract'),
        pl.col('date').alias('first_observed_date'),
        pl.col('scheduled_listing_at').alias('official_scheduled_listing_at'),
        pl.col('dated_rules_source_sha256').alias('official_listing_clock_rule_sha256'),
        pl.col('contract').alias('_official_listing_contract'),
    )
    observed = rows.filter(pl.col('product') == 'I5F')
    joined = observed.join(schedule, on=_KEYS, how='inner', validate='1:1')
    if (joined.height != observed.height or joined.height != schedule.height
            or not joined.select(((pl.col('vendor_listed_date') == pl.col('first_observed_date'))
                                  & (pl.col('contract') == pl.col('_official_listing_contract')))
                                 .fill_null(False).all()).item()):
        raise ValueError('I5F listing schedule disagrees with the independently observed lives')
    return rows.join(schedule.drop('_official_listing_contract'), on=_KEYS, how='left', validate='1:1')


def bind_listing_evidence(lives: pl.DataFrame, source: FuturesListingEvidence, *,
                          required_start: date | None = None,
                          required_end: date | None = None) -> pl.DataFrame:
    """Annotate exact first-observation keys while preserving every lifetime."""
    source.verify()
    fields = ['vendor_listed_date', 'listing_evidence_state', 'vendor_source_task_ids',
              *[name for name in ('listing_admission_state', 'official_adjustment_date',
                  'official_adjustment_source_sha256', 'official_first_observation_source_sha256',
                  'official_scheduled_listing_at', 'official_listing_clock_rule_sha256')
                if name in source.rows.columns]]
    if not set(_KEYS) <= set(lives.columns) or set(fields) & set(lives.columns):
        raise ValueError('unannotated physical lifetimes with first-observation keys required')
    # Published financial candidates name the complete legal instance in their
    # physical_contract field. The pre-publication calendar retains that same
    # identity as physical_instance, separately from product:delivery-month.
    # Join the complete identity; never let another generation inherit a date.
    instance = 'physical_instance' if 'physical_instance' in lives.columns else 'physical_contract'
    left = lives.with_columns(pl.col(instance).alias('_listing_instance'))
    right = source.rows.select(*_KEYS, *fields).rename({'physical_contract':'_listing_instance'})
    result = left.join(right, on=['_listing_instance','first_observed_date'],
        how='left', validate='m:1').drop('_listing_instance')
    state = 'listing_admission_state' if 'listing_admission_state' in fields else 'listing_evidence_state'
    bad = pl.col(state).is_not_null() & ~pl.col(state).is_in(ACCEPTED_CORROBORATIONS)
    if required_start is not None or required_end is not None:
        if (type(required_start) is not date or type(required_end) is not date
                or required_start > required_end or 'calendar_end' not in result.columns):
            raise ValueError('listing admission scope requires dates and the original lifetime end')
        # Raw history can precede the requested study by decades. Keep all of
        # it and its unresolved annotations, while requiring complete proof
        # for every life intersecting this explicitly fingerprinted window.
        required=(pl.col('first_observed_date')<=required_end) & (pl.col('calendar_end')>=required_start)
        result=result.with_columns(required.alias('listing_required_in_selected_scope'))
        bad=required & (pl.col(state).is_null() | ~pl.col(state).is_in(ACCEPTED_CORROBORATIONS))
    if result.filter(bad).height:
        raise ValueError('a selected physical lifetime has conflicting or unknown listing evidence')
    return result.with_columns(pl.col('listing_evidence_state').fill_null('not_covered_by_selected_source'))
