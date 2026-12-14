from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
import hashlib
import json
import os
import sys
import time
from types import SimpleNamespace

import pytest

from stockagent.data_sync import archive_capacity_recovery as recovery
from stockagent.data_sync.desync_snapshots import SnapshotError


def test_public_fallback_avoids_large_low_yield_objects_while_private_owner_is_busy(tmp_path):
    from contextlib import closing

    mib = 1024**2
    with closing(recovery.open_inventory(tmp_path/'funding.sqlite')) as db:
        candidates = [('objects/large-marginal.zip', 4096*mib, 0.021),
                      ('objects/bounded-probe.zip', 128*mib, 0.021),
                      ('objects/funded-wave.zip', 512*mib, 0.31),
                      (recovery.tiers.PRIVATE_PREFIX+'objects/private.zip', 64*mib, 0.60)]
        db.executemany("""INSERT INTO objects(path,bytes,benefit,device,inode,mtime,mode,state)
                          VALUES(?,?,?,1,1,1,1,'ready')""", candidates)
        db.execute("""INSERT INTO objects(path,bytes,benefit,device,inode,mtime,mode,state)
                      VALUES('objects/older-mount.zip',?,0.99,2,1,1,1,'ready')""", (64*mib,))
        found = recovery.public_fallback_candidates(db, maximum=8192*mib, probe_bytes=256*mib,
                                                    minimum_saving=0.05, limit=16, now=1000, device=1)
        assert [row['path'] for row in found] == ['objects/funded-wave.zip', 'objects/bounded-probe.zip']


@pytest.mark.parametrize(('finished', 'device', 'already_stable', 'small_benefit', 'preferred'), [
    (9900, 3, False, 0.24, 'short'),
    (9900, 3, False, 0.02, 'long'),
    (1000, 3, False, 0.24, 'long'),
    (9900, 2, False, 0.24, 'long'),
    (9900, 3, True, 0.24, 'long'),
])
def test_short_public_capacity_turn_needs_recent_native_timing_and_useful_candidate(
        tmp_path, monkeypatch, finished, device, already_stable, small_benefit, preferred):
    from contextlib import closing
    with closing(recovery.open_inventory(tmp_path / 'capacity.sqlite')) as db:
        db.executemany(
            """INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,benefit)
               VALUES(?,3,1,?,1,1,?,?)""",
            [('objects/long', 1600, 'ready', 0.85), ('objects/short', 200, 'new', None)],
        )
        db.execute(
            """INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,detail,finished)
               VALUES('objects/prior',?,1,800,1,1,'verified',?,?)""",
            (device, json.dumps({'already_stable': already_stable, 'lease_seconds': 400}), finished),
        )
        monkeypatch.setattr(recovery, 'sample_benefit', lambda *_: small_benefit)
        rows = recovery.ranked_public_turn(db, maximum=2000, minimum_saving=0.05, probe_bytes=128,
                                           limit=12, device=3, now=10000, seconds=120)
        assert rows[0]['path'] == 'objects/' + preferred


def test_native_capacity_ranks_current_mount_even_with_full_old_cohort(tmp_path, monkeypatch):
    from contextlib import closing

    with closing(recovery.open_inventory(tmp_path/'funding.sqlite')) as db:
        db.executemany("""INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,benefit)
                          VALUES(?,?,1,64,1,1,?,?)""",
                       [(str(i), 3, 'ready', 0.8) for i in range(24)]
                       + [('old', 3, 'new', None), ('current', 4, 'new', None)])
        inspected = []
        def sample(_path, row):
            inspected.append(row['path'])
            return 0.8
        monkeypatch.setattr(recovery, 'sample_benefit', sample)
        recovery.rank(db, 128, device=4)
        assert inspected == ['current']
        assert db.execute("SELECT state FROM objects WHERE path='old'").fetchone()[0] == 'new'
        assert db.execute("SELECT state FROM objects WHERE path='current'").fetchone()[0] == 'ready'


def test_ready_return_precedes_more_random_probes_and_does_not_credit_history(tmp_path,monkeypatch):
    from contextlib import closing
    with closing(recovery.open_inventory(tmp_path/'funding.sqlite')) as db:
        db.executemany("""INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,benefit,detail)
                          VALUES(?,?,1,64,1,1,?,0.7,?)""",
                       [('old', 3, 'excluded', 'changed generation or placement before reconciliation'),
                        ('other', 4, 'excluded', 'changed generation or placement before reconciliation'),
                        ('queued', 3, 'new', None), ('intent', 3, 'intent', None),
                        ('protected', 3, 'excluded', 'generation changed or placement lacks completed D return')])
        assert recovery.reconsider_legacy_exclusions(db,3)==1
        assert recovery.reconsider_legacy_exclusions(db,3)==0
        monkeypatch.setattr(recovery,'sample_benefit',lambda *_:pytest.fail('unnecessary probe'))
        recovery.rank(db,128,device=3)
        assert dict(db.execute('SELECT path,state FROM objects')) == {
            'old':'ready','other':'excluded','queued':'new','intent':'intent','protected':'excluded'}
        assert db.execute('SELECT sum(saved) FROM objects').fetchone()[0]==0


def test_funded_wave_with_remaining_exact_shortfall_is_not_an_install_grant(tmp_path, monkeypatch):
    from contextlib import closing
    with closing(recovery.open_inventory(tmp_path/'funding.sqlite')) as db:
        monkeypatch.setattr(recovery.shutil,'disk_usage',lambda *_: SimpleNamespace(free=86))
        check = recovery.report(db,tmp_path,dict(D_source_target_bytes=114,
                                D_source_dataset='finmind-free'),'runway_funded')
        assert check['state']=='waiting_next_wave' and check['D_source_shortfall_bytes']==28


def test_capacity_reuses_only_completed_generation_screening_after_remount(tmp_path):
    from contextlib import closing
    with closing(recovery.open_inventory(tmp_path/'capacity.sqlite')) as db:
        for seq, case in enumerate(('verified', 'already_encoded', 'malformed', 'replaced', 'wrong_sha',
                                   'intent', 'review', 'new_clock', 'unknown', 'retry', 'ready')):
            digest = hashlib.sha256(case.encode()).hexdigest()
            path = f'objects/packs/{digest[:2]}/{digest}.zip'
            proof = {'bytes': 100, 'sha256': digest if case != 'wrong_sha' else '0'*64,
                     'native_full_sha_verified': case not in ('already_encoded', 'unknown'),
                     'already_stable': True, 'stable_metadata_only': True}
            db.execute("""INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,detail)
                          VALUES(?,1,?,100,2,1,?,?)""",
                       (path, seq, 'already_encoded' if case == 'already_encoded' else 'verified',
                        'broken' if case == 'malformed' else json.dumps(proof)))
            db.execute("""INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,attempts)
                          VALUES(?,2,?,100,?,1,?,?)""",
                       (path, seq + 100 if case == 'replaced' else seq, 5 if case == 'new_clock' else 2,
                        case if case in ('intent', 'review', 'ready') else 'new', int(case == 'retry')))
        assert recovery.screen_prior_generations(db, 2) == 3
        assert recovery.screen_prior_generations(db, 2) == 0
        assert [r[0] for r in db.execute('SELECT state FROM objects WHERE device=2 ORDER BY rowid')] == [
            'prior_screened', 'prior_screened', 'new', 'new', 'new', 'intent', 'review', 'new', 'new',
            'new', 'prior_screened']
        assert db.execute('SELECT sum(saved) FROM objects').fetchone()[0] == 0


def test_native_turnover_reserves_both_encoding_and_rollback():
    gib = 1024**3
    free, wave = 31*gib, 8*gib
    assert recovery.native_work_budget(free, wave, revolving=False) == (32*gib, 0)
    floor, maximum = recovery.native_work_budget(free, wave, revolving=True)
    assert floor == 16*gib + 64*1024**2
    assert maximum > 0 and floor + 2*maximum <= free < floor + 2*(maximum+1)
    assert recovery.native_work_budget(floor-1, wave, revolving=True)[1] == 0
    assert recovery.native_work_budget(33*gib, wave, revolving=True)[1] == wave
    assert recovery.native_work_budget(33*gib, wave, revolving=False)[1] == gib//2


@pytest.mark.parametrize('free', [0, 1024**3, 1024**3 + 1, 11324960768, 16 * 1024**3, 31 * 1024**3])
def test_only_temporary_migration_compression_uses_the_remaining_runway(free):
    gib = 1024**3
    floor, maximum = recovery.native_work_budget(free, 8*gib, revolving=True, migration=True)
    assert floor >= max(gib, (free + 1)//2)
    assert maximum == max(0, (free - floor)//2)
    if free > gib + 1:
        assert maximum > 0 and floor + 2*maximum <= free
    assert recovery.native_work_budget(free, 8*gib, revolving=False, migration=True) == (32*gib, 0)
    if free < 16*gib:
        assert recovery.native_work_budget(free, 8*gib, revolving=True)[1] == 0


def test_active_sealed_writer_precedes_unfunded_wait_while_real_E_only_and_relief_turns_stay_first(tmp_path, monkeypatch):
    prepared = {'prepared_install_ready':False,'runway_shortfall_bytes':500}
    source = {'D_source_planning_basis':'current_sealed_object','runway_shortfall_bytes':250}
    monkeypatch.setattr(recovery, 'read_prepared_requirement', lambda *_a,**_k:prepared)
    monkeypatch.setattr(recovery, 'read_source_publication_requirement', lambda **_kw:source)
    def next_turn():
        return recovery.next_install_demand(tmp_path, free=200, wave=1000, now=1000, include_sources=True)
    assert next_turn() == source
    source['D_source_planning_basis'] = 'pending_sealed_object'
    assert next_turn() == source
    for flag in ('prepared_E_only_priority','prepared_relief_turn'):
        prepared[flag] = True
        assert next_turn() == prepared
        del prepared[flag]
    source['D_source_planning_basis'] = 'two_measured_sealed_batches'
    assert next_turn() == prepared


def test_ready_repack_yields_no_writer_and_another_seal_can_still_be_funded(tmp_path, monkeypatch):
    selected = {'prepared_install_ready':True, 'runway_shortfall_bytes':0}
    waiting = {'D_source_dataset':'finmind-free', 'runway_shortfall_bytes':100}
    awakened = []
    monkeypatch.setattr(recovery, 'read_prepared_requirement', lambda *_a, **_k:selected)
    monkeypatch.setattr(recovery, 'read_source_publication_requirement', lambda **_k:waiting)
    monkeypatch.setattr(recovery, 'wake_consumer', awakened.append)
    inputs = dict(free=100, wave=1000, now=1000)
    assert recovery.next_install_demand(tmp_path, include_sources=True, **inputs) == waiting
    assert awakened == ['stockagent-prepared-stream-install.service']
    assert recovery.next_install_demand(tmp_path, include_sources=False, **inputs) == selected
    selected['prepared_install_ready'] = False
    assert recovery.next_install_demand(tmp_path, include_sources=True, **inputs) == selected
    assert len(awakened) == 1


def test_closed_report_upgrade_preserves_original_receipts_and_matches_native_scope(tmp_path, monkeypatch):
    from stockagent.data_sync import benchmark_duplicates as benchmarks
    import json
    import re

    base = tmp_path/'benchmarks'
    path = base/'round89/fixed_plan.json'
    path.parent.mkdir(parents=True)
    path.write_bytes(b'fixed measurement plan')
    (path.parent/'other.json').write_bytes(b'private')
    existing = {'round12/collection_full/speed_samples.jsonl': {'state':'verified', 'bytes':100, 'saved':20}}
    receipt = tmp_path/'benchmark-report-capacity.json'
    receipt.write_text(json.dumps({'contract':benchmarks.CONTRACT+'.transparent_encoding.v1', 'members':existing,
                                  'benchmark_reclaimed_D_allocated_bytes':20}))
    monkeypatch.setattr(benchmarks.testing_disposition, 'D_WORKFLOW_TESTING_ROOT', tmp_path)
    monkeypatch.setattr(recovery.tiers, 'AUTHORITY', tmp_path)
    assert benchmarks.compress_closed_report(tmp_path, {'minimum_object_bytes':1,'stable_after_hours':0},
        maximum=0, floor=1, session_factory=lambda:pytest.fail('no admitted write'), write_owner=tmp_path/'lock',
        guard=lambda:None) is None
    updated = json.loads(receipt.read_bytes())
    assert updated['members'] == {**existing, 'round89/fixed_plan.json':{'bytes':path.stat().st_size,
        'inode':path.stat().st_ino,'mtime_ns':path.stat().st_mtime_ns}}
    assert updated['benchmark_reclaimed_D_allocated_bytes'] == 20
    program = (benchmarks.ROOT/'scripts/windows_cold_tiers.ps1').read_text()
    literal = program.split('$closedReports = @(',1)[1].split(')',1)[0]
    assert {name.replace(chr(92),'/') for name in re.findall("'([^']+)'", literal)} == benchmarks.CLOSED_MEASUREMENT_REPORTS


def test_closed_benchmark_relief_keeps_files_and_resumes_exact_intent(tmp_path, monkeypatch):
    from stockagent.data_sync import benchmark_duplicates as benchmarks, materialized_cache

    root = tmp_path/'benchmarks/round12/collection_full'
    root.mkdir(parents=True)
    path = root/'speed_samples.jsonl'
    path.write_bytes(b'old speed evidence\n'*1024)
    (root/'customer.csv').write_bytes(b'unenrolled')
    monkeypatch.setattr(benchmarks.testing_disposition, 'D_WORKFLOW_TESTING_ROOT', tmp_path)
    monkeypatch.setattr(recovery.tiers, 'AUTHORITY', tmp_path)
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *args, **kwargs: [])
    requests = []
    def native(request, timeout, heartbeat):
        obj, = request['objects']
        assert request['purpose'] == 'closed_benchmark_report_capacity'
        assert obj['path'] == r'D:\.stockagent-workflow-speed-20261021\artifacts\benchmarks\round12\collection_full\speed_samples.jsonl'
        requests.append(obj['sha256'])
        if len(requests) == 1:
            raise SnapshotError('native session closed with an ambiguous acknowledgement')
        return [{**obj, 'native_full_sha_verified':True, 'before_allocated_bytes':8192,
                 'after_allocated_bytes':4096, 'codec':'XPRESS16K'}]
    options = dict(maximum=1024**2, floor=65536, session_factory=lambda:native,
                   write_owner=tmp_path/'writer.lock', guard=lambda:None)
    policy = {'stable_after_hours':0, 'minimum_object_bytes':1, 'minimum_saving_ratio':0.05}
    assert benchmarks.compress_closed_report(tmp_path, policy, **options) is None
    receipt = tmp_path/'benchmark-report-capacity.json'
    ledger = json.loads(receipt.read_bytes())
    assert list(ledger['members']) == ['round12/collection_full/speed_samples.jsonl']
    member, = ledger['members'].values()
    assert member['state'] == 'intent' and member['retry_after'] > 0
    member['retry_after'] = 0
    receipt.write_text(json.dumps(ledger))
    assert benchmarks.compress_closed_report(tmp_path, policy, **options)['benchmark_reclaimed_D_allocated_bytes'] == 4096
    assert requests == [hashlib.sha256(path.read_bytes()).hexdigest()]*2
    assert benchmarks.compress_closed_report(tmp_path, policy, **options) is None
    assert (root/'customer.csv').read_bytes() == b'unenrolled'


@pytest.mark.parametrize('path', ['round1/collection_full/../speed_samples.jsonl',
    'round1/collection_full/extra/evidence_manifest.json','round1/collection_full/evidence.pack.zip',
    'round1/collection_full/credentials.json','round1XXX/collection_full/reported_metrics.csv'])
def test_native_benchmark_scope_rejects_unenrolled_names(path):
    with pytest.raises(SnapshotError, match='unregistered closed benchmark'):
        recovery.tiers.native_compress([{'path':path}], {}, capacity_floor_bytes=1,
                                       closed_benchmark=True, session=lambda *_: pytest.fail('native invocation'))


def observation(now, remaining=400, minimum=200):
    return {
        "contract": recovery.RETURN_CONTRACT,
        "cold_residency": "D",
        "apply": True,
        "requested_at_epoch": 17,
        "observed_at_epoch": now,
        "remaining_archive_bytes": remaining,
        "smallest_remaining_object_bytes": minimum,
    }


def test_newly_funded_return_yields_only_after_real_room_for_the_consumer():
    gib=1024**3
    row={**observation(100,remaining=20*gib,minimum=gib),'state':'waiting_next_wave',
         'prepared_D_install_reserved_bytes':2*gib,'error_type':'PackedPublicationBusy'}
    base=recovery.D_RESERVE_BYTES
    assert not recovery.return_can_take_turn(row,17,base+2*gib,8*gib,110)
    assert recovery.return_can_take_turn(row,17,base+3*gib,8*gib,110)
    assert not recovery.return_can_take_turn({**row,'error_type':'E_reader'},17,base+3*gib,8*gib,110)
    assert not recovery.return_can_take_turn(row,18,base+3*gib,8*gib,110)


def test_actual_smallest_pack_and_other_installers_determine_the_runway():
    floor = recovery.D_RESERVE_BYTES
    receipt = {**observation(100), "prepared_D_install_reserved_bytes": 30}
    need = recovery.requirement(
        receipt, request_epoch=17, free=floor - 5, wave=100, now=101
    )
    assert (
        need["runway_shortfall_bytes"] == 235 and need["return_shortfall_bytes"] == 435
    )
    assert (
        recovery.requirement(
            receipt, request_epoch=17, free=floor + 230, wave=100, now=101
        )["runway_shortfall_bytes"]
        == 0
    )
    assert (
        recovery.requirement(
            receipt, request_epoch=17, free=floor + 430, wave=2000, now=101
        )["return_shortfall_bytes"]
        == 0
    )


def test_prepared_installs_resume_capacity_work_after_the_registered_return_drains():
    floor = recovery.D_RESERVE_BYTES
    item = {'origin': 'private_cold', 'dataset': 'sealed', 'expected_manifest_sha256': 'a'*64,
            'state': 'waiting_relief', 'E_temporary_authority_ready': True,
            'encoded_bytes_remaining': 400, 'D_reserve_bytes': floor,
            'D_free_bytes': floor + 20, 'D_shortfall_bytes': 380}
    status = {'contract': recovery.PREPARED_INSTALL_CONTRACT, 'observed_at_epoch': 1000, 'entries': [item]}
    result = recovery.prepared_requirement(status, free=floor + 50, wave=100, now=1001)
    assert result['prepared_dataset'] == 'sealed'
    assert result['prepared_shortfall_bytes'] == 350
    assert result['runway_shortfall_bytes'] == 100
    assert 'return_remaining_bytes' not in result
    assert recovery.prepared_requirement(status, free=floor, wave=100, now=1181) is None
    assert recovery.prepared_requirement({**status, 'entries': [item, {**item, 'state': 'running_relief'}]},
                                         free=floor, wave=100, now=1001) is None
    for invalid in ({'E_temporary_authority_ready': False}, {'D_shortfall_bytes': 450},
                    {'relief_head_owner': 'other'}, {'resume_relief': True}):
        assert recovery.prepared_requirement({**status, 'entries': [{**item, **invalid}]},
                                             free=floor, wave=100, now=1001) is None


def test_source_pressure_funds_smallest_admitted_wave_and_keeps_exact_object_size():
    gib = 1024**3
    floor = recovery.D_RESERVE_BYTES
    observed = datetime.fromtimestamp(1000, timezone.utc).isoformat()

    def waiting(planned, measured=None):
        return {'state': 'waiting_retry', 'capacity_wait': {'contract': 'source_publication_capacity_v1',
            'D_reserve_bytes': floor, 'planned_write_bytes': planned*gib,
            'minimum_write_headroom_bytes': floor + planned*gib,
            'pending_D_object_bytes': None if measured is None else measured*gib, 'observed_at_utc': observed}}

    stages = {'datasets': {'finmind-free': waiting(12, 12), 'local-bybit': waiting(8),
                          'local-taifex-public-history': waiting(4)}}
    demand = recovery.source_publication_requirement(stages, free=floor, wave=4*gib, now=1300)
    assert demand['D_source_dataset'] == 'local-taifex-public-history'
    demand = recovery.source_publication_requirement(stages, free=floor+5*gib, wave=4*gib, now=1300)
    assert demand['D_source_dataset'] == 'local-bybit'
    demand = recovery.source_publication_requirement(stages, free=floor+8*gib, wave=4*gib, now=1300)
    assert demand['D_source_shortfall_bytes'] == 4*gib and demand['D_source_wave_bytes'] == 12*gib
    assert recovery.source_publication_requirement(stages, free=floor, wave=4*gib, now=1901) is None


def test_bound_seal_uses_exact_rounded_space_and_survives_long_owner_turn():
    gib = 1024**3
    floor = recovery.D_RESERVE_BYTES
    size = gib + 1
    rounded = gib + 65536
    row = {'state':'waiting_retry', 'error_type':'_PublicationObjectCapacity', 'pending_D_object_bytes':size,
           'capacity_wait': {'contract':'source_publication_capacity_v2', 'D_reserve_bytes':floor,
               'planned_write_bytes':rounded, 'minimum_write_headroom_bytes':floor+rounded,
               'pending_D_object_bytes':size, 'observed_at_utc':datetime.fromtimestamp(1000, timezone.utc).isoformat()}}
    progress = {'datasets':{'local-bybit':row}}
    demand = recovery.source_publication_requirement(progress, free=floor+gib, wave=4*gib, now=3000)
    assert demand['D_source_shortfall_bytes'] == 65536 and demand['D_source_wave_bytes'] == rounded
    assert recovery.source_publication_requirement(progress, free=floor+rounded, wave=4*gib, now=3000) is None
    row.update(pending_D_object_sha256='b'*64, attempt_id='c'*32)
    installed = {'expected_encoded_sha256':'b'*64, 'total_bytes':size, 'attempt_id':'c'*32, 'live_D_installed':True}
    progress['catalog_seal_D_waits'] = {'local-bybit':installed}
    assert recovery.source_publication_requirement(progress, free=floor+gib, wave=4*gib, now=3000) is None
    installed['attempt_id'] = 'a'*32
    assert recovery.source_publication_requirement(progress, free=floor+gib, wave=4*gib, now=3000)[
        'D_source_shortfall_bytes'] == 65536
    row['pending_D_object_bytes'] += 1
    assert recovery.source_publication_requirement(progress, free=floor+gib, wave=4*gib, now=3000) is None


def test_installer_funds_D_while_lifecycle_is_waiting_for_E():
    from stockagent.data_sync.packing_checkpoint import CATALOG_SEAL_CONTRACT

    floor, dataset, attempt, digest = recovery.D_RESERVE_BYTES, 'finmind-free', 'a'*32, 'b'*64
    size = 1024**3+1
    row = {'state':'waiting_retry', 'domain':'host_private', 'error_type':'WorkspaceHeadroom',
           'attempt_id':attempt, 'pending_D_object_bytes':size, 'pending_D_object_sha256':digest}
    receipt = {'contract':CATALOG_SEAL_CONTRACT, 'dataset':dataset, 'attempt_id':attempt,
               'state':'waiting', 'reason':'physical_capacity', 'total_bytes':size,
               'expected_encoded_sha256':digest, 'D_reserve_bytes':floor, 'observed_at_epoch':1000}
    progress = {'datasets':{dataset:row}, 'catalog_seal_D_waits':{dataset:receipt}}
    assert recovery.source_publication_requirement(progress, free=floor, wave=10**6, now=1005)[
        'D_source_planning_basis'] == 'pending_sealed_object'
    assert recovery.source_publication_requirement(progress, free=floor+1024**3, wave=10**6, now=1005)[
        'D_source_shortfall_bytes'] == 65536
    assert recovery.source_publication_requirement(progress, free=floor+1024**3+65536, wave=10**6, now=1005) is None
    assert recovery.source_publication_requirement(progress, free=floor, wave=10**6, now=1901) is None
    receipt['expected_encoded_sha256'] = 'c'*64
    assert recovery.source_publication_requirement(progress, free=floor, wave=10**6, now=1005) is None

    row.update(error_type='PackedPublicationBusy', pending_D_object_sha256=None)
    assert recovery.source_publication_requirement(progress, free=floor, wave=10**6, now=1005) is None
    receipt['live_E_generation'] = True
    assert recovery.source_publication_requirement(progress, free=floor+1024**3, wave=10**6, now=1005)[
        'D_source_shortfall_bytes'] == 65536
    row['pending_D_object_bytes'] = size + 1
    assert recovery.source_publication_requirement(progress, free=floor, wave=10**6, now=1005) is None


def test_resumable_publication_at_the_floor_funds_one_wave():
    gib = 1024**3
    floor = recovery.D_RESERVE_BYTES
    row = {'state': 'waiting_retry', 'capacity_wait': {
        'contract': 'source_publication_capacity_v2', 'D_reserve_bytes': floor,
        'available_bytes': floor - 1, 'planned_write_bytes': 0, 'pending_D_object_bytes': None,
        'minimum_write_headroom_bytes': floor, 'observed_at_utc': datetime.fromtimestamp(1000, timezone.utc).isoformat()}}
    progress = {'datasets': {'local-bybit': row}}
    demand = recovery.source_publication_requirement(progress, free=floor+gib, wave=4*gib, now=3000)
    assert demand['D_source_target_bytes'] == floor + 4*gib
    assert demand['D_source_shortfall_bytes'] == 3*gib
    assert recovery.source_publication_requirement(progress, free=floor+4*gib, wave=4*gib, now=3000) is None
    row['state'] = 'processing'
    assert recovery.source_publication_requirement(progress, free=floor+gib, wave=4*gib, now=3000) is None


def test_live_sealed_write_requires_a_fresh_receipt_from_the_matching_owner():
    gib = 1024**3
    name, key = 'local-bybit', '1'*32
    progress = {'runtime_owner': {'active_dataset': name, 'active_attempt_id': key},
                'datasets': {name: {'state': 'processing', 'attempt_id': key}}}
    event = {'dataset': name, 'attempt_id': key, 'stage': 'waiting_D_source_capacity', 'acceptance': False,
             'batch_D_encoded_bytes': gib, 'D_reserve_bytes': recovery.D_RESERVE_BYTES,
             'observed_at_utc': datetime.fromtimestamp(1000, timezone.utc).isoformat()}
    def demand(**change):
        return recovery.source_publication_requirement(progress, publication={**event, **change},
            free=recovery.D_RESERVE_BYTES, wave=4*gib, now=1010)
    assert demand()['D_source_shortfall_bytes'] == gib
    assert demand()['D_source_planning_basis'] == 'current_sealed_object'
    assert demand(attempt_id='old') is None
    assert demand(stage='routing_and_hashing') is None
    assert demand(observed_at_utc=datetime.fromtimestamp(900, timezone.utc).isoformat()) is None


def test_public_catalog_relief_uses_a_measured_object_without_a_default_wave():
    from stockagent.data_sync.archive_schedule import source_write_budget
    size = 8193
    rounded = source_write_budget('okx',size)
    floor = recovery.D_RESERVE_BYTES
    row = {'state':'waiting_retry','error_type':'_PublicationObjectCapacity','pending_D_object_bytes':size,
           'capacity_wait':{'contract':'source_publication_capacity_v2','D_reserve_bytes':floor,
                            'observed_at_utc':datetime.fromtimestamp(1000,timezone.utc).isoformat(),
                            'planned_write_bytes':rounded,'minimum_write_headroom_bytes':floor+rounded,
                            'pending_D_object_bytes':size}}
    assert rounded == 65536 and source_write_budget('okx') == 0
    result = recovery.source_publication_requirement({'datasets':{'okx':row}},free=floor,wave=4*1024**3,now=3000)
    assert result['D_source_dataset'] == 'okx' and result['D_source_shortfall_bytes'] == rounded
    row['error_type'] = 'SnapshotError'
    assert recovery.source_publication_requirement({'datasets':{'okx':row}},free=floor,wave=4*1024**3,now=3000) is None


def test_codec_yields_only_to_a_current_funded_sealed_writer(monkeypatch):
    from stockagent.data_sync import dataset_migration
    floor = recovery.D_RESERVE_BYTES
    name, attempt = 'local-bybit','2'*32
    progress = {'runtime_owner':{'active_dataset':name,'active_attempt_id':attempt},
                'datasets':{name:{'state':'processing','attempt_id':attempt}}}
    event = {'stage':'waiting_D_publication_turn','dataset':name,'attempt_id':attempt,'acceptance':False,
             'batch_D_encoded_bytes':65537,'observed_at_utc':datetime.fromtimestamp(1000,timezone.utc).isoformat()}
    monkeypatch.setattr(recovery,'_live_source_publication',lambda:(progress,event))
    monkeypatch.setattr(dataset_migration,'_source_cold_minimum',lambda _:floor)
    assert recovery.funded_source_writer(floor+131072,1001)['source_queued_writer']
    assert recovery.funded_source_writer(floor+131071,1001) is None
    assert recovery.funded_source_writer(floor+131072,1040) is None
    event['attempt_id']='prior'
    assert recovery.funded_source_writer(floor+131072,1001) is None


def test_source_funding_eta_requires_local_net_progress_for_same_target(tmp_path):
    from contextlib import closing

    with closing(recovery.open_inventory(tmp_path/'return.sqlite3')) as db:
        assert recovery.source_funding_eta(db, 'local-bybit', 100, 10, 1000) is None
        assert recovery.source_funding_eta(db, 'local-bybit', 100, 20, 1060) is None
        assert recovery.source_funding_eta(db, 'local-bybit', 100, 30, 1120) == 1540
        assert recovery.source_funding_eta(db, 'finmind-free', 100, 30, 1120) is None
        assert recovery.source_funding_eta(db, 'local-bybit', 120, 30, 1120) is None
        assert recovery.source_funding_eta(db, 'local-bybit', 100, 9, 1180) is None
        assert recovery.source_funding_eta(db, 'local-bybit', 100, 30, 1240) is not None
        assert recovery.source_funding_eta(db, 'local-bybit', 100, 30, 1541) is None


def test_prepared_funding_matches_the_installers_only_complete_E_generation(tmp_path, monkeypatch):
    floor = 32 * 1024**3
    common = dict(origin='private_cold', state='waiting_capacity', E_prepared_verified=True,
                  E_temporary_authority_ready=True, D_reserve_bytes=floor, D_free_bytes=floor)
    only = dict(common, dataset='sole', expected_manifest_sha256='a'*64, E_only_priority=True,
                encoded_bytes_remaining=200, D_shortfall_bytes=200, relief_completed_but_capacity_short=True)
    cheaper = dict(common, dataset='later', expected_manifest_sha256='b'*64, encoded_bytes_remaining=50,
                   D_shortfall_bytes=50, state='waiting_relief', D_old_object_bytes_upper_bound=2**30)
    status = dict(contract=recovery.PREPARED_INSTALL_CONTRACT, observed_at_epoch=1000,
                  E_only_priority_count=1, entries=[cheaper, only])
    for free in (floor + 60, floor + 200):
        demand = recovery.prepared_requirement(status, free=free, wave=500, now=1001)
        assert demand['prepared_dataset'] == 'sole' and demand['prepared_E_only_priority']
        assert demand['prepared_install_ready'] == (free == floor + 200)
        assert demand['prepared_shortfall_bytes'] == floor + 200 - free
        monkeypatch.setattr(recovery, 'read_prepared_requirement', lambda *a, **k: demand)
        monkeypatch.setattr(recovery, 'read_source_publication_requirement', lambda **k: pytest.fail('wrong turn'))
        assert recovery.next_install_demand(tmp_path, free=free, wave=500, now=1001, include_sources=True) == demand
    status['entries'] = [cheaper]
    assert recovery.prepared_requirement(status, free=floor + 60, wave=500, now=1001) is None


def test_capacity_owner_funds_next_sealed_object_with_the_installer_rounding():
    floor = recovery.D_RESERVE_BYTES
    item = dict(origin='private_cold', state='waiting_capacity', dataset='sole', expected_manifest_sha256='a'*64,
                E_only_priority=True, E_prepared_verified=True, E_temporary_authority_ready=True,
                encoded_bytes_remaining=2**30, D_install_batch_bytes=65536, D_reserve_bytes=floor,
                D_free_bytes=floor+1, D_shortfall_bytes=65535, relief_completed_but_capacity_short=True)
    status = dict(contract=recovery.PREPARED_INSTALL_CONTRACT, observed_at_epoch=1000,
                  E_only_priority_count=1, entries=[item])
    funded = recovery.prepared_requirement(status, free=floor+65536, wave=2**30, now=1000)
    assert funded['prepared_install_ready'] and funded['prepared_required_free_bytes'] == floor+65536
    item.update(state='waiting_original_owner', E_temporary_authority_ready=False)
    active = recovery.prepared_requirement(status, free=floor+1, wave=2**30, now=1000)
    assert active['prepared_shortfall_bytes'] == 65535 and not active['prepared_install_ready']
    status['E_only_priority_count'] = 0
    assert recovery.prepared_requirement(status, free=floor+65536, wave=2**30, now=1000) is None


def test_private_relief_yields_after_its_lock_is_available(tmp_path, monkeypatch):
    import fcntl
    import json
    floor = recovery.D_RESERVE_BYTES
    path = tmp_path/'migration/source-local-exact-repack/prepared-install-queue-status.json'
    path.parent.mkdir(parents=True)
    item = dict(origin='private_cold', state='waiting_relief', dataset='sealed', expected_manifest_sha256='a'*64,
                encoded_bytes_remaining=2**30, D_reserve_bytes=floor, D_free_bytes=floor,
                D_shortfall_bytes=2**30, E_prepared_verified=True, E_temporary_authority_ready=True,
                D_old_object_bytes_upper_bound=2**31)
    path.write_text(json.dumps(dict(contract=recovery.PREPARED_INSTALL_CONTRACT, entries=[item], observed_at_epoch=1000)))
    monkeypatch.setattr(recovery.tiers, 'AUTHORITY', tmp_path/'cold')
    lock = recovery.tiers.AUTHORITY/'.local-state/private-history/.local-state/locks/publish-retention-global.lock'
    lock.parent.mkdir(parents=True)
    def read(**kwargs):
        return recovery.read_prepared_requirement(tmp_path, free=floor, wave=2**30, now=1001, **kwargs)
    with lock.open('w') as owner:
        fcntl.flock(owner, fcntl.LOCK_SH)
        assert read()['prepared_relief_turn'] is False
        assert read()['prepared_relief_blocker'] == 'private_publisher'
        assert read(holding_private=True)['prepared_relief_turn'] is True
    assert read()['prepared_relief_turn'] is True


def test_prepared_capacity_credit_uses_fresh_exclusive_allocation_and_avoids_that_scope():
    gib = 1024**3
    floor = recovery.D_RESERVE_BYTES
    item = {'origin': 'private_cold', 'dataset': 'sealed', 'expected_manifest_sha256': 'a'*64,
            'state': 'retrying', 'error': 'insufficient_exclusive_space', 'E_temporary_authority_ready': True,
            'encoded_bytes_remaining': 3*gib, 'D_reserve_bytes': floor, 'D_free_bytes': floor + gib,
            'D_shortfall_bytes': 2*gib, 'D_exclusive_allocated_bytes': gib, 'relief_observed_at_epoch': 900}
    status = {'contract': recovery.PREPARED_INSTALL_CONTRACT, 'observed_at_epoch': 1000, 'entries': [item]}
    result = recovery.prepared_requirement(status, free=floor + gib, wave=8*gib, now=1001)
    assert result['prepared_shortfall_bytes'] == gib + gib//4
    assert result['prepared_excluded_scope'] == 'private'
    item['relief_observed_at_epoch'] = 400
    result = recovery.prepared_requirement(status, free=floor + gib, wave=8*gib, now=1001)
    assert result['prepared_shortfall_bytes'] == 2*gib
    assert result['prepared_excluded_scope'] is None


def test_a_sealed_installer_with_measured_room_takes_the_next_cold_tier_turn():
    floor = recovery.D_RESERVE_BYTES
    sealed = {'origin': 'private_cold', 'dataset': 'sealed', 'expected_manifest_sha256': 'a'*64,
              'state': 'retrying', 'error': 'owner_busy', 'E_prepared_verified': True,
              'encoded_bytes_remaining': 200, 'D_reserve_bytes': floor,
              'D_free_bytes': floor+250, 'D_shortfall_bytes': 0}
    pending = {**sealed, 'dataset': 'larger', 'state': 'waiting_relief', 'E_temporary_authority_ready': True,
               'encoded_bytes_remaining': 400, 'D_shortfall_bytes': 150}
    status = {'contract': recovery.PREPARED_INSTALL_CONTRACT, 'observed_at_epoch': 1000,
              'entries': [pending, sealed]}
    result = recovery.prepared_requirement(status, free=floor+200, wave=100, now=1001)
    assert result['prepared_install_ready'] and result['prepared_dataset'] == 'sealed'
    assert result['runway_shortfall_bytes'] == 0
    result = recovery.prepared_requirement(status, free=floor+199, wave=100, now=1001)
    assert not result['prepared_install_ready'] and result['prepared_dataset'] == 'larger'
    sealed['error'] = 'workspace_capacity'
    result = recovery.prepared_requirement(status, free=floor+250, wave=100, now=1001)
    assert not result['prepared_install_ready'] and result['prepared_dataset'] == 'larger'
    sealed.update(error='capacity', D_free_bytes=floor+199, D_shortfall_bytes=1)
    result = recovery.prepared_requirement(status, free=floor+199, wave=100, now=1001)
    assert result['prepared_dataset'] == 'sealed' and result['prepared_shortfall_bytes'] == 1
    result = recovery.prepared_requirement(status, free=floor+200, wave=100, now=1001)
    assert result['prepared_dataset'] == 'sealed' and result['prepared_install_ready']
    sealed.update(error='relief_pinned', E_temporary_authority_ready=True)
    result = recovery.prepared_requirement(status, free=floor+199, wave=100, now=1001)
    assert result['prepared_dataset'] == 'sealed' and not result['prepared_relief_turn']


def test_read_only_E_cleanup_does_not_claim_a_D_write_turn():
    floor = recovery.D_RESERVE_BYTES
    cleanup = {'origin':'cold', 'dataset':'training-dataset-recipes', 'expected_manifest_sha256':'a'*64,
               'state':'waiting', 'E_prepared_verified':True, 'encoded_bytes_remaining':0,
               'D_reserve_bytes':0, 'D_free_bytes':floor, 'D_shortfall_bytes':0, 'retire_historical_E':True}
    status = {'contract':recovery.PREPARED_INSTALL_CONTRACT, 'observed_at_epoch':1000, 'entries':[cleanup]}
    assert recovery.prepared_requirement(status, free=floor, wave=100, now=1001) is None
    cleanup['state'] = 'running'
    writer = {**cleanup, 'state':'waiting_capacity', 'retire_historical_E':False, 'dataset':'real-writer',
              'encoded_bytes_remaining':100, 'D_reserve_bytes':floor, 'D_shortfall_bytes':100,
              'E_temporary_authority_ready':True}
    status['entries'].append(writer)
    result = recovery.prepared_requirement(status, free=floor, wave=100, now=1001)
    assert result['prepared_dataset'] == 'real-writer' and result['runway_shortfall_bytes'] == 100


def test_nightly_capacity_is_restored_before_new_batches_need_it():
    from datetime import datetime
    from zoneinfo import ZoneInfo

    policy = {"reserve_bytes": 64 * 1024**3, "daily_window_timezone": "Asia/Taipei",
              "daily_window_start_hour": 3, "daily_window_end_hour": 7}
    taipei = ZoneInfo("Asia/Taipei")
    before = datetime(2026, 11, 20, 2, 59, tzinfo=taipei).timestamp()
    during = datetime(2026, 11, 20, 3, 1, tzinfo=taipei).timestamp()
    target, wave = policy["reserve_bytes"], 8 * 1024**3
    assert recovery.steady_write_requirement(policy, free=target-wave, wave=wave, now=before) is None
    assert recovery.steady_write_requirement(policy, free=target, wave=wave, now=during) is None
    need = recovery.steady_write_requirement(policy, free=target-2*wave, wave=wave, now=during)
    assert need["runway_shortfall_bytes"] == wave
    assert need["D_nightly_target_bytes"] == target and need["D_nightly_shortfall_bytes"] == 2 * wave
    floor = recovery.D_RESERVE_BYTES
    need = recovery.steady_write_requirement(policy, free=floor+1, wave=wave, now=before, continuous=True)
    assert need["D_migration_target_bytes"] == floor+wave and need["runway_shortfall_bytes"] == wave-1
    assert recovery.steady_write_requirement(policy, free=floor+wave, wave=wave, now=before, continuous=True) is None


def test_funded_wave_gives_exact_E_first_relief_a_turn(tmp_path, monkeypatch):
    calls = []

    def one_cycle(*_args, **_kwargs):
        calls.append('encoding')
        return {'state': 'verified', 'prepared_relief_turn': True,
                'prepared_dataset': 'news', 'prepared_shortfall_bytes': 100}

    monkeypatch.setattr(recovery, 'run', one_cycle)
    outcome = recovery.fund_returns({'maximum_cycle_seconds': 60}, state_root=tmp_path)
    assert calls == ['encoding'] and outcome['prepared_shortfall_bytes'] == 100


def test_drained_return_grants_the_original_prepared_installer_without_opening_a_codec(tmp_path, monkeypatch):
    monkeypatch.setattr(recovery.tiers, "AUTHORITY", tmp_path)
    stamp = time.time()
    control = tmp_path/'placement'
    control.mkdir()
    root = tmp_path/'migration/source-local-exact-repack'
    root.mkdir(parents=True)
    (control/'workspace-headroom.json').write_text(json.dumps({**observation(stamp),
        'state':'cold_resident', 'remaining_archive_bytes':0, 'remaining_archive_objects':0,
        'pending_returns':0, 'completed_bytes':20}))
    floor = recovery.D_RESERVE_BYTES
    queued = {'origin':'private_cold', 'dataset':'sealed', 'expected_manifest_sha256':'a'*64,
              'state':'waiting', 'E_prepared_verified':True, 'encoded_bytes_remaining':200,
              'D_reserve_bytes':floor, 'D_free_bytes':floor+300, 'D_shortfall_bytes':0}
    (root/'prepared-install-queue-status.json').write_text(json.dumps({
        'contract':recovery.PREPARED_INSTALL_CONTRACT, 'observed_at_epoch':stamp, 'entries':[queued]}))
    monkeypatch.setattr(recovery.placement, 'STATE', control)
    monkeypatch.setattr(recovery, 'read_source_publication_requirement', lambda **_kwargs: None)
    monkeypatch.setattr(recovery.placement, 'load_policy', lambda: {
        'cold_residency':'D', 'workspace_root':str(tmp_path), 'state_root':str(control),
        'workspace_headroom':{'requested_at_epoch':17}})
    monkeypatch.setattr(recovery.placement, 'Locations', lambda *_: SimpleNamespace(_reader=lambda: True))
    monkeypatch.setattr(recovery.tiers, 'maintenance_owner', lambda *_: nullcontext())
    monkeypatch.setattr(recovery, '_check_d_primary_mount', lambda *_: None)
    monkeypatch.setattr(recovery.shutil, 'disk_usage', lambda *_: SimpleNamespace(free=floor+300))
    started = []
    monkeypatch.setattr(recovery, 'wake_consumer', started.append)

    receipt = recovery.run({'maximum_cycle_bytes':1000}, state_root=tmp_path/'tier',
                           admitted_session=lambda: pytest.fail('unnecessary native compression'))
    assert receipt['state'] == 'runway_funded' and receipt['prepared_install_ready']
    assert started == ['stockagent-prepared-stream-install.service']


@pytest.mark.parametrize(
    "change",
    [
        {"apply": False},
        {"cold_residency": "E"},
        {"requested_at_epoch": 18},
        {"observed_at_epoch": 10},
        {"remaining_archive_bytes": 0},
        {"smallest_remaining_object_bytes": None},
        {"prepared_D_install_reserved_bytes": -1},
    ],
)
def test_only_fresh_registered_real_return_work_requests_space(change):
    assert (
        recovery.requirement(
            {**observation(600), **change}, request_epoch=17, free=100, wave=10, now=600
        )
        is None
    )


@pytest.mark.parametrize(
    "name",
    [
        "objects/packs/aa/" + "b" * 64 + ".zip",
        "objects/blobs/aa/" + "a" * 64 + ".zip",
        "../objects/packs/aa/" + "a" * 64 + ".zip",
        "objects/inventories/aa/" + "a" * 64 + ".jsonl.gz",
    ],
)
def test_only_exact_pack_and_blob_names_are_eligible(name):
    with pytest.raises(SnapshotError):
        recovery.payload(name)


def test_loan_of_version_turn_is_fresh_bounded_and_specific(tmp_path):
    path = tmp_path / "status.json"
    value = {
        "contract": recovery.CONTRACT,
        "state": "waiting_owner",
        "blocker": "dataset_versions",
        "source_objects_deleted": 0,
        "runway_shortfall_bytes": 100,
        "observed_at_epoch": 180.0,
    }
    path.write_text(json.dumps(value))
    assert recovery.version_handoff_due(now=201, path=path)
    assert not recovery.version_handoff_due(now=227, path=path)
    assert not recovery.version_handoff_due(now=270, path=path)
    path.write_text(json.dumps({**value, "blocker": "catalog"}))
    assert not recovery.version_handoff_due(now=201, path=path)


def test_new_capture_yields_one_measured_wave_and_expires(tmp_path):
    from stockagent.data_sync.archive_schedule import return_capacity_turn

    path = tmp_path / "receipt.json"
    value = {
        "contract": recovery.CONTRACT,
        "state": "verified",
        "source_objects_deleted": 0,
        "observed_at_epoch": 1000.0,
        "last_verified_epoch": 980,
        "runway_shortfall_bytes": 37,
        "return_remaining_bytes": 50 * 1024**3,
    }
    path.write_text(json.dumps(value))
    assert return_capacity_turn(1010, path=path) == (0, 8 * 1024**3)
    path.write_text(json.dumps({**value, "D_prepared_reservation_bytes": 9 * 1024**3}))
    assert return_capacity_turn(1010, path=path) == (0, 17 * 1024**3)
    for change in (
        {"state": "queue_drained"},
        {"last_verified_epoch": 1},
        {"runway_shortfall_bytes": 0},
        {"observed_at_epoch": 500},
        {"source_objects_deleted": 1},
    ):
        path.write_text(json.dumps({**value, **change}))
        assert return_capacity_turn(1010, path=path) == (0, 0)


def test_one_small_waiter_can_use_a_partial_grant_and_keeps_all_other_reserves():
    row = {**observation(100, remaining=2**30, minimum=11*2**20), "state": "waiting",
           "error_type":"D_capacity", "small_remaining_objects":5, "prepared_D_install_reserved_bytes":2**30}
    floor = recovery.D_RESERVE_BYTES + 2**30
    assert recovery.return_can_take_turn(row,17,floor + 11*2**20,2**30,101)
    assert not recovery.return_can_take_turn(row,17,floor + 10*2**20,2**30,101)


def test_old_last_grant_does_not_starve_a_current_verified_capacity_owner(tmp_path):
    from stockagent.data_sync.archive_schedule import return_capacity_turn
    path = tmp_path/'capacity.json'
    row = dict(contract=recovery.CONTRACT, state='waiting_owner', blocker='dataset_versions', observed_at_epoch=2000,
               source_objects_deleted=0, last_verified_epoch=900, verified_objects=20,
               eligible_D_object_bytes=3*2**30, return_remaining_bytes=50*2**30,
               runway_shortfall_bytes=6*2**30, D_prepared_reservation_bytes=2*2**30)
    path.write_text(json.dumps(row))
    assert return_capacity_turn(2010,path=path)[1]==10*2**30
    assert return_capacity_turn(2050,path=path)[1]==0
    path.write_text(json.dumps({**row,'eligible_D_object_bytes':0}))
    assert return_capacity_turn(2010,path=path)[1]==0


def test_sqlite_readahead_only_reads_the_fixed_snapshot_once_and_respects_pressure(tmp_path, monkeypatch):
    from stockagent.data_sync import sqlite_snapshot_readahead as warm
    payload = tmp_path/"snapshot.sqlite3"
    original = b'sqlite test contents' * 12000
    payload.write_bytes(original)
    heartbeat = tmp_path/"heart.json"
    heartbeat.write_text(json.dumps(dict(stage="checking_sqlite_snapshot", attempt_id="a", sqlite_state_identity="f")))
    monkeypatch.setattr(warm, "_active_snapshot", lambda:(payload, payload.stat(), heartbeat, "a", "f"))
    monkeypatch.setattr(warm, "_memory_headroom", lambda:0)
    assert warm.prime(tmp_path) is None
    monkeypatch.setattr(warm, "_memory_headroom", lambda:2*warm.GIB)
    monkeypatch.setattr(warm, "_resident", lambda *args:0)
    result=warm.prime(tmp_path)
    assert result["next_offset"]==result["streamed_bytes"]==len(original) and result["integrity_verified"] is False
    monkeypatch.setattr(warm, "_resident", lambda *args:pytest.fail("repeated the complete scan"))
    assert warm.prime(tmp_path)==result and payload.read_bytes()==original


@pytest.mark.parametrize("transient_startup_oom", [False, True])
def test_one_qualified_native_process_serves_two_objects_without_replay(
    tmp_path, monkeypatch, transient_startup_oom
):
    import errno
    from stockagent.data_sync import windows_cold_io

    marker = tmp_path / "submitted"
    body = """import json,os,sys
print('stockagent.ntfs.capacity.ready.v1',flush=True)
for line in sys.stdin:
 obj=json.loads(line)
 with open(sys.argv[1],'a') as f: f.write(str(os.getpid())+' '+obj['id']+'\\n')
 if obj['id']=='crash':sys.exit(3)
 print(json.dumps({'results':[obj['id']]}),flush=True)
"""
    env_attempts = []

    def environment(*, retry_after=None):
        env_attempts.append(retry_after)
        return {**os.environ, "WSL_INTEROP": "second" if retry_after else "first"}

    launch = recovery.tiers.subprocess.Popen
    launches = []

    def launch_native(*args, **kwargs):
        launches.append(kwargs["env"]["WSL_INTEROP"])
        if transient_startup_oom and len(launches) == 1:
            raise OSError(errno.ENOMEM, "empty process startup exhausted")
        return launch(*args, **kwargs)

    monkeypatch.setattr(windows_cold_io, "_windows_process_environment", environment)
    monkeypatch.setattr(recovery.tiers.subprocess, "Popen", launch_native)
    monkeypatch.setattr(
        recovery.tiers,
        "_tier_command",
        lambda **kwargs: [sys.executable, "-u", "-c", body, str(marker)],
    )
    with recovery.tiers.capacity_session() as submit:
        assert submit({"id": "one"}, 5, None) == ["one"]
        assert submit({"id": "two"}, 5, None) == ["two"]
        with pytest.raises(SnapshotError, match="without a full readback"):
            submit({"id": "crash"}, 5, None)
    calls = [line.split() for line in marker.read_text().splitlines()]
    assert [r[1] for r in calls] == ["one", "two", "crash"]
    assert len({r[0] for r in calls}) == 1
    assert launches == (["first", "second"] if transient_startup_oom else ["first"])
    assert env_attempts == ([None, "first"] if transient_startup_oom else [None])


def test_first_verified_grant_begins_one_bounded_bridge_reuse_turn(tmp_path, monkeypatch):
    monkeypatch.setattr(recovery.tiers, "AUTHORITY", tmp_path)
    clock = [0]
    events = []
    monkeypatch.setattr(recovery.time, "monotonic", lambda: clock[0])

    @contextmanager
    def admission(**kwargs):
        events.append("open")
        yield "already qualified"
        events.append("close")

    def step(policy, *, state_root, admitted_session):
        assert admitted_session() == "already qualified"
        events.append("grant")
        clock[0] += 181  # First ineligible for reuse under the old 180s start clock.
        return {"state": "verified"}

    monkeypatch.setattr(recovery.tiers, "capacity_session", admission)
    monkeypatch.setattr(recovery, "run", step)
    monkeypatch.setattr(recovery.placement, "load_policy", lambda: {
        "cold_residency": "D", "state_root": tmp_path})
    monkeypatch.setattr(recovery.placement, "regular_document", lambda path: {})
    monkeypatch.setattr(recovery, "return_can_take_turn", lambda *args: False)
    assert recovery.fund_returns({"maximum_cycle_seconds": 60, "maximum_cycle_bytes": 1000},
                                 state_root=tmp_path) == {"state": "verified"}
    assert events == ["open", "grant", "grant", "close"]


def test_cold_resident_requires_current_exact_zero_queue_receipt():
    value = {
        **observation(600, 0, 0),
        "state": "cold_resident",
        "pending_returns": 0,
        "remaining_archive_objects": 0,
    }
    assert recovery.drained(value, 17, 600)
    for change in (
        {"requested_at_epoch": 8},
        {"remaining_archive_objects": False},
        {"pending_returns": 1},
        {"state": "waiting"},
    ):
        assert not recovery.drained({**value, **change}, 17, 600)


def test_E_shortfall_after_D_is_drained_wakes_existing_pressure_owner_once(tmp_path):
    from types import SimpleNamespace
    request = {'requested_at_epoch':17,'available_bytes':100}
    value = {**observation(600,0,0),'state':'cold_resident','pending_returns':0,'remaining_archive_objects':0,
             'available_bytes':95,'required_available_bytes':100}
    calls = []
    def start(command, **_):
        calls.append(command)
        return SimpleNamespace(returncode=0)
    receipt = tmp_path/'pressure.json'
    def wake(now, sample, target=None, margin=0):
        return recovery.wake_workspace_pressure(tmp_path,sample,request,now=now,start=start,
            pressure_receipt=receipt,catalog_reclaim_target=target,reclaim_margin_bytes=margin)
    assert not wake(600,{**value,'available_bytes':100})
    assert not wake(600,{**value,'pending_returns':1})
    assert not wake(600,{**value,'requested_at_epoch':18})
    assert wake(600,value) and not wake(601,value)
    recovery.packed_snapshots.atomic_write_json(receipt,{'contract':'stockagent.frozen_preparation_retirement.v1',
                                          'state':'retiring','observed_at_epoch':730})
    assert not wake(730,{**value,'observed_at_epoch':730})
    assert not wake(1100,value)
    assert wake(1100,{**value,'observed_at_epoch':1100})
    latest = {**value, 'observed_at_epoch': 1220, 'available_bytes': 101}
    assert not wake(1220,latest)
    assert wake(1220,latest,lambda floor:floor+2)
    current = {**value, 'observed_at_epoch': 1340, 'available_bytes': 102}
    assert not wake(1340,current,margin=2)
    assert wake(1340,current,margin=3)
    assert calls == [['systemctl','start','--no-block','stockagent-storage-pressure.service']]*4


def test_interrupted_proved_cohort_resumes_even_when_E_has_reached_the_goal(tmp_path):
    from types import SimpleNamespace
    import errno
    request = {'requested_at_epoch':17,'available_bytes':100}
    observation_at_target = {**observation(600,0,0),'state':'cold_resident','pending_returns':0,
        'remaining_archive_objects':0,'available_bytes':104,'required_available_bytes':100}
    receipt = tmp_path/'pressure.json'
    cohort = {'stage':'closed_control_cohort','dataset':'finlab-research','completed_items':12,'total_items':30}
    owner = {'contract':'stockagent.frozen_preparation_retirement.v1','state':'deferred',
             'observed_at_epoch':500,'decision':{'errno':errno.ENOMEM},'closed_control_cohort':cohort}
    calls = []
    def wake(state):
        recovery.packed_snapshots.atomic_write_json(receipt,state)
        return recovery.wake_workspace_pressure(tmp_path,observation_at_target,request,now=600,
            start=lambda argv,**kwargs:calls.append(argv) or SimpleNamespace(returncode=0),pressure_receipt=receipt)
    assert not wake({**owner,'state':'retiring'})
    assert not wake({**owner,'closed_control_cohort':{**cohort,'completed_items':30}})
    assert not wake({**owner,'observed_at_epoch':590})
    assert wake(owner) and not wake(owner)
    assert len(calls)==1 and calls[0][-1]=='stockagent-storage-pressure.service'


def test_physical_E_return_uses_enrolled_target_and_keeps_funded_D_writes(monkeypatch):
    from types import SimpleNamespace
    from stockagent.data_sync import frozen_sqlite_compaction as compact, interrupted_carrier_placement as carrier
    from stockagent.data_sync import packed_archive_headroom as headroom

    goal = 96 * 1024**3
    monkeypatch.setattr(recovery.placement, 'load_policy', lambda: {
        'cold_residency': 'D', 'workspace_headroom': {'requested_at_epoch': 1, 'available_bytes': goal},
        'reserve_bytes': 64 * 1024**3})
    free = {'/mnt/e': goal-1}
    monkeypatch.setattr(carrier.shutil, 'disk_usage', lambda path: SimpleNamespace(free=free[str(path)]))
    monkeypatch.setattr(headroom, 'prepared_install_reservation', lambda *_: 700)
    monkeypatch.setattr(compact, 'measured_install_reserve', lambda *_: 900)
    monkeypatch.setattr(recovery, 'read_source_publication_requirement',
                        lambda **kw: {'D_source_target_bytes': carrier.D_WAKE_TARGET+100})
    reserve = carrier.D_WAKE_TARGET + 100 + 900
    assert carrier._return_reserve(False) == reserve
    assert not carrier._return_fits(carrier.SIZE+reserve-1, final=False)
    assert carrier._return_fits(carrier.SIZE+reserve, final=False)
    free['/mnt/e'] = goal
    assert not carrier._return_fits(carrier.SIZE+reserve, final=False)
    assert carrier._return_fits(carrier.SIZE+reserve, final=True)
    row = {'state':'copying', 'direction':'to_d'}
    monkeypatch.setattr(carrier, '_journal', lambda:row)
    monkeypatch.setattr(carrier, 'status', lambda:{'copied_bytes':carrier.SIZE-123})
    monkeypatch.setattr(carrier.local_migration_window, 'policy', lambda:{'mode':'continuous'})
    free[str(carrier.D.parent)] = reserve+122
    assert not carrier.physical_return_due()
    free[str(carrier.D.parent)] += 1
    assert carrier.physical_return_due()
    row['state'] = 'returned'
    assert not carrier.physical_return_due()


def test_drained_guest_wakes_original_owner_for_physical_E_only(tmp_path):
    from types import SimpleNamespace
    req = {'requested_at_epoch':17,'available_bytes':100}
    receipt = {**observation(600,0,0),'state':'cold_resident','pending_returns':0,
               'remaining_archive_objects':0,'available_bytes':120,'required_available_bytes':100}
    calls = []
    def wake(due):
        return recovery.wake_workspace_pressure(tmp_path,receipt,req,now=600,pressure_receipt=tmp_path/'pressure',
            start=lambda argv,**kw: calls.append(argv) or SimpleNamespace(returncode=0), physical_return_due=lambda:due)
    assert not wake(False)
    assert wake(True) and not wake(True)
    assert calls == [['systemctl','start','--no-block','stockagent-storage-pressure.service']]


def test_verified_carrier_reopens_for_an_exact_fundable_install_and_keeps_it_first(tmp_path, monkeypatch):
    from stockagent.data_sync import interrupted_carrier_placement as carrier, staged_head_capacity_relief

    data = tmp_path/'previously-returned'
    data.write_bytes(b'x'*8192)
    monkeypatch.setattr(carrier, 'D', data)
    request = 'a'*64
    sha = 'b'*64
    policy = {'mode':'continuous','request_sha256':request}
    returned = {'state':'returned','direction':'to_d','request_sha256':request,
                'target_signature':carrier._signature(data),'destination_sha256_verified':True}
    demand = {'prepared_E_only_priority':True,'prepared_shortfall_bytes':4096,
              'prepared_dataset':'coinmetrics-community','prepared_manifest_sha256':sha}
    monkeypatch.setattr(recovery, 'read_prepared_requirement', lambda *_a,**_kw:demand)
    funding = carrier._reopen_for_sealed_install(returned, 100, policy)
    assert funding['funded_D_generation'] == sha and funding['D_shortfall_at_admission_bytes'] == 4096
    for change in ({'drive_return_only':True}, {'mode':'incremental_only'}, {'request_sha256':'c'*64}):
        assert carrier._reopen_for_sealed_install(returned, 100, {**policy, **change}) is None
    assert carrier._reopen_for_sealed_install({**returned,**funding}, 100, policy) is None
    assert carrier._reopen_for_sealed_install({**returned,'target_signature':[]}, 100, policy) is None
    demand['prepared_shortfall_bytes'] = data.stat().st_blocks*512 + 1
    assert carrier._reopen_for_sealed_install(returned, 100, policy) is None
    demand['prepared_shortfall_bytes'] = 0
    assert carrier._reopen_for_sealed_install(returned, 100, policy) is None
    monkeypatch.setattr(carrier, '_journal', lambda:{'state':'on_E','direction':'to_e',**funding})
    monkeypatch.setattr(carrier, '_return_fits', lambda *_a,**_kw:True)
    monkeypatch.setattr(recovery.placement, 'WORKSPACE', tmp_path)
    stage = tmp_path/'migration/stream-source-repack-v1/coinmetrics-community'/sha
    stage.mkdir(parents=True)
    (stage/staged_head_capacity_relief.JOURNAL).write_text(json.dumps({'contract':staged_head_capacity_relief.CONTRACT,
        'dataset':'coinmetrics-community','old_manifest_sha256':sha,'private':True}))
    assert not carrier.physical_return_due()
    directory = tmp_path/'migration/source-local-exact-repack/coinmetrics-community'
    directory.mkdir(parents=True)
    (directory/('c'*64+'.json')).write_text(json.dumps({'contract':'stockagent.source_local_exact_repack.v1',
        'state':'new_D_head_committed_from_exact_E_source','dataset':'coinmetrics-community','old_manifest_sha256':sha,
        'new_manifest_sha256':'c'*64,'private':True}))
    assert carrier.physical_return_due()


def test_carrier_rotation_resumes_after_hash_before_unlink_then_returns_exact_bytes(tmp_path, monkeypatch):
    import shutil
    from pathlib import Path
    from stockagent.data_sync import cold_primary, interrupted_carrier_placement as c
    from stockagent.data_sync.desync_snapshots import atomic_write_bytes

    d, e = tmp_path/'D', tmp_path/'E'
    d.mkdir(); e.mkdir()
    src, dst = d/'batch'/c.NAME, e/'stage'/c.NAME
    src.parent.mkdir()
    content = b'original carrier' * 500
    src.write_bytes(content)
    os.utime(src,ns=(1700000000000000000,)*2)
    received = src.parent/'markets.receipt.json'
    received.write_bytes(b'original receipt')
    sha = hashlib.sha256(content).hexdigest()
    state=tmp_path/'control/placement.json'
    lock=tmp_path/'locks'; lock.mkdir()
    for key,value in {'D_VOLUME':d,'E_VOLUME':e,'D':src,'E':dst,'STATE':state,'LOCK_ROOT':lock,
                      'SHA256':sha,'SIZE':len(content),'RECEIVED_SHA256':hashlib.sha256(received.read_bytes()).hexdigest(),
                      'D_FLOOR':32}.items():
        monkeypatch.setattr(c,key,value)
    request='a'*64
    previous={'contract':c.CONTRACT,'request_sha256':request,'state':'returned','direction':'to_d',
              'sha256':sha,'bytes':len(content),'destination_sha256_verified':True,'target_signature':c._signature(src)}
    raw=json.dumps(previous).encode()
    atomic_write_bytes(state,raw,mode=0o600)
    monkeypatch.setattr(c.local_migration_window,'restore_waiver',lambda:request)
    monkeypatch.setattr(c.local_migration_window,'policy',lambda:{'mode':'continuous','request_sha256':request})
    monkeypatch.setattr(recovery,'read_prepared_requirement',lambda *_a,**_k:{
        'prepared_E_only_priority':True,'prepared_shortfall_bytes':10,'prepared_dataset':'coinmetrics-community',
        'prepared_manifest_sha256':'b'*64})
    monkeypatch.setattr(cold_primary,'_check_d_primary_mount',lambda _path:None)
    monkeypatch.setattr(c.workspace_volume,'check',lambda **_kw:None)
    monkeypatch.setattr(c.workspace_volume,'configuration',lambda:{'minimum_free_bytes':96})
    monkeypatch.setattr(c.workspace_volume,'scratch_write_reserve',lambda _cfg,*,migration:16 if migration else 96)
    migration=tmp_path/'workspace/migration';migration.mkdir(parents=True)
    monkeypatch.setattr(c.workspace_volume,'path',lambda _name:migration)
    monkeypatch.setattr(c,'process_references_many',lambda _paths:[])
    monkeypatch.setattr(c,'_return_reserve',lambda _final:40)
    monkeypatch.setattr(c,'_return_fits',lambda _free,*,final:True)
    monkeypatch.setattr(recovery,'wake_consumer',lambda _unit:None)
    is_mount=Path.is_mount
    monkeypatch.setattr(Path,'is_mount',lambda p:p==e or is_mount(p))
    def reserve(growth,*,key,c,minimum_free_bytes,migration):
        assert growth==len(content) and key==sha and migration and minimum_free_bytes==32
        return nullcontext({'other_reserved_growth_bytes':3,'control_bytes':2})
    monkeypatch.setattr(c.workspace_volume,'reserve_write',reserve)
    retired_once=[]
    def native(_script,*,request,timeout):
        source,target=(src,dst) if request['direction']=='to_e' else (dst,src)
        if request['action']=='copy':
            assert request['reserve']==(37 if source==src else 40)
            shutil.copy2(source,target)
            return {'bytes':target.stat().st_size,'sha256':hashlib.sha256(target.read_bytes()).hexdigest(),'verified':True}
        assert target.read_bytes()==content and source.read_bytes()==content
        if not retired_once:
            retired_once.append(True)
            raise SnapshotError('fixture interrupted before exact unlink')
        source.unlink()
        return {'retired':True}
    monkeypatch.setattr(c.workspace_volume,'native',native)
    with pytest.raises(SnapshotError,match='fixture interrupted'):
        c.reconcile(apply=True)
    assert src.exists() and dst.exists() and c._journal()['state']=='ready_to_retire'
    parked=c.reconcile(apply=True)
    assert parked['state']=='on_E' and dst.read_bytes()==content and not src.exists()
    assert (state.parent/'interrupted-carrier-receipts'/(hashlib.sha256(raw).hexdigest()+'.json')).read_bytes()==raw
    monkeypatch.setattr(c,'_sealed_install_pending',lambda _row:True)
    assert c.reconcile(apply=True)==parked
    monkeypatch.setattr(c,'_sealed_install_pending',lambda _row:False)
    returned=c.reconcile(apply=True)
    assert returned['state']=='returned' and not dst.exists() and src.read_bytes()==content
    assert c.reconcile(apply=True)==returned


def test_large_sealed_batch_funds_D_in_advance_without_reserving_the_writer(monkeypatch):
    from datetime import datetime,timezone
    from stockagent.data_sync import dataset_migration
    gib=1024**3
    now=2000
    stamp=lambda seconds: datetime.fromtimestamp(seconds,timezone.utc).isoformat()
    owner={'active_dataset':'finmind-free','active_attempt_id':'a'*32}
    progress={'runtime_owner':owner,'datasets':{'finmind-free':{'state':'processing','attempt_id':'a'*32}}}
    current={'dataset':'finmind-free','attempt_id':'a'*32,'acceptance':False,'stage':'packing_changed_small_files',
             'observed_at_utc':stamp(now),'logical_bytes_processed':10*gib,'logical_bytes_total':310*gib,
             'prior_sealed_install':{'last_observed_at_utc':stamp(now-450),'total_bytes':7*gib}}
    monkeypatch.setattr(dataset_migration,'_source_cold_minimum',lambda _:32*gib)
    def probe(row,free=41*gib):
        return recovery.upcoming_source_relief(progress,row,free=free,wave=8*gib,now=now)
    result=probe(current)
    assert result['D_source_target_bytes']==46*gib and result['runway_shortfall_bytes']==5*gib
    assert probe(current,free=46*gib) is None
    assert probe({**current,'logical_bytes_total':12*gib}) is None
    assert probe({**current,'attempt_id':'b'*32}) is None
    assert probe({**current,'prior_sealed_install':{**current['prior_sealed_install'],'last_observed_at_utc':stamp(1)}}) is None
    assert recovery.source_publication_requirement(progress,free=41*gib,wave=8*gib,now=now,publication=current) is None


def test_resumed_source_plans_space_during_routing_only_from_an_observed_predecessor(monkeypatch):
    from datetime import datetime, timezone
    from stockagent.data_sync import dataset_migration
    now,gib=10000,1024**3
    monkeypatch.setattr(dataset_migration,'_source_cold_minimum',lambda _:32*gib)
    prior={'attempt_id':'b'*32,'encoded_sha256':'c'*64,'bytes':7*gib}
    row={'state':'processing','attempt_id':'a'*32,'installed_D_seal':prior,
         'scheduled_D_seal_sha256':prior['encoded_sha256'],'last_failure':{'attempt_id':prior['attempt_id']}}
    current={'dataset':'finmind-free','attempt_id':'a'*32,'stage':'routing_and_hashing','acceptance':False,
             'logical_bytes_processed':gib,'logical_bytes_total':150*gib,
             'observed_at_utc':datetime.fromtimestamp(now,timezone.utc).isoformat(),'resumed_D_seal':prior}
    progress={'runtime_owner':{'active_dataset':'finmind-free','active_attempt_id':'a'*32},'datasets':{'finmind-free':row}}
    def plan(obs, clock=now):
        return recovery.upcoming_source_relief(progress,obs,free=40*gib,wave=8*gib,now=clock)
    assert plan(current)['D_source_shortfall_bytes']==6*gib
    assert plan(current)['D_source_planning_basis']=='resumed_D_sealed_batch'
    pre = {k: v for k,v in current.items() if not k.startswith('logical_bytes_')}
    assert plan(pre) is None
    for stage in recovery._SOURCE_PREPARATION:
        early = dict(pre, stage=stage)
        assert plan(early)['D_source_exemplar_bytes']==7*gib
        assert plan(early)['D_source_shortfall_bytes']==6*gib
        assert plan(dict(early, logical_bytes_processed=0, logical_bytes_total=None))['D_source_shortfall_bytes']==6*gib
        assert plan(dict(early, logical_bytes_processed=-1, logical_bytes_total=None)) is None
        assert plan(early, now+61) is None
        assert plan(dict(early, batch_D_encoded_bytes=1)) is None
        assert plan(dict(early, logical_bytes_processed=0)) is None
        assert plan(dict(early, logical_bytes_processed=0, logical_bytes_total=gib)) is None
        assert plan(dict(early, resumed_D_seal=None)) is None
    assert plan(dict(pre,stage='waiting_D_source_capacity')) is None
    assert plan(current,now+70) is None
    assert plan({**current,'resumed_D_seal':{**prior,'bytes':8*gib}}) is None
    assert plan({**current,'attempt_id':'d'*32}) is None
    assert plan({**current,'resumed_D_seal':None}) is None
    assert not recovery.source_publication_requirement(progress,free=40*gib,wave=8*gib,now=now,publication=current)
    row['freshness_refresh']={'previous_manifest_sha256':'d'*64}
    assert plan(current) is None


@pytest.mark.parametrize('busy_domain, retirement_waits, public_sampling',
                         [(None, False, False), ('private', False, False), ('public', False, False),
                          (None, True, False), ('private', False, True)])
def test_multiple_disjoint_files_share_a_warm_turn_and_one_reader_cannot_block_peers(
    tmp_path, monkeypatch, busy_domain, retirement_waits, public_sampling,
):
    control, authority, local = (tmp_path / n for n in ("placement", "cold", "journal"))
    for p in (control, authority, local):
        p.mkdir()
    now = time.time()
    (control / "workspace-headroom.json").write_text(
        json.dumps(observation(now, remaining=500000, minimum=10000))
    )
    names = []
    with recovery.open_inventory(local / "return-capacity.sqlite3") as db:
        for size in (30000, 20000, 10000):
            data = b"x" * size
            h = hashlib.sha256(data).hexdigest()
            name = f"objects/packs/{h[:2]}/{h}.zip"
            if (busy_domain == 'private' and size == 30000) or (busy_domain == 'public' and size != 30000):
                name = recovery.tiers.PRIVATE_PREFIX + name
            path = authority / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
            db.execute(
                "INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,benefit) VALUES(?,?,?,?,?,?,'ready',0.9)",
                (name, *recovery.generation(path.stat())),
            )
            if public_sampling and size != 30000:
                db.execute("UPDATE objects SET state='new',benefit=NULL WHERE path=?", (name,))
            names.append(path)
    if public_sampling:
        # The ordinary ranking is already satisfied by the busy private cohort.
        # Remaining public files both exceed the small low-yield native probe.
        rank = recovery.rank
        def rank_public_only(db, maximum, *, excluded='', device=None):
            if excluded == recovery.tiers.PRIVATE_PREFIX+'%':
                rank(db, maximum, excluded=excluded, device=device)
        monkeypatch.setattr(recovery, 'rank', rank_public_only)
    monkeypatch.setattr(recovery.tiers, "AUTHORITY", authority)
    monkeypatch.setattr(
        recovery.placement,
        "load_policy",
        lambda: {
            "cold_residency": "D",
            "state_root": str(control),
            "workspace_root": str(tmp_path),
            "workspace_headroom": {"requested_at_epoch": 17},
        },
    )
    monkeypatch.setattr(
        recovery.placement,
        "Locations",
        lambda *_: SimpleNamespace(_reader=lambda: True, get=lambda *_: None),
    )
    monkeypatch.setattr(recovery, "_check_d_primary_mount", lambda *_: None)
    monkeypatch.setattr(
        recovery.shutil,
        "disk_usage",
        lambda *_: SimpleNamespace(free=recovery.D_RESERVE_BYTES),
    )
    monkeypatch.setattr(recovery.tiers, "maintenance_owner", lambda *_: nullcontext())
    monkeypatch.setattr(recovery, "discover", lambda *_: None)
    monkeypatch.setattr(
        recovery,
        "process_references_many",
        lambda paths, **kw: paths if not retirement_waits and paths[0] == names[0] else [],
    )
    turn_root = tmp_path/'migration/source-local-exact-repack'
    if retirement_waits:
        turn_root.mkdir(parents=True)
        monkeypatch.setattr(recovery.placement, 'STATE', control)
        monkeypatch.setattr(recovery, 'STATE', local)
    events = []

    @contextmanager
    def window(rows, **kw):
        if busy_domain and any(recovery.payload(item['path'])[0] == busy_domain for item in rows):
            events.append(busy_domain + '_busy')
            raise recovery.tiers.ColdTierOwnerBusy(busy_domain + '_publisher')
        events.append("lock")
        yield
        events.append("unlock")

    def proof(rows, policy, *, session, capacity_floor_bytes, heartbeat, skip_stable):
        assert session == "qualified" and events[-1] in {"lock", "proof"}
        assert skip_stable is True
        (row,) = rows
        events.append("proof")
        if retirement_waits:
            assert not recovery.retirement_turn.retirement_requested(turn_root)
            reservation.enter_context(recovery.retirement_turn.reservation(turn_root))
        return [
            {
                "bytes": row["bytes"],
                "sha256": row["sha256"],
                "already_stable": False,
                "native_full_sha_verified": True,
                "before_allocated_bytes": 8192,
                "after_allocated_bytes": 4096,
            }
        ]

    @contextmanager
    def admission(**kw):
        events.append("ready")
        yield "qualified"

    monkeypatch.setattr(recovery.tiers, "capacity_session", admission)
    monkeypatch.setattr(recovery.tiers, "publication_window", window)
    monkeypatch.setattr(recovery.tiers, "native_compress", proof)
    from contextlib import ExitStack
    with ExitStack() as reservation:
        value = recovery.run(
            {
                "maximum_cycle_bytes": 2**20,
                "minimum_object_bytes": 1000,
                "maximum_cycle_seconds": 60,
                "maximum_cycle_objects": 8,
                "native_batch_bytes": 1024 if public_sampling else 2**20,
            },
            state_root=local,
        )
        if retirement_waits:
            with recovery.retirement_turn.turn(turn_root, retirement=True):
                assert recovery.retirement_turn.retirement_requested(turn_root)
    expected = [busy_domain + '_busy'] if busy_domain else []
    files_encoded = 1 if retirement_waits else 2
    assert events == expected + ["lock", "unlock", "ready", "lock"] + ["proof"] * files_encoded + ["unlock"]
    assert (
        value["verified_objects"] == files_encoded and value["reclaimed_D_allocated_bytes"] == 4096 * files_encoded
    )
    assert all(p.is_file() for p in names)


def test_finish_range_uses_consecutive_real_progress_and_expires(tmp_path):
    from stockagent.data_sync.storage_monitor import public_return_capacity

    db = recovery.open_inventory(tmp_path / "counter.sqlite", now=1000)
    demand = {
        "requested_at_epoch": 17,
        "return_remaining_bytes": 100,
        "return_shortfall_bytes": 30,
    }
    for i, stamp in enumerate((1000, 1100, 1200)):
        db.execute(
            "INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,saved,finished) VALUES(?,1,1,100,1,1,'verified',30,?)",
            (str(i), stamp),
        )
        recovery.record_return(
            db, 17, {"completed_bytes": i * 50, "observed_at_epoch": stamp}
        )
        recovery.record_headroom(
            db, {**demand, "return_shortfall_bytes": 90 - i * 30}, stamp
        )
    assert recovery.finish_range(db, demand, 1200) == {
        "overlapping_finish_epoch": 1400,
        "serial_finish_epoch": 1500,
    }
    assert recovery.finish_range(db, demand, 2400) == {}
    receipt = {
        "contract": recovery.CONTRACT,
        "state": "waiting_owner",
        "codec": "XPRESS16K",
        "source_objects_deleted": 0,
        "observed_at_epoch": 1200,
        "last_verified_epoch": 1100,
        "verified_objects": 3,
        "verified_logical_bytes": 300,
        "reclaimed_D_allocated_bytes": 90,
        "blocker": "dataset_versions",
        "object_path": "private",
        **recovery.finish_range(db, demand, 1200),
    }
    visible = public_return_capacity(receipt, now=1200)
    assert (
        visible["eta"]
        and visible["blocker"] == "dataset_versions"
        and "object_path" not in visible
    )
    assert public_return_capacity(receipt, now=2100)["eta"] is None
    assert (
        public_return_capacity({**receipt, "source_objects_deleted": True}, now=1200)
        is None
    )
    db.close()


def setup_object(tmp_path, monkeypatch):
    authority = tmp_path / "cold"
    monkeypatch.setattr(recovery.tiers, "AUTHORITY", authority)
    raw = b"meaningful historical data\n" * 8192
    h = hashlib.sha256(raw).hexdigest()
    name = f"objects/packs/{h[:2]}/{h}.zip"
    path = authority / name
    path.parent.mkdir(parents=True)
    path.write_bytes(raw)
    old = time.time() - 86400
    os.utime(path, (old, old))
    db = recovery.open_inventory(tmp_path / "state.sqlite")
    db.execute("UPDATE control SET shard=?", (int(h[:2], 16) * len(recovery.SCOPES),))
    policy = {
        "minimum_object_bytes": 100,
        "maximum_cycle_bytes": 10**6,
        "stable_after_hours": 6,
    }
    recovery.discover(db, policy, time.time(), shard_count=1)
    recovery.rank(db, 10**6)
    row = db.execute("SELECT rowid,* FROM objects WHERE state='ready'").fetchone()
    assert row["benefit"] > 0.5
    monkeypatch.setattr(recovery.tiers, "publication_window", lambda _: nullcontext())
    monkeypatch.setattr(recovery, "process_references_many", lambda *args, **kw: [])
    return path, db, row, policy


@pytest.mark.parametrize("states", [["verified", None], ["verified", "retry_scheduled"], ["retry_scheduled"]])
def test_native_session_is_reused_only_between_newly_admitted_turns(tmp_path, monkeypatch, states):
    policy = {"maximum_cycle_seconds": 60, "maximum_cycle_bytes": 1024}
    (tmp_path / "workspace-headroom.json").write_text("{}")
    opened, closed, turns = [], [], []

    @contextmanager
    def native(**kwargs):
        handle = object()
        opened.append(handle)
        try:
            yield handle
        finally:
            closed.append(handle)

    def turn(policy, *, state_root, admitted_session):
        state = states[len(turns)]
        # The original owner calls admission only after checking real demand and leases.
        turns.append(admitted_session() if state else None)
        return {"state": state, "requested_at_epoch": 17} if state else None

    monkeypatch.setattr(recovery.tiers, "capacity_session", native)
    monkeypatch.setattr(recovery.tiers, "AUTHORITY", tmp_path)
    monkeypatch.setattr(recovery.placement, "load_policy", lambda: {"cold_residency": "D", "state_root": tmp_path})
    monkeypatch.setattr(recovery, "run", turn)
    result = recovery.fund_returns(policy, state_root=tmp_path)
    assert (result or {}).get("state") == states[-1]
    assert len(opened) == 1 and closed == opened
    assert turns == [opened[0] if state else None for state in states]


def test_no_native_process_for_unfunded_lock_wait(tmp_path, monkeypatch):
    monkeypatch.setattr(recovery, "run", lambda *a, **kw: {"state": "waiting_owner"})
    monkeypatch.setattr(recovery.tiers, "capacity_session", lambda **kw: pytest.fail("started before lock admission"))
    assert recovery.fund_returns({"maximum_cycle_seconds": 60}, state_root=tmp_path)["state"] == "waiting_owner"


def test_lost_receiver_observation_preserves_last_proven_grant(tmp_path, monkeypatch):
    proof = {"state": "verified", "requested_at_epoch": 17}
    calls = []
    def turn(policy, *, state_root, admitted_session):
        calls.append(admitted_session())
        return proof

    monkeypatch.setattr(recovery.tiers, "capacity_session", lambda **kw: nullcontext("ready"))
    monkeypatch.setattr(recovery.placement, "load_policy", lambda: {"cold_residency": "D", "state_root": tmp_path})
    monkeypatch.setattr(recovery, "run", turn)
    assert recovery.fund_returns({"maximum_cycle_seconds": 60, "maximum_cycle_bytes": 1024}, state_root=tmp_path) == proof
    assert calls == ["ready"]


def test_native_readback_is_required_and_lost_ack_does_not_recount(
    tmp_path, monkeypatch
):
    path, db, row, policy = setup_object(tmp_path, monkeypatch)
    places = SimpleNamespace(get=lambda *_: None)

    def lost(*args, **kw):
        raise SnapshotError("native acknowledgement lost")

    monkeypatch.setattr(recovery.tiers, "native_compress", lost)
    with pytest.raises(SnapshotError):
        recovery.recover_one(db, row, policy, {}, tmp_path, places, 1)
    pending = db.execute("SELECT rowid,* FROM objects").fetchone()
    assert pending["state"] == "intent" and pending["saved"] == 0

    def reconcile(rows, policy, *, capacity_floor_bytes, verify_only):
        assert (
            rows[0]["mtime_ns"] == path.stat().st_mtime_ns and capacity_floor_bytes == 1
        )
        assert verify_only is True
        return [
            dict(
                sha256=path.stem,
                native_full_sha_verified=True,
                already_stable=True,
                before_allocated_bytes=8192,
                after_allocated_bytes=8192,
            )
        ]

    monkeypatch.setattr(recovery.tiers, "native_compress", reconcile)
    assert (
        recovery.recover_one(db, pending, policy, {}, tmp_path, places, 1) == "verified"
    )
    proof = recovery.report(db, tmp_path, {}, "verified")
    assert proof["unmeasured_interrupted"] == 1 and proof["verified_objects"] == 1
    assert proof["reclaimed_D_allocated_bytes"] == 0 and path.exists()
    db.close()


def test_timed_out_unencoded_object_with_enough_space_rejoins_ready_without_a_second_write(tmp_path, monkeypatch):
    path, db, _, policy = setup_object(tmp_path, monkeypatch)
    db.execute("UPDATE objects SET state='intent', attempts=1, detail='native capacity readback timed out'")
    pending = db.execute("SELECT rowid,* FROM objects").fetchone()
    monkeypatch.setattr(recovery.shutil, 'disk_usage', lambda *_: SimpleNamespace(free=1024**4))
    def readonly(rows, _policy, **options):
        assert options['verify_only'] is True and options['skip_stable'] is False
        return [{'sha256': path.stem, 'native_full_sha_verified': True, 'already_stable': False,
                 'before_allocated_bytes': 8192, 'after_allocated_bytes': 8192}]
    monkeypatch.setattr(recovery.tiers, 'native_compress', readonly)
    phase = recovery._encode_under_owner(db, pending, policy, {}, tmp_path, SimpleNamespace(get=lambda *_: None),
                                         1024, session=object())
    assert phase == 'intent_reconciled'
    assert tuple(db.execute("SELECT state,saved FROM objects").fetchone()) == ('ready', 0)
    assert path.is_file()
    db.close()


def test_cold_capacity_reserves_encode_and_rollback_but_can_reconcile_without_a_write(tmp_path, monkeypatch):
    path, db, row, policy = setup_object(tmp_path, monkeypatch)
    places = SimpleNamespace(get=lambda *_: None)
    floor = 32 * 1024**3
    monkeypatch.setattr(recovery.shutil, 'disk_usage',
                        lambda *_: SimpleNamespace(free=floor+row['bytes']))
    calls = []

    def reconcile(*_, **options):
        calls.append(options)
        return [{'sha256':path.stem, 'native_full_sha_verified':True, 'already_stable':False,
                 'before_allocated_bytes':8192, 'after_allocated_bytes':8192}]

    monkeypatch.setattr(recovery.tiers, 'native_compress', reconcile)
    assert recovery.recover_one(db, row, policy, {}, tmp_path, places, floor) == 'temporary_space_in_use'
    assert not calls
    db.execute("UPDATE objects SET state='intent'")
    pending = db.execute('SELECT rowid,* FROM objects').fetchone()
    assert recovery.recover_one(db, pending, policy, {}, tmp_path, places, floor,
                                verify_only=True) == 'intent_reconciled'
    assert calls == [{'capacity_floor_bytes':floor, 'verify_only':True}]
    db.close()


def test_metadata_only_existing_encoding_earns_no_sha_or_capacity_credit(tmp_path, monkeypatch):
    path, db, row, policy = setup_object(tmp_path, monkeypatch)
    places = SimpleNamespace(get=lambda *_: None)

    def native(*args, **kwargs):
        assert kwargs['skip_stable'] is True
        return [{'sha256': path.stem, 'native_full_sha_verified': False, 'stable_metadata_only': True,
                 'before_allocated_bytes': 8, 'after_allocated_bytes': 8, 'already_stable': True}]

    monkeypatch.setattr(recovery.tiers, 'native_compress', native)
    assert recovery._encode_under_owner(db,row,policy,{},tmp_path,places,1,session=object()) == 'stable_skipped'
    proof = recovery.report(db,tmp_path,{},'stable_skipped')
    assert proof['verified_objects'] == 0 and proof['reclaimed_D_allocated_bytes'] == 0
    assert proof['already_encoded_objects'] == 1 and path.exists()
    db.close()


@pytest.mark.parametrize("hold", ["registered", "hardlink", "reader"])
def test_registered_handoffs_hardlinks_and_active_readers_are_preserved(
    tmp_path, monkeypatch, hold
):
    path, db, row, policy = setup_object(tmp_path, monkeypatch)
    if hold == "hardlink":
        os.link(path, tmp_path / "alias")
    if hold == "reader":
        monkeypatch.setattr(
            recovery, "process_references_many", lambda *args, **kw: ["active"]
        )
    places = SimpleNamespace(get=lambda *_: {} if hold == "registered" else None)
    monkeypatch.setattr(
        recovery.tiers,
        "native_compress",
        lambda *a, **k: pytest.fail("protected object changed"),
    )
    if hold == "reader":
        with pytest.raises(BlockingIOError):
            recovery.recover_one(db, row, policy, {}, tmp_path, places, 1)
    else:
        assert (
            recovery.recover_one(db, row, policy, {}, tmp_path, places, 1) == "excluded"
        )
    assert path.exists()
    db.close()
