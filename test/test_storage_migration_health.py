from datetime import datetime, timezone
import json
import os
from types import SimpleNamespace

import pytest

from scripts import check_storage_migration as cli
from stockagent.data_sync import cold_primary, storage_migration_health as health, workspace_volume


NOW = 1796000000
STAMP = datetime.fromtimestamp(NOW, timezone.utc).isoformat()


def test_liquidation_failure_is_bound_to_its_finished_refresh_and_exposes_only_the_cause(tmp_path, monkeypatch):
    receipt={'read_state':'read','receipt_age_seconds':1,'values':{
        'foi':{'status':'error','reason':'ConnectTimeout'},'judicial_delta':{'status':'credentials_rejected'},
        'judicial_archives':{'status':'credentials_rejected'}}}
    unit={'ExecMainStatus':'1','ExecMainExitTimestamp':datetime.fromtimestamp(NOW,timezone.utc).strftime('%a %Y-%m-%d %H:%M:%S UTC')}
    monkeypatch.setattr(health,'bounded_receipt',lambda *_a,**_k:receipt)
    assert health._liquidation_failure_reason(tmp_path,unit,NOW)=='liquidation_sources_unavailable'
    receipt['receipt_age_seconds']=120
    assert health._liquidation_failure_reason(tmp_path,unit,NOW) is None
    receipt.update(receipt_age_seconds=1)
    receipt['values']['foi']['reason']='UnexpectedSensitiveDetail'
    assert health._liquidation_failure_reason(tmp_path,unit,NOW) is None


def test_partial_judicial_coverage_survives_successful_service_exit(tmp_path, monkeypatch):
    name = 'stockagent-tw-liquidation-index'
    unit = {'LoadState':'loaded','ActiveState':'inactive','Result':'success','ExecMainStatus':'0',
            'ExecMainExitTimestamp':datetime.fromtimestamp(NOW,timezone.utc).strftime('%a %Y-%m-%d %H:%M:%S UTC')}
    receipt = {'read_state':'read','receipt_age_seconds':1,'values':{
        'foi':{'status':'checked'},'judicial_delta':{'status':'credentials_rejected','detail':'private!'},
        'judicial_archives':{'status':'credentials_rejected'}}}
    monkeypatch.setattr(workspace_volume,'check',lambda **_: {'mount_point':str(tmp_path)})
    monkeypatch.setattr(health,'bounded_receipt',lambda path,*a,**k:
                        receipt if path.name=='status.json' else {})
    units = {**observations(),name:{'service':unit}}
    def reported():
        data = health.collect(tmp_path,[],{},now=NOW,units=units)
        public = health.public_status(data,now=NOW)
        return [row for row in public['services'] if row['id']==name]
    row, = reported()
    assert row['state']=='blocked' and row['reason']==health.REASONS['judicial_credentials_rejected']
    assert 'private!' not in str(row)
    receipt['receipt_age_seconds']=20
    assert reported()==[]
    receipt['receipt_age_seconds']=1
    receipt['values']['judicial_delta']['status']='checked'
    assert reported()==[]


def test_reader_failure_uses_only_the_capacity_receipt_for_that_exit(tmp_path, monkeypatch):
    from stockagent.data_sync import archived_working_sets
    dataset = 'offline-workset-strategy-research'
    unit = {'ExecMainStatus':'75', 'ExecMainExitTimestamp':datetime.fromtimestamp(
        NOW, timezone.utc).strftime('%a %Y-%m-%d %H:%M:%S UTC')}
    monkeypatch.setattr(archived_working_sets, '_state_root', lambda name: tmp_path)
    path = tmp_path/'last-reader-capacity-wait.json'
    record = {'contract':'stockagent.working_reader_capacity_wait.v1', 'dataset':dataset,
              'state':'waiting_capacity', 'reader_ready':False, 'observed_at_epoch':NOW-1,
              'reason':'source_workspace_backing_headroom_exhausted'}
    path.write_text(json.dumps(record))
    assert health._reader_capacity_reason('stockagent-working-set-reader-'+dataset, unit, NOW) == 'reader_E_backing_capacity'
    path.write_text(json.dumps({**record, 'observed_at_epoch':NOW-80}))
    assert health._reader_capacity_reason('stockagent-working-set-reader-'+dataset, unit, NOW) is None


@pytest.mark.parametrize('malformed', [False, True])
def test_failed_service_list_survives_slow_systemctl_without_reporting_false_empty(monkeypatch, malformed):
    row = ['reader.service', 'reader', 'loaded', 'failed', 'failed', '', '/unit', 0, '', '/']

    def run(command, **options):
        if command[0] == 'systemctl':
            raise cli.subprocess.TimeoutExpired(command, options['timeout'])
        assert command[-6:] == ['ListUnitsByPatterns', 'asas', '1', 'failed', '1', '*.service']
        return SimpleNamespace(stdout=json.dumps({'type': 'a(ssssssouso)', 'data': [] if malformed else [[row]]}))

    monkeypatch.setattr(cli.subprocess, 'run', run)
    if malformed:
        with pytest.raises(ValueError):
            cli.failed_local_owners()
    else:
        assert cli.failed_local_owners() == ['reader.service']


def observations():
    service = {'LoadState': 'loaded', 'ActiveState': 'active'}
    timer = {'ActiveState': 'active', 'SubState': 'waiting'}
    return {name: {'service': dict(service), 'timer': dict(timer), 'scheduler_active': True,
                   'scheduler_enabled': True} for name in health.DAEMONS | health.TIMERS | health.OBSERVED}


def test_enabled_elapsed_timer_requires_an_actual_next_trigger():
    units = observations()
    name = 'stockagent-transport-relocation'
    units[name]['timer'].update(SubState='elapsed', NextElapseUSecMonotonic='infinity')
    assert health._unit_check(name, units[name], remote_wait=False, backup_paused=False) == ('failed', 'timer_elapsed')
    units[name]['timer']['NextElapseUSecRealtime'] = 'Fri 2026-12-04 01:00:00 CST'
    assert health._unit_check(name, units[name], remote_wait=False, backup_paused=False) == ('ready', 'scheduled')


def test_minute_alias_separates_retryable_owner_contention_from_terminal_failure():
    name = 'stockagent-minute-source-handoff-boot'
    unit = observations()[name]
    unit['service'].update(ActiveState='failed', ExecMainStatus='75')
    assert health._unit_check(name, unit, remote_wait=False, backup_paused=False) == ('waiting', 'handoff_lock_busy')
    unit['service']['ExecMainStatus'] = '1'
    assert health._unit_check(name, unit, remote_wait=False, backup_paused=False) == ('failed', 'service_failed')


@pytest.mark.parametrize(('name', 'timer'), [
    ('stockagent-openbb-public-priority', 'stockagent-openbb-public-priority'),
    ('stockagent-tw-signal-phase-observer@preopen', 'stockagent-tw-signal-phase-preopen'),
    ('stockagent-tw-signal-phase-observer@close', 'stockagent-tw-signal-phase-close'),
    ('stockagent-tw-overnight-history', 'stockagent-tw-overnight-history'),
])
def test_failed_service_shows_next_actual_timer_and_no_private_unit(tmp_path, monkeypatch, name, timer):
    units = observations()
    units[name] = {'service': {'ActiveState': 'failed', 'LoadState': 'loaded'}, 'scheduler_active': True,
                   'timer': {'NextElapseUSecRealtime': 'Fri 2026-12-04 08:30:00 CST'}}
    units['stockagent-private-experiment'] = units[name]

    def observe(jobs, *, timer_overrides, include_next):
        assert name in jobs and 'stockagent-private-experiment' not in jobs
        assert timer_overrides.get(name, name) == timer
        assert include_next
        return units

    monkeypatch.setattr(health, 'systemd_observations', observe)
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {})
    monkeypatch.setattr(health, 'source_observer_checkpoint', lambda _: 'valid')
    collected = health.collect(tmp_path, [], {}, now=NOW)
    public = health.public_status(collected, now=NOW)
    rows = {row['id']: row for row in public['services']}
    assert rows[name] == {'id': name, 'label': health.ADDITIONAL_FAILURES[name], 'state': 'failed',
        'reason': health.REASONS['service_failed'], 'next_check_at_utc': '2026-12-04T00:30:00+00:00'}
    assert 'stockagent-private-experiment' not in rows
    units[name].update(next_timer_epoch=NOW + 300, timer={'NextElapseUSecMonotonic': '1d 2h 5min'})
    collected = health.collect(tmp_path, [], {}, now=NOW)
    row = next(row for row in collected['services'] if row['id'] == name)
    assert row['next_check_at_utc'] == datetime.fromtimestamp(NOW + 300, timezone.utc).isoformat()
    units[name]['next_timer_epoch'] = NOW - 1
    assert health.next_service_check(units[name], NOW) is None
    units[name]['service']['ActiveState'] = 'inactive'
    collected = health.collect(tmp_path, [], {}, now=NOW)
    assert not any(row['id'] == name for row in collected['services'])


def test_slow_service_properties_preserve_only_confirmed_registered_failures(tmp_path,monkeypatch):
    name='stockagent-registered-data-crypto-daily'
    monkeypatch.setattr(health,'failed_local_owners',lambda:[name+'.service','private.service'])
    monkeypatch.setattr(health,'systemd_observations',lambda *a,**kw:{})
    monkeypatch.setattr(workspace_volume,'configuration',lambda:{})
    raw=health.collect(tmp_path,[],{},now=NOW)
    public=health.public_status(raw,now=NOW)
    item=next(item for item in public['services'] if item['id']==name)
    assert item['state']=='failed' and 'next_check_at_utc' not in item
    assert public['host_failed_service_count']==2 and 'private.service' not in str(public)


def test_failure_count_includes_all_host_units_but_queries_only_failed_registered_readers(tmp_path, monkeypatch):
    from stockagent.data_sync import working_set_policy
    monkeypatch.setattr(workspace_volume, "check", lambda **_: {"mount_point": str(tmp_path)})
    reader = 'stockagent-working-set-reader-offline-workset-futures-0011223344556677'
    idle = 'stockagent-working-set-reader-offline-workset-futures-1111223344556677'
    private = 'stockagent-private-experiment'
    monkeypatch.setattr(working_set_policy,'enrollments',lambda:{
        name.removeprefix('stockagent-working-set-reader-'):{} for name in (reader,idle)})
    monkeypatch.setattr(health,'failed_local_owners',lambda:[reader+'.service',private+'.service'])
    def observed(jobs, **options):
        assert reader in jobs and idle not in jobs and private not in jobs
        return {**observations(),reader:{'service':{'LoadState':'loaded','ActiveState':'failed'}}}
    monkeypatch.setattr(health,'systemd_observations',observed)
    result = health.public_status(health.collect(tmp_path,[],{},now=NOW),now=NOW)
    assert result['host_failed_service_count']==2
    detail=next(row for row in result['services'] if row['id']==reader)
    assert detail['state']=='failed' and detail['label'].startswith('期貨研究按需讀取')
    assert private not in str(result)


def test_capacity_uses_stricter_fresh_bound_and_pending_is_not_complete(tmp_path, monkeypatch):
    config = {'cold_root': str(tmp_path/'D')}
    workspace = tmp_path/'E'
    workspace.mkdir()
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: config)
    monkeypatch.setattr(workspace_volume, 'check', lambda *, c: {'mount_point': str(workspace)})
    # Here E and C really share a filesystem. Left unmodified, the check fails.
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda _: None)
    monkeypatch.setattr(health, 'source_observer_checkpoint', lambda root: 'pending')
    result = health.collect(tmp_path, [], {}, units=observations(), now=NOW)
    assert {row['id']: row['state'] for row in result['checks']}['mounts'] == 'failed'

    monkeypatch.setattr(workspace_volume, 'catalog_write_reserve', lambda c: 96)
    capacities = {'penguin-workspace': {'state': 'measured', 'observed_at_utc': STAMP, 'available_bytes': 128},
                  'penguin-e': {'state': 'measured', 'observed_at_utc': STAMP, 'available_bytes': 95}}
    work = [{'kind': 'migration', 'phase': 'catalog_history_coverage', 'state': 'waiting',
             'completed_items': 58, 'total_items': 68},
            {'kind': 'migration', 'phase': 'optional_restore', 'state': 'completed', 'complete_evidence': True},
            {'kind': 'finmind_history_handoff', 'state': 'waiting'}]
    # Different actual mounts without relying on the fixture filesystem layout.
    monkeypatch.setattr(workspace_volume, 'check', lambda *, c: {'mount_point': '/proc'})
    monkeypatch.setattr(workspace_volume, 'catalog_reclaim_target', lambda floor: floor + 2)
    result = health.collect(tmp_path, work, capacities, units=observations(), now=NOW,
                            window_policy={'mode': 'continuous', 'pending': {'D_residency': 1}})
    projected = health.public_status(result, now=NOW)
    checks = {row['id']: row for row in projected['checks']}
    assert projected['E_available_bytes'] == 95 and checks['E-headroom']['state'] == 'blocked'
    assert checks['catalog']['state'] == checks['finmind-reader']['state'] == checks['daily_mode']['state'] == 'waiting'
    assert checks['D_residency']['remaining'] == 1 and checks['repacking']['state'] == 'unknown'
    assert projected['catalog_completed'] == 58 and projected['catalog_total'] == 68
    assert projected['E_next_batch_target_bytes'] == 98

    capacities['penguin-e']['available_bytes'] = 97
    result = health.collect(tmp_path, work, capacities, units=observations(), now=NOW,
                            window_policy={'mode': 'continuous'})
    projected = health.public_status(result, now=NOW)
    assert projected['E_available_bytes'] == 97
    headroom = next(row for row in projected['checks'] if row['id'] == 'E-headroom')
    assert headroom['state'] == 'waiting'
    assert headroom['reason'] == health.REASONS['headroom_next_batch']


def test_d_reserve_and_waiting_publication_are_independent(tmp_path, monkeypatch):
    from stockagent.data_sync.packed_archive_headroom import D_RESERVE_BYTES

    path = tmp_path/'return.json'
    monkeypatch.setattr(health, 'D_CAPACITY_RECEIPT', path)
    requested = D_RESERVE_BYTES + 8 * 1024**3
    path.write_text(json.dumps({'contract': 'stockagent.archive_return_capacity_recovery.v1',
        'observed_at_epoch': NOW, 'state': 'waiting_owner', 'blocker': 'dataset_versions',
        'source_objects_deleted': 0, 'D_migration_target_bytes': requested}))
    sample = {'state': 'measured', 'observed_at_utc': STAMP, 'available_bytes': D_RESERVE_BYTES + 1024}
    status, values = health._cold_write_status({'penguin-d': sample}, NOW)
    assert status == ('waiting', 'cold_headroom_wait_owner')
    assert values['D_next_batch_target_bytes'] == requested
    assert values['D_capacity_owner'] == 'dataset_versions'
    sample['available_bytes'] = D_RESERVE_BYTES - 1
    assert health._cold_write_status({'penguin-d': sample}, NOW)[0] == ('blocked', 'cold_headroom_shortfall')
    assert health._cold_write_status({'penguin-d': sample}, NOW+181)[0] == ('unknown', 'cold_headroom_unknown')


def test_codec_allowance_uses_current_physical_sample_and_durable_savings(tmp_path, monkeypatch):
    from stockagent.data_sync.packed_archive_headroom import D_RESERVE_BYTES
    path = tmp_path/'return-capacity.json'
    monkeypatch.setattr(health, 'D_CAPACITY_RECEIPT', path)
    path.write_text(json.dumps({'contract':'stockagent.archive_return_capacity_recovery.v1',
        'observed_at_epoch':NOW, 'source_objects_deleted':0, 'D_codec_work_floor_bytes':D_RESERVE_BYTES-100,
        'D_codec_max_object_bytes':48, 'prepared_required_free_bytes':D_RESERVE_BYTES+1000,
        'prepared_funding_eta_epoch':NOW+120}))
    path.with_name('benchmark-report-capacity.json').write_text(json.dumps({
        'contract':'stockagent.closed_d_measurement_duplicates.v1.transparent_encoding.v1',
        'observed_at_epoch':NOW-600, 'benchmark_reports_verified':2, 'benchmark_reclaimed_D_allocated_bytes':4096}))
    sample = {'state':'measured', 'observed_at_utc':STAMP, 'available_bytes':D_RESERVE_BYTES-10}
    status, value = health._cold_write_status({'penguin-d':sample}, NOW)
    assert status == ('waiting','cold_headroom_turnover')
    assert value['D_codec_max_object_bytes'] == 45
    assert value['D_next_batch_funding_epoch'] == NOW+120
    assert value['D_benchmark_reclaimed_bytes'] == 4096
    status, value = health._cold_write_status({'penguin-d':sample}, NOW+181)
    assert status[0] == 'unknown' and value['D_codec_max_object_bytes'] is None
    assert value['D_benchmark_reclaimed_bytes'] == 4096


def test_each_publication_uses_new_capacity_without_redating_other_checks(tmp_path, monkeypatch):
    monkeypatch.setattr(health, 'D_CAPACITY_RECEIPT', tmp_path/'no-request.json')
    archived = {'contract': health.CONTRACT, 'observed_at_utc': '2026-11-29T21:00:00+00:00',
                'E_target_bytes': 96, 'E_next_batch_target_bytes': 97, 'E_available_bytes': None,
                'checks': [{'id': 'E-headroom', 'state': 'unknown', 'reason': 'headroom_unknown'},
                           {'id': 'D-headroom', 'state': 'unknown', 'reason': 'cold_headroom_unknown'},
                           {'id': 'catalog', 'state': 'waiting', 'reason': 'catalog_pending'}]}
    live = {'state': 'measured', 'observed_at_utc': STAMP}
    projected = health.project_capacity(archived, {
        'penguin-workspace': {**live, 'available_bytes': 98},
        'penguin-e': {**live, 'available_bytes': 100},
        'penguin-d': {**live, 'available_bytes': 40*1024**3},
    }, now=NOW)
    assert projected['E_available_bytes'] == 98
    assert [item['state'] for item in projected['checks']] == ['ready', 'ready', 'waiting']
    assert projected['observed_at_utc'] == archived['observed_at_utc']
    assert archived['checks'][0]['state'] == 'unknown'


def test_old_or_unenrolled_evidence_never_reaches_gateway_or_certifies(tmp_path, monkeypatch, capsys):
    snapshot = tmp_path/'snapshot.json'
    report = {'contract': health.CONTRACT, 'observed_at_utc': STAMP, 'checks': [
        {'id': 'mounts', 'state': 'ready', 'reason': 'owner_running'}], 'services': [
        {'id': 'private-host-user-key', 'state': 'ready', 'reason': 'owner_running'},
        {'id': 'stockagent-openbb-l1-compaction', 'state': 'failed', 'reason': '/private/raw-token'}]}
    snapshot.write_text(json.dumps({'operations': {'migration_health': report}}))
    monkeypatch.setattr(health.time, 'time', lambda: NOW)
    assert cli.main(['--json', '--snapshot', str(snapshot)]) == 75
    output = capsys.readouterr().out
    assert 'private-host-user-key' not in output and '/private/raw-token' not in output
    assert json.loads(output)['state'] == 'blocked'
    assert health.public_status(report, now=NOW+health.MAX_SAMPLE_AGE+1)['state'] == 'unknown'


@pytest.mark.parametrize('waiting,strict,expected', [(False, True, 0), (True, False, 0), (True, True, 75)])
def test_cli_require_complete_checks_pending_ready_state(tmp_path, monkeypatch, waiting, strict, expected):
    snapshot = tmp_path/'snapshot.json'
    version = {'contract': health.CONTRACT, 'observed_at_utc': STAMP,
               'checks': [{'id': name, 'state': 'ready', 'reason': 'lane_ready'} for name in health.CHECKS],
               'services': [{'id': name, 'state': 'ready', 'reason': 'scheduled'} for name in observations()]}
    if waiting:
        version['checks'][0].update(state='waiting', reason='lane_pending')
    for service in version['services']:
        if service['id'] == 'stockagent-remote-cold-artifact-ingress':
            service.update(state='waiting', reason='remote_unavailable')
        if service['id'] == 'stockagent-source-local-retirement':
            service.update(state='running', reason='owner_running')
    snapshot.write_text(json.dumps({'operations': {'migration_health': version}}))
    monkeypatch.setattr(health.time, 'time', lambda: NOW)
    args = ['--snapshot', str(snapshot)]
    assert cli.main([*args, '--require-complete'] if strict else args) == expected


def test_cli_live_check_reports_failures_outside_the_snapshot_owner_list(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(cli, 'read_snapshot', lambda _path: {'operations': {'migration_health': {}}})
    monkeypatch.setattr(cli, 'public_status', lambda _report: {'state': 'ready'})

    def systemd(command, **_options):
        assert '--state=failed' in command and 'stockagent-*.service' not in command
        return SimpleNamespace(stdout='stockagent-catalog-export-observer.service loaded failed failed\n'
                               'crowdsec-security-retention.service loaded failed failed\n')

    monkeypatch.setattr(cli.subprocess, 'run', systemd)
    monkeypatch.setattr(cli, 'systemd_observations', lambda units, **_: {name: {'service': {
        'ActiveState': 'failed', 'ExecMainStatus': '75', 'Result': 'exit-code'},
        'scheduler_active': True} for name in units})
    monkeypatch.setattr(cli, 'live_capacity', lambda _: {'E': {'state': 'ready'}, 'D': {'state': 'ready'}})
    assert cli.main(['--json', '--snapshot', str(tmp_path/'status.json'), '--live']) == 75
    result = json.loads(capsys.readouterr().out)
    assert result['live_systemd']['failed_services'] == ['stockagent-catalog-export-observer.service',
                                                        'crowdsec-security-retention.service']
    assert result['live_systemd']['failure_details'][0]['retry_timer_active'] is True
    assert result['live_systemd']['failure_details'][0]['exit_status'] == '75'

    monkeypatch.setattr(cli, 'failed_local_owners', lambda: [])
    assert cli.main(['--live']) == 0
    monkeypatch.setattr(cli, 'live_capacity', lambda _: {'E': {'state': 'blocked'}, 'D': {'state': 'ready'}})
    assert cli.main(['--live']) == 75


def test_cli_live_capacity_deferral_stays_separate_from_service_failure(monkeypatch, capsys):
    monkeypatch.setattr(cli, 'read_snapshot', lambda _: {})
    monkeypatch.setattr(cli, 'public_status', lambda _: {'state': 'ready'})
    monkeypatch.setattr(cli, 'failed_local_owners', lambda: [])
    monkeypatch.setattr(cli, 'live_capacity', lambda _: {'E': {'state': 'ready'}, 'D': {'state': 'ready'}})
    name = 'stockagent-registered-data-features.service'
    monkeypatch.setattr(cli, 'systemd_observations', lambda units, **_: {
        name: {'service': {'ActiveState': 'inactive', 'Result': 'success', 'ExecMainStatus': '75'},
               'scheduler_active': True},
    })

    assert cli.main(['--live', '--json', '--require-complete']) == 75
    live = json.loads(capsys.readouterr().out)['live_systemd']
    assert live['failed_services'] == []
    assert [row['id'] for row in live['deferred_services']] == [name]



def test_live_capacity_distinguishes_reserve_and_next_batch():
    assert cli._capacity_row(33, 32, 40) == {
        'state': 'ready', 'available_bytes': 33, 'reserve_bytes': 32, 'next_batch_state': 'blocked',
        'next_batch_required_bytes': 40, 'next_batch_shortfall_bytes': 7,
        'next_batch_target_basis': 'observed_batch',
    }
    assert cli._capacity_row(31, 32, 30)['state'] == 'blocked'
    assert cli._capacity_row(31, 32, 30)['next_batch_shortfall_bytes'] == 1


def test_live_E_migration_check_uses_growth_above_the_ordinary_reserve():
    ready = cli._migration_capacity(86, 96, 16, 112)
    assert ready['migration_state'] == 'ready'
    assert ready['normal_reserve_shortfall_bytes'] == 10
    assert ready['migration_next_batch_required_bytes'] == 32
    blocked = cli._migration_capacity(30, 96, 16, 112)
    assert blocked['migration_state'] == 'blocked'
    assert blocked['migration_next_batch_shortfall_bytes'] == 2
    leased = cli._migration_capacity(38, 96, 16, 112, reserved=7)
    assert leased['migration_headroom_bytes'] == 15
    assert leased['migration_next_batch_shortfall_bytes'] == 1
    assert cli._capacity_row(98, 96, 97, reserved=3)['next_batch_shortfall_bytes'] == 2


def test_observer_accounts_for_reserved_E_growth_and_existing_D_turn(tmp_path, monkeypatch):
    from stockagent.data_sync import archive_schedule
    monkeypatch.setattr(health, 'D_CAPACITY_RECEIPT', tmp_path/'missing.json')
    gib = 1024**3
    monkeypatch.setattr(archive_schedule, 'return_capacity_turn', lambda now, path: (0, 8*gib))
    snapshot = {'contract': health.CONTRACT, 'observed_at_utc': STAMP,
                'E_target_bytes': 96*gib, 'E_migration_floor_bytes': 16*gib,
                'E_reserved_growth_bytes': 12*gib, 'checks':[{'id':'E-headroom'}]}
    readings = {name:{'state':'measured', 'observed_at_utc': STAMP, 'available_bytes': free*gib}
                for name, free in [('penguin-workspace',200),('penguin-e',100),('penguin-d',42)]}
    measured = health.project_capacity(snapshot, readings, now=NOW)
    assert measured['checks'][0]['reason'] == 'headroom_leased'
    assert measured['E_available_bytes'] == 100*gib
    assert gib < measured['funded_pack_bytes'] < 2*gib
    missing = health.project_capacity(dict(snapshot, E_reserved_growth_bytes=None), readings, now=NOW)
    assert missing['funded_pack_bytes'] is None
    assert missing['checks'][0]['state'] == 'unknown'
    readings['penguin-d']['state'] = 'unknown'
    assert health.project_capacity(snapshot, readings, now=NOW)['funded_pack_bytes'] is None


def test_C_runway_warns_before_its_unchanged_dispatch_floor():
    GiB = 1024**3
    row = cli.C_runway_status(73*GiB, 64*GiB, GiB, 'cooperating_cache_writers', 2*GiB)
    assert row['state'] == 'early_warning' and row['advisory_only'] is True
    assert row['early_warning_required_bytes'] == 75*GiB
    assert row['early_warning_shortfall_bytes'] == 2*GiB
    assert row['dispatch_gate_reference_bytes'] == 67*GiB
    assert row['projection_basis'] == 'observed_batch'
    assert cli.C_runway_status(63*GiB, 64*GiB, 0, 'known')['state'] == 'below_existing_gate'
    partial = cli.C_runway_status(76*GiB, 64*GiB, None, 'unconfirmed')
    assert partial['state'] == 'unknown_commitments'
    assert partial['projection_basis'] == 'reserve_only' and partial['planned_peak_growth_bytes'] is None


def test_C_runway_only_reads_preexisting_reservation_namespace(tmp_path, monkeypatch):
    from stockagent.data_sync import cache_capacity
    monkeypatch.setattr(cache_capacity, 'CONTROL_ROOT', tmp_path)
    source = tmp_path/'source'
    source.mkdir()
    assert cli.observed_C_cache_reservations(source) == (0, 'no_existing_cache_controls')
    assert not list(tmp_path.glob('stockagent-capacity-*'))


def test_turnover_does_not_admit_a_permanent_install_on_a_temporary_grant():
    from stockagent.data_sync import archive_capacity_recovery as funding
    receipt = dict(contract=funding.CONTRACT, observed_at_epoch=NOW, source_objects_deleted=0,
                   D_codec_max_object_bytes=40, D_codec_work_floor_bytes=16,
                   D_source_target_bytes=108, state='waiting_owner',blocker='dataset_versions')
    capacity = dict(available_bytes=94, next_batch_required_bytes=90)
    check = cli._check_turnover(capacity,receipt,NOW)
    assert check['state']=='waiting' and check['temporary_object_limit_bytes']==39
    assert check['next_batch_shortfall_bytes']==14 and check['owner_wait']=='dataset_versions'
    assert cli._check_turnover(dict(capacity,available_bytes=12),receipt,NOW)['state']=='blocked'
    assert cli._check_turnover(dict(capacity,available_bytes=108),receipt,NOW)['state']=='ready'
    assert cli._check_turnover(dict(capacity,available_bytes=80),receipt,NOW+181)['state']=='unknown'


def test_one_pack_can_fit_while_the_two_pack_funding_target_is_waiting():
    from stockagent.data_sync import archive_capacity_recovery as funding
    unit=65536
    receipt=dict(contract=funding.CONTRACT, observed_at_epoch=NOW, source_objects_deleted=0,
                 D_codec_max_object_bytes=8*unit, D_codec_work_floor_bytes=16*unit,
                 D_source_dataset='finmind-free', D_source_reserve_bytes=32*unit,
                 D_source_exemplar_bytes=7*unit+1, D_source_wave_bytes=14*unit+2,
                 D_source_target_bytes=46*unit+2, D_source_planning_basis='resumed_D_sealed_batch')
    capacity=dict(available_bytes=40*unit, reserve_bytes=32*unit,next_batch_required_bytes=46*unit+2)
    one=cli._check_turnover(capacity,receipt,NOW)
    assert one['state']=='waiting' and one['forecast_only']
    assert one['one_similar_pack_shortfall_bytes']==0
    assert cli._check_turnover(dict(capacity, available_bytes=40*unit-1),receipt,NOW)['one_similar_pack_shortfall_bytes']==1
    for change in ({'D_source_planning_basis':'current_sealed_object'}, {'D_source_target_bytes':47*unit},
                   {'D_source_dataset':'unknown'}, {'observed_at_epoch':NOW-181}):
        assert 'forecast_only' not in cli._check_turnover(capacity,dict(receipt,**change),NOW)


def test_retirement_forecast_excludes_pins_and_refuses_stale_or_growing_queues():
    def report(time, n, pinned=7):
        return dict(contract=health.CONTRACT,automation={'retirement': dict(state='waiting',
            remaining_in_queue=n, queue_observed_at_epoch=time,
            recorded_wait_by_reason=dict(retirement_pinned=pinned,waiting=n-pinned))})
    first=report(NOW-3600,22)
    forecast=cli.retirement_forecast(first,report(NOW,17),now=NOW)
    assert forecast['net_per_hour']==5 and forecast['remaining_excluding_pins']==10
    assert datetime.fromisoformat(forecast['estimated_at_utc']).timestamp()==NOW+7200
    for current in [report(NOW,17,8), report(NOW,25), report(NOW,22), report(NOW,7),
                    report(NOW-360,17),report(NOW-3300,17),{},None]:
        assert 'estimated_at_utc' not in cli.retirement_forecast(first,current,now=NOW)


def test_checker_correlates_pending_install_not_prior_attempt(tmp_path,monkeypatch):
    from stockagent.data_sync import packing_checkpoint
    operation = tmp_path/'operations'/'one'
    seals = operation/'sealed-installs'
    seals.mkdir(parents=True)
    name, plan, sha, attempt = 'finmind-free','a'*64,'b'*64,'c'*32
    (tmp_path/'current.json').write_text(json.dumps(dict(operation_directory=str(operation),plan_sha256=plan)))
    row = dict(state='waiting_retry',domain='host_private',attempt_id=attempt,attempts=41,
               installed_D_seal=dict(attempt_id='1'*32,bytes=37,encoded_sha256='2'*64),
               pending_D_object_bytes=29,pending_D_object_sha256=sha)
    (operation/'progress.json').write_text(json.dumps(dict(contract='all_catalog_incremental_migration_v1',
        datasets={name:row},source_count=1,plan_sha256=plan)))
    check = lambda:cli._catalog_progress(tmp_path, tmp_path/'D')
    assert 'installed_object_verified' not in check()['missing_baselines'][name]
    receipt = dict(contract=packing_checkpoint.CATALOG_SEAL_CONTRACT, attempt_id=attempt, dataset=name,
                   state='installed',expected_encoded_sha256=sha,total_bytes=29)
    (seals/(name+'.json')).write_text(json.dumps(receipt))
    assert check()['unconfirmed_installs']==[name]
    def proof(directory, authority, dataset, attempt_id, digest, size):
        assert authority == tmp_path/'D/.local-state/private-history'
        assert (dataset,attempt_id,digest,size)==(name,attempt,sha,29)
        return {'verified':True}
    monkeypatch.setattr(packing_checkpoint,'catalog_seal_evidence',proof)
    actual = check()
    assert actual['state']=='waiting' and actual['accepted']==0
    assert actual['missing_baselines'][name]['installed_object_bytes']==29
    row.update(last_failure={'attempt_id':attempt},last_interruption={'attempt_id':'7'*32},
               scheduled_D_seal_sha256=sha,attempt_id='7'*32,installed_D_seal={
               'attempt_id':attempt,'encoded_sha256':sha,'bytes':29})
    row.pop('pending_D_object_sha256')
    row.pop('pending_D_object_bytes')
    (operation/'progress.json').write_text(json.dumps(dict(contract='all_catalog_incremental_migration_v1',
        datasets={name:row},source_count=1,plan_sha256=plan)))
    assert check()['missing_baselines'][name]['installed_object_verified'] is True
    (tmp_path/'current.json').write_text(json.dumps(dict(operation_directory=str(operation),plan_sha256=sha)))
    with pytest.raises(ValueError):
        check()


def test_reader_probe_accounts_for_other_leases_without_opening_sources(tmp_path):
    from stockagent.data_sync import completed_forward_capacity as leases, offline_candidate
    fixed = SimpleNamespace(manifest={'source':{'logical_bytes':123}})
    growth = offline_candidate.restore_growth_bytes(tmp_path, {}, fixed)
    assert growth == 123 + 64*1024**2
    probe = {'available_bytes': growth + leases.CONTROL_HEADROOM_BYTES + 25,
             'floor_bytes': 22, 'reserved_growth_bytes': 9,
             'mountinfo':'20 1 0:19 / /offline rw,relatime - autofs systemd-1 rw,direct'}
    row = cli._reader_demand(probe, '/offline', growth)
    assert row['systemd_automount_observed'] is True
    assert row['E_shortfall_bytes'] == 6
    probe['available_bytes'] += 6
    row = cli._reader_demand(probe, '/offline/other', growth)
    assert not row['systemd_automount_observed'] and row['E_shortfall_bytes'] == 0
    assert row['scope'] == 'single_restore_estimate_without_reservation'


def test_retirement_probe_separates_recorded_reason_from_current_owner(tmp_path):
    cold, proc, activity = tmp_path/'cold', tmp_path/'proc', tmp_path/'activity.lock'
    queue = tmp_path/'migration/source-local-exact-repack/retirement-queue-status.json'
    queue.parent.mkdir(parents=True)
    queue.write_text(json.dumps(dict(contract='stockagent.source_local_repack_queue.v1.retirement-status',
        observed_at_epoch=NOW, entries=[dict(state='completed'), dict(state='waiting_retry', reason='d_e_owner_busy')])))
    relative = '.local-state/locks/publish-retention-global.lock'
    public, private = cold/relative, cold/'.local-state/private-history'/relative
    for lock in (public, private, activity):
        lock.parent.mkdir(parents=True, exist_ok=True)
        lock.touch()
    def key(path):
        st = path.stat()
        return f'{os.major(st.st_dev):02x}:{os.minor(st.st_dev):02x}:{st.st_ino}'
    (proc/'34').mkdir(parents=True)
    (proc/'34/cgroup').write_text('0::/system.slice/stockagent-storage-lifecycle.service\n')
    (proc/'locks').write_text(
        f'1: POSIX ADVISORY READ 34 {key(private)} 0 EOF\n'
        f'2: FLOCK ADVISORY READ 34 {key(activity)} 0 EOF\n'
        f'2: -> FLOCK ADVISORY WRITE 41 {key(activity)} 0 EOF\n'
        f'3: POSIX ADVISORY WRITE 9 {key(public)} 0 23\n')
    def observe(now):
        return cli._retirement_probe(tmp_path, cold, proc=proc, now=now, activity=activity)
    report = observe(NOW)
    assert report['state'] == 'waiting' and report['recorded_wait_by_reason'] == {'d_e_owner_busy': 1}
    scopes = report['current_locks']
    assert scopes['public'] == dict(holders=[], waiters=[])
    assert scopes['private']['holders'][0]['service'] == 'stockagent-storage-lifecycle.service'
    assert [row['pid'] for row in scopes['activity']['holders']] == [34]
    assert [row['pid'] for row in scopes['activity']['waiters']] == [41]
    assert observe(NOW+901)['state'] == 'unknown'
    public.unlink()
    public.symlink_to(private)
    with pytest.raises(ValueError):
        observe(NOW)


def test_automation_requires_verified_live_poller_and_reader(monkeypatch):
    from stockagent.data_sync import storage_automation, transport_relocation, storage_progress
    monkeypatch.setattr(cli,'_catalog_progress',lambda *_:{'state':'ready'})
    monkeypatch.setattr(health.migration,'_receipt_document',lambda *_:dict(
        state='accepted',loaded_code_identity_sha256='d'*64,candidate_code_identity_sha256='d'*64,
        current_pid='321',publication_owner_boundary_verified=True,workflow_chains_preserved=True))
    monkeypatch.setattr(storage_automation,'lakehouse_readiness',lambda **_:dict(
        local_ready=True,loaded_worker_matches_current_code=True,dataset_version_workflow_ready=True))
    monkeypatch.setattr(storage_progress,'finmind_history_handoff_tasks',lambda *_:[
        dict(kind='finmind_history_handoff',state='completed',complete_evidence=False)])
    monkeypatch.setattr(transport_relocation,'_accepted_worker_still_running',lambda *_:False)
    report = {'live_capacity':{'D':{'available_bytes':100,'next_batch_required_bytes':95}}}
    checked = cli.inspect_automation(report)
    assert checked['local_worker']['verified_pid'] is None and checked['local_worker']['state']=='unknown'
    assert checked['finmind_handoff']['state']=='unknown'
    monkeypatch.setattr(transport_relocation,'_accepted_worker_still_running',lambda *_:True)
    assert cli.inspect_automation(report)['local_worker']['verified_pid']=='321'
    from stockagent.data_sync import working_set_policy, offline_candidate
    dataset='offline-workset-strategy-research'
    report['live_systemd']={'failed_services':['stockagent-working-set-reader-'+dataset+'.service']}
    monkeypatch.setattr(working_set_policy,'enrollments',lambda:{dataset:{}})
    monkeypatch.setattr(offline_candidate,'require_reader',lambda *a: None)
    assert cli.inspect_automation(report)[dataset] == dict(state='waiting',reason='fixed_pin_checked_restore_not_run',
                                                         fixed_pin_verified=True,restore_requested=False)


def test_rollout_wait_keeps_current_poller_separate_from_next_admission(monkeypatch):
    from stockagent.data_sync import storage_automation as automation, transport_relocation, storage_progress
    monkeypatch.setattr(cli,'_catalog_progress',lambda *_:{'state':'ready'})
    monkeypatch.setattr(storage_progress,'finmind_history_handoff_tasks',lambda *_:[])
    monkeypatch.setattr(automation,'lakehouse_readiness',lambda **_:dict(
        local_ready=True,worker_update_pending=True,dataset_version_workflow_ready=True))
    def read(path):
        if path.name == 'worker-ready.json':
            return dict(state='polling',code_identity_sha256='a'*64)
        if path == automation.WORKER_ROLLOUT:
            return dict(state='waiting_for_original_owner',candidate_code_identity_sha256='b'*64)
        return {}
    monkeypatch.setattr(health.migration,'_receipt_document',read)
    monkeypatch.setattr(transport_relocation,'_polling_worker_pid',lambda code:'43' if code=='a'*64 else None)
    report={'live_capacity':{'D':{'available_bytes':123,'next_batch_required_bytes':45}}}
    worker=cli.inspect_automation(report)['local_worker']
    assert worker['state']=='waiting' and worker['verified_pid'] is None and worker['polling_pid']=='43'
    assert worker['polling_code_sha256']=='a'*64 and worker['queued_code_sha256']=='b'*64
    monkeypatch.setattr(transport_relocation,'_polling_worker_pid',lambda _:None)
    assert 'polling_pid' not in cli.inspect_automation(report)['local_worker']


def test_service_namespace_delegates_only_live_check(monkeypatch):
    calls = []
    monkeypatch.setattr(cli.os, 'readlink', lambda path: path)
    def execvp(command, args):
        calls.append((command, args))
        raise SystemExit(33)
    monkeypatch.setattr(cli.os, 'execvp', execvp)
    with pytest.raises(SystemExit, match='33'):
        cli.main(['--live', '--json', '--require-complete', '--service-namespace'])
    assert calls[0][1][:3] == ['nsenter', '--mount=/proc/1/ns/mnt', '--']
    assert calls[0][1][-3:] == ['--live', '--json', '--require-complete']
