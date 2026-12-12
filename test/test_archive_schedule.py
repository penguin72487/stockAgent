from datetime import datetime
import pytest

from stockagent.data_sync.archive_schedule import allows_start, next_due, public_prepared_dispatch, source_write_budget, validate_window

WINDOW = {'timezone':'Asia/Taipei', 'start_hour':3, 'end_hour':7}


def stamp(value):
    return datetime.fromisoformat(value+'+08:00').timestamp()


@pytest.mark.parametrize('now,allowed,due', [
    ('2026-11-10T02:59:59',False,'2026-11-10T03:00:00'),
    ('2026-11-10T03:00:00',True,'2026-11-10T03:00:00'),
    ('2026-11-10T06:59:59',True,'2026-11-10T03:00:00'),
    ('2026-11-10T07:00:00',False,'2026-11-11T03:00:00'),
    ('2026-11-10T23:59:59',False,'2026-11-11T03:00:00'),
])
def test_daily_window_has_exact_boundaries(now, allowed, due):
    assert allows_start(stamp(now),WINDOW) is allowed
    assert next_due(None,stamp(now),WINDOW)==stamp(due)


def test_a_late_finish_does_not_shift_the_next_day_or_repeat_the_same_day():
    assert next_due(stamp('2026-11-09T06:50:00'),stamp('2026-11-10T03:00:00'),WINDOW)==stamp('2026-11-10T03:00:00')
    assert next_due(stamp('2026-11-10T03:40:00'),stamp('2026-11-10T06:00:00'),WINDOW)==stamp('2026-11-11T03:00:00')
    assert allows_start(stamp('2026-11-10T12:00:00'),None)


def test_taifex_census_does_not_require_a_speculative_D_write_allocation():
    assert source_write_budget('local-taifex-public-history') == 0
    assert source_write_budget('local-taifex-public-history', 65537) == 131072


@pytest.mark.parametrize('window', [dict(WINDOW,start_hour=7),dict(WINDOW,end_hour=25),
    dict(WINDOW,timezone=None),dict(WINDOW,unexpected=True)])
def test_invalid_timing_is_rejected(window):
    with pytest.raises((ValueError,TypeError)):
        validate_window(window)


def test_prepared_dispatch_uses_exact_public_ranks_and_expires_old_estimates():
    now = stamp('2026-11-20T22:00:00')
    plan = {'observed_at_epoch': now, 'D_available_bytes': 18, 'E_available_bytes': 4,
            'rows': [{'dataset':'training-dataset-recipes', 'state':'running', 'rank':1,
                      'estimated_at_epoch': now+120, 'phase':'read_D', 'D_checked_bytes':32,
                      'D_growth_bytes':0, 'secret_path':'/root/.env', 'mode':'historical_retirement'}]}
    row = public_prepared_dispatch(plan, now)['rows'][0]
    assert row['rank']==1 and row['D_growth_bytes']==0 and row['eta_at_utc']
    assert 'secret_path' not in row
    expired = public_prepared_dispatch(plan, now+181)
    assert expired['stale'] and expired['rows'][0]['rank'] is None and expired['rows'][0]['eta_at_utc'] is None


def test_public_dispatch_distinguishes_the_next_object_from_remaining_D_bytes():
    now = stamp('2026-12-11T11:40:00')
    values = dict(E_only_priority=True, D_growth_bytes=6_144_645_172, D_install_batch_bytes=1_750_794_240,
                  D_installed_objects=3, D_install_total_objects=7, D_installed_bytes=2_162_770_453)
    item = {'dataset':'coinmetrics-community','state':'waiting_original_owner', **values, 'source_path':'private'}
    row, = public_prepared_dispatch({'observed_at_epoch':now, 'rows':[item]}, now)['rows']
    assert all(row[key] == value for key, value in values.items())
    assert row['state'] == 'waiting_original_owner' and 'source_path' not in row


def test_completed_D_and_E_receipt_replaces_stale_six_of_seven_and_survives_next_queue(tmp_path):
    import json
    from stockagent.data_sync.archive_schedule import observe_prepared_dispatch
    now = stamp('2026-12-11T22:45:00')
    root = tmp_path/'migration/source-local-exact-repack'
    root.mkdir(parents=True)
    path = root/'prepared-install-queue-status.json'
    key = {'dataset':'coinmetrics-community','expected_manifest_sha256':'a'*64}
    done = {**key,'phase':'install_cleaned','completed_at_epoch':now-3,'D_install_total_objects':7,
            'D_installed_objects':7,'D_installed_bytes':8307415625,'E_removed_logical_bytes':8352741961}
    for entries in ([{**key,'state':'completed','D_installed_objects':6,'E_only_priority':True}], []):
        path.write_text(json.dumps({'contract':'stockagent.prepared_stream_install_queue.v1','observed_at_epoch':now,
                                    'entries':entries,'completed_E_first_installs':[done]}))
        public = public_prepared_dispatch(observe_prepared_dispatch(tmp_path, now), now)
        entry, = public['rows']
        assert entry['phase'] == 'install_cleaned' and entry['D_installed_objects'] == entry['D_install_total_objects'] == 7
        assert entry['E_removed_logical_bytes'] == 8352741961 and entry['E_reclaimed_bytes'] is None
        assert entry['D_install_batch_bytes'] == 0 and entry['completed_at_utc'] and not entry['E_only_priority']
