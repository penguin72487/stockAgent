import json

from stockagent.data_sync import frozen_sqlite_retirement as retirement, frozen_sqlite_status as status


def test_observed_D_allocations_are_idempotent_and_recovered_absences_stay_unknown(tmp_path):
    batch = [('objects/a',4096),('objects/multiple-links',0),('objects/absent-after-restart',None)]
    retirement.record_batch('a'*64,'private',batch,state=tmp_path)
    retirement.record_batch('a'*64,'private',batch,state=tmp_path)
    retirement.record_batch('a'*64,'private',[('objects/another',8192)],state=tmp_path)
    total=retirement.measured_totals(tmp_path)
    assert total['bytes']==12288 and total['unmeasured']==1
    assert total['first_at']>0


def test_fixed_reachability_waits_for_every_pair_before_observing_cold(tmp_path):
    assert retirement.reconcile(tmp_path/'absent-cold',state=tmp_path,roster={
        'example':{'manifest_sha256':'a'*64}}) is None
    assert not (tmp_path/'cohort-retirement.json').exists()


def test_public_frozen_cohort_only_exposes_known_datasets_and_observed_fields():
    members=[{'dataset':name,'state':'waiting','reason':'/internal/file','old_verified':True,
              'source':'/private/raw','retry_at_epoch':1e18} for name in status.LABELS]
    value={'contract':status.CONTRACT,'observed_at_epoch':1795015000,'members':members,'secret':'internal'}
    safe=status.public(value)
    assert safe['interval_seconds']==60 and 'private' not in json.dumps(safe)
    assert all(r['reason'] is None and r['retry_at_epoch'] is None for r in safe['members'])
    members[0]['state']='complete'
    assert status.public(value) is None
    members[0]['state']='waiting'; members[0]['dataset']='some-other-source'
    assert status.public(value) is None
