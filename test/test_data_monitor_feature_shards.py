from __future__ import annotations

from datetime import date
import hashlib
import json
from pathlib import Path

import pytest

from stockagent.live import data_monitor_feature_shards as shards
from stockagent.live import data_monitor_inventory as inventory
from stockagent.live.data_monitor_dashboard import build_data_monitor_feature_inventory
from stockagent.live.data_monitor_feature_pages import feature_page_projections


def _write(path: Path, *, values=(1.0, None)) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"date": [date(2026, 9, 30), date(2026, 10, 1)],
                            "close": list(values)}), path)


@pytest.fixture
def setup(tmp_path):
    first = tmp_path / "data_yahoo/us_stocks/A_features.parquet"
    second = tmp_path / "data_yahoo/crypto/B_features.parquet"
    _write(first)
    _write(second)
    status = {
        "generated_at_utc": "2026-10-02T12:00:00+00:00",
        "sources": [
            {"id": "yahoo:us_stocks", "title": "美股", "provider": "Yahoo", "market_category": "us_stock"},
            {"id": "yahoo:crypto", "title": "Crypto", "provider": "Yahoo", "market_category": "crypto"},
        ],
    }
    return tmp_path, first, second, status, tmp_path / "artifacts/live/data_monitor/feature_inventory.json"


def _snapshot(root):
    frame = inventory.InventorySnapshot(root)
    inventory.build_record_inventory(root, refresh=True, snapshot=frame)
    return frame


@pytest.mark.parametrize('change', ['nulls','type','schema','membership','removed','lineage_gap','noop'])
def test_source_events_preserve_full_factored_public_readback(setup,change):
    from stockagent.live.source_event_index import SourceObserver,SourceFrame,inventory_rules
    from stockagent.live.data_monitor_feature_projection import load_feature_projection
    import pyarrow as pa
    import pyarrow.parquet as pq
    root,first,second,status,output=setup
    with SourceObserver(root/'event-index.sqlite3',inventory_rules(root)) as observer:
        def observed():
            observer.barrier();source=SourceFrame(observer.database,epoch=observer.epoch)
            frame=inventory.InventorySnapshot(root,source_frame=source)
            inventory.build_record_inventory(root,refresh=True,snapshot=frame,capture_features=True)
            return frame
        before=observed()
        shards.publish_feature_shards(root,output,snapshot=before,monitor_status=status,factored=True)
        before.source_frame.close()
        if change=='lineage_gap':
            _write(first,values=(3.,4.));discarded=observed();discarded.source_frame.close()
            _write(first,values=(None,4.))
        elif change=='membership':_write(first.with_name('C_features.parquet'))
        elif change=='removed':first.unlink()
        elif change=='schema':pq.write_table(pa.table({'date':[date(2026,1,1)],'new_field':[2]}),first)
        elif change=='type':pq.write_table(pa.table({'date':[date(2026,1,1)],'close':[2]}),first)
        elif change=='nulls':_write(first,values=(None,None))
        current=observed()
        expected=build_data_monitor_feature_inventory(root,monitor_status=status,
            inventory=inventory.build_feature_inventory(root,snapshot=current))
        shards.publish_feature_shards(root,output,snapshot=current,monitor_status=status,factored=True)
        assert load_feature_projection(output).materialize()==expected
        current.source_frame.close()


@pytest.mark.parametrize("change", ["nulls", "type", "schema", "membership", "removed", "lineage_gap"])
@pytest.mark.parametrize('factored', [False, True])
def test_count_delta_preserves_complete_feature_rows_and_input_boundaries(setup, change, factored):
    import pyarrow as pa
    import pyarrow.parquet as pq

    root, first, _second, status, output = setup

    def observed():
        frame = inventory.InventorySnapshot(root)
        inventory.build_record_inventory(root, refresh=True, snapshot=frame, capture_features=True)
        return frame

    shards.publish_feature_shards(root, output, snapshot=observed(), monitor_status=status, factored=factored)
    if change == "lineage_gap":
        _write(first, values=(3., 4.))
        observed()  # The record owner advanced without publishing feature rows.
    if change == "membership":
        _write(first.with_name("C_features.parquet"))
    elif change == "removed":
        first.unlink()
    elif change == "schema":
        pq.write_table(pa.table({"date":[date(2026,9,30),date(2026,10,1)],
                                 "new_field":[None,2.]}), first)
    elif change == "type":
        pq.write_table(pa.table({"date":[date(2026,9,30),date(2026,10,1)],
                                 "close":[1,2]}), first)
    else:
        _write(first, values=(None, None))
    frame = observed()
    expected = build_data_monitor_feature_inventory(
        root, monitor_status=status, inventory=inventory.build_feature_inventory(root, snapshot=frame))
    result = shards.publish_feature_shards(root, output, snapshot=frame, monitor_status=status, factored=factored)
    if factored:
        from stockagent.live.data_monitor_feature_projection import load_feature_projection
        assert load_feature_projection(output).materialize() == expected
    else:
        assert json.loads(output.read_bytes()) == expected
    assert result.reuse_observation["count_delta_datasets"] == 1


def test_factored_invalid_new_member_and_label_change_do_not_rewrite_unchanged_facts(setup):
    from stockagent.live.data_monitor_feature_projection import load_feature_projection
    root, first, _, status, output = setup
    def publish():
        frame = inventory.InventorySnapshot(root)
        inventory.build_record_inventory(root,refresh=True,snapshot=frame,capture_features=True)
        expected = build_data_monitor_feature_inventory(root,monitor_status=status,
            inventory=inventory.build_feature_inventory(root,snapshot=frame))
        result = shards.publish_feature_shards(root,output,snapshot=frame,monitor_status=status,factored=True)
        assert load_feature_projection(output).materialize() == expected
        return result
    publish()
    first.with_name('invalid_features.parquet').write_bytes(b'invalid-footer')
    result = publish()
    assert result.reuse_observation['publication']['field_rows_written'] == 0
    assert 'yahoo:us_stocks' not in result.reuse_observation['math']
    assert all(row['non_null_count'] is None for row in load_feature_projection(output).materialize()['rows']
               if row['dataset_id'] == 'yahoo:us_stocks')
    status['sources'][0]['title'] = '新標籤'
    assert publish().reuse_observation['publication']['field_rows_written'] == 0


@pytest.mark.parametrize('second_change',[False,True])
def test_factored_outbox_survives_math_commit_before_sql_publication_failure(setup,monkeypatch,second_change):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from stockagent.live.data_monitor_feature_projection import FeatureProjectionStore,load_feature_projection
    root,first,_,status,output=setup
    def observe():
        frame=inventory.InventorySnapshot(root)
        inventory.build_record_inventory(root,refresh=True,snapshot=frame,capture_features=True)
        return frame
    def publish(frame):
        return shards.publish_feature_shards(root,output,snapshot=frame,monitor_status=status,factored=True)
    publish(observe());old=output.read_bytes()
    _write(first,values=(None,None))
    original=FeatureProjectionStore.publish
    def fail(*a,**kw):raise OSError('after durable math commit, before SQL publication')
    monkeypatch.setattr(FeatureProjectionStore,'publish',fail)
    with pytest.raises(OSError):publish(observe())
    assert output.read_bytes()==old
    if second_change:
        pq.write_table(pa.table({'date':[date(2026,9,30),date(2026,10,1)],'replacement':[1,None]}),first)
    frame=observe()
    expected=build_data_monitor_feature_inventory(root,monitor_status=status,
        inventory=inventory.build_feature_inventory(root,snapshot=frame))
    monkeypatch.setattr(FeatureProjectionStore,'publish',original)
    result=publish(frame)
    assert load_feature_projection(output).materialize()==expected
    assert result.reuse_observation['math']['yahoo:us_stocks']['projection_recovery'] is False


@pytest.mark.parametrize('factored',[False,True])
def test_footer_content_proof_is_independent_of_file_identity_root(setup,monkeypatch,factored):
    from stockagent.live.data_monitor_feature_projection import load_feature_projection
    root,_,_,status,output=setup
    info=dict(count=2,schema_id='s',non_null=[1],first=None,last=None,time_column=None)
    current=[inventory.FeatureDataset('yahoo:us_stocks',1,1,'f'*32,{'s':[info]},
                                      {'s':[['close','double']]},{'bounds_state':'unavailable'})]
    class Scan:
        def __init__(self,*a,**kw):pass
        def __iter__(self):return iter(current)
        def summary(self,**kw):
            return dict(datasets_total=1,datasets_with_schema=1,files_total=1,files_with_schema=1,
                source_observation_root='f'*32,source_observation_matches_cache=True,state='verified',basis='synthetic fixture')
    monkeypatch.setattr(inventory,'FeatureInventoryScan',Scan)
    def publish():
        frame=inventory.InventorySnapshot(root,payload={'feature_revision':'a'*32})
        shards.publish_feature_shards(root,output,snapshot=frame,monitor_status=status,factored=factored)
        return load_feature_projection(output).materialize() if factored else json.loads(output.read_bytes())
    assert publish()['rows'][0]['non_null_count']==1
    current[0]=inventory.FeatureDataset('yahoo:us_stocks',1,1,'f'*32,{'s':[{**info,'non_null':[2]}]},
                                       current[0].schemas,current[0].dataset_info)
    assert publish()['rows'][0]['non_null_count']==2


def test_count_row_decoder_preserves_python_integer_range():
    value = 2**90
    body = json.dumps({"dataset_id":"owner", "field":"close", "non_null_known_files":1,
                       "verified_partial_non_null":value, "ignored_label":"kept in public output"}).encode()
    assert list(shards._count_rows(body)) == [("owner", "close", 1, value)]


def test_count_delta_owner_reassignment_uses_owner_block_multisets(setup, monkeypatch):
    root, first, _second, status, output=setup
    frame=inventory.InventorySnapshot(root)
    inventory.build_record_inventory(root,refresh=True,snapshot=frame,capture_features=True)
    shards.publish_feature_shards(root,output,snapshot=frame,monitor_status=status)
    selected=inventory._selected_files(root)
    selected['yahoo:us_stocks']=[]
    selected['yahoo:crypto']=sorted([*selected['yahoo:crypto'],first])
    monkeypatch.setattr(inventory,'_selected_files',lambda _:selected)
    changed=inventory.InventorySnapshot(root)
    inventory.build_record_inventory(root,refresh=True,snapshot=changed,capture_features=True)
    result=_publish(root,output,status,changed)
    assert result.reuse_observation['count_delta_datasets']==2
    expected = build_data_monitor_feature_inventory(
        root, monitor_status=status, inventory=inventory.build_feature_inventory(root, snapshot=changed))
    assert json.loads(output.read_bytes()) == expected


def test_reused_frame_releases_prior_observation_on_unchanged_fast_path(setup):
    root, _first, _second, status, output=setup
    frame=inventory.InventorySnapshot(root)
    inventory.build_record_inventory(root,refresh=True,snapshot=frame,capture_features=True)
    shards.publish_feature_shards(root,output,snapshot=frame,monitor_status=status)
    inventory.build_record_inventory(root,refresh=True,snapshot=frame,capture_features=True)
    assert frame.payload is None and frame.verified_features is None
    _publish(root,output,status,frame)


def test_unchanged_generation_rechecks_all_sources_without_decoding_footer_cache(setup, monkeypatch):
    root, first, second, status, output = setup
    initial = _snapshot(root)
    shards.publish_feature_shards(root, output, snapshot=initial, monitor_status=status)
    expected = json.loads(output.read_bytes())
    warm = _snapshot(root)
    assert warm.payload is None and warm.unchanged_selection is not None
    calls = []
    stat = Path.stat
    def checked(path, *args, **kwargs):
        if path in (first, second):
            calls.append(path)
        return stat(path, *args, **kwargs)
    def forbidden(*args, **kwargs):
        raise AssertionError('unchanged generation must avoid complete footer materialization')
    monkeypatch.setattr(Path, 'stat', checked)
    monkeypatch.setattr(inventory, 'FeatureInventoryScan', forbidden)
    result = shards.publish_feature_shards(root, output, snapshot=warm, monitor_status=status)
    assert result.rebuilt_datasets == 0 and result.reused_datasets == len(warm.selected)
    assert first in calls and second in calls
    assert result.timing_ms['unchanged_generation_proof'] == 1.
    actual = json.loads(output.read_bytes())
    assert actual == expected


@pytest.mark.parametrize('mutation', ['source', 'generation', 'labels', 'proof', 'summary', 'object'])
def test_unchanged_generation_proof_falls_back_on_every_input_boundary(setup, monkeypatch, mutation):
    root, first, _second, status, output = setup
    shards.publish_feature_shards(root, output, snapshot=_snapshot(root), monitor_status=status)
    warm = _snapshot(root)
    assert warm.unchanged_selection is not None
    store = shards.ProjectionStore(output)
    if mutation == 'source':
        _write(first, values=(9., 10.))
    elif mutation == 'generation':
        path = root/'artifacts/live/data_monitor/record_inventory_cache.json'
        path.write_bytes(path.read_bytes())
    elif mutation == 'labels':
        status['sources'][0]['title'] = 'New source title'
    elif mutation == 'proof':
        warm.unchanged_selection['fingerprint'] = '0'*32
    elif mutation == 'summary':
        manifest = store.manifest()
        manifest['verified_summary']['files_total'] += 1
        store.commit(manifest)
    else:
        item = next(item for item in store.manifest()['datasets'].values() if item['fields'])
        (store.objects/(item['sha256']+'.rows')).write_bytes(b'corrupt')
    original = inventory.FeatureInventoryScan
    calls = []
    def full(*args, **kwargs):
        calls.append(True)
        return original(*args, **kwargs)
    monkeypatch.setattr(inventory, 'FeatureInventoryScan', full)
    shards.publish_feature_shards(root, output, snapshot=warm, monitor_status=status)
    assert calls, mutation


@pytest.mark.parametrize("prefer_shards", [True, False])
def test_publisher_retains_prior_json_and_receipts_when_source_revision_moves(setup, prefer_shards):
    from scripts import snapshot_data_refresh_services as producer

    root, first, _second, status, output = setup
    before = _snapshot(root)
    producer.publish_feature_inventory_snapshot(
        root, output, snapshot=before, public_status=status,
        feature_revision=before.payload["feature_revision"], source_metadata_sha256="a" * 64,
        expected_source_observation_root=before.payload["source_observation_root"],
        prefer_shards=prefer_shards,
    )
    files = [output, producer._feature_reuse_receipt_path(output), producer._feature_source_pages_path(output)]
    saved = {path: path.read_bytes() for path in files}
    stale = _snapshot(root)
    stale_payload = stale.payload or json.loads((root / "artifacts/live/data_monitor/record_inventory_cache.json").read_text())
    expected_root = stale_payload["source_observation_root"]
    _write(first, values=(3.0, 4.0))
    with pytest.raises(inventory.SourceRevisionChanged, match="source identities changed"):
        producer.publish_feature_inventory_snapshot(
            root, output, snapshot=stale, public_status=status,
            feature_revision=stale_payload["feature_revision"], source_metadata_sha256="a" * 64,
            expected_source_observation_root=expected_root, prefer_shards=prefer_shards,
        )
    assert {path: path.read_bytes() for path in files} == saved
    fresh = _snapshot(root)
    root_after = fresh.payload["source_observation_root"]
    result = producer.publish_feature_inventory_snapshot(
        root, output, snapshot=fresh, public_status=status,
        feature_revision=fresh.payload["feature_revision"], source_metadata_sha256="a" * 64,
        expected_source_observation_root=root_after, prefer_shards=prefer_shards,
    )
    assert result["source_observation_root"] == root_after != expected_root
    assert json.loads(producer._feature_reuse_receipt_path(output).read_text())["source_observation_root"] == root_after


def test_projection_requires_fresh_footers_even_if_observed_roots_match():
    with pytest.raises(inventory.SourceRevisionChanged):
        inventory.require_coherent_feature_source(
            {"source_observation_root": "same", "source_observation_matches_cache": False}, "same"
        )


@pytest.mark.parametrize("prefer_shards", [True, False])
def test_captured_features_keep_their_verified_generation_during_public_work(setup, prefer_shards):
    from scripts import snapshot_data_refresh_services as producer

    root, first, _, status, output = setup
    frame = inventory.InventorySnapshot(root)
    record = inventory.build_record_inventory(root, refresh=True, snapshot=frame, capture_features=True)
    assert frame.verified_features is not None
    verified_at = frame.verified_features.verified_at_utc
    expected = inventory.build_feature_inventory(root, snapshot=frame)
    # Same event ordering as a source update while tick/bar/public work runs.
    # The already verified finite observation keeps its actual source root and
    # clock, rather than claiming the subsequently written values are current.
    _write(first, values=(None, None))
    result = producer.publish_feature_inventory_snapshot(
        root, output, snapshot=frame, public_status=status,
        feature_revision=record["feature_revision"], source_metadata_sha256="a" * 64,
        expected_source_observation_root=record["source_observation_root"], prefer_shards=prefer_shards,
    )
    assert result["source_observation_root"] == expected["source_observation_root"]
    assert result["source_verified_at_utc"] == verified_at
    assert json.loads(output.read_bytes()) == build_data_monitor_feature_inventory(
        root, monitor_status=status, inventory=expected,
    )
    receipt = json.loads(producer._feature_reuse_receipt_path(output).read_bytes())
    assert receipt["source_verified_at_utc"] == verified_at
    assert frame.payload is frame.verified_features is None
    fresh = _snapshot(root)
    assert inventory.build_feature_inventory(root, snapshot=fresh)["source_observation_root"] != result["source_observation_root"]


def test_capture_reconciles_a_tail_that_changes_before_record_aggregation(setup, monkeypatch):
    root, first, _, _, _ = setup
    original = inventory._aggregate
    changed = False
    def moving(paths, cache, **options):
        nonlocal changed
        if first in paths and not changed:
            _write(first, values=(None, 4.0))
            changed = True
        return original(paths, cache, **options)
    monkeypatch.setattr(inventory, "_aggregate", moving)
    frame = inventory.InventorySnapshot(root)
    result = inventory.build_record_inventory(root, refresh=True, snapshot=frame, capture_features=True)
    assert changed and result["source_observation_matches_cache"] is True
    assert frame.verified_features is not None
    fields = inventory.build_feature_inventory(root, snapshot=frame)
    inventory.require_coherent_feature_source(fields, result["source_observation_root"])
    assert next(row for row in fields["rows"] if row["dataset_id"] == "yahoo:us_stocks" and row["field"] == "close")["non_null_count"] == 1


def test_capture_shares_record_observation_even_if_source_changes_after_aggregation(setup, monkeypatch):
    root, first, _, _, _ = setup
    original = inventory._aggregate
    def moving(paths, cache, **options):
        result=original(paths,cache,**options)
        if first in paths:
            _write(first, values=(3., 4.))
        return result
    monkeypatch.setattr(inventory, "_aggregate", moving)
    frame = inventory.InventorySnapshot(root)
    result = inventory.build_record_inventory(root, refresh=True, snapshot=frame, capture_features=True)
    assert result["source_observation_matches_cache"] is True
    assert frame.verified_features is not None
    raw = inventory.build_feature_inventory(root, snapshot=frame)
    inventory.require_coherent_feature_source(raw, result['source_observation_root'])
    close=next(row for row in raw['rows'] if row['dataset_id']=='yahoo:us_stocks' and row['field']=='close')
    assert close['non_null_count']==1  # The actual observed generation, not the later replacement.
    monkeypatch.setattr(inventory,'_aggregate',original)
    fresh=inventory.build_feature_inventory(root,snapshot=_snapshot(root))
    assert fresh['source_observation_root']!=raw['source_observation_root']
    assert next(row for row in fresh['rows'] if row['dataset_id']=='yahoo:us_stocks' and row['field']=='close')['non_null_count']==2


def test_captured_record_never_starts_a_second_feature_identity_scan(setup,monkeypatch):
    root,_,_,_,_=setup
    monkeypatch.setattr(inventory,'_scan_feature_dataset',lambda *a,**k:pytest.fail('duplicate identity scan'))
    frame=inventory.InventorySnapshot(root)
    inventory.build_record_inventory(root,refresh=True,snapshot=frame,capture_features=True)
    assert frame.verified_features is not None


def test_captured_features_cannot_bind_to_a_replaced_frame(setup):
    root, _, _, _, _ = setup
    frame = inventory.InventorySnapshot(root)
    inventory.build_record_inventory(root, refresh=True, snapshot=frame, capture_features=True)
    frame.payload = dict(frame.payload)
    with pytest.raises(inventory.SourceRevisionChanged, match="frame no longer matches"):
        inventory.build_feature_inventory(root, snapshot=frame)


def test_capture_does_not_publish_unrefreshed_tail_as_current(setup):
    root, first, _, _, _ = setup
    _snapshot(root)
    _write(first, values=(None, 3.0))
    frame = inventory.InventorySnapshot(root)
    result = inventory.build_record_inventory(root, refresh=True, snapshot=frame,
                                               capture_features=True, max_refresh_files=0)
    assert result["source_observation_matches_cache"] is False
    assert frame.verified_features is None


def test_capture_cannot_reconcile_an_alias_after_an_owner_consumed_its_footer(setup, monkeypatch):
    root, first, _, _, _ = setup
    selected = inventory._selected_files(root)
    selected["alias"] = [first]
    monkeypatch.setattr(inventory, "_selected_files", lambda _root: selected)
    original = inventory._aggregate
    def moving(paths, cache, **options):
        if options["dataset"] == "alias":
            _write(first, values=(None, 4.0))
        return original(paths, cache, **options)
    monkeypatch.setattr(inventory, "_aggregate", moving)
    frame = inventory.InventorySnapshot(root)
    result = inventory.build_record_inventory(root, refresh=True, snapshot=frame, capture_features=True)
    assert result["source_observation_matches_cache"] is False
    assert frame.verified_features is None
    assert frame.payload["files"][str(first)]["stats"]["non_null"][1] == 1
    assert result["datasets"]["alias"]["files_inspected"] == 0


def _publish(root, output, status, frame=None, **kwargs):
    frame = frame or _snapshot(root)
    result = shards.publish_feature_shards(root, output, snapshot=frame, monitor_status=status, **kwargs)
    full = build_data_monitor_feature_inventory(
        root, monitor_status=status,
        inventory=inventory.build_feature_inventory(root, snapshot=frame),
    )
    assert output.read_bytes() == shards._encode(full) + b"\n"
    assert (result.preview, result.source_pages) == feature_page_projections(full)
    assert result.fields == len(full["rows"])
    assert result.source_observation_root == inventory.build_feature_inventory(root, snapshot=frame)["source_observation_root"]
    return result


def test_cold_exact_public_bytes_and_warm_reuse(setup, monkeypatch):
    root, _, _, status, output = setup
    cold = _publish(root, output, status)
    assert cold.reused_datasets == 0
    frame = _snapshot(root)
    assert frame.changed_dataset_ids == frozenset()
    calls = []
    original = inventory.FeatureDataset.rows

    def tracked(self, **kwargs):
        calls.append(self.dataset_id)
        return original(self, **kwargs)

    monkeypatch.setattr(inventory.FeatureDataset, "rows", tracked)
    warm = shards.publish_feature_shards(root, output, snapshot=frame, monitor_status=status)
    assert warm.rebuilt_datasets == 0
    assert warm.reused_datasets == cold.rebuilt_datasets
    assert calls == []  # verification still happened; only reductions are skipped


def test_changed_owner_only_and_labels_invalidate_locally(setup):
    root, first, second, status, output = setup
    _publish(root, output, status)
    _write(second, values=(2.0, 3.0))
    frame = _snapshot(root)
    assert frame.changed_dataset_ids == frozenset({"yahoo:crypto"})
    assert all(isinstance(pair, list) for schema in frame.payload["schemas"].values() for pair in schema)
    changed = _publish(root, output, status, frame)
    assert changed.rebuilt_datasets == 1
    assert changed.reused_datasets > 0
    status["sources"][0]["title"] = "新標籤"
    labels = _publish(root, output, status)
    assert labels.rebuilt_datasets == 1
    assert first.exists()


def test_source_disappears_and_recovers_without_cache_revision_change(setup):
    root, first, _, status, output = setup
    _publish(root, output, status)
    frame = _snapshot(root)
    hidden = first.with_suffix(".hidden")
    first.rename(hidden)
    try:
        partial = _publish(root, output, status, frame)
        assert partial.rebuilt_datasets == 1
        assert json.loads(output.read_bytes())["summary"]["state"] == "partial"
    finally:
        hidden.rename(first)
    recovered = _publish(root, output, status)
    assert recovered.rebuilt_datasets == 1
    assert json.loads(output.read_bytes())["summary"]["state"] == "complete"


@pytest.mark.parametrize("change", ["base", "unknown_delta", "abi", "corrupt_manifest"])
def test_generation_changes_reuse_only_freshly_proven_owner_roots(setup, monkeypatch, change):
    root, _, _, status, output = setup
    cold = _publish(root, output, status)
    frame = _snapshot(root)
    if change == "base":
        frame.previous_cache_signature = [0, 0, 0, 0, 0]
    elif change == "unknown_delta":
        frame.changed_dataset_ids = None
    elif change == "abi":
        monkeypatch.setattr(shards, "projection_abi", lambda: "new-abi")
    else:
        store = shards.ProjectionStore(output)
        (store.root / "current.json").write_bytes(b"{torn")
    result = _publish(root, output, status, frame)
    if change == 'abi':
        assert result.reused_datasets == 0
        assert result.rebuilt_datasets == cold.rebuilt_datasets
        assert all(item['block_terms_decoded'] == 0 for item in result.reuse_observation['math'].values())
    else:
        assert result.rebuilt_datasets == 0
        assert result.reused_datasets == cold.rebuilt_datasets


def test_bad_object_repairs_only_affected_owner(setup):
    root, _, _, status, output = setup
    _publish(root, output, status)
    old = output.read_bytes()
    store = shards.ProjectionStore(output)
    owner = store.manifest()["datasets"]["yahoo:crypto"]
    (store.objects / f"{owner['sha256']}.rows").write_bytes(b"torn")
    result = _publish(root, output, status)
    assert result.rebuilt_datasets == 1
    assert result.reused_datasets > 0
    assert result.reuse_observation['repaired_owners'] == ['yahoo:crypto']
    assert "object_recovery_total" in result.timing_ms
    assert output.read_bytes() == old
    assert not list(output.parent.glob("*.shards.*.tmp"))


def test_interrupted_atomic_publication_keeps_previous_json(setup, monkeypatch):
    root, _, second, status, output = setup
    _publish(root, output, status)
    old = output.read_bytes()
    _write(second, values=(2.0, 3.0))

    def interrupted(*args, **kwargs):
        raise OSError("injected before atomic rename")

    monkeypatch.setattr(shards, "durable_replace", interrupted)
    with pytest.raises(OSError, match="injected"):
        shards.publish_feature_shards(root, output, snapshot=_snapshot(root), monitor_status=status)
    assert output.read_bytes() == old
    assert not list(output.parent.glob(".*.shards.*.tmp"))


def test_cache_moves_between_quick_frame_and_decode_cannot_reuse_empty_delta(setup):
    root, _, second, status, output = setup
    _publish(root, output, status)
    old_frame = _snapshot(root)
    assert old_frame.payload is None
    _write(second, values=(2.0, 3.0))
    _snapshot(root)
    result = _publish(root, output, status, old_frame)
    assert result.rebuilt_datasets == 1
    assert result.reuse_observation['math']['yahoo:crypto']['changed_block_keys'] > 0
    assert old_frame.changed_dataset_ids is None


def test_native_integer_reductions_are_not_float_or_uint_overflow():
    count = 2**63 + 13
    owner = inventory.FeatureDataset(
        "dataset:large", 2, 2, "0" * 32,
        {"schema": [{"count": count, "non_null": [count]}, {"count": count, "non_null": [count]}]},
        {"schema": [["x", "uint64"]]}, {},
    )
    row = owner.rows()[0]
    assert type(row["non_null_count"]) is int
    assert row["non_null_count"] == row["rows_with_field"] == count * 2


@pytest.mark.parametrize("prefer_shards", [True, False])
def test_shared_producer_publishes_trusted_receipt_and_complete_pages(setup, monkeypatch, prefer_shards):
    from scripts import snapshot_data_refresh_services as producer
    from stockagent.live.data_monitor_feature_receipt import trusted_feature_snapshot
    from stockagent.live.data_monitor_dashboard import feature_source_metadata_sha256

    root, _, _, status, output = setup
    frame = _snapshot(root)
    expected = build_data_monitor_feature_inventory(
        root, monitor_status=status, inventory=inventory.build_feature_inventory(root, snapshot=frame),
    )
    monkeypatch.setattr(producer, "REPO_ROOT", root)
    result = producer.publish_feature_inventory_snapshot(
        root, output, snapshot=frame, public_status=status,
        feature_revision=frame.payload["feature_revision"],
        source_metadata_sha256=feature_source_metadata_sha256(status, frame.payload["datasets"]),
        prefer_shards=prefer_shards,
    )
    assert json.loads(output.read_bytes()) == expected
    assert trusted_feature_snapshot(output, source_stat=output.stat(), body=output.read_bytes())
    assert result["projection_cache"]["state"] == ("published" if prefer_shards else "full_build")
    assert frame.payload is None and frame.selected is None


def test_shared_producer_never_automatically_runs_full_fallback(setup, monkeypatch):
    from scripts import snapshot_data_refresh_services as producer
    from stockagent.live.data_monitor_dashboard import feature_source_metadata_sha256

    root, _, _, status, output = setup
    frame = _snapshot(root)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(b'previous-public-generation\n')

    def unavailable(*args, **kwargs):
        raise OSError("injected cache unavailable")

    monkeypatch.setattr(shards, "publish_feature_shards", unavailable)
    monkeypatch.setattr(producer, 'build_feature_inventory', lambda *a, **k: pytest.fail('automatic full fallback'))
    with pytest.raises(shards.FeatureProjectionUnavailable, match='OSError'):
        producer.publish_feature_inventory_snapshot(
            root, output, snapshot=frame, public_status=status,
            feature_revision=frame.payload["feature_revision"],
            source_metadata_sha256=feature_source_metadata_sha256(status, frame.payload["datasets"]),
        )
    assert output.read_bytes() == b'previous-public-generation\n'


def test_complete_source_and_receipt_publication_share_lock(setup, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    import threading
    from scripts import snapshot_data_refresh_services as producer

    root, _, _, status, output = setup
    entered = threading.Event()
    second_started = threading.Event()
    release = threading.Event()
    active = 0
    maximum = 0
    calls = 0

    def publisher(*args, **kwargs):
        nonlocal active, maximum, calls
        active += 1
        maximum = max(maximum, active)
        calls += 1
        entered.set()
        assert release.wait(3)
        active -= 1
        return {"fields": 4}

    def invoke(second=False):
        if second:
            second_started.set()
        return producer.publish_feature_inventory_snapshot(
            root, output, snapshot=inventory.InventorySnapshot(root),
            public_status=status, feature_revision=None, source_metadata_sha256="test",
        )

    monkeypatch.setattr(producer, "_publish_feature_inventory_snapshot", publisher)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(invoke)
        assert entered.wait(3)
        second = pool.submit(invoke, True)
        assert second_started.wait(3)
        assert not second.done()
        release.set()
        assert first.result(timeout=3) == second.result(timeout=3) == {"fields": 4}
    assert calls == 2 and maximum == 1


def test_publication_lock_refuses_symlink_without_overwriting_target(setup):
    from scripts import snapshot_data_refresh_services as producer

    root, _, _, status, output = setup
    output.parent.mkdir(parents=True, exist_ok=True)
    target = root / "protected-source.txt"
    target.write_bytes(b"unique source")
    output.with_name(f".{output.name}.publication.lock").symlink_to(target)
    with pytest.raises(OSError):
        producer.publish_feature_inventory_snapshot(
            root, output, snapshot=inventory.InventorySnapshot(root),
            public_status=status, feature_revision=None, source_metadata_sha256="test",
        )
    assert target.read_bytes() == b"unique source"


def test_capacity_failure_keeps_public_source_and_does_not_grow_unbounded(setup):
    root, _, _, status, output = setup
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(b"original public source")
    with pytest.raises(ValueError, match="capacity exhausted"):
        shards.publish_feature_shards(root, output, snapshot=_snapshot(root), monitor_status=status, max_cache_bytes=64)
    assert output.read_bytes() == b"original public source"
    store = shards.ProjectionStore(output)
    assert sum(path.stat().st_size for path in store.objects.iterdir()) <= 64


def test_object_eviction_scope_keeps_unknown_shared_and_tampered_bytes(setup):
    root, _, _, status, output = setup
    _publish(root, output, status)
    store = shards.ProjectionStore(output)
    orphan = b"generated orphan"
    digest = hashlib.sha256(orphan).hexdigest()
    safe = store.objects / f"{digest}.rows"
    safe.write_bytes(orphan)
    unknown = store.objects / "do-not-delete.parquet"
    unknown.write_bytes(b"unique source")
    corrupt = store.objects / f"{'a' * 64}.rows"
    corrupt.write_bytes(b"unmatched content")
    shared = store.objects / f"{hashlib.sha256(b'shared').hexdigest()}.rows"
    shared.write_bytes(b"shared")
    (root / "shared-reference").hardlink_to(shared)
    with store.locked():
        store.prune()
    assert not safe.exists()
    assert unknown.exists() and corrupt.exists() and shared.exists()


def test_incomplete_scan_is_not_publishable_and_single_use(setup):
    root, _, _, _, _ = setup
    scan = inventory.FeatureInventoryScan(root, snapshot=_snapshot(root))
    iterator = iter(scan)
    next(iterator)
    with pytest.raises(ValueError, match="incomplete"):
        scan.summary(datasets_with_schema=0)
    with pytest.raises(ValueError, match="single-use"):
        next(iter(scan))
