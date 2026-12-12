from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from scripts.publish_data_releases import _load_catalog, main
import scripts.publish_data_releases as publisher
from stockagent.data_sync.dataset_version_layout import (
    dataset_roots, inventory_version_layout, publication_version_options, source_root_entries, version_policy,
)
from stockagent.data_sync.desync_snapshots import SnapshotError


REPO = Path(__file__).resolve().parents[1]


@pytest.fixture
def layout_repo(tmp_path):
    """Use checked-in policy, never depend on a developer's private data lake."""
    root = tmp_path / "checkout"
    (root / "configs/data_sync").mkdir(parents=True)
    document = json.loads((REPO / "configs/columnar_storage.json").read_text())
    (root / "configs/columnar_storage.json").write_text(json.dumps(document))
    names = set(document["source_versioning"]["roots"])
    assert {path.name for path in REPO.glob("data_*") if path.is_dir()}.issubset(names)
    for name in names:
        (root / name).mkdir()
    catalog = json.loads((REPO / "configs/data_sync/packed_datasets.json").read_text())
    for entry in catalog["datasets"]:
        parts = Path(entry["source"]).parts
        index = next((i for i, part in enumerate(parts) if part in names), None)
        if index is not None:
            entry["source"] = str(Path(*parts[index:]))
    (root / "configs/data_sync/packed_datasets.json").write_text(json.dumps(catalog))
    return root


def test_every_existing_data_root_registered_with_its_existing_publication_owner(layout_repo):
    entries = _load_catalog(layout_repo / "configs/data_sync/packed_datasets.json")
    result = inventory_version_layout(layout_repo, entries)
    assert result["state"] == "accepted", result["errors"]
    assert result["root_count"] == len(version_policy(layout_repo)["roots"])
    assert all(row["publication_bindings"] for row in result["roots"])
    assert result["network_calls"] == result["source_payload_reads"] == result["source_payload_writes"] == 0
    assert result["legacy_deletions"] == 0


def test_source_catalog_has_only_explicit_v3_opt_in_without_enabling_private_publication(layout_repo):
    entries = _load_catalog(layout_repo / "configs/data_sync/packed_datasets.json", True)
    policy = version_policy(layout_repo)
    roots = set()
    for entry in entries:
        source = Path(entry["source"])
        source = source if source.is_absolute() else layout_repo / source
        names = dataset_roots(layout_repo, source, policy)
        roots.update(names)
        options = publication_version_options(layout_repo, entry, reader_contract="packed-v2-chunks")
        expected = ({"file_chunk_bytes": 8 * 1024**2} if names or "file_chunk_bytes" in entry else {})
        legacy = ({"file_chunk_bytes": entry["file_chunk_bytes"]} if "file_chunk_bytes" in entry else {})
        if entry.get('reader_contract') == 'packed-v3-content-alias':
            assert 'publication_family' not in entry and 'file_chunk_bytes' in entry
            expected['allow_content_alias_v3'] = legacy['allow_content_alias_v3'] = True
        assert options == expected
        assert publication_version_options(layout_repo, entry, reader_contract="packed-v1") == legacy
    assert roots == set(policy["roots"])
    private = {entry["dataset"]: entry["publish"] for entry in entries}
    assert all(private[name] is False for name in (
        "finlab-research", "finmind-free", "tej-research", "news-training-local", "news-fulltext-local"))


def test_actual_source_entries_are_enrolled_without_enrolling_artifact_families(layout_repo):
    entries = _load_catalog(layout_repo / "configs/data_sync/packed_datasets.json", True)
    for entry in entries:
        options = publication_version_options(layout_repo, entry, reader_contract=None)
        expected = ({"file_chunk_bytes": 8 * 1024**2} if "publication_family" not in entry else {})
        if entry.get('reader_contract') == 'packed-v3-content-alias':
            assert 'publication_family' not in entry and 'file_chunk_bytes' in entry
            expected['allow_content_alias_v3'] = True
        assert options == expected


@pytest.mark.parametrize('shared', [False, True])
def test_rollout_readback_distinguishes_policy_from_an_actual_committed_head(layout_repo, monkeypatch, shared):
    from types import SimpleNamespace
    import stockagent.data_sync.dataset_version_layout as layout
    entries = _load_catalog(layout_repo / "configs/data_sync/packed_datasets.json")
    before = inventory_version_layout(layout_repo, entries)
    row = next(item for item in before["roots"] if item["root"] == "data_finlab")
    assert row["rollout_state"] == "policy_enrolled_head_pending"
    assert row["configured_v2_publication_branches"] == ["finlab-research"]
    assert row["shared_v2_head_observed"] is False
    cold = layout_repo / "cold"
    from stockagent.data_sync.dataset_migration import private_history_root
    from stockagent.data_sync.packed_snapshots import initialize_packed_layout
    initialize_packed_layout(cold, node_id='fixture')
    next(entry for entry in entries if entry['dataset'] == 'finlab-research')['publish'] = shared
    head_root = cold if shared else private_history_root(cold, version_policy(layout_repo))
    (head_root / "heads" / "finlab-research").mkdir(parents=True)
    calls = []
    def resolve(root, dataset, *, require_objects):
        calls.append((root, dataset, require_objects))
        return SimpleNamespace(manifest={"snapshot_id": "fixture", "schema_version": 2,
            "archive": {"file_chunk_bytes": 8 * 1024**2}}, manifest_sha256="a" * 64)
    monkeypatch.setattr(layout, "resolve_latest_packed", resolve)
    after = inventory_version_layout(layout_repo, entries, sync_root=cold)
    row = next(item for item in after["roots"] if item["root"] == "data_finlab")
    assert calls == [(head_root, 'finlab-research', False)]
    assert row["rollout_state"] == ("shared_v2_head_observed" if shared else 'host_private_v2_head_observed')
    assert row["shared_v2_head_observed"] is shared
    assert row['private_v2_head_observed'] is not shared
    assert row['current_v2_head_observed'] is True
    assert row["publication_bindings"][0]["head"]["objects_verified"] is False
    assert row["publication_bindings"][0]["head"]['storage_scope'] == ('shared' if shared else 'host_private')
    assert row["publication_bindings"][0]["publish"] is shared
    assert row["native_workspace_migrated"] is False


def test_private_history_observation_never_initializes_or_accepts_a_shared_alias(layout_repo, monkeypatch):
    import stockagent.data_sync.dataset_version_layout as layout
    entries = _load_catalog(layout_repo / 'configs/data_sync/packed_datasets.json')
    cold = layout_repo / 'cold'
    (cold / 'heads/finlab-research').mkdir(parents=True)
    monkeypatch.setattr(layout, 'resolve_latest_packed', lambda *a, **kw: pytest.fail('wrong store consulted'))
    result = inventory_version_layout(layout_repo, entries, sync_root=cold)
    row = next(item for item in result['roots'] if item['root'] == 'data_finlab')
    assert row['rollout_state'] == 'policy_enrolled_head_pending'
    assert not row['current_v2_head_observed']
    assert not (cold / '.local-state/private-history').exists()
    assert result['source_payload_writes'] == result['legacy_deletions'] == 0


@pytest.mark.parametrize('invalid', ['permissions', 'marker', 'symlink', 'exclusion'])
def test_invalid_private_authority_cannot_look_like_verified_incremental_history(layout_repo, invalid):
    from stockagent.data_sync.dataset_migration import private_history_root
    from stockagent.data_sync.packed_snapshots import initialize_packed_layout
    entries = _load_catalog(layout_repo / 'configs/data_sync/packed_datasets.json')
    cold = layout_repo / 'cold'
    initialize_packed_layout(cold, node_id='fixture')
    private = private_history_root(cold, version_policy(layout_repo))
    if invalid == 'permissions':
        private.chmod(0o755)
    elif invalid == 'marker':
        (private / 'private-history.json').write_text('{}')
    elif invalid == 'symlink':
        private.rename(private.with_name('retained-private'))
        private.symlink_to(private.with_name('retained-private'), target_is_directory=True)
    else:
        (cold / '.stignore').write_text('')
    result = inventory_version_layout(layout_repo, entries, sync_root=cold)
    assert result['state'] == 'failed'
    assert result['errors'] == ['private history unreadable: SnapshotError']
    assert not any(item['private_v2_head_observed'] for item in result['roots'])
    assert result['source_payload_writes'] == result['legacy_deletions'] == 0


@pytest.mark.parametrize("accepted", [False, True])
def test_native_news_migration_requires_bound_complete_acceptance_receipt(layout_repo, accepted):
    root = layout_repo / "data_news"
    manifest = {"contract_version": 2, "storage_layout": "news_incremental_parts_v2", "state": "ready",
                "generation": "versions/fixed", "row_counts": {"articles": 7},
                "parts": [{"bytes": 23, "rows": 7}]}
    (root / "manifest.json").write_text(json.dumps(manifest))
    entries = _load_catalog(layout_repo / "configs/data_sync/packed_datasets.json")
    before = inventory_version_layout(layout_repo, entries)
    row = next(item for item in before["roots"] if item["root"] == "data_news")
    assert row["native_workspace_migrated"] is False
    assert row["rollout_state"] == "local_news_v2_acceptance_pending"
    proof = {"state": "verified", "generation": manifest["generation"], "row_counts": manifest["row_counts"],
             "parts_verified": 1, "bytes_verified": 23, "document_hashes_verified": True,
             "quality": {"state": "verified"}, "verified_at_utc": "2026-10-17T00:00:00Z",
             "manifest_content_sha256": hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()}
    if not accepted:
        proof["generation"] = "versions/another"
    (root / "verification.json").write_text(json.dumps(proof))
    result = inventory_version_layout(layout_repo, entries)
    row = next(item for item in result["roots"] if item["root"] == "data_news")
    assert row["native_workspace_migrated"] is accepted
    assert row["native_acceptance"]["payload_reverified_this_inventory"] is False
    assert row["rollout_state"] == ("local_news_v2_verified_receipt" if accepted else "local_news_v2_acceptance_pending")
    assert result["source_payload_reads"] == result["source_payload_writes"] == 0


@pytest.fixture
def news_layout_repo(tmp_path):
    """Isolate this news behavior from unrelated host data-root enrollments."""
    root = tmp_path / 'news-checkout'
    (root / 'configs').mkdir(parents=True)
    (root / 'data_news').mkdir()
    document = json.loads((REPO / 'configs/columnar_storage.json').read_text())
    roots = document['source_versioning']['roots']
    document['source_versioning']['roots'] = {'data_news': roots['data_news']}
    (root / 'configs/columnar_storage.json').write_text(json.dumps(document))
    return root


@pytest.mark.parametrize('pinned_valid', [True, False])
def test_news_acceptance_uses_the_committed_generations_proof(news_layout_repo, pinned_valid):
    root = news_layout_repo / 'data_news'
    manifest = {'contract_version': 2, 'storage_layout': 'news_incremental_parts_v2', 'state': 'ready',
                'generation': 'versions/committed', 'row_counts': {'articles': 7},
                'parts': [{'bytes': 23, 'rows': 7}]}
    (root / 'manifest.json').write_text(json.dumps(manifest))
    generation = root / manifest['generation']
    generation.mkdir(parents=True)
    valid = {'state': 'verified', 'generation': manifest['generation'], 'row_counts': manifest['row_counts'],
             'parts_verified': 1, 'bytes_verified': 23, 'document_hashes_verified': True,
             'quality': {'state': 'verified'}, 'verified_at_utc': '2026-10-17T00:00:00Z',
             'manifest_content_sha256': hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()}
    invalid = {**valid, 'generation': 'versions/uncommitted'}
    (generation / 'verification.json').write_text(json.dumps(valid if pinned_valid else invalid))
    (root / 'verification.json').write_text(json.dumps(invalid if pinned_valid else valid))
    entries = [{'dataset': 'news-training-local', 'source': 'data_news', 'publish': False}]
    result = inventory_version_layout(news_layout_repo, entries)
    row = next(item for item in result['roots'] if item['root'] == 'data_news')
    assert row['native_workspace_migrated'] is pinned_valid
    assert row['native_acceptance']['verification_source'] == 'generation'
    assert result['source_payload_reads'] == result['source_payload_writes'] == 0


def test_news_acceptance_fails_closed_on_generation_proof_path_escape(news_layout_repo):
    root = news_layout_repo / 'data_news'
    manifest = {'contract_version': 2, 'storage_layout': 'news_incremental_parts_v2', 'state': 'ready',
                'generation': '../outside', 'row_counts': {}, 'parts': []}
    (root / 'manifest.json').write_text(json.dumps(manifest))
    entries = [{'dataset': 'news-training-local', 'source': 'data_news', 'publish': False}]
    result = inventory_version_layout(news_layout_repo, entries)
    row = next(item for item in result['roots'] if item['root'] == 'data_news')
    assert row['native_workspace_migrated'] is False
    assert row['native_acceptance']['state'] == 'acceptance_pending'


@pytest.mark.parametrize('mode', ['legacy_root', 'missing', 'corrupt_generation', 'escaped_symlink'])
def test_news_acceptance_preserves_legacy_and_rejects_invalid_pinned_proofs(news_layout_repo, tmp_path, mode):
    root = news_layout_repo / 'data_news'
    manifest = {'contract_version': 2, 'storage_layout': 'news_incremental_parts_v2', 'state': 'ready',
                'generation': 'versions/committed', 'row_counts': {'articles': 7},
                'parts': [{'bytes': 23, 'rows': 7}]}
    (root / 'manifest.json').write_text(json.dumps(manifest))
    generation = root / manifest['generation']
    generation.mkdir(parents=True)
    proof = {'state': 'verified', 'generation': manifest['generation'], 'row_counts': manifest['row_counts'],
             'parts_verified': 1, 'bytes_verified': 23, 'document_hashes_verified': True,
             'quality': {'state': 'verified'}, 'verified_at_utc': '2026-10-17T00:00:00Z',
             'manifest_content_sha256': hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()}
    if mode != 'missing':
        (root / 'verification.json').write_text(json.dumps(proof))
    if mode == 'corrupt_generation':
        (generation / 'verification.json').write_text('{broken')
    elif mode == 'escaped_symlink':
        external = tmp_path / 'outside.json'
        external.write_text(json.dumps(proof))
        (generation / 'verification.json').symlink_to(external)
    entries = [{'dataset': 'news-training-local', 'source': 'data_news', 'publish': False}]
    result = inventory_version_layout(news_layout_repo, entries)
    row = next(item for item in result['roots'] if item['root'] == 'data_news')
    assert row['native_workspace_migrated'] is (mode == 'legacy_root')
    assert row['native_acceptance']['verification_source'] == (
        'legacy_root' if mode == 'legacy_root' else 'missing' if mode == 'missing' else 'invalid')


def test_news_acceptance_rechecks_the_current_pointer_after_reading_proof(news_layout_repo, monkeypatch):
    import stockagent.data_sync.dataset_version_layout as layout
    root = news_layout_repo / 'data_news'
    manifest = {'contract_version': 2, 'storage_layout': 'news_incremental_parts_v2', 'state': 'ready',
                'generation': 'versions/committed', 'row_counts': {'articles': 7},
                'parts': [{'bytes': 23, 'rows': 7}]}
    (root / 'manifest.json').write_text(json.dumps(manifest))
    generation = root / manifest['generation']
    generation.mkdir(parents=True)
    proof = {'state': 'verified', 'generation': manifest['generation'], 'row_counts': manifest['row_counts'],
             'parts_verified': 1, 'bytes_verified': 23, 'document_hashes_verified': True,
             'quality': {'state': 'verified'}, 'verified_at_utc': '2026-10-17T00:00:00Z',
             'manifest_content_sha256': hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()}
    (generation / 'verification.json').write_text(json.dumps(proof))
    original = layout._news_generation_verification
    def publish_another_version(root_path, pinned):
        value = original(root_path, pinned)
        (root_path / 'manifest.json').write_text(json.dumps({**manifest, 'generation': 'versions/new'}))
        return value
    monkeypatch.setattr(layout, '_news_generation_verification', publish_another_version)
    entries = [{'dataset': 'news-training-local', 'source': 'data_news', 'publish': False}]
    result = inventory_version_layout(news_layout_repo, entries)
    row = next(item for item in result['roots'] if item['root'] == 'data_news')
    assert row['native_workspace_migrated'] is False
    assert row['native_acceptance']['verification_error_type'] == 'manifest_changed_during_inventory'


def test_unknown_new_data_root_is_not_silently_left_out(tmp_path):
    (tmp_path / "configs").mkdir()
    document = json.loads((REPO / "configs/columnar_storage.json").read_text())
    document["source_versioning"]["roots"] = {}
    (tmp_path / "configs/columnar_storage.json").write_text(json.dumps(document))
    (tmp_path / "data_new_provider").mkdir()
    result = inventory_version_layout(tmp_path, [])
    assert result["state"] == "failed"
    assert result["errors"] == ["unregistered data root: data_new_provider"]


def test_metadata_inventory_never_reads_market_rows_or_recurses_sources(monkeypatch, layout_repo):
    entries = _load_catalog(layout_repo / "configs/data_sync/packed_datasets.json")
    monkeypatch.setattr(Path, "rglob", lambda *a, **kw: pytest.fail("unbounded source recursion"))
    result = inventory_version_layout(layout_repo, entries)
    assert result["state"] == "accepted"


@pytest.mark.parametrize("field,value", [("file_chunk_bytes", True), ("file_chunk_bytes", 0),
                                        ("legacy_payload_deletion", True),
                                        ("local_versioning_grants_replication", True)])
def test_unsafe_policy_rejected(tmp_path, field, value):
    (tmp_path / "configs").mkdir()
    document = json.loads((REPO / "configs/columnar_storage.json").read_text())
    document["source_versioning"][field] = value
    (tmp_path / "configs/columnar_storage.json").write_text(json.dumps(document))
    with pytest.raises(SnapshotError):
        version_policy(tmp_path)


def test_existing_publisher_can_read_back_all_root_layout_without_creating_versions(capsys, monkeypatch, layout_repo):
    monkeypatch.setattr(publisher, "REPO_ROOT", layout_repo)
    assert main(["layout", "data_finlab", "--catalog", str(layout_repo / "configs/data_sync/packed_datasets.json")]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["root_count"] == 1
    row = output["roots"][0]
    assert row["native_layout"] == "ordered_general_row_parts_and_retained_original_streams"
    assert row["native_workspace_migrated"] is False
    assert row["shared_v2_head_observed"] is False


def test_per_entry_chunk_format_requires_explicit_reader_enrollment(tmp_path):
    path = tmp_path / "catalog.json"
    entry = {"dataset": "one", "source": "data_finlab", "file_chunk_bytes": 8 * 1024**2}
    path.write_text(json.dumps({"schema_version": 1, "datasets": [entry]}))
    with pytest.raises(SnapshotError, match="packed-v2-chunks"):
        _load_catalog(path)
    entry["reader_contract"] = "packed-v2-chunks"
    path.write_text(json.dumps({"schema_version": 1, "datasets": [entry]}))
    assert _load_catalog(path)[0]["file_chunk_bytes"] == 8 * 1024**2
    entry["reader_contract"] = "packed-v3-content-alias"
    path.write_text(json.dumps({"schema_version": 1, "datasets": [entry]}))
    loaded = _load_catalog(path)[0]
    assert publication_version_options(tmp_path, loaded, reader_contract=None) == {
        "file_chunk_bytes": 8 * 1024**2, "allow_content_alias_v3": True}


def test_layout_reports_v3_head_without_claiming_v2_or_payload_verification(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import stockagent.data_sync.dataset_version_layout as layout
    policy = json.loads((REPO/'configs/columnar_storage.json').read_text())
    policy['source_versioning']['roots'] = {
        'data_one': {'native_layout': 'source_shards', 'target_grain': 'date'}}
    (tmp_path/'configs').mkdir()
    (tmp_path/'configs/columnar_storage.json').write_text(json.dumps(policy))
    (tmp_path/'data_one').mkdir()
    cold = tmp_path/'cold'
    (cold/'heads/one').mkdir(parents=True)
    monkeypatch.setattr(layout, 'resolve_latest_packed', lambda *_a, **_kw: SimpleNamespace(
        manifest={'snapshot_id': 'v3', 'schema_version': 3, 'archive': {'file_chunk_bytes': 8*1024**2}},
        manifest_sha256='a'*64))
    entry = {'dataset': 'one', 'source': 'data_one', 'role': 'source', 'publish': True,
             'reader_contract': 'packed-v3-content-alias', 'file_chunk_bytes': 8*1024**2}
    result = inventory_version_layout(tmp_path, [entry], sync_root=cold)
    row = result['roots'][0]
    assert row['rollout_state'] == 'shared_v3_head_observed' and row['current_v3_head_observed']
    assert not row['current_v2_head_observed'] and row['configured_v3_publication_branches'] == ['one']
    assert row['publication_bindings'][0]['head']['objects_verified'] is False


def test_source_rollout_filter_keeps_private_gates_and_excludes_artifact_families(layout_repo):
    entries = _load_catalog(layout_repo / "configs/data_sync/packed_datasets.json", True)
    selected = source_root_entries(layout_repo, entries)
    assert selected and len(selected) < len(entries)
    assert not any("publication_family" in item for item in selected)
    assert any(item["dataset"] == "finlab-research" and item["publish"] is False for item in selected)
    assert all(dataset_roots(layout_repo,
        Path(item["source"]) if Path(item["source"]).is_absolute() else layout_repo / item["source"],
        version_policy(layout_repo)) for item in selected)


@pytest.mark.parametrize("arguments", [
    ["status", "--source-roots-only"], ["layout", "--all-ready", "--source-roots-only"],
    ["publish", "one", "--source-roots-only"],
    ["publish", "one", "--all-ready", "--source-roots-only"],
])
def test_source_filter_refuses_ambiguous_scope_before_any_write(arguments, monkeypatch):
    monkeypatch.setattr(publisher, "initialize_packed_layout", lambda *a, **kw: pytest.fail("invalid scope wrote state"))
    assert main(arguments) == 2


def test_source_filter_is_applied_before_original_publication_owner(layout_repo, monkeypatch, capsys):
    catalog = layout_repo / "configs/data_sync/packed_datasets.json"
    entries = _load_catalog(catalog, True)
    expected = {item["dataset"] for item in source_root_entries(layout_repo, entries)}
    observed = []
    monkeypatch.setattr(publisher, "REPO_ROOT", layout_repo)
    def publish(entry, *_):
        observed.append(entry["dataset"])
        return {"dataset": entry["dataset"], "publish_ready": False}, None
    monkeypatch.setattr(publisher, "_publish_entry", publish)
    assert main(["publish", "--all-ready", "--source-roots-only", "--catalog", str(catalog),
                 "--sync-root", str(layout_repo / "cold"), "--node-id", "test-node"]) == 0
    assert set(observed) == expected
    assert len(json.loads(capsys.readouterr().out)["skipped"]) == len(expected)
