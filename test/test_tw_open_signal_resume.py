import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts.backfill_tw_day_trade_open_signals import (
    _config_source_proofs, _official_session_index, _panel_replay_identity, _require_checkpoint_sparse_adjoint_environment,
    _resume_summary, _sha256, _snapshot_sources,
)
from stockagent.data import partitioned_parquet, working_parquet


def test_counterfactual_preflight_requires_the_checkpoint_sparse_adjoint_environment(monkeypatch):
    experiment = SimpleNamespace(training=SimpleNamespace(model_name="financial_transformer",
        financial_transformer=SimpleNamespace(factorized_sparse_projection=True)))
    expected = {"version": "immutable_csr_direct_transpose_fp32_spmm_v1", "algorithm": 6}
    checkpoint = {"experiment_manifest": {"schema_version": 4,
        "contracts": {"model": {"model": {"factorized_sparse_adjoint_contract": expected}}}}}
    monkeypatch.delenv("STOCKAGENT_SPARSE_ADJOINT_BACKEND", raising=False)
    with pytest.raises(RuntimeError, match="environment mismatch before panel preparation"):
        _require_checkpoint_sparse_adjoint_environment(experiment, checkpoint)
    monkeypatch.setenv("STOCKAGENT_SPARSE_ADJOINT_BACKEND", "cusparse_csr_transpose")
    monkeypatch.setenv("STOCKAGENT_SPARSE_ADJOINT_ALGORITHM", "6")
    _require_checkpoint_sparse_adjoint_environment(experiment, checkpoint)
    monkeypatch.setenv("STOCKAGENT_SPARSE_ADJOINT_ALGORITHM", "0")
    with pytest.raises(RuntimeError, match="environment mismatch before panel preparation"):
        _require_checkpoint_sparse_adjoint_environment(experiment, checkpoint)


def test_resume_requires_exact_source_recipe_and_output_bytes(tmp_path):
    path = tmp_path / "summary.json"
    identity, provenance = {"checkpoint_sha256": "checkpoint"}, {"input_sha256": "csv"}
    assert _resume_summary(path, identity=identity, signal_id="id", provenance=provenance) is None
    weights = tmp_path / "target_weights.parquet"
    weights.write_bytes(b"complete-output")
    summary = {"signal_id": "id", "simulation_only": True, "production_order_possible": False,
               "counterfactual_signal_regeneration": True, "generated_at": "actual-clock",
               "counterfactual_open_provenance": provenance,
               "counterfactual_artifact_proofs": {"recipe_identity": identity,
                                                  "weights_sha256": _sha256(weights)}}
    path.write_text(json.dumps(summary))
    assert _resume_summary(path, identity=identity, signal_id="id", provenance=provenance) == summary
    for changed in ({"checkpoint_sha256": "different"}, {"checkpoint_sha256": "checkpoint", "extra": "different"}):
        with pytest.raises(ValueError, match="exact artifact proof"):
            _resume_summary(path, identity=changed, signal_id="id", provenance=provenance)
    weights.write_bytes(b"truncated")
    with pytest.raises(ValueError, match="exact artifact proof"):
        _resume_summary(path, identity=identity, signal_id="id", provenance=provenance)


def test_replay_source_copy_is_byte_identical_and_not_a_moving_producer(tmp_path):
    source = tmp_path / "live.parquet"
    source.write_bytes(b"accepted-generation")
    retained = _snapshot_sources(tmp_path / "snapshot", {"features": source})["features"]
    assert retained.read_bytes() == source.read_bytes()
    source.write_bytes(b"later-generation")
    assert retained.read_bytes() == b"accepted-generation"
    receipt = json.loads((tmp_path / "snapshot/source_snapshot_receipt.json").read_text())
    assert receipt["sources"]["features"]["sha256"] == _sha256(retained)
    assert receipt["source_publication_claim"] is False
    retained.write_bytes(b"corruption")
    source.write_bytes(b"accepted-generation")
    with pytest.raises(ValueError, match="retained replay source differs"):
        _snapshot_sources(tmp_path / "snapshot", {"features": source})


@pytest.mark.parametrize("working_reference", [False, True])
def test_replay_pins_native_generation_after_the_current_pointer_advances(tmp_path, monkeypatch, working_reference):
    from stockagent.data_sync import cache_capacity

    controls = tmp_path / "capacity-controls"
    controls.mkdir()
    monkeypatch.setattr(cache_capacity, "CONTROL_ROOT", controls)
    monkeypatch.setattr(cache_capacity, "_admit_backing_volume", lambda *_: {})
    legacy_day, initial_day, later_day = (date(2026, 11, day) for day in (13, 18, 19))
    def table(days):
        return pa.table({"date": pa.array(days, type=pa.date32())})

    source = tmp_path / "daily.parquet"
    if working_reference:
        pq.write_table(table([legacy_day]), source)
        publish = lambda data, generation: working_parquet.store_table(
            source, data, source_identity={"test_generation": generation})
    else:
        publish = lambda data, generation: partitioned_parquet.write_partitioned_table(
            data, source, source_identity={"test_generation": generation})

    publish(table([legacy_day, initial_day]), 1)
    capture = tmp_path / "capture"
    retained = _snapshot_sources(capture, {"ohlcv": source})["ohlcv"]
    receipt = json.loads((capture / "source_snapshot_receipt.json").read_text())
    assert receipt["sources"]["ohlcv"]["retention"] == "sealed_canonical_generation"
    assert set(capture.iterdir()) == {capture / "source_snapshot_receipt.json"}
    assert retained.name.startswith("generation_")
    assert partitioned_parquet.logical_origin(retained) == source
    assert _official_session_index(retained, retained) == (legacy_day, initial_day)

    publish(table([legacy_day, initial_day, later_day]), 2)
    assert _official_session_index(source, source) == (legacy_day, initial_day, later_day)
    assert _snapshot_sources(capture, {"ohlcv": source})["ohlcv"] == retained
    assert _official_session_index(retained, retained) == (legacy_day, initial_day)

    proof = receipt["sources"]["ohlcv"]
    proof["retained"] = str(Path(proof["retained"]).with_name("generation_" + "f" * 64 + ".json"))
    (capture / "source_snapshot_receipt.json").write_text(json.dumps(receipt))
    with pytest.raises((ValueError, FileNotFoundError)):
        _snapshot_sources(capture, {"ohlcv": source})


def test_pinned_source_keeps_corporate_action_receipt_in_the_panel_identity(tmp_path):
    from stockagent.config import DataConfig
    from stockagent.data.panel import _resolve_corporate_action_reference_paths
    from stockagent.live.signal_engine import _live_panel_cache_key

    features = tmp_path / "features"
    stocks = tmp_path / "stocks"
    stocks.mkdir()
    namespace = features / working_parquet.DIRECTORY / ("a" * 24)
    sealed = namespace / "daily.parquet.manifest.json.parts" / ("generation_" + "f" * 64 + ".json")
    sealed.parent.mkdir(parents=True)
    reference = tmp_path / "tw_corporate_action_reference.parquet"
    summary = reference.with_suffix(".summary.json")
    reference.write_bytes(b"reference")
    summary.write_text("original")
    paths = _resolve_corporate_action_reference_paths(sealed, include_rules=True)
    assert paths.parquet == reference and paths.summary == summary
    assert _resolve_corporate_action_reference_paths(sealed, include_rules=False) is None

    config = SimpleNamespace(data=DataConfig(parquet_root=str(stocks), benchmark_name="index"))
    def key():
        return _live_panel_cache_key(config, live_tail_rows=1, panel_kwargs={"external_feature_path": str(sealed)})

    before = key()
    summary.write_text("updated-and-longer")
    assert key() != before


def test_replay_rejects_inherited_config_changed_after_load(tmp_path):
    source = tmp_path / "base.yaml"
    source.write_text("training: original\n")
    info = source.stat()
    signatures = {source: (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)}
    assert _config_source_proofs(signatures)[str(source.resolve())] == _sha256(source)
    source.write_text("training: changed\n")
    with pytest.raises(RuntimeError, match="config source changed"):
        _config_source_proofs(signatures)


def test_replay_panel_identity_binds_prior_trade_and_masks():
    panel = SimpleNamespace(
        dates=np.array(["2026-01-02"], dtype="datetime64[D]"), symbols=["0050"],
        feature_names=["feature"], features=np.zeros((1, 1, 1), dtype=np.float32),
        daily_volumes=np.array([[1000.]]), alive_mask=np.array([[True]]),
    )
    before = _panel_replay_identity(panel)
    panel.daily_volumes[0, 0] = 0.
    assert _panel_replay_identity(panel) != before
    panel.daily_volumes[0, 0] = 1000.
    assert _panel_replay_identity(panel) == before
    panel.alive_mask[0, 0] = False
    assert _panel_replay_identity(panel) != before


@pytest.mark.parametrize("field,value", [("simulation_only", False), ("production_order_possible", True),
                                        ("counterfactual_signal_regeneration", False), ("signal_id", "other")])
def test_resume_rejects_changed_execution_claims(tmp_path, field, value):
    weights, path = tmp_path / "target_weights.parquet", tmp_path / "summary.json"
    weights.write_bytes(b"weights")
    identity, provenance = {"checkpoint_sha256": "a"}, {"input_sha256": "b"}
    summary = {"signal_id": "id", "simulation_only": True, "production_order_possible": False,
               "counterfactual_signal_regeneration": True, "counterfactual_open_provenance": provenance,
               "counterfactual_artifact_proofs": {"recipe_identity": identity, "weights_sha256": _sha256(weights)}}
    summary[field] = value
    path.write_text(json.dumps(summary))
    with pytest.raises(ValueError, match="exact artifact proof"):
        _resume_summary(path, identity=identity, signal_id="id", provenance=provenance)
