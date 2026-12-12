from copy import deepcopy
from datetime import date
import hashlib
import json
import shutil

import pytest

from scripts import switch_tw_day_trade_strategy as switch
from stockagent.live.day_trade_addition import CONTRACT


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def accepted_mirror(tmp_path):
    live, output = tmp_path / "live", tmp_path / "model-scoped-output"
    market, day, signal_id = "target", "2026-01-02", "target-counterfactual-2026-01-02"
    directory = tmp_path / "staging" / f"{day}T09:00:00+08:00" / signal_id
    source = directory / "summary.json"
    weights = directory / "target_weights.parquet"
    write(source, {"market": market, "signal_id": signal_id, "checkpoint_fingerprint": "exact"})
    weights.write_bytes(b"accepted-weights")
    mirror = output / source.parent.parent.name / signal_id
    mirror.mkdir(parents=True)
    shutil.copy2(source, mirror / source.name)
    shutil.copy2(weights, mirror / weights.name)
    component = live / "addition_evidence/new_mode"
    row = {"market": market, "signal_id": signal_id, "summary_path": str(source), "summary_sha256": sha(source),
        "weights_path": str(weights), "weights_sha256": sha(weights)}
    write(component / "rebuild_receipt.json", {"sessions": [{"session_date": day, "modes": [row]}],
        "replay_contract": {"entry": switch.REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
                            "order_price_contract_version": switch.TW_ORDER_PRICE_CONTRACT_VERSION}})
    write(live / "rebuild_receipt.json", {"contract": CONTRACT, "added_market": market,
        "new_mode_component": str(component.relative_to(live))})
    write(live / "state.json", {"modes": {market: {"initial_capital_twd": 2_000_000.}}})
    promotion = {"acceptance": {"session_dates": [day], "minute_curve_validation": {"validated_rows": 540},
        "new_component_acceptance": {"rebuild_receipt_sha256": sha(component / "rebuild_receipt.json"),
            "signal_ledger_validation": {"provisional_signal_lineage": {"source_hashes": {
                str(source): sha(source), str(weights): sha(weights)}}}}}}
    write(live / "promotion_receipt.json", promotion)
    arguments = dict(live_dir=live, market=market, live_output=output, checkpoint_fingerprint="exact",
        initial_capital_twd=2_000_000., start_date=date.fromisoformat(day), end_date=date.fromisoformat(day),
        session_count=1, expected_minute_rows=540)
    return arguments, source, weights, mirror, component, promotion


def test_accepted_staging_and_canonical_copy_are_bound_by_both_hashes(accepted_mirror):
    arguments, _source, _weights, _mirror, component, _promotion = accepted_mirror
    before = (component / "rebuild_receipt.json").read_bytes()
    result = switch._current_deployment_evidence(**arguments)
    assert result["matches"] is True
    assert result["target_signal_summaries"] == result["target_signal_mirrors_verified"] == 1
    assert result["target_checkpoint_fingerprints"] == ["exact"]
    assert (component / "rebuild_receipt.json").read_bytes() == before


@pytest.mark.parametrize("mutation", ["mirror_summary", "mirror_weights", "source_summary", "source_pin",
                                    "component", "redirect", "missing_mirror"])
def test_similar_names_or_fingerprint_cannot_substitute_for_accepted_bytes(accepted_mirror, mutation):
    arguments, source, weights, mirror, component, promotion = accepted_mirror
    if mutation == "mirror_summary":
        write(mirror / source.name, {"checkpoint_fingerprint": "exact", "tampered": True})
    elif mutation == "mirror_weights":
        (mirror / weights.name).write_bytes(b"different-weights")
    elif mutation == "source_summary":
        write(source, {"checkpoint_fingerprint": "exact", "changed-after-acceptance": True})
    elif mutation == "source_pin":
        altered = deepcopy(promotion)
        altered["acceptance"]["new_component_acceptance"]["signal_ledger_validation"]["provisional_signal_lineage"]["source_hashes"][str(source)] = "0" * 64
        write(arguments["live_dir"] / "promotion_receipt.json", altered)
    elif mutation == "component":
        payload = json.loads((component / "rebuild_receipt.json").read_text())
        payload["unaccepted_change"] = True
        write(component / "rebuild_receipt.json", payload)
    elif mutation == "redirect":
        (mirror / source.name).unlink()
        (mirror / source.name).symlink_to(source)
    elif mutation == "missing_mirror":
        (mirror / weights.name).unlink()
    result = switch._current_deployment_evidence(**arguments)
    assert result["matches"] is False
    assert "target_staged_signal_mirror_unverified" in result["reasons"]
