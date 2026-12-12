"""Report inference keeps the original selected model and promotion pins intact."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from stockagent.live.formal_history_artifacts import (
    history_target, prepare_history_target, completed_history_target,
)


@pytest.fixture
def source_fold(tmp_path):
    from stockagent.training.lifecycle import TrainingArtifactLayout
    fold = tmp_path / "research" / "fold_10"
    fold.mkdir(parents=True)
    names = {path.name for path in TrainingArtifactLayout(fold.parent).required_fold_paths(10)}
    names.update(("checkpoint_best.pt", "model.pt", "metrics.json", "fold_complete.json", "mode_artifact_contract.json"))
    for name in names:
        (fold/name).write_bytes(("original-"+name).encode())
    (fold/"fold_complete.json").write_text(json.dumps({"status":"complete", "fold_id":10,
        "checkpoint_path":"checkpoint_best.pt", "test_date_end":"2026-11-10"}))
    return fold


def target(source, tmp_path, configuration="a"*64):
    return history_target(tmp_path/"reports", market="tw_day_trade_fixture",
                          checkpoint=source/"checkpoint_best.pt", configuration_sha256=configuration)


def test_bootstrap_is_independent_and_never_overwrites_original_contracts(source_fold, tmp_path):
    before = {p.name: p.read_bytes() for p in source_fold.iterdir()}
    fold, identity = target(source_fold, tmp_path)
    assert prepare_history_target(fold, identity, checkpoint=source_fold/"checkpoint_best.pt") == fold.parent
    assert completed_history_target(fold, identity)
    assert json.loads((fold/"fold_complete.json").read_text())["test_date_end"] == "2026-11-10"
    for name in ("checkpoint_best.pt", "model.pt", "metrics.json"):
        assert (fold/name).read_bytes() == before[name]
        assert (fold/name).stat().st_ino != (source_fold/name).stat().st_ino
    (fold/"fold_complete.json").write_text(json.dumps({"status":"complete", "fold_id":10,
                                                      "checkpoint_path":"checkpoint_best.pt"}))
    (fold/"metrics.json").write_text("new-report-metrics")
    (fold/"mode_artifact_contract.json").write_text("new-report-contract")
    assert completed_history_target(fold, identity)
    assert prepare_history_target(fold, identity, checkpoint=source_fold/"checkpoint_best.pt") == fold.parent
    assert (fold/"metrics.json").read_text() == "new-report-metrics"
    assert {p.name: p.read_bytes() for p in source_fold.iterdir()} == before


def test_partial_legacy_bootstrap_adds_validation_evidence_without_resetting_reports(source_fold, tmp_path):
    fold, identity = target(source_fold, tmp_path)
    fold.mkdir(parents=True)
    for name in ("checkpoint_best.pt", "model.pt", "metrics.json"):
        (fold/name).write_bytes((source_fold/name).read_bytes())
    (fold/"inference_source.json").write_text(json.dumps(identity))
    prepare_history_target(fold, identity, checkpoint=source_fold/"checkpoint_best.pt")
    assert completed_history_target(fold, identity)
    assert (fold/"test_backtest.npz").read_bytes() == (source_fold/"test_backtest.npz").read_bytes()
    (fold/"metrics.json").write_text("a-newer-verified-report")
    prepare_history_target(fold, identity, checkpoint=source_fold/"checkpoint_best.pt")
    assert (fold/"metrics.json").read_text() == "a-newer-verified-report"


def test_model_and_resolved_config_changes_cannot_reuse_reports(source_fold, tmp_path):
    first, _ = target(source_fold, tmp_path)
    second, _ = target(source_fold, tmp_path, "b"*64)
    (source_fold/"checkpoint_best.pt").write_bytes(b"another-model")
    third, _ = target(source_fold, tmp_path)
    assert len({first, second, third}) == 3


@pytest.mark.parametrize("damage", ["source_identity", "checkpoint", "redirect"])
def test_invalid_or_redirected_report_fails_closed(source_fold, tmp_path, damage):
    fold, identity = target(source_fold, tmp_path)
    prepare_history_target(fold, identity, checkpoint=source_fold/"checkpoint_best.pt")
    if damage == "source_identity":
        (fold/"inference_source.json").write_text("{}")
    elif damage == "checkpoint":
        (fold/"checkpoint_best.pt").write_bytes(b"different")
    else:
        moved = fold.with_name("moved")
        fold.rename(moved)
        fold.symlink_to(moved, target_is_directory=True)
    with pytest.raises(ValueError):
        prepare_history_target(fold, identity, checkpoint=source_fold/"checkpoint_best.pt")


def test_formal_history_command_writes_only_the_separate_report_root(source_fold, tmp_path, monkeypatch):
    from services.discord_bot import bot
    fold, identity = target(source_fold, tmp_path)
    before = {p.name:p.read_bytes() for p in source_fold.iterdir()}
    cfg = SimpleNamespace(market="tw_day_trade_fixture", config_path=str(tmp_path/"config.yaml"),
                          output_dir=str(source_fold.parent), fold_id=10)
    dates = iter((None, "2026-11-12"))
    monkeypatch.setattr(bot, "_formal_history_completed_date", lambda _: next(dates))
    monkeypatch.setattr(bot, "_market_formal_history_target", lambda _: (fold, identity))
    monkeypatch.setattr(bot, "_market_model_checkpoint", lambda _: source_fold/"checkpoint_best.pt")
    monkeypatch.setattr(bot, "_preflight_formal_history_calendar", lambda _: None)
    monkeypatch.setattr(bot, "_formal_history_train_command", lambda: ["python", "train.py"])
    monkeypatch.setattr(bot, "_formal_history_timeout_seconds", lambda _: 30)
    monkeypatch.setattr(bot, "_market_execution_mode", lambda _: "tw_day_trade")
    monkeypatch.setattr(bot, "_validate_formal_history_research_contract", lambda _: None)
    seen = []
    def child(command, **kwargs):
        seen.append(command)
        return SimpleNamespace(returncode=0)
    monkeypatch.setattr(bot.subprocess, "run", child)
    status = SimpleNamespace(data=SimpleNamespace(expected_latest_date="2026-11-12"))
    assert bot._run_formal_history_backfill(cfg, status)
    command = seen[0]
    assert command[command.index("--output-dir")+1] == str(fold.parent)
    assert {p.name:p.read_bytes() for p in source_fold.iterdir()} == before


def test_old_frozen_history_owner_defers_but_independent_cache_and_other_markets_do_not():
    from scripts import run_discord_artifact_maintenance as runner
    bot = SimpleNamespace(_resolve_market=lambda _: SimpleNamespace(day_trade_simulation_enabled=True))
    assert runner._isolated_history_requires_new_owner(["tw"], bot)
    bot.FORMAL_HISTORY_OUTPUT_CONTRACT = "model_bound_isolated_formal_history_v1"
    assert not runner._isolated_history_requires_new_owner(["tw"], bot)
    bot = SimpleNamespace(_resolve_market=lambda _: SimpleNamespace(day_trade_simulation_enabled=False))
    assert not runner._isolated_history_requires_new_owner(["crypto"], bot)
