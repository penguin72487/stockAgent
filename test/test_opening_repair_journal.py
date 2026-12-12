import json

import pytest

from stockagent.live import opening_repair_journal
from stockagent.live.opening_repair_journal import (
    OBJECT_DIRECTORY, REFERENCE_KEY, append_attempt, expand_attempt,
)


def test_repeated_universe_is_stored_once_and_each_attempt_round_trips(tmp_path):
    path = tmp_path / "opening_source_repair_latency.jsonl"
    universe = {"contract": opening_repair_journal.SOURCE_CONTRACT,
                "symbols": ["2330", "0050"], "fingerprint": "official-v1"}
    first = {"attempt": 1, "official_trading_universe": universe, "missing_open_count": 2}
    second = {"attempt": 2, "official_trading_universe": universe, "missing_open_count": 1}
    append_attempt(path, first)
    append_attempt(path, second)
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    assert len(list((tmp_path / OBJECT_DIRECTORY).iterdir())) == 1
    assert all("official_trading_universe" not in row for row in rows)
    assert rows[0][REFERENCE_KEY] == rows[1][REFERENCE_KEY]
    assert [expand_attempt(tmp_path, row) for row in rows] == [first, second]


def test_changed_universe_and_legacy_inline_attempts_round_trip(tmp_path):
    path = tmp_path / "opening_source_repair_latency.jsonl"
    first = {"attempt": 1, "official_trading_universe": {
        "contract": opening_repair_journal.SOURCE_CONTRACT, "symbols": ["2330"]}}
    second = {"attempt": 2, "official_trading_universe": {
        "contract": opening_repair_journal.SOURCE_CONTRACT, "symbols": ["2330", "0050"]}}
    append_attempt(path, first)
    append_attempt(path, second)
    assert len(list((tmp_path / OBJECT_DIRECTORY).iterdir())) == 2
    assert expand_attempt(tmp_path, first) == first
    assert [expand_attempt(tmp_path, json.loads(line)) for line in path.read_text().splitlines()] == [first, second]


def test_corrupt_object_falls_back_to_full_observation_and_reports_error(tmp_path):
    path = tmp_path / "opening_source_repair_latency.jsonl"
    payload = {"attempt": 1, "official_trading_universe": {
        "contract": opening_repair_journal.SOURCE_CONTRACT, "symbols": ["2330"]}}
    row = append_attempt(path, payload)
    object_path = next((tmp_path / OBJECT_DIRECTORY).iterdir())
    object_path.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="integrity"):
        expand_attempt(tmp_path, row)
    fallback = append_attempt(path, {**payload, "attempt": 2})
    assert fallback["official_trading_universe"] == payload["official_trading_universe"]
    assert fallback["universe_reference_fallback_error"] == "ValueError"
    assert REFERENCE_KEY not in fallback


def test_rejects_unsafe_or_ambiguous_reference(tmp_path):
    bad = {REFERENCE_KEY: {"contract": "opening_repair_universe_reference_v1", "sha256": "../wrong", "bytes": 1}}
    with pytest.raises(ValueError, match="invalid"):
        expand_attempt(tmp_path, bad)
    with pytest.raises(ValueError, match="ambiguous"):
        expand_attempt(tmp_path, {**bad, "official_trading_universe": {}})


def test_missing_native_codec_keeps_original_full_row(monkeypatch, tmp_path):
    monkeypatch.setattr(opening_repair_journal, "_native_json", None)
    payload = {"attempt": 1, "official_trading_universe": {
        "contract": opening_repair_journal.SOURCE_CONTRACT, "symbols": ["2330"]}}
    path = tmp_path / "opening_source_repair_latency.jsonl"
    assert append_attempt(path, payload) == payload
    assert json.loads(path.read_text().strip()) == payload
    assert not (tmp_path / OBJECT_DIRECTORY).exists()
