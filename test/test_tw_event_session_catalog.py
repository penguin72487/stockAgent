"""Cold consumers must never use a stale payment/event address or fabricate a ledger row."""
import hashlib
import json
import os
from datetime import datetime

import pytest

from stockagent.live import paper_journal as journal
from stockagent.live import tw_day_trade_dashboard as dash


def _journal(tmp_path):
    root = tmp_path / "paper"
    root.mkdir()
    src = root / "orders.jsonl"
    src.write_bytes(b'{"session_date":"2026-11-30","quantity":0}\n\n'
                    b'{"session_date":"2026-12-01","quantity":5}\n')
    journal.publish_snapshot(src, operation="seed")
    return src


def test_sealed_index_cold_read_and_only_append_is_parsed(tmp_path, monkeypatch):
    src = _journal(tmp_path)
    monkeypatch.delenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, raising=False)
    built = dash.maintain_event_session_index(src)
    assert built["indexed_bytes"] == src.stat().st_size and built["rows"] == 3
    disk = dash._event_catalog_path(src)
    previous = disk.stat()
    dash._LEDGER_SESSION_INDEX_CACHE.clear()
    read_bytes = []
    original = dash._ledger_index_blocks
    def observe(handle, *, length):
        read_bytes.append(length)
        yield from original(handle, length=length)
    monkeypatch.setattr(dash, "_ledger_index_blocks", observe)
    frozen = dash._ledger_session_index(src, recorded_at_fallback=False)
    assert sorted(frozen.spans) == ["2026-11-30", "2026-12-01"] and read_bytes == []
    assert dash.maintain_event_session_index(src)["status"] == "unchanged_verified" and disk.stat() == previous
    extra = b'{"session_date":"2026-12-02","quantity":1}\n'
    journal.append_paper_journal(src, extra)
    assert dash.maintain_event_session_index(src)["indexed_bytes"] == len(extra) and read_bytes == [len(extra)]
    dash._LEDGER_SESSION_INDEX_CACHE.clear()
    latest = dash._ledger_session_index(src, recorded_at_fallback=False)
    assert latest.line_count == 4 and "2026-12-02" in latest.spans and read_bytes == [len(extra)]
    oracle = dash._ledger_session_index(src, recorded_at_fallback=False, force_refresh=True)
    assert oracle.spans == latest.spans and read_bytes[-1] == src.stat().st_size


@pytest.mark.parametrize("fault", ["tamper", "overlap", "replace", "partial", "local_cache_forged"])
def test_catalog_does_not_bless_changed_or_incomplete_data(tmp_path, monkeypatch, fault):
    src = _journal(tmp_path)
    cache = tmp_path / "http-cache"
    cache.mkdir()
    monkeypatch.setenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    if fault == "local_cache_forged":
        dash._ledger_session_index(src, recorded_at_fallback=False)
        p = dash._persistent_ledger_index_path(src, recorded_at_fallback=False)
        obj = json.loads(p.read_bytes())
        obj["spans"] = {"2001-01-01": [[0,src.stat().st_size]]}
        p.write_text(json.dumps(obj))
        dash._LEDGER_SESSION_INDEX_CACHE.clear()
        dash.maintain_event_session_index(src)
        assert "2001-01-01" not in dash._event_catalog_seed(src, stat=src.stat()).spans
        return
    dash.maintain_event_session_index(src)
    if fault == "partial":
        journal.append_paper_journal(src, b'{"session_date":"2026-12-02"}')
        with pytest.raises(OSError, match="incomplete"):
            dash.maintain_event_session_index(src)
        return
    disk = dash._event_catalog_path(src)
    monkeypatch.delenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV)
    dash._LEDGER_SESSION_INDEX_CACHE.clear()
    if fault == "replace":
        src.write_bytes(b'{"session_date":"2026-12-03"}\n')
        journal.publish_snapshot(src, operation="replace")
    elif fault == "tamper":
        disk.write_bytes(disk.read_bytes().replace(b"2026-11-30", b"2006-11-30"))
    else:
        _, raw = disk.read_bytes().split(b"\n",1)
        obj = json.loads(raw)
        obj["spans"]["2001-01-01"] = obj["spans"]["2026-11-30"]
        raw = json.dumps(obj).encode()
        disk.write_bytes(dash._EVENT_CATALOG_CONTRACT+b" "+hashlib.sha256(raw).hexdigest().encode()+b"\n"+raw)
    actual = dash._ledger_session_index(src, recorded_at_fallback=False)
    assert (sorted(actual.spans) == (["2026-12-03"] if fault == "replace" else ["2026-11-30","2026-12-01"]))


def test_catalog_maintenance_respects_opening_and_retries_independently(tmp_path, monkeypatch):
    from scripts import maintain_tw_day_trade_minute_curves as owner
    src = _journal(tmp_path)
    status = tmp_path / "status.json"
    owner._maintain_event_catalogs(src.parent,status,datetime(2026,12,1,9))
    receipt = status.with_name("event_session_indexes.json")
    assert not receipt.exists()
    def full(_):
        raise OSError("read model unavailable")
    monkeypatch.setattr(dash,"maintain_event_session_index",full)
    owner._maintain_event_catalogs(src.parent,status,datetime(2026,12,1,18))
    results = json.loads(receipt.read_bytes())["sources"]
    assert results["orders.jsonl"]["status"] == "retry_next_cycle"
    assert results["fills.jsonl"]["status"] == "not_enrolled" and not status.exists()


@pytest.mark.parametrize("name", ["marks.jsonl", "benchmark_marks.jsonl", "events.jsonl"])
def test_raw_status_index_reuses_only_unmodified_generation_or_proven_prefix(tmp_path, monkeypatch, name):
    root = tmp_path / "paper"
    root.mkdir()
    source = root / name
    initial = b'{"session_date":"2026-11-30","value":1}\n{"session_date":"2026-12-01","value":2}\n'
    source.write_bytes(initial)
    monkeypatch.delenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, raising=False)
    first = dash.maintain_event_session_index(source)
    assert first["verification"] == "raw_prefix_sha256" and first["indexed_bytes"] == len(initial)
    assert source.read_bytes() == initial
    dash._LEDGER_SESSION_INDEX_CACHE.clear()
    parsed = []
    original = dash._ledger_index_blocks

    def record(handle, *, length):
        parsed.append(length)
        yield from original(handle, length=length)

    monkeypatch.setattr(dash, "_ledger_index_blocks", record)
    assert dash._rows_for_sessions(source, ["2026-11-30"], None, recorded_at_fallback=True)["2026-11-30"][0]["value"] == 1
    assert parsed == []

    # A late repair for an old date must be included, after verifying every
    # old raw byte. An inert/metadata-only change must never certify it.
    extra = b'{"session_date":"2026-11-30","value":3}\n'
    with source.open("ab") as stream:
        stream.write(extra)
    second = dash.maintain_event_session_index(source)
    assert second["indexed_bytes"] == len(extra) and parsed == [len(extra)]
    new = source.read_bytes().replace(b'"value":1', b'"value":4')
    previous_stat = source.stat()
    source.write_bytes(new)
    os.utime(source, ns=(previous_stat.st_atime_ns, previous_stat.st_mtime_ns))
    dash._LEDGER_SESSION_INDEX_CACHE.clear()
    assert dash._event_catalog_seed(source, stat=source.stat(), recorded_at_fallback=True) is None
    assert dash.maintain_event_session_index(source)["indexed_bytes"] == len(new)
    assert [row["value"] for row in dash._rows_for_sessions(source, ["2026-11-30"], None,
        recorded_at_fallback=True)["2026-11-30"]] == [4, 3]


def test_raw_status_catalog_rejects_modified_prefix_despite_growth(tmp_path, monkeypatch):
    root = tmp_path / "paper"
    root.mkdir()
    source = root / "marks.jsonl"
    first = b'{"session_date":"2026-11-30"}\n'
    last = b'{"session_date":"2026-12-03"}\n'
    source.write_bytes(first)
    monkeypatch.delenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, raising=False)
    dash.maintain_event_session_index(source)
    source.write_bytes(first.replace(b"11-30", b"11-24") + last)
    result = dash.maintain_event_session_index(source)
    assert result["indexed_bytes"] == len(first) + len(last)
    index = dash._event_catalog_seed(source, stat=source.stat(), recorded_at_fallback=True)
    assert set(index.spans) == {"2026-11-24", "2026-12-03"}
