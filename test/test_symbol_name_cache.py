"""Symbol labels may be reused, never confused with trading/quote evidence."""
import csv
import os

import pytest

from stockagent.live import quote_provider as quotes


@pytest.fixture(autouse=True)
def empty_cache():
    quotes._load_symbol_name_map_generation.cache_clear()
    yield
    quotes._load_symbol_name_map_generation.cache_clear()


def test_names_reuse_exact_catalog_and_return_detached_values(tmp_path, monkeypatch):
    source = tmp_path / "symbols.csv"
    source.write_text("code,name\n0050, 台灣50 \n2330,台積電\n2330,台積電二\n,invalid\n9999,\n")
    calls, original = [], csv.DictReader
    def read(*args, **kwargs):
        calls.append(True)
        return original(*args, **kwargs)
    monkeypatch.setattr(csv, "DictReader", read)
    first = quotes.load_symbol_name_map(tmp_path)
    assert first == {"0050":"台灣50", "2330":"台積電二"}
    first["0050"] = "caller-local change"
    assert quotes.load_symbol_name_map(tmp_path) == {"0050":"台灣50", "2330":"台積電二"}
    assert len(calls) == 1


@pytest.mark.parametrize("replace", [False, True])
def test_same_length_and_restored_mtime_do_not_pin_old_names(tmp_path, replace):
    source = tmp_path / "symbols.csv"
    source.write_text("code,name\n0050,first\n")
    before = source.stat()
    assert quotes.load_symbol_name_map(tmp_path) == {"0050":"first"}
    if replace:
        newer = tmp_path / "new.csv"
        newer.write_text("code,name\n0050,later\n")
        os.utime(newer, ns=(before.st_atime_ns, before.st_mtime_ns))
        os.replace(newer, source)
    else:
        source.write_text("code,name\n0050,later\n")
        os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert quotes.load_symbol_name_map(tmp_path) == {"0050":"later"}


def test_read_change_does_not_cache_partial_names_and_next_read_recovers(tmp_path, monkeypatch):
    source = tmp_path / "symbols.csv"
    source.write_text("code,name\n0050,first\n")
    original = csv.DictReader
    def changing(*args, **kwargs):
        for row in original(*args, **kwargs):
            source.write_text("code,name\n0050,later\n")
            yield row
    with monkeypatch.context() as patch:
        patch.setattr(csv, "DictReader", changing)
        assert quotes.load_symbol_name_map(tmp_path) == {}
    assert quotes.load_symbol_name_map(tmp_path) == {"0050":"later"}


def test_cached_hit_is_rechecked_and_missing_file_recovers(tmp_path, monkeypatch):
    assert quotes.load_symbol_name_map(tmp_path) == {}
    source = tmp_path / "symbols.csv"
    source.write_text("code,name\n0050,first\n")
    assert quotes.load_symbol_name_map(tmp_path) == {"0050":"first"}
    original = quotes._load_symbol_name_map_generation
    def change(*args, **kwargs):
        value = original(*args, **kwargs)
        source.write_text("code,name\n0050,later\n")
        return value
    with monkeypatch.context() as patch:
        patch.setattr(quotes, "_load_symbol_name_map_generation", change)
        assert quotes.load_symbol_name_map(tmp_path) == {}
    assert quotes.load_symbol_name_map(tmp_path) == {"0050":"later"}
