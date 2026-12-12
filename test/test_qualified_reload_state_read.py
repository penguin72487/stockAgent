"""A transient atomic replacement is not corruption or restart authority."""
from pathlib import Path

import pytest

from scripts import reload_tw_day_trade_services_if_flat as reload
from stockagent.live import paper_mode_snapshot


def test_changed_parent_retries_exact_reader_not_stale_cache(tmp_path, monkeypatch):
    path = tmp_path / "state.json"
    path.write_text('{"version":1}')
    calls = []
    def read(target):
        calls.append(Path(target))
        if len(calls) == 1:
            replacement = target.with_suffix('.tmp')
            replacement.write_text('{"version":2}')
            replacement.replace(target)
            raise OSError("paper state changed while being read")
        return {"version": 2}
    monkeypatch.setattr(paper_mode_snapshot, 'read_paper_state', read)
    assert reload.read_object(path) == {"version": 2}
    assert calls == [path, path]


@pytest.mark.parametrize('error', [OSError('unchanged-generation I/O'), ValueError('checksum or JSON invalid')])
def test_real_corruption_and_stable_io_fail_immediately(tmp_path, monkeypatch, error):
    path = tmp_path / "state.json"
    path.write_text('{}')
    calls = []
    def read(target):
        calls.append(target)
        raise error
    monkeypatch.setattr(paper_mode_snapshot, 'read_paper_state', read)
    with pytest.raises(type(error), match=str(error)):
        reload.read_object(path)
    assert calls == [path]


def test_continuous_replacements_have_fixed_deadline(tmp_path, monkeypatch):
    path = tmp_path / "state.json"
    path.write_text('{}')
    calls = []
    clocks = iter([0., 1., 2.1])
    monkeypatch.setattr(reload.time, 'monotonic', lambda: next(clocks))
    monkeypatch.setattr(reload.time, 'sleep', lambda _: None)
    def read(target):
        calls.append(target)
        replacement = target.with_suffix('.tmp')
        replacement.write_text('{}')
        replacement.replace(target)
        raise OSError('changing state')
    monkeypatch.setattr(paper_mode_snapshot, 'read_paper_state', read)
    with pytest.raises(OSError, match='changing state'):
        reload.read_object(path)
    assert len(calls) == 2


def test_non_object_is_not_ready(tmp_path, monkeypatch):
    path = tmp_path / "state.json"
    path.write_text('[]')
    monkeypatch.setattr(paper_mode_snapshot, 'read_paper_state', lambda _path: [])
    with pytest.raises(ValueError, match='object receipt required'):
        reload.read_object(path)
