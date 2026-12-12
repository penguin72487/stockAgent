"""Parser reuse is not a source-completeness or multi-file transaction proof."""
import os

import pytest

from stockagent.live import market_config as config


def market(tmp_path, text='market: m\nlabel: first\nconfig_path: train.yaml\n'):
    path = tmp_path/'m.yaml'
    path.write_text(text)
    return path


def test_unchanged_files_are_parsed_once_and_return_independent_configs(tmp_path, monkeypatch):
    path = market(tmp_path)
    original = config.yaml.safe_load
    calls = []
    def parse(stream):
        calls.append(stream.name)
        return original(stream)
    monkeypatch.setattr(config.yaml, 'safe_load', parse)
    a = config.load_market_config(path)
    a.label = 'caller edit'
    b = config.load_market_config(path)
    assert b.label == 'first' and len(calls) == 1
    raw = config._read_market_yaml(path)
    raw['label'] = 'mapping edit'
    assert config.load_market_config(path).label == 'first'


def test_selector_is_independently_fenced_and_mode_pop_does_not_leak(tmp_path):
    path = market(tmp_path, 'market: m\nconfig_path: train.yaml\nmodel_selection_path: select.yml\n')
    selector = tmp_path/'select.yml'
    selector.write_text('mode: auto\nfold_id: 1\n')
    assert config.load_market_config(path).model_auto_deploy
    assert config.load_market_config(path).model_auto_deploy
    selector.write_text('mode: manual\nfold_id: 2\n')
    current = config.load_market_config(path)
    assert not current.model_auto_deploy and current.fold_id == 2
    selector.unlink()
    with pytest.raises(FileNotFoundError):config.load_market_config(path)


def test_atomic_same_size_same_mtime_replacement_invalidates(tmp_path):
    path = market(tmp_path)
    assert config.load_market_config(path).label == 'first'
    old = path.stat()
    other = tmp_path/'next'
    other.write_text(path.read_text().replace('first', 'later'))
    os.utime(other, ns=(old.st_atime_ns, old.st_mtime_ns))
    other.replace(path)
    assert path.stat().st_size == old.st_size
    assert config.load_market_config(path).label == 'later'


def test_source_changed_while_parsing_is_not_cached(tmp_path, monkeypatch):
    path = market(tmp_path)
    original = config.yaml.safe_load
    def changed(stream):
        value = original(stream)
        path.write_text(path.read_text().replace('first', 'later'))
        return value
    monkeypatch.setattr(config.yaml, 'safe_load', changed)
    with pytest.raises(OSError, match='changed during read'):config.load_market_config(path)
    monkeypatch.setattr(config.yaml, 'safe_load', original)
    assert config.load_market_config(path).label == 'later'


@pytest.mark.parametrize('text', ['[broken', '[]\nnot: valid', 'unknown_key: 1\n'])
def test_changed_invalid_file_never_reuses_previous_valid_configuration(tmp_path, text):
    path = market(tmp_path)
    config.load_market_config(path)
    path.write_text(text)
    with pytest.raises((ValueError, config.yaml.YAMLError)):config.load_market_config(path)


def test_symlink_retarget_is_observed(tmp_path):
    first = market(tmp_path)
    second = tmp_path/'second.yaml'
    second.write_text(first.read_text().replace('first', 'later'))
    link = tmp_path/'active.yaml'
    link.symlink_to(first)
    assert config.load_market_config(link).label == 'first'
    link.unlink()
    link.symlink_to(second)
    assert config.load_market_config(link).label == 'later'


def test_catalog_additions_and_removal_are_not_cached(tmp_path):
    first = market(tmp_path)
    assert set(config.load_market_configs(tmp_path)) == {'m'}
    (tmp_path/'second.yml').write_text('market: second\nconfig_path: train.yaml\n')
    assert set(config.load_market_configs(tmp_path)) == {'m','second'}
    first.unlink()
    assert set(config.load_market_configs(tmp_path)) == {'second'}
