from pathlib import Path

from stockagent.live.source_event_index import SourceObserver,SourceRule


def test_auxiliary_paths_do_not_try_every_unrelated_provider_rule(tmp_path):
    rules=[SourceRule(f'owner-{n}',str(tmp_path/f'provider-{n}/file.parquet'),'exact') for n in range(230)]
    with SourceObserver(tmp_path/'source.sqlite3',rules) as observer:
        path=tmp_path/'data_openBB/compact_l1/one.parquet'
        assert list(observer._rules_for(path))==[]


def test_prefix_dispatch_preserves_exact_glob_alias_and_rule_generation(tmp_path):
    folder=tmp_path/'data';folder.mkdir();file=folder/'a_features.parquet';file.write_bytes(b'x')
    rules=[SourceRule('exact',str(file),'exact'),SourceRule('flat',str(folder/'*_features.parquet'),'flat'),
           SourceRule('manifest',str(file),'pattern'),SourceRule('deep',str(folder/'**/*.parquet'),'raw'),
           SourceRule('elsewhere',str(tmp_path/'other/**/*.parquet'),'raw')]
    with SourceObserver(tmp_path/'source.sqlite3',rules) as observer:
        for path in [file,Path(str(file)+'.manifest.json'),folder/'deep/hidden/.x.parquet',tmp_path/'other/a.parquet',tmp_path/'none.csv']:
            expected=[rule.owner for rule in rules if rule.matches(path)]
            actual=[rule.owner for rule in observer._rules_for(path) if rule.matches(path)]
            assert actual==expected
        replacement=[SourceRule('new',str(folder/'**/*.parquet'),'raw')]
        observer.reconfigure(replacement)
        assert [r.owner for r in observer._rules_for(file)]==['new']
