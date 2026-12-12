"""The complete reader is a test oracle, never a production recovery path."""
from copy import deepcopy
import sqlite3

import pytest

from stockagent.live.data_monitor_inventory import FeatureDataset
from stockagent.live.data_monitor_feature_math import FeatureMathStore


def dataset(blocks, *, owner='finlab:downloaded-datasets', total=None, schemas=None, root='a'):
    return FeatureDataset(owner, len(blocks) if total is None else total, len(blocks), root,
                          {'s': blocks} if blocks else {}, schemas or {'s': [['close', 'double'], ['other', 'int64']]},
                          {'first': '2026-01-01', 'last': '2026-11-14', 'bounds_state': 'verified'})


def block(values=(2, 1), count=2):
    return {'schema_id': 's', 'count': count, 'non_null': list(values)}


def _legacy_proof_layout(connection):
    """Build the actual pre-Merkle root contract when downgrading fixtures."""
    from stockagent.live.data_monitor_feature_math import _root
    for (owner,) in connection.execute('SELECT owner FROM owners').fetchall():
        rows=connection.execute('SELECT name,sha256 FROM field_totals WHERE owner=?',(owner,)).fetchall()
        connection.execute('UPDATE owners SET fields_root=? WHERE owner=?',(_root(rows),owner))
    columns={row[1] for row in connection.execute('PRAGMA table_info(owners)')}
    for name in ('field_proof','field_count'):
        if name in columns:connection.execute(f'ALTER TABLE owners DROP COLUMN {name}')
    connection.execute('DROP TABLE IF EXISTS incremental_proof_nodes')


def test_sparse_field_update_reads_only_authenticated_affected_rows(tmp_path,monkeypatch):
    def frame(value):
        schemas={'wide':[[f'f-{i:05}','int64'] for i in range(3000)],'hot':[['hot','int64']]}
        return FeatureDataset('owner',2,2,str(value),{'wide':[{'schema_id':'wide','count':1,'non_null':[1]*3000}],
            'hot':[{'schema_id':'hot','count':1,'non_null':[value]}]},schemas,{})
    first,second=frame(1),frame(0)
    with FeatureMathStore(tmp_path/'math.sqlite3') as store:
        root=store.prepare(first).facts_root
        assert store.rows(first)[0]==first.rows()
        store.acknowledge({'owner':root})
        monkeypatch.setattr(store,'_seed',lambda *args:pytest.fail('unchanged vectors must not be reduced'))
        rows,evidence=store.rows(second,changed_only=True,publication_root=root)
        assert [row['field'] for row in rows]==['hot']
        assert rows==[row for row in second.rows() if row['field']=='hot']
        assert evidence['field_rows_read']==1
        assert evidence['field_proof']['leaf_entries_read']<100
        assert evidence['fields_total']==3001
        assert store.rows(second)[0]==second.rows()


@pytest.mark.parametrize('change', ['append', 'remove', 'replace', 'gap', 'rename_owner',
                                    'schema', 'null', 'empty', 'types', 'huge', 'invalid'])
def test_incremental_math_matches_all_canonical_values(tmp_path, change):
    first, second = block(), block((1, None))
    old = dataset([first, second])
    with FeatureMathStore(tmp_path/'math.sqlite3') as store:
        initial, _ = store.rows(old)
        assert initial == old.rows()
        current = dataset([first, second], root='z')
        if change == 'append': current = dataset([first, second, first], root='z')
        elif change == 'remove': current = dataset([second], root='z')
        elif change in ('replace', 'gap'): current = dataset([block((0, 2)), second], root='z')
        elif change == 'rename_owner':
            current = dataset([second], owner='other', root='z')
            store.rows(dataset([first], root='intermediate-not-published'))
        elif change == 'schema': current = dataset([block((2, 0))], schemas={'s': [['new', 'str'], ['other', 'int64']]}, root='z')
        elif change == 'null': current = dataset([block((None, None))], root='z')
        elif change == 'empty': current = dataset([], root='z')
        elif change == 'types': current = dataset([first, second], schemas={'s': [['close', 'int64'], ['other', 'double']]}, root='z')
        elif change == 'huge': current = dataset([block((2**90, True), 2**92)], root='z')
        elif change == 'invalid': current = dataset([first], total=2, root='z')
        got, evidence = store.rows(current)
        assert got == current.rows()
        assert evidence['global_rebuilds'] == 0
    with FeatureMathStore(tmp_path/'math.sqlite3') as reopened:
        got, evidence = reopened.rows(current)
        assert got == current.rows()
        assert evidence['block_terms_decoded'] == 0
        assert evidence['field_rows_written'] == 0


def test_duplicate_block_multiplicity_does_not_redecode_unchanged_vectors(tmp_path):
    a = block()
    with FeatureMathStore(tmp_path/'math.sqlite3') as store:
        store.rows(dataset([a]*100))
        rows, evidence = store.rows(dataset([a]*101))
        assert rows == dataset([a]*101).rows()
        assert evidence['block_terms_decoded'] == 1
        assert evidence['changed_block_keys'] == 1
        rows, evidence = store.rows(dataset([a]*101))
        assert evidence['block_terms_decoded'] == 0
        assert rows == dataset([a]*101).rows()


def test_corrupt_owner_repairs_only_that_owner_and_transaction_rolls_back(tmp_path):
    path = tmp_path/'math.sqlite3'
    a, b = dataset([block()]), dataset([block((0, 0))], owner='unrelated')
    with FeatureMathStore(path) as store:
        store.rows(a); store.rows(b)
        before = store.connection.execute('SELECT * FROM field_totals WHERE owner=?', ('unrelated',)).fetchall()
        store.connection.execute("UPDATE field_totals SET body=? WHERE owner=?", (b'{}', a.dataset_id))
        store.connection.commit()
        got, evidence = store.rows(a)
        assert got == a.rows()
        assert evidence['state'] == 'repaired_owner'
        assert store.connection.execute('SELECT * FROM field_totals WHERE owner=?', ('unrelated',)).fetchall() == before
        checkpoint = store.connection.execute('SELECT * FROM owners').fetchall()
        broken = deepcopy(a)
        broken.by_schema['s'][0]['count'] = 'cannot-be-a-count'
        with pytest.raises((ValueError, TypeError)):
            store.rows(broken)
        assert store.connection.execute('SELECT * FROM owners').fetchall() == checkpoint


def test_legacy_field_layout_migrates_only_the_accessed_owner_without_math_reduction(tmp_path):
    path=tmp_path/'math.sqlite3'
    a,b=dataset([block()]),dataset([block((1,0))],owner='other')
    with FeatureMathStore(path) as store:
        store.rows(a);store.rows(b)
    with sqlite3.connect(path) as connection:
        _legacy_proof_layout(connection)
        connection.executescript('''ALTER TABLE field_totals RENAME TO compact;
            CREATE TABLE field_totals(owner TEXT NOT NULL,name TEXT NOT NULL,body BLOB NOT NULL,
                sha256 TEXT NOT NULL,PRIMARY KEY(owner,name));
            INSERT INTO field_totals SELECT * FROM compact; DROP TABLE compact;
            DROP TABLE pending_fields; DROP TABLE outbox_roots;
            ALTER TABLE owners DROP COLUMN projection_root;
            ALTER TABLE owners DROP COLUMN pending_root;
            ALTER TABLE owners DROP COLUMN field_layout; PRAGMA user_version=1;''')
    with FeatureMathStore(path) as store:
        assert dict(store.connection.execute('SELECT owner,field_layout FROM owners'))=={a.dataset_id:1,b.dataset_id:1}
        rows,evidence=store.rows(a)
        assert rows==a.rows() and evidence['block_terms_decoded']==0
        assert dict(store.connection.execute('SELECT owner,field_layout FROM owners'))=={a.dataset_id:2,b.dataset_id:1}
        assert store.connection.execute('SELECT DISTINCT owner FROM field_totals_legacy_v1').fetchall()==[(b.dataset_id,)]
        assert store.rows(b)[0]==b.rows()


@pytest.mark.parametrize('version',[1,3])
def test_inline_schema_cache_migrates_lazily_without_reducing_other_owners(tmp_path,monkeypatch,version):
    path=tmp_path/'math.sqlite3'
    a,b=dataset([block()]),dataset([block((1,0))],owner='other')
    with FeatureMathStore(path) as store:
        store.rows(a);store.rows(b)
    with sqlite3.connect(path) as connection:
        _legacy_proof_layout(connection)
        connection.executescript('''DROP INDEX blocks_schema_key;
            ALTER TABLE blocks RENAME TO compact_blocks;
            CREATE TABLE blocks(key TEXT PRIMARY KEY,body BLOB NOT NULL,codec INTEGER NOT NULL,schema BLOB NOT NULL);
            INSERT INTO blocks SELECT b.key,b.body,b.codec,s.body FROM compact_blocks b JOIN schemas s ON s.key=b.schema_key;
            DROP TABLE compact_blocks; DROP TABLE schemas;''')
        if version==1:
            connection.executescript('''ALTER TABLE field_totals RENAME TO compact_fields;
                CREATE TABLE field_totals(owner TEXT NOT NULL,name TEXT NOT NULL,body BLOB NOT NULL,
                    sha256 TEXT NOT NULL,PRIMARY KEY(owner,name));
                INSERT INTO field_totals SELECT * FROM compact_fields; DROP TABLE compact_fields;
                DROP TABLE pending_fields; DROP TABLE outbox_roots;
                ALTER TABLE owners DROP COLUMN projection_root;
                ALTER TABLE owners DROP COLUMN pending_root;
                ALTER TABLE owners DROP COLUMN field_layout;''')
        connection.execute(f'PRAGMA user_version={version}')
    monkeypatch.setattr(FeatureMathStore,'_seed',staticmethod(lambda _:pytest.fail('legacy metadata must not reseed vectors')))
    with FeatureMathStore(path) as store:
        assert store.connection.execute('SELECT COUNT(*) FROM blocks').fetchone()[0]==0
        assert store.connection.execute('SELECT COUNT(*) FROM blocks_legacy_inline_v1').fetchone()[0]==2
        assert store.rows(a)[0]==a.rows()
        assert store.connection.execute('SELECT COUNT(*) FROM blocks').fetchone()[0]==0
        changed=dataset([block((0,2))],root='new')
        rows,evidence=store.rows(changed)
        assert rows==changed.rows() and evidence['state']=='incremental'
        assert store.connection.execute('SELECT COUNT(*) FROM blocks_legacy_inline_v1').fetchone()[0]==1
        assert store.rows(b)[0]==b.rows()
        assert store.retire([])==sorted([a.dataset_id,b.dataset_id])
        assert store.connection.execute('SELECT COUNT(*) FROM blocks_legacy_inline_v1').fetchone()[0]==0
        assert store.connection.execute('SELECT COUNT(*) FROM blocks').fetchone()[0]==0
        assert store.connection.execute('SELECT COUNT(*) FROM schemas').fetchone()[0]==0


def test_changed_only_output_reports_real_changes_and_deletions(tmp_path):
    with FeatureMathStore(tmp_path/'math.sqlite3') as store:
        a=dataset([block()]);store.rows(a)
        rows,evidence=store.rows(a,changed_only=True)
        assert rows==[] and evidence['deleted_fields']==[]
        changed=dataset([block((2,1))],schemas={'s':[['close','double'],['new','int64']]})
        rows,evidence=store.rows(changed,changed_only=True)
        assert evidence['deleted_fields']==['other']
        assert rows==changed.rows()


def test_owner_retirement_collects_only_unreferenced_stats_and_schemas(tmp_path):
    a,b=dataset([block()]),dataset([block()],owner='other')
    with FeatureMathStore(tmp_path/'math.sqlite3') as store:
        store.rows(a);store.rows(b)
        assert store.retire([b.dataset_id])==[a.dataset_id]
        assert store.connection.execute('SELECT COUNT(*) FROM blocks').fetchone()[0]==1
        assert store.rows(b)[0]==b.rows()
        assert store.retire([])==[b.dataset_id]
        assert store.connection.execute('SELECT COUNT(*) FROM blocks').fetchone()[0]==0
        assert store.connection.execute('SELECT COUNT(*) FROM schemas').fetchone()[0]==0


def test_durable_pending_fields_replay_without_reducing_unchanged_vectors(tmp_path,monkeypatch):
    a,b=dataset([block()]),dataset([block((0,1))])
    with FeatureMathStore(tmp_path/'math.sqlite3') as store:
        root=store.prepare(a).facts_root
        store.rows(a);store.acknowledge({a.dataset_id:root})
        store.rows(b,changed_only=True,publication_root=root)  # SQL did not commit.
        monkeypatch.setattr(store,'_seed',lambda *a:pytest.fail('unchanged vectors must not be reduced'))
        rows,evidence=store.rows(b,changed_only=True,publication_root=root)
        assert [row['field'] for row in rows]==['close']
        assert rows[0]['verified_partial_non_null']==0
        assert evidence['block_terms_decoded']==0 and not evidence['projection_recovery']
        store.acknowledge({b.dataset_id:evidence['facts_root']})
        assert store.connection.execute('SELECT COUNT(*) FROM pending_fields').fetchone()[0]==0


def test_damaged_outbox_cannot_silently_drop_a_changed_field(tmp_path,monkeypatch):
    a,b=dataset([block()]),dataset([block((0,1))])
    with FeatureMathStore(tmp_path/'math.sqlite3') as store:
        root=store.prepare(a).facts_root
        store.rows(a);store.acknowledge({a.dataset_id:root})
        store.rows(b,changed_only=True,publication_root=root)
        store.connection.execute('DELETE FROM pending_fields');store.connection.commit()
        monkeypatch.setattr(store,'_seed',lambda *a:pytest.fail('outbox damage must not reduce null vectors'))
        rows,evidence=store.rows(b,changed_only=True,publication_root=root)
        assert rows==b.rows()
        assert evidence['state']=='repaired_outbox' and evidence['projection_recovery']


def test_changed_footer_bounds_cancel_before_python_field_reductions(tmp_path):
    info=dict(count=2,schema_id='s',non_null=[2,1],first='2026-01-01',last='2026-01-02',time_column='date')
    old=dataset([info],schemas={'s':[['date','date32[day]'],['close','double']]})
    new=dataset([{**info,'last':'2026-01-03'}],schemas=old.schemas)
    with FeatureMathStore(tmp_path/'math.sqlite3') as store:
        store.rows(old)
        rows,evidence=store.rows(new,changed_only=True)
        assert rows==[] and evidence['changed_block_keys']==2
        assert evidence['contribution_groups_applied']==0 and evidence['field_rows_written']==0


@pytest.mark.parametrize('name',['','中文🐧','a"b\\c','line\n\t\x00','\u2028\u2029'])
def test_native_private_metadata_is_byte_identical_and_fallback_reuses_existing_state(tmp_path,monkeypatch,name):
    import stockagent.live.data_monitor_feature_math as module
    value=[name,2**92,{'dtype':2**80}]
    assert module._encode_known(value)==module._encode(value)
    d=dataset([block((2**90,1),2**92)],schemas={'s':[[name,'decimal128(38,0)'],['other','int64']]})
    with FeatureMathStore(tmp_path/'math.sqlite3') as store:
        expected,_=store.rows(d)
        monkeypatch.setattr(module,'_native',None)
        rows,evidence=store.rows(d)
        assert rows==expected and evidence['block_terms_decoded']==0 and evidence['field_rows_written']==0
