"""Contract tests for positive-only incremental reference lookup. No storage service required."""
import sqlite3
import tempfile
import unittest
from pathlib import Path
try:
    from tools import stockagent_reference_index as r
except ImportError:
    import stockagent_reference_index as r


A = 'a'*64
B = 'b'*64
C = 'c'*64
D = 'd'*64


def desc(scope='head/public/one', key=A):
    return dict(scope=scope,owner='penguin',role='head',revision=key,evidence=B,quality='verified',gaps=[])


def complete(d):
    return dict(d,edges=[dict(subject='manifest:'+B,relation='object',target='object:'+C,sha256=C,
                              size=12,evidence_sha256=B,uses=3)])


class TestReferences(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path=Path(tmp.name).resolve()/'refs.db'
        ctx=r.index(self.path,write=True)
        self.db=ctx.__enter__()
        self.addCleanup(ctx.__exit__,None,None,None)
        self.docs=[desc()]

    def run_feed(self,consume=complete,**kw):
        return r.refresh(self.db,'heads',A,lambda:self.docs,consume,**kw)

    def test_unchanged(self):
        a=self.run_feed()
        n=self.db.total_changes
        b=self.run_feed(lambda d:self.fail('unchanged manifest reopened'))
        self.assertEqual(self.db.total_changes,n)
        self.assertEqual(a['token'],b['token'])
        self.assertEqual(b['counts']['reused'],1)
        self.assertFalse(b['retirement_authority'])

    def test_reuse_across_pins(self):
        self.docs.append(desc('head/private/one'))
        c=self.run_feed()['counts']
        self.assertEqual((c['shared_targets'],c['new_targets']),(1,1))
        hits=r.lookup(self.db,C)
        self.assertEqual({x['scope'] for x in hits},{x['scope'] for x in self.docs})
        self.assertTrue(all(x['observed'] and x['uses']==3 for x in hits))

    def test_commit_visibility(self):
        self.run_feed()
        self.docs=[desc(key=D)]
        def verify(docs):
            with r.index(self.path) as peer:
                self.assertEqual(r.lookup(peer,C)[0]['revision'],A)
                with self.assertRaises(sqlite3.OperationalError):
                    peer.execute('UPDATE frames SET owner="other"')
            return True
        self.run_feed(confirm=verify)
        self.assertEqual([x['revision'] for x in r.lookup(self.db,C,include_history=False)],[D])
        self.assertEqual(len(r.lookup(self.db,C)),2)

    def test_fast_forward_drift(self):
        self.run_feed()
        self.docs.append(desc('head/public/two'))
        with self.assertRaises(ValueError):
            self.run_feed(confirm=lambda docs:False)
        self.assertEqual(len(r.lookup(self.db,C)),1)
        self.assertEqual(self.run_feed()['counts']['extracted'],1)

    def test_transaction_cancel(self):
        def abort(summary):
            raise ValueError('unsealed pack')
        with self.assertRaises(ValueError):
            self.run_feed(validate=abort)
        self.assertEqual(r.lookup(self.db,C),[])
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM subjects').fetchone(),(0,))

    def test_missing(self):
        self.run_feed()
        self.docs=[desc('other')]
        self.assertEqual(self.run_feed()['missing'],1)
        first=next(v for v in r.lookup(self.db,C) if v['scope']!= 'other')
        self.assertTrue(first['last_good'])
        self.assertFalse(first['observed'])

    def test_partial(self):
        self.run_feed()
        self.docs=[dict(desc(key=B),quality='partial',gaps=['missing'])]
        self.assertEqual(self.run_feed(lambda d:dict(d,edges=[]))['counts']['partial'],1)
        first=r.lookup(self.db,C)[0]
        self.assertFalse(first['observed'])
        self.assertTrue(first['last_good'])

    def test_bad_edge(self):
        for change in (dict(target='object:'+A),dict(sha256='a'),dict(uses=False),dict(size=-1),
                       dict(subject=''),dict(relation=''),dict(evidence_sha256='A'*64)):
            def malformed(d):
                b=complete(d)
                b['edges'][0].update(change)
                return b
            with self.assertRaises(ValueError):
                self.run_feed(malformed)
            self.assertEqual(self.db.execute('SELECT COUNT(*) FROM frames').fetchone(),(0,))

    def test_duplicate_identity(self):
        self.docs*=2
        with self.assertRaises(ValueError):
            self.run_feed()

    def test_changed_ownership(self):
        self.run_feed()
        self.docs[0]['owner']='other'
        with self.assertRaises(ValueError):
            self.run_feed()

    def test_lost_revision(self):
        for fail in (dict(revision=D),dict(edges=[]),dict(quality='partial',gaps=['revision_changed'])):
            with self.assertRaises(ValueError):
                self.run_feed(lambda d:dict(complete(d),**fail))

    def test_reader_change(self):
        self.run_feed()
        a=r.refresh(self.db,'heads',D,lambda:self.docs,complete)
        self.assertEqual(a['counts']['extracted'],1)
        self.assertEqual(a['counts']['shared_targets'],1)

    def test_reject_other_domain(self):
        self.run_feed()
        with self.assertRaises(sqlite3.IntegrityError):
            r.refresh(self.db,'second',D,lambda:self.docs,complete)
        self.assertEqual(len(r.lookup(self.db,C)),1)

    def test_wrong_file(self):
        p=self.path.parent/'different'
        sqlite3.connect(p).close()
        with self.assertRaises(ValueError):
            with r.index(p,write=True):pass

    def test_link(self):
        p=self.path.parent/'aliased'
        p.symlink_to(self.path)
        with self.assertRaises(ValueError):
            with r.index(p):pass

if __name__=='__main__':
    unittest.main()
