"""Transactional sufficient statistics, independent of publication generations.

The canonical inventory verifies source identities first. This index compares
per-owner multisets of content-addressed footer facts, not path-set equality or
adjacent cache signatures. Only changed block multiplicities touch field math.
It is a replaceable projection, never a source/footer observation exemption.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import MutableMapping
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import sqlite3
import stat

from stockagent.live.data_monitor_record_codec import encode_footer_stats, decode_footer_stats
from stockagent.live.data_monitor_record_store import _FooterStats, SharedSchema
from stockagent import private_json
from stockagent.live.incremental_proof_map import ProofMap, ProofError, install as install_proof_map

try:
    import msgspec as _native
except ImportError:
    _native = None


APPLICATION_ID = 0x5341464D
MATH_ABI = 'feature-owner-block-sufficient-statistics-v1'
EMPTY_PENDING_ROOT = hashlib.sha256(b'[]').hexdigest()


def _encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()


def _digest(value):
    return hashlib.sha256(value).hexdigest()


def _encode_known(value):
    """Already validated private integer/string metadata; identical UTF-8 JSON.

    Never used for source numeric values or arbitrary public/financial objects.
    Unknown schema shapes retain the strict standard encoder.
    """
    if _native is not None:
        try:
            return _native.json.encode(value)
        except (TypeError, ValueError, OverflowError):
            pass
    return _encode(value)


def _block_key(stats_digest, codec, schema_digest):
    return _digest(_encode_known([MATH_ABI, stats_digest, codec, schema_digest]))


def _root(rows):
    digest = hashlib.sha256()
    for row in sorted(rows):
        body = _encode_known(row)
        digest.update(len(body).to_bytes(8, 'little'))
        digest.update(body)
    return digest.hexdigest()


class _MathProofError(ValueError):
    pass


class _OutboxProofError(_MathProofError):
    pass


@dataclass(frozen=True)
class MathInputs:
    dataset: object
    counts: Counter
    blocks: dict
    order: dict | None
    facts_root: str


def _field_valid(value):
    return (type(value) is dict and set(value) == {'types', 'files', 'rows', 'known', 'total'}
            and type(value['types']) is dict and bool(value['types'])
            and all(type(k) is str and type(n) is int and n > 0 for k, n in value['types'].items())
            and all(type(value[k]) is int for k in ('files', 'rows', 'known', 'total'))
            and value['files'] > 0 and 0 <= value['known'] <= value['files'])


class _AuthenticatedFields(MutableMapping):
    """Read only consumed values; authenticate each against a trusted root."""
    def __init__(self,connection,owner,root,size):
        self.connection,self.owner=connection,owner
        self.proof=ProofMap(connection,'monitor.fields:'+owner,root=root,size=size)
        self._size=size
        self.values_cache,self.encoded,self.absent={},{},set()
        self.reads=0

    def __getitem__(self,name):
        if name in self.values_cache:return self.values_cache[name]
        if name in self.absent:raise KeyError(name)
        expected=self.proof.get_many([name])[name]
        row=self.connection.execute('SELECT body,sha256 FROM field_totals WHERE owner=? AND name=?',
                                    (self.owner,name)).fetchone()
        if expected is None:
            if row is not None:raise _MathProofError('unproven field row')
            self.absent.add(name)
            raise KeyError(name)
        if row is None or type(row[0]) is not bytes or row[1]!=expected or _digest(row[0])!=expected:
            raise _MathProofError('authenticated field missing or corrupt')
        try:value=private_json.loads(row[0])
        except (ValueError,TypeError) as error:raise _MathProofError('field encoding corrupt') from error
        if not _field_valid(value):raise _MathProofError('field state corrupt')
        self.reads+=1
        self.values_cache[name],self.encoded[name]=value,row
        return value

    def __setitem__(self,name,value):
        try:self[name]
        except KeyError:self._size+=1
        self.absent.discard(name)
        self.values_cache[name]=value

    def __delitem__(self,name):
        self[name]
        self.values_cache.pop(name,None)
        self.absent.add(name)
        self._size-=1

    def __len__(self):return self._size

    def __iter__(self):
        names=[row[0] for row in self.connection.execute('SELECT name FROM field_totals WHERE owner=?',(self.owner,))]
        if len(names)!=self._size:raise _MathProofError('field membership corrupt')
        for name in names:
            self[name]
            yield name

    def seal(self,changed):
        self.proof.update({name:self.encoded[name][1] if name in self.encoded else None for name in changed})
        if self.proof.size!=self._size:raise _MathProofError('authenticated field cardinality changed')
        return self.proof


class FeatureMathStore:
    """One private writer, shared with the existing projection owner's flock.

    Corrupt *owner* state reconstructs that owner's current block contributions
    inside the same transaction. Database-level damage propagates; it never
    selects a global feature rebuild. Math and public-render ABIs are separate.
    """

    def __init__(self, path: Path):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if path.exists() and not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError('feature math index must be a regular file')
        self.connection = sqlite3.connect(path, timeout=30.)
        self._event_ack = {}
        try:
            application = self.connection.execute('PRAGMA application_id').fetchone()[0]
            if application not in (0, APPLICATION_ID):
                raise ValueError('unknown feature math index')
            if application == 0:
                if self.connection.execute('SELECT 1 FROM sqlite_schema LIMIT 1').fetchone():
                    raise ValueError('unowned feature math index')
                self.connection.executescript(f'''
                    PRAGMA application_id={APPLICATION_ID};
                    PRAGMA user_version=2;
                    CREATE TABLE owners(owner TEXT PRIMARY KEY, abi TEXT NOT NULL,
                        source_root TEXT NOT NULL, blocks_root TEXT NOT NULL, fields_root TEXT NOT NULL,
                        field_layout INTEGER NOT NULL DEFAULT 2);
                    CREATE TABLE blocks(key TEXT PRIMARY KEY, body BLOB NOT NULL,
                        codec INTEGER NOT NULL, schema_key TEXT NOT NULL);
                    CREATE TABLE schemas(key TEXT PRIMARY KEY, body BLOB NOT NULL);
                    CREATE TABLE owner_blocks(owner TEXT NOT NULL, key TEXT NOT NULL,
                        n INTEGER NOT NULL CHECK(n>0), PRIMARY KEY(owner,key));
                    CREATE INDEX owner_blocks_key ON owner_blocks(key);
                    CREATE TABLE field_totals(owner TEXT NOT NULL, name TEXT NOT NULL,
                        body BLOB NOT NULL, sha256 TEXT NOT NULL, PRIMARY KEY(owner,name)) WITHOUT ROWID;
                ''')
            version = self.connection.execute('PRAGMA user_version').fetchone()[0]
            if version == 1:
                # Metadata-only format enrollment. Move each owner on its
                # next update, rather than rebuilding/copying the whole DB.
                with self.connection:
                    self.connection.execute('BEGIN IMMEDIATE')
                    self.connection.execute('ALTER TABLE field_totals RENAME TO field_totals_legacy_v1')
                    self.connection.execute('CREATE TABLE field_totals(owner TEXT NOT NULL,name TEXT NOT NULL,'
                        'body BLOB NOT NULL,sha256 TEXT NOT NULL,PRIMARY KEY(owner,name)) WITHOUT ROWID')
                    self.connection.execute('ALTER TABLE owners ADD COLUMN field_layout INTEGER NOT NULL DEFAULT 1')
                    self.connection.execute('PRAGMA user_version=2')
                version = 2
            if version != 2:
                if version not in (3,4,5,6):
                    raise ValueError('unknown feature math index version')
            if version == 2:
                with self.connection:
                    self.connection.execute('BEGIN IMMEDIATE')
                    self.connection.execute('ALTER TABLE owners ADD COLUMN projection_root TEXT')
                    self.connection.execute(f"ALTER TABLE owners ADD COLUMN pending_root TEXT NOT NULL DEFAULT '{EMPTY_PENDING_ROOT}'")
                    self.connection.execute('CREATE TABLE pending_fields(owner TEXT NOT NULL,name TEXT NOT NULL,'
                        'PRIMARY KEY(owner,name)) WITHOUT ROWID')
                    self.connection.execute('CREATE TABLE outbox_roots(owner TEXT NOT NULL,root TEXT NOT NULL,'
                        'PRIMARY KEY(owner,root)) WITHOUT ROWID')
                    self.connection.execute('PRAGMA user_version=3')
                version = 3
            if version == 3:
                columns = [row[1] for row in self.connection.execute('PRAGMA table_info(blocks)')]
                if columns not in (['key','body','codec','schema'],['key','body','codec','schema_key']):
                    raise ValueError('unknown feature math block layout')
                with self.connection:
                    self.connection.execute('BEGIN IMMEDIATE')
                    if columns[-1] == 'schema':
                        # Early v1 caches embedded the schema in every block.
                        # Keep their bytes/keys; read and retire each key only
                        # when its owner changes. Enrollment copies no vectors.
                        self.connection.execute('ALTER TABLE blocks RENAME TO blocks_legacy_inline_v1')
                        self.connection.execute('CREATE TABLE blocks(key TEXT PRIMARY KEY,body BLOB NOT NULL,'
                                                'codec INTEGER NOT NULL,schema_key TEXT NOT NULL)')
                        self.connection.execute('CREATE TABLE schemas(key TEXT PRIMARY KEY,body BLOB NOT NULL)')
                    self.connection.execute('PRAGMA user_version=4')
                version = 4
            if version == 4:
                with self.connection:
                    self.connection.execute('BEGIN IMMEDIATE')
                    self.connection.execute('ALTER TABLE owners ADD COLUMN field_proof INTEGER NOT NULL DEFAULT 1')
                    self.connection.execute('ALTER TABLE owners ADD COLUMN field_count INTEGER NOT NULL DEFAULT 0')
                    install_proof_map(self.connection)
                    self.connection.execute('PRAGMA user_version=5')
                version = 5
            if version == 5:
                from stockagent.live.data_monitor_feature_events import install as install_events
                with self.connection:
                    install_events(self.connection)
                    self.connection.execute('PRAGMA user_version=6')
            self._legacy_inline = self.connection.execute(
                "SELECT 1 FROM sqlite_schema WHERE name='blocks_legacy_inline_v1'").fetchone() is not None
            # Reverse reachability for changed-key retirement; never sweep
            # all old schema/vector bodies on every generation.
            self.connection.execute('CREATE INDEX IF NOT EXISTS blocks_schema_key ON blocks(schema_key)')
            self.connection.execute('PRAGMA synchronous=FULL')
        except BaseException:
            self.connection.close()
            raise
        self._stats = {}
        self._schemas = {}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.connection.close()

    def _collect_blocks(self, keys):
        schemas = set()
        for key in keys:
            row = self.connection.execute('SELECT schema_key FROM blocks WHERE key=?', (key,)).fetchone()
            removed = self.connection.execute('DELETE FROM blocks WHERE key=? AND NOT EXISTS '
                '(SELECT 1 FROM owner_blocks WHERE key=?)', (key,key)).rowcount
            if removed and row is not None:
                schemas.add(row[0])
            if self._legacy_inline:
                self.connection.execute('DELETE FROM blocks_legacy_inline_v1 WHERE key=? AND NOT EXISTS '
                    '(SELECT 1 FROM owner_blocks WHERE key=?)',(key,key))
        for key in schemas:
            self.connection.execute('DELETE FROM schemas WHERE key=? AND NOT EXISTS '
                '(SELECT 1 FROM blocks WHERE schema_key=?)',(key,key))

    def _stored_block(self, key):
        block = self.connection.execute('SELECT b.body,b.codec,s.body FROM blocks b '
            'JOIN schemas s ON s.key=b.schema_key WHERE b.key=?',(key,)).fetchone()
        if block is None and self._legacy_inline:
            block = self.connection.execute('SELECT body,codec,schema FROM blocks_legacy_inline_v1 WHERE key=?',
                                            (key,)).fetchone()
        return block

    def retire(self, owners):
        """Release only retired owner edges in this marked, replaceable cache."""
        retired = {row[0] for row in self.connection.execute('SELECT owner FROM owners')}-set(owners)
        if not retired:
            return []
        with self.connection:
            self.connection.execute('BEGIN IMMEDIATE')
            legacy = self.connection.execute("SELECT 1 FROM sqlite_schema WHERE name='field_totals_legacy_v1'").fetchone()
            for owner in retired:
                keys = [row[0] for row in self.connection.execute('SELECT key FROM owner_blocks WHERE owner=?',(owner,))]
                for table in ('field_totals','owner_blocks','owners','pending_fields','outbox_roots'):
                    self.connection.execute(f'DELETE FROM {table} WHERE owner=?',(owner,))
                if legacy:
                    self.connection.execute('DELETE FROM field_totals_legacy_v1 WHERE owner=?',(owner,))
                ProofMap.retire(self.connection,'monitor.fields:'+owner)
                from stockagent.live.data_monitor_feature_events import retire as retire_events
                retire_events(self.connection,owner)
                self._collect_blocks(keys)
        return sorted(retired)

    def _inputs(self, dataset, *, need_order):
        current, blocks, field_order = Counter(), {}, {} if need_order else None
        for schema_id, members in dataset.by_schema.items():
            fields = dataset.schemas[schema_id]
            cached = self._schemas.get(id(fields))
            if cached is None or cached[0] is not fields:
                body = (_encode_known(list(fields)) if type(fields) is SharedSchema else _encode(list(fields)))
                cached = (fields, body, _digest(body))
                self._schemas[id(fields)] = cached
            schema, schema_digest = cached[1:]
            if need_order:
                for name, _dtype in fields:
                    field_order.setdefault(name, None)
            for info in members:
                identity = (id(info), schema_digest)
                prior = self._stats.get(identity)
                if prior is None or prior[0] is not info:
                    if type(info) is _FooterStats:
                        digest, body, codec = info._encoded_block
                    else:
                        body, codec = encode_footer_stats(dict(info))
                        digest = _digest(body)
                    key = _block_key(digest, codec, schema_digest)
                    prior = (info, key, body, codec, schema)
                    self._stats[identity] = prior
                _, key, body, codec, schema = prior
                current[key] += 1
                blocks[key] = (body, codec, schema)
        return current, blocks, field_order

    def prepare(self, dataset, *, need_order=False):
        self._stats.clear()
        self._schemas.clear()
        counts,blocks,order = self._inputs(dataset,need_order=need_order)
        return MathInputs(dataset,counts,blocks,order,_root(counts.items()))

    def _pending(self, owner, *, exists):
        names = [row[0] for row in self.connection.execute('SELECT name FROM pending_fields WHERE owner=? ORDER BY name',(owner,))]
        if exists:
            expected = self.connection.execute('SELECT pending_root FROM owners WHERE owner=?',(owner,)).fetchone()[0]
            if _digest(_encode_known(names)) != expected:
                raise _OutboxProofError('incremental field outbox corrupt')
        return names

    def acknowledge(self, owners):
        """Ack a durable SQL generation, while the original writer flock is held.

        SQL commit precedes ack; descriptor activation follows it. Crashes on
        either side retain a complete delta or an already materialized SQL head.
        """
        with self.connection:
            self.connection.execute('BEGIN IMMEDIATE')
            for owner,root in owners.items():
                row = self.connection.execute('SELECT blocks_root,projection_root,pending_root FROM owners WHERE owner=?',(owner,)).fetchone()
                if row is None or row[0] != root:
                    continue
                pending_event = self._event_ack.pop(owner, None)
                if pending_event is not None:
                    from stockagent.live.data_monitor_feature_events import advance
                    advance(self.connection, owner, root, pending_event)
                if row[1] == root and row[2] == EMPTY_PENDING_ROOT:
                    continue
                # The durable SQL head already proves this exact input root.
                # Its delivery queue can be discarded even if that queue alone
                # was damaged; field-math integrity is checked on its next use.
                try:
                    self._pending(owner,exists=True)
                except _OutboxProofError:
                    pass
                self.connection.execute('DELETE FROM pending_fields WHERE owner=?',(owner,))
                self.connection.execute('DELETE FROM outbox_roots WHERE owner=? AND root!=?',(owner,root))
                self.connection.execute('INSERT OR IGNORE INTO outbox_roots VALUES(?,?)',(owner,root))
                self.connection.execute('UPDATE owners SET projection_root=?,pending_root=? WHERE owner=?',
                                        (root,EMPTY_PENDING_ROOT,owner))

    def _prior(self, owner, *, trusted_counts=None):
        checkpoint = self.connection.execute(
            'SELECT abi,blocks_root,fields_root,field_layout,field_proof,field_count FROM owners WHERE owner=?', (owner,)).fetchone()
        if checkpoint is None:
            if (self.connection.execute('SELECT 1 FROM field_totals WHERE owner=? LIMIT 1',(owner,)).fetchone()
                    or self.connection.execute('SELECT 1 FROM owner_blocks WHERE owner=? LIMIT 1',(owner,)).fetchone()):
                raise _MathProofError('orphan owner state')
            return Counter(), {}, {}, False
        if checkpoint[0] != MATH_ABI:
            raise _MathProofError('math ABI changed')
        if trusted_counts is not None:
            counts, root = trusted_counts
            if root != checkpoint[1]:
                raise _MathProofError('owner source checkpoint differs from math state')
        else:
            counts = dict(self.connection.execute('SELECT key,n FROM owner_blocks WHERE owner=?', (owner,)))
            from stockagent.live.data_monitor_feature_events import validate_complete_counts
            valid = validate_complete_counts(self.connection, owner, counts, checkpoint[1])
            if (any(type(k) is not str or type(n) is not int or n <= 0 for k, n in counts.items())
                    or not valid):
                raise _MathProofError('owner block multiplicities corrupt')
        if checkpoint[3] not in (1,2):
            raise _MathProofError('unknown owner field layout')
        if checkpoint[4] == 2 and checkpoint[3] == 2:
            fields=_AuthenticatedFields(self.connection,owner,checkpoint[2],checkpoint[5])
            return counts if trusted_counts is not None else Counter(counts),fields,fields.encoded,True
        if checkpoint[4] != 1:
            raise _MathProofError('unknown field proof layout')
        table = 'field_totals_legacy_v1' if checkpoint[3] == 1 else 'field_totals'
        fields, encoded = {}, {}
        for name, body, digest in self.connection.execute(
                f'SELECT name,body,sha256 FROM {table} WHERE owner=?', (owner,)):
            if type(body) is not bytes or _digest(body) != digest:
                raise _MathProofError('field digest corrupt')
            try:
                value = private_json.loads(body)
            except (ValueError, TypeError) as error:
                raise _MathProofError('field encoding corrupt') from error
            if not _field_valid(value):
                raise _MathProofError('field state corrupt')
            fields[name], encoded[name] = value, (body, digest)
        if _root((name, value[1]) for name, value in encoded.items()) != checkpoint[2]:
            raise _MathProofError('field membership corrupt')
        if checkpoint[3] == 1:
            self.connection.execute('INSERT INTO field_totals SELECT * FROM field_totals_legacy_v1 WHERE owner=?', (owner,))
            self.connection.execute('DELETE FROM field_totals_legacy_v1 WHERE owner=?', (owner,))
        return counts if trusted_counts is not None else Counter(counts), fields, encoded, True

    def rows_event(self, dataset, snapshot, *, changed_only=False, publication_root=None):
        from stockagent.live.data_monitor_feature_events import event_rows
        return event_rows(self, dataset, snapshot, changed_only=changed_only, publication_root=publication_root)

    def _terms(self, key, block, *, decoded=None):
        body, codec, schema = block
        if _block_key(_digest(body), codec, _digest(schema)) != key:
            raise _MathProofError('block content corrupt')
        try:
            info = decode_footer_stats(body,codec) if decoded is None else decoded
            fields = private_json.loads(schema)
            values = info['non_null']
            if len(fields) != len(values):
                raise ValueError('footer vector shape changed')
            rows = int(info.get('count') or 0)
            return [(name, dtype, rows, int(isinstance(value, int)),
                     int(value) if isinstance(value, int) else 0)
                    for (name, dtype), value in zip(fields, values, strict=True)]
        except (TypeError, ValueError, KeyError) as error:
            raise _MathProofError('block terms corrupt') from error

    def rows(self, dataset, *, changed_only=False, prepared=None, publication_root=None):
        # Mutable freshly observed stats/schemas may retain their Python id
        # across calls. Only this call owns the memoized encodings.
        prepared = prepared or self.prepare(dataset,need_order=not changed_only)
        if type(prepared) is not MathInputs or prepared.dataset is not dataset:
            raise ValueError('math input frame belongs to another dataset')
        current,blocks,order = prepared.counts,prepared.blocks,prepared.order
        with self.connection:
            self.connection.execute('BEGIN IMMEDIATE')
            try:
                return self._update(dataset,current,blocks,order,changed_only=changed_only,
                                    publication_root=publication_root)
            except _OutboxProofError:
                # The sufficient statistics passed their own complete proof.
                # Repair only the delivery baseline, not the null vectors.
                for table in ('pending_fields','outbox_roots'):
                    self.connection.execute(f'DELETE FROM {table} WHERE owner=?',(dataset.dataset_id,))
                self.connection.execute('UPDATE owners SET pending_root=?,projection_root=NULL WHERE owner=?',
                                        (EMPTY_PENDING_ROOT,dataset.dataset_id))
                result,evidence=self._update(dataset,current,blocks,order,changed_only=False,
                                             publication_root=publication_root)
                evidence['state']='repaired_outbox'
                evidence['projection_recovery']=True
                return result,evidence
            except (_MathProofError,ProofError):
                # Local recovery only: unchanged owners and the public head
                # remain intact if reconstruction itself fails or is killed.
                old_keys = [row[0] for row in self.connection.execute('SELECT key FROM owner_blocks WHERE owner=?',
                                                                    (dataset.dataset_id,))]
                for table in ('field_totals','owner_blocks','owners','pending_fields','outbox_roots'):
                    self.connection.execute(f'DELETE FROM {table} WHERE owner=?', (dataset.dataset_id,))
                if self.connection.execute("SELECT 1 FROM sqlite_schema WHERE name='field_totals_legacy_v1'").fetchone():
                    self.connection.execute('DELETE FROM field_totals_legacy_v1 WHERE owner=?', (dataset.dataset_id,))
                ProofMap.retire(self.connection,'monitor.fields:'+dataset.dataset_id)
                result,evidence = self._update(dataset,current,blocks,order,changed_only=changed_only,
                                              publication_root=publication_root)
                self._collect_blocks(set(old_keys)-current.keys())
                evidence['state'] = 'repaired_owner'
                return result, evidence

    @staticmethod
    def _seed(dataset):
        """First-owner initialization: column reductions run in native sum.

        This is all new input for this owner, not a generation/expiry fallback.
        Avoid a Python operation per cell when building the one-time index.
        """
        fields = {}
        for schema_id, members in dataset.by_schema.items():
            rows = sum(int(info.get('count') or 0) for info in members)
            columns = zip(*(info['non_null'] for info in members), strict=True)
            for (name, dtype), values in zip(dataset.schemas[schema_id], columns, strict=True):
                field = fields.setdefault(name, dict(types={},files=0,rows=0,known=0,total=0))
                field['types'][dtype] = field['types'].get(dtype, 0)+len(members)
                field['files'] += len(members)
                field['rows'] += rows
                try:
                    total = sum(values)
                except TypeError:
                    total = None
                if type(total) is int:
                    field['known'] += len(values)
                    field['total'] += total
                else:
                    known = [value for value in values if isinstance(value, int)]
                    field['known'] += len(known)
                    field['total'] += sum(known)
        return fields

    def _update(self,dataset,current,blocks,order,*,changed_only,publication_root,event_counts=None,seed_from_blocks=False):
        owner = dataset.dataset_id
        prior, fields, encoded, exists = self._prior(owner, trusted_counts=(
            (event_counts, event_counts.prior_root) if event_counts is not None else None))
        fields_read=0 if isinstance(fields,_AuthenticatedFields) or not exists else len(fields)
        self._pending(owner,exists=exists)
        changed = (event_counts.deltas if event_counts is not None else
                   {key: current[key]-prior[key] for key in current.keys() | prior.keys()
                    if current[key] != prior[key]})
        if not exists:
            fields = {} if seed_from_blocks else self._seed(dataset)
        dirty = set(fields) if not exists else set()
        schema_writes = block_writes = 0
        ensured_schemas = set()
        contribution_groups = {}
        for key, delta in changed.items():
            block = blocks.get(key)
            if block is None:
                block = self._stored_block(key)
            if block is None:
                raise _MathProofError('previous block missing')
            if exists or seed_from_blocks:
                body,codec,schema = block
                if _block_key(_digest(body),codec,_digest(schema)) != key:
                    raise _MathProofError('block content corrupt')
                try:
                    decoded = decode_footer_stats(body,codec) if codec == 1 else None
                except (TypeError,ValueError,KeyError) as error:
                    raise _MathProofError('block terms corrupt') from error
                # Bounds/clock changes cannot affect integer/null sums. Fold
                # equivalent guarded vectors before entering Python per-cell
                # math. Unknown legacy shapes retain their original reducer.
                group = ((_digest(schema),_digest(_encode_known([decoded['count'],decoded['non_null']])))
                         if decoded is not None else (key,None))
                if group in contribution_groups:
                    contribution_groups[group][3] += delta
                else:
                    contribution_groups[group] = [key,block,decoded,delta]
            if key in blocks:
                body, codec, schema = block
                schema_key = _digest(schema)
                if schema_key not in ensured_schemas:
                    stored = self.connection.execute('SELECT body FROM schemas WHERE key=?',(schema_key,)).fetchone()
                    if stored is None:
                        self.connection.execute('INSERT INTO schemas VALUES(?,?)',(schema_key,schema))
                        schema_writes += 1
                    elif stored[0] != schema:
                        self.connection.execute('UPDATE schemas SET body=? WHERE key=?',(schema,schema_key))
                        schema_writes += 1
                    ensured_schemas.add(schema_key)
                stored = self.connection.execute('SELECT body,codec,schema_key FROM blocks WHERE key=?',(key,)).fetchone()
                if stored is None:
                    self.connection.execute('INSERT INTO blocks VALUES(?,?,?,?)',(key,body,codec,schema_key))
                    block_writes += 1
                elif stored != (body,codec,schema_key):
                    self.connection.execute('UPDATE blocks SET body=?,codec=?,schema_key=? WHERE key=?',
                                            (body,codec,schema_key,key))
                    block_writes += 1
                if self._legacy_inline:
                    self.connection.execute('DELETE FROM blocks_legacy_inline_v1 WHERE key=?',(key,))
            if current[key]:
                self.connection.execute('INSERT INTO owner_blocks VALUES(?,?,?) ON CONFLICT(owner,key) '
                                        'DO UPDATE SET n=excluded.n', (owner, key, current[key]))
            else:
                self.connection.execute('DELETE FROM owner_blocks WHERE owner=? AND key=?', (owner, key))
        applied = 0
        for key,block,decoded,delta in contribution_groups.values():
            if not delta:
                continue
            applied += 1
            for name,dtype,rows,known,total in self._terms(key,block,decoded=decoded):
                field=fields.setdefault(name,dict(types={},files=0,rows=0,known=0,total=0))
                field['types'][dtype]=field['types'].get(dtype,0)+delta
                if field['types'][dtype] == 0:
                    del field['types'][dtype]
                field['files'] += delta
                field['rows'] += delta*rows
                field['known'] += delta*known
                field['total'] += delta*total
                dirty.add(name)
        writes = 0
        actual_changes = set()
        for name in sorted(dirty):
            field = fields[name]
            if field['files'] == 0:
                if any(field[k] for k in ('rows', 'known', 'total')) or field['types']:
                    raise _MathProofError('inconsistent zero field')
                del fields[name]
                encoded.pop(name, None)
                self.connection.execute('DELETE FROM field_totals WHERE owner=? AND name=?', (owner, name))
                writes += 1
                actual_changes.add(name)
                continue
            if not _field_valid(field):
                raise _MathProofError('invalid delta field')
            body = _encode_known(field)
            if name not in encoded or encoded[name][0] != body:
                digest = _digest(body)
                if name in encoded:
                    self.connection.execute('UPDATE field_totals SET body=?,sha256=? WHERE owner=? AND name=?',
                                            (body,digest,owner,name))
                else:
                    self.connection.execute('INSERT INTO field_totals VALUES(?,?,?,?)',(owner,name,body,digest))
                encoded[name] = (body, digest)
                writes += 1
                actual_changes.add(name)
        if isinstance(fields,_AuthenticatedFields):
            field_proof=fields.seal(actual_changes)
        else:
            namespace='monitor.fields:'+owner
            ProofMap.retire(self.connection,namespace)
            field_proof=ProofMap(self.connection,namespace)
            field_proof.update({name:value[1] for name,value in encoded.items()})
        if order is not None and fields.keys() != order.keys():
            raise _MathProofError('field membership inconsistent')
        for name in sorted(actual_changes):
            self.connection.execute('INSERT OR IGNORE INTO pending_fields VALUES(?,?)',(owner,name))
        prior_root = event_counts.prior_root if event_counts is not None else _root(prior.items())
        facts_root = event_counts.seal() if event_counts is not None else _root(current.items())
        for root in (prior_root, facts_root):
            self.connection.execute('INSERT OR IGNORE INTO outbox_roots VALUES(?,?)',(owner,root))
        pending = self._pending(owner,exists=False)
        recovery = (publication_root is not None and not self.connection.execute(
            'SELECT 1 FROM outbox_roots WHERE owner=? AND root=?',(owner,publication_root)).fetchone())
        self.connection.execute('INSERT INTO owners(owner,abi,source_root,blocks_root,fields_root,field_layout,pending_root,field_proof,field_count) '
            'VALUES(?,?,?,?,?,2,?,2,?) ON CONFLICT(owner) DO UPDATE '
            'SET abi=excluded.abi,source_root=excluded.source_root,blocks_root=excluded.blocks_root,fields_root=excluded.fields_root,'
            'field_layout=2,pending_root=excluded.pending_root,field_proof=2,field_count=excluded.field_count',
            (owner,MATH_ABI,dataset.source_observation_root,facts_root,
             field_proof.root,_digest(_encode_known(pending)),field_proof.size))
        # Reclaim only keys actually removed by this owner, using the reverse
        # index; do not sweep the entire history on every refresh.
        self._collect_blocks((key for key in changed if current[key] == 0) if event_counts is not None
                             else prior.keys()-current.keys())
        emitted = set(fields) if not changed_only or recovery else set(pending) if publication_root is not None else dirty
        names = order if order is not None else sorted(name for name in emitted if name in fields)
        by_field = {name: dict(types=set(fields[name]['types']), files_with_field=fields[name]['files'],
                              rows_with_field=fields[name]['rows'], non_null_known_files=fields[name]['known'],
                              verified_non_null=fields[name]['total']) for name in names if name in emitted}
        return dataset._render_rows(by_field), dict(
            state='incremental' if exists else 'created_owner', global_rebuilds=0,
            changed_block_keys=len(changed), block_terms_decoded=len(changed),
            field_rows_written=writes,field_rows_read=fields.reads if isinstance(fields,_AuthenticatedFields) else fields_read,
            field_proof=dict(field_proof.metrics),stats_references=(event_counts.references if event_counts is not None else sum(current.values())),
            fields_total=len(fields),deleted_fields=sorted(name for name in (set(pending) if publication_root is not None else dirty) if name not in fields),
            schema_rows_written=schema_writes,block_rows_written=block_writes,
            facts_root=facts_root,projection_recovery=bool(recovery),pending_fields=len(pending),
            contribution_groups_applied=applied)
