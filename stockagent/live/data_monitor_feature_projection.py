"""Versioned feature facts plus shared owner context; no periodic full JSON.

SQLite WAL gives readers a transaction snapshot while the original monitor
writer publishes changed fields. Immutable generation metadata is selected by
an atomically replaced small descriptor. Old generations survive an interrupted
descriptor publication. A legacy full response is materialized only on request.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
from itertools import islice

from downloader.artifact_io import atomic_write_bytes
from stockagent.live import data_monitor_dashboard as dashboard
from stockagent import private_json
from stockagent.live.data_monitor_inventory import FeatureDataset
from stockagent.live.data_monitor_feature_pages import feature_page_revision


FORMAT = 'data-monitor-feature-projection-v2'
APPLICATION_ID = 0x53414650
FACT_KEYS = ('field', 'types', 'files_with_field', 'verified_partial_rows_with_field',
             'verified_partial_non_null', 'non_null_known_files')


def _encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()


def _sha(body):
    return hashlib.sha256(body).hexdigest()


def _path(output, layout=3):
    name = {1:'public.sqlite3',2:'public.v2.sqlite3',3:'public.v3.sqlite3'}[layout]
    return output.with_name(f'.{output.name}.projection-cache')/name


def _regular(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o022:
        raise ValueError('untrusted feature projection file')
    return info


def _signature(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _checked(body, digest):
    if type(body) is not bytes or _sha(body) != digest:
        raise ValueError('feature projection digest mismatch')
    return private_json.loads(body)


class FeatureProjectionStore:
    def __init__(self, output: Path):
        self.output, self.path = Path(output), _path(Path(output))
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.path.exists():
            _regular(self.path)
        self.connection = sqlite3.connect(self.path, timeout=30.)
        try:
            application = self.connection.execute('PRAGMA application_id').fetchone()[0]
            if application not in (0, APPLICATION_ID):
                raise ValueError('unknown feature projection database')
            if application == 0:
                if self.connection.execute('SELECT 1 FROM sqlite_schema LIMIT 1').fetchone():
                    raise ValueError('unowned feature projection database')
                self.connection.executescript(f'''
                    PRAGMA application_id={APPLICATION_ID}; PRAGMA user_version=3;
                    CREATE TABLE generations(id INTEGER PRIMARY KEY AUTOINCREMENT,body BLOB NOT NULL,sha256 TEXT NOT NULL);
                    CREATE TABLE facts(owner TEXT NOT NULL,field TEXT NOT NULL,start INTEGER NOT NULL,
                        end INTEGER,body BLOB NOT NULL,sha256 TEXT NOT NULL,PRIMARY KEY(owner,field,start)) WITHOUT ROWID;
                    CREATE UNIQUE INDEX facts_current ON facts(owner,field) WHERE end IS NULL;
                    CREATE INDEX facts_history ON facts(owner,end);
                    CREATE INDEX facts_expiry ON facts(end) WHERE end IS NOT NULL;
                    CREATE TABLE owner_sizes(owner TEXT PRIMARY KEY,n INTEGER NOT NULL CHECK(n>=0)) WITHOUT ROWID;
                ''')
            if self.connection.execute('PRAGMA user_version').fetchone()[0] != 3:
                raise ValueError('unsupported feature projection version')
            self.connection.execute('PRAGMA journal_mode=WAL')
            option = getattr(sqlite3,'SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE',None)
            if option is None or not hasattr(self.connection,'setconfig'):
                raise ValueError('read-only WAL consumers require checkpoint-on-close control')
            # Preserve readable WAL/SHM sidecars when this short-lived writer
            # closes. The hardened gateway cannot create them in a read-only
            # source mount. FULL commit sync and automatic checkpoints remain.
            self.connection.setconfig(option,True)
            self.connection.execute('PRAGMA synchronous=FULL')
        except BaseException:
            self.connection.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.connection.close()

    def current(self):
        row = self.connection.execute('SELECT body,sha256 FROM generations ORDER BY id DESC LIMIT 1').fetchone()
        return _checked(*row) if row else None

    def publish(self, header, owners, updates, *, abi, proof=None, activate=True, replace_owners=()):
        """Commit only changed fact rows; descriptor publication is the last step.

        ``updates[owner]`` contains changed raw fields and deleted field names.
        Common files_total/bounds/labels never appear in per-field storage.
        """
        written = 0
        with self.connection:
            self.connection.execute('BEGIN IMMEDIATE')
            previous = self.current()
            if previous and previous['schema_version'] != self.connection.execute('PRAGMA schema_version').fetchone()[0]:
                raise ValueError('feature projection schema changed outside its owner')
            sizes = dict(self.connection.execute('SELECT owner,n FROM owner_sizes'))
            touched = set(updates)
            generation = self.connection.execute('INSERT INTO generations(body,sha256) VALUES(?,?)', (b'', '')).lastrowid
            for owner in (set((previous or {}).get('owners', {}))-owners.keys()):
                count = self.connection.execute('UPDATE facts SET end=? WHERE owner=? AND end IS NULL', (generation, owner)).rowcount
                sizes[owner] = sizes.get(owner,0)-count
                touched.add(owner)
            for owner, (rows, deleted) in updates.items():
                if owner not in owners:
                    raise ValueError('update without current owner')
                if owner in replace_owners:
                    count = self.connection.execute('UPDATE facts SET end=? WHERE owner=? AND end IS NULL', (generation, owner)).rowcount
                    sizes[owner] = sizes.get(owner,0)-count
                for name in deleted:
                    count = self.connection.execute('UPDATE facts SET end=? WHERE owner=? AND field=? AND end IS NULL',
                                                   (generation, owner, name)).rowcount
                    written += count
                    sizes[owner] = sizes.get(owner,0)-count
                for row in rows:
                    if row['dataset_id'] != owner:
                        raise ValueError('field update changed owner')
                    value = {key: row[key] for key in FACT_KEYS}
                    body = _encode(value)
                    old = self.connection.execute('SELECT body,sha256 FROM facts WHERE owner=? AND field=? AND end IS NULL',
                                                  (owner, row['field'])).fetchone()
                    if old is not None and old[0] == body and old[1] == _sha(body):
                        continue
                    self.connection.execute('UPDATE facts SET end=? WHERE owner=? AND field=? AND end IS NULL',
                                            (generation, owner, row['field']))
                    self.connection.execute('INSERT INTO facts VALUES(?,?,?,NULL,?,?)',
                                            (owner, row['field'], generation, body, _sha(body)))
                    sizes[owner] = sizes.get(owner,0)+int(old is None)
                    written += 1
            if any(count<0 for count in sizes.values()):
                raise ValueError('negative feature projection cardinality')
            if any(sizes.get(owner, 0) != item['fields'] for owner, item in owners.items()):
                raise ValueError('incomplete incremental feature projection')
            for owner in sorted(touched):
                if owner not in owners:
                    if sizes[owner] != 0:
                        raise ValueError('retired owner still has active fields')
                    self.connection.execute('DELETE FROM owner_sizes WHERE owner=?',(owner,))
                elif self.connection.execute('SELECT 1 FROM owner_sizes WHERE owner=?',(owner,)).fetchone():
                    self.connection.execute('UPDATE owner_sizes SET n=? WHERE owner=?',(sizes.get(owner,0),owner))
                else:
                    self.connection.execute('INSERT INTO owner_sizes VALUES(?,?)',(owner,sizes.get(owner,0)))
            if sum(item['fields'] for item in owners.values()) != header['summary']['fields']:
                raise ValueError('feature summary cardinality mismatch')
            info = _regular(self.path)
            document = dict(format=FORMAT, abi=abi, header=header, owners=owners,
                            proof=proof or {},
                            database_identity=[info.st_dev, info.st_ino],
                            schema_version=self.connection.execute('PRAGMA schema_version').fetchone()[0])
            body = _encode(document)
            digest = _sha(body)
            self.connection.execute('UPDATE generations SET body=?,sha256=? WHERE id=?', (body, digest, generation))
        descriptor = dict(format=FORMAT, schema_version=2, read_only=True, production_control_possible=False,
                          generation=generation, generation_sha256=digest, fields=header['summary']['fields'],
                          database_layout=3)
        receipt = dict(generation=generation, field_rows_written=written,
                       descriptor_bytes=len(_encode(descriptor))+1, descriptor=descriptor)
        if activate:
            self.activate(receipt)
        return receipt

    def activate(self, receipt):
        previous = None
        try:
            previous = load_feature_projection(self.output)
        except (OSError, ValueError):
            pass
        atomic_write_bytes(self.output, _encode(receipt['descriptor'])+b'\n', durable=True)
        # Reader transactions retain their WAL snapshot. Indexed retirement
        # visits expired versions only; no sweep of all current field facts.
        cutoff = min(receipt['generation']-4, previous.descriptor['generation']) if previous is not None else 0
        if cutoff > 0:
            with self.connection:
                self.connection.execute('DELETE FROM facts WHERE end IS NOT NULL AND end<=?', (cutoff,))
                self.connection.execute('DELETE FROM generations WHERE id<?', (cutoff,))


def load_feature_projection(output: Path, *, descriptor=None):
    """Return None for legacy snapshots; never parse their complete JSON here."""
    output = Path(output)
    if descriptor is None:
        signature = _signature(_regular(output))
        with output.open('rb') as stream:
            if _signature(os.fstat(stream.fileno())) != signature:
                raise ValueError('feature descriptor changed during open')
            prefix = stream.read(160)
            if re.search(rb'"format"\s*:\s*"'+FORMAT.encode()+b'"', prefix) is None:
                return None
            stream.seek(0)
            body = stream.read(2*1024*1024+1)
            if _signature(os.fstat(stream.fileno())) != signature:
                raise ValueError('feature descriptor changed during read')
        if _signature(_regular(output)) != signature:
            raise ValueError('feature descriptor changed during read')
        if len(body) > 2*1024*1024:
            raise ValueError('oversized feature projection descriptor')
        descriptor = json.loads(body)
    else:
        signature = _signature(_regular(output))
    if descriptor.get('format') != FORMAT:
        return None
    if (descriptor.get('schema_version') != 2 or descriptor.get('read_only') is not True
            or descriptor.get('production_control_possible') is not False
            or type(descriptor.get('generation')) is not int or descriptor['generation'] < 1
            or type(descriptor.get('fields')) is not int or descriptor['fields'] < 0
            or type(descriptor.get('database_layout',1)) is not int or descriptor.get('database_layout',1) not in (1,2,3)):
        raise ValueError('invalid feature projection descriptor')
    return FactoredFeatureIndex(output, descriptor, signature)


@dataclass(frozen=True)
class FeatureSnapshot:
    body: bytes
    source_signature: tuple[int, ...]
    source_sha256: str
    representation: str


def materialize_feature_body(output: Path, body: bytes) -> bytes:
    """Explicit export of a captured descriptor; legacy bytes stay unchanged."""
    if FORMAT.encode() not in body[:160]:
        return body
    descriptor = json.loads(body)
    index = load_feature_projection(output, descriptor=descriptor)
    return index.materialize_body()+b'\n' if index is not None else body


def read_feature_snapshot(output: Path) -> FeatureSnapshot:
    """Read one stable input for offline consumers, keeping both hash meanings.

    source_sha256 always hashes the actual named source file (descriptor or
    legacy JSON). body is the complete logical v1 snapshot for existing tools.
    Its own SHA can be recorded independently when saving an input capsule.
    """
    output = Path(output)
    signature = _signature(_regular(output))
    with output.open('rb') as stream:
        if _signature(os.fstat(stream.fileno())) != signature:
            raise ValueError('feature source changed during open')
        source = stream.read()
        if _signature(os.fstat(stream.fileno())) != signature:
            raise ValueError('feature source changed during read')
    body = materialize_feature_body(output, source)
    if _signature(_regular(output)) != signature:
        raise ValueError('feature source changed during export')
    return FeatureSnapshot(body,signature,_sha(source),'legacy_json' if body is source else FORMAT)


class FactoredFeatureIndex:
    def __init__(self, output, descriptor, signature):
        self.output, self.descriptor, self.source_signature = output, descriptor, signature
        self.revision = feature_page_revision(signature)

    @contextmanager
    def _view(self):
        layout = self.descriptor.get('database_layout',1)
        path = _path(self.output,layout)
        info = _regular(path)
        connection = sqlite3.connect(path.absolute().as_uri()+'?mode=ro', uri=True, timeout=30.)
        try:
            connection.execute('PRAGMA query_only=ON')
            connection.execute('BEGIN')
            if (connection.execute('PRAGMA application_id').fetchone()[0] != APPLICATION_ID
                    or connection.execute('PRAGMA user_version').fetchone()[0] != layout):
                raise ValueError('unknown feature projection database')
            row = connection.execute('SELECT body,sha256 FROM generations WHERE id=?',
                                     (self.descriptor['generation'],)).fetchone()
            if row is None or row[1] != self.descriptor.get('generation_sha256'):
                raise ValueError('feature projection generation unavailable')
            doc = _checked(*row)
            if (doc.get('format') != FORMAT or doc.get('database_identity') != [info.st_dev, info.st_ino]
                    or doc.get('schema_version') != connection.execute('PRAGMA schema_version').fetchone()[0]
                    or doc['header']['summary']['fields'] != self.descriptor['fields']):
                raise ValueError('feature projection binding mismatch')
            yield connection, doc
        finally:
            connection.close()

    @staticmethod
    def _owners(doc):
        order = {name: index for index, name in enumerate(dashboard._MARKET_CATEGORY_LABELS)}
        return sorted((item for item in doc['owners'].values() if item['fields']), key=lambda item: (
            order.get(item['metadata'][2], 99), str(item['metadata'][1]),
            str(item['metadata'][0]), item['dataset_id']))

    @staticmethod
    def _rows(owner, records,*,ordered=False):
        if ordered:
            # SQL already orders a single owner's fields. Render bounded
            # transient groups instead of retaining all decoded fields, a
            # second raw row list and the final public rows simultaneously.
            # Every field still passes the same checksum and canonical render.
            result=[];iterator=iter(records)
            while batch:=list(islice(iterator,512)):
                result.extend(FactoredFeatureIndex._rows(owner,batch))
            return result
        fields = {}
        for name, body, digest in records:
            value = _checked(body, digest)
            if value.get('field') != name:
                raise ValueError('feature projection field mismatch')
            fields[name] = dict(types=value['types'], files_with_field=value['files_with_field'],
                rows_with_field=value['verified_partial_rows_with_field'],
                non_null_known_files=value['non_null_known_files'],
                verified_non_null=value['verified_partial_non_null'] or 0)
        dataset = FeatureDataset(owner['dataset_id'], owner['files_total'], owner['valid_files'],
            owner['source_observation_root'], {}, {}, {k:owner[k] for k in ('first','last','bounds_state')})
        title, provider, category, _label = owner['metadata']
        return dashboard.build_data_monitor_feature_inventory(Path('.'),
            monitor_status={'sources':[dict(id=owner['dataset_id'], title=title, provider=provider, market_category=category)]},
            inventory=dict(rows=dataset._render_rows(fields),datasets_with_schema=1,datasets_total=1,
                           files_with_schema=owner['valid_files'],files_total=owner['files_total'],state='partial',basis=''))['rows']

    def materialize(self):
        with self._view() as (connection, doc):
            rows = []
            generation = self.descriptor['generation']
            for owner in self._owners(doc):
                records = connection.execute('SELECT field,body,sha256 FROM facts WHERE owner=? AND start<=? '
                    'AND (end IS NULL OR end>?) ORDER BY field', (owner['dataset_id'], generation, generation))
                restored = self._rows(owner, records,ordered=True)
                if len(restored) != owner['fields']:
                    raise ValueError('feature projection missing fields')
                rows.extend(restored)
            return {**doc['header'], 'rows':rows}

    def materialize_body(self):
        """Encode the complete legacy JSON without retaining all decoded rows.

        Keep one SQLite snapshot, the canonical renderer/checksums, exact key
        order and float spelling. No partial output escapes a failed row check.
        """
        with self._view() as (connection, doc):
            header=dict(doc['header']);header['rows']=None
            parts=[b'{'];generation=self.descriptor['generation']
            for position,(key,value) in enumerate(header.items()):
                if position:parts.append(b',')
                parts.extend((_encode(key),b':'))
                if key!='rows':
                    parts.append(_encode(value));continue
                parts.append(b'[');emitted=False
                for owner in self._owners(doc):
                    records=connection.execute('SELECT field,body,sha256 FROM facts WHERE owner=? AND start<=? '
                        'AND (end IS NULL OR end>?) ORDER BY field',(owner['dataset_id'],generation,generation))
                    count=0
                    while batch:=records.fetchmany(512):
                        restored=self._rows(owner,batch);count+=len(restored)
                        if restored:
                            if emitted:parts.append(b',')
                            parts.append(_encode(restored)[1:-1]);emitted=True
                    if count!=owner['fields']:
                        raise ValueError('feature projection missing fields')
                parts.append(b']')
            parts.append(b'}')
            return b''.join(parts)

    def page(self, *, offset, limit, search='', category='all', source='all', requested_revision=None):
        reset = requested_revision is not None and requested_revision != self.revision
        if reset:
            offset = 0
        query, total, selected = search.strip().lower(), 0, []
        with self._view() as (connection, doc):
            owners = self._owners(doc)
            categories, sources = {}, []
            for owner in owners:
                title, provider, market, label = owner['metadata']
                categories.setdefault(market, label)
                sources.append(dict(id=owner['dataset_id'], label=f'{title} · {provider}'))
            generation = self.descriptor['generation']
            for owner in owners:
                title, provider, market, label = owner['metadata']
                if (source != 'all' and owner['dataset_id'] != source) or (category != 'all' and market != category):
                    continue
                clause = 'owner=? AND start<=? AND (end IS NULL OR end>?)'
                parameters = [owner['dataset_id'], generation, generation]
                count = owner['fields']
                if query:
                    fixed = '\0'.join(str(v).lower() for v in (owner['dataset_id'],title,provider,label))
                    connection.create_function('feature_match', 1, lambda field: int(query in field.lower()+'\0'+fixed))
                    clause += ' AND feature_match(field)'
                    count = connection.execute('SELECT COUNT(*) FROM facts WHERE '+clause, parameters).fetchone()[0]
                if total+count > offset and len(selected) < limit:
                    records = connection.execute('SELECT field,body,sha256 FROM facts WHERE '+clause+
                        ' ORDER BY field LIMIT ? OFFSET ?', [*parameters,limit-len(selected),max(0,offset-total)])
                    selected.extend(self._rows(owner, records))
                total += count
            return dict(schema_version=1,read_only=True,production_control_possible=False,
                generated_at_utc=doc['header'].get('generated_at_utc'),revision=self.revision,
                reset_required=reset,offset=offset,limit=limit,matching_total=total,
                has_more=offset+len(selected)<total,summary=doc['header']['summary'],
                filters=dict(categories=tuple(dict(id=k,label=v) for k,v in categories.items()),sources=tuple(sources)),rows=selected)
