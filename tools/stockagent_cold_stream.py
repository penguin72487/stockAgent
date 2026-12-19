"""Stream one explicitly pinned historical generation through the existing pinned_parts API."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
import os
from pathlib import Path
from time import perf_counter

import pyarrow as pa

from stockagent.data import parquet_lineage
from tools import stockagent_cold_history as cold
from tools import stockagent_cold_registry as registry


try:
    _READER_SOURCE = cold.digest(Path(__file__).read_bytes())
except OSError:
    _READER_SOURCE = None


class MissingPrefix(ValueError):
    """A protected historical prefix has no exact selected substitute."""


class References:
    """Retain just one pack's authenticated directory and control map in memory."""
    def __init__(self, archive, root, expected, *, retained=None):
        self.archive, self.root, self.pin = archive, Path(root), expected
        self.scope = registry.document(self.root, expected)
        cold.need(self.scope['contract'] == registry.CONTRACT and self.scope['scope'] == archive.index['scope']
                  and self.scope['atlas_scope'] == archive.index['atlas_scope'])
        self.retained_pin = retained
        self.retained = None
        if retained is not None:
            self.retained = registry.document(self.root, retained)
            cold.need(self.retained['contract'] == registry.CONTRACT+'.retained'
                      and self.retained['references'] == expected
                      and self.retained['retirement_authority'] is False)
        self._active = self._directory = None

    def lookup(self, ordinal):
        cold.need(type(ordinal) is int and ordinal >= 0)
        row = self.archive.index['rows'][str(ordinal)]
        batch = row['batch']
        descriptor = self.scope['packs'][batch]
        cold.need(cold.history._digest(self.archive.index['batches'][batch]) == descriptor['binding'])
        if self._active != batch:
            data = registry.document(self.root, descriptor['index'])
            cold.need(data['batch'] == batch and data['binding'] == descriptor['binding']
                      and data['contract'] == registry.CONTRACT+'.pack')
            retained_rows = {}
            if self.retained is not None:
                entry = self.retained['packs'][batch]
                cold.need(entry['map'] == descriptor['index'])
                held = registry.document(self.root, entry['index'])
                cold.need(held['contract'] == registry.CONTRACT+'.retained.pack'
                          and held['parent'] == descriptor['index'])
                retained_rows = held['rows']
            self._held = retained_rows
            self._active, self._map, self._directory = batch, data, None
        part = self._map['rows'][str(ordinal)]
        cold.need(part['binding'] == cold.history._digest(row))
        return row, part

    def _links(self, part, group, ordinal):
        for i in part['groups'][group]:
            name, key, size, sig = part['files'][i]
            held = sig is None and self.retained is not None
            if held:
                match = self._held[str(ordinal)][name]
                cold.need(match[:2] == [key, size])
                sig = match[2]
            yield (name, key, size, sig, held)

    def pins(self, ordinal):
        """Expose exact immutable generations with the number of missing prefix references."""
        row, part = self.lookup(ordinal)
        for generation, control, group, location, size in part['versions']:
            files = self._links(part, group, ordinal)
            yield (self.archive.recipe(row['market'], ordinal, generation, control), size,
                   sum(entry[3] is None for entry in files))

    def open_version(self, pin, *, expected_lineage=None, projection=None):
        cold.need(type(pin) is cold.ColdPin and pin == self.archive.recipe(
            pin.market, pin.ordinal, pin.generation, pin.control))
        row, part = self.lookup(pin.ordinal)
        matches = [v for v in part['versions'] if v[:2] == [pin.generation, pin.control]]
        cold.need(len(matches) == 1)
        _, _, group, location, rows = matches[0]
        links = tuple(self._links(part, group, pin.ordinal))
        if any(item[3] is None for item in links):
            raise MissingPrefix('historical generation requires an unsealed or unselected prefix')
        controls = [data for g, data in self.archive._controls(pin.market, pin.ordinal) if g == pin.generation]
        cold.need(len(controls) == 1)
        doc, schema, lineage = cold.generation(controls[0], pin, row)
        if expected_lineage is not None:
            parquet_lineage.assert_receipt(lineage, {'source': expected_lineage})
        cold.need(doc['rows'] == rows and len(doc['members']) == len(links)+1)
        for m, item in zip(doc['members'][:-1], links, strict=True):
            cold.need(item[:3] == (m['path'].rsplit('/', 1)[-1], m['sha256'], m['bytes'])
                      and len(item[3]) == 5 and item[3][2] == m['bytes'])
        return Generation(self, pin, row, location, links, doc, schema, lineage, projection=projection)

    def tail(self, pin, row, location, member, audit):
        self.lookup(pin.ordinal)
        key = row['batch']
        batch = self.archive.index['batches'][key]
        with cold.Ranges(self.archive.pack_root/(key+'.pack'), 384 << 20, readonly=True,
                         expected=batch['signature']) as src:
            if self._directory is None:
                self._directory = cold.directory(src, key, self.archive.index['scope'], batch['index_sha256'])[0]
            table = self._directory[pin.ordinal]
            leaf = member['path'].rsplit('/', 1)[-1]
            cold.need(table['atlas'] == row['atlas'] and table['primary'] == row['primary']
                      and table['primary_generation'] == row['primary_generation']
                      and table['cohort'] == row['cohort'] and type(location) is int
                      and 0 <= location < len(table['members'])
                      and table['members'][location][:3] == [leaf, member['sha256'], member['bytes']])
            before, calls = src.bytes, src.calls
            def donor(*args):
                payload = self.archive._primary(row, *args)
                audit['donor_bytes'] += len(payload)
                return payload
            data, dictionary = cold.select_frame(table, member, src.read, donor)
            audit.update(index_bytes=before, frame_bytes=src.bytes-before, frames=src.calls-calls)
        return data, dictionary


def _sequential(path, sig):
    started = perf_counter()
    with cold.Ranges(path, sig[2], expected=sig, readonly=True) as source:
        data = source.read(0, source.size)
    return data, perf_counter()-started


class Generation:
    """Exact generation, including its historical prefix. Publication requires verify() after consumption."""
    def __init__(self, refs, pin, row, location, links, doc, schema, lineage, *, projection=None):
        self._refs, self.pin, self._row = refs, pin, row
        self._location, self._links, self._members = location, links, doc['members']
        self.schema, self.identity, self.rows = schema, lineage, doc['rows']
        if projection is not None:
            from tools.stockagent_typed_projection import TypedProof
            cold.need(type(projection) is TypedProof)
        self._projection = projection
        self._bound = self._binding()
        self._success = None
        self.audit = {}

    def _binding(self):
        return (self.pin, self.rows, self._location, self._refs.pin, cold.history._digest(self.identity),
                cold.history._digest([self._row, self._links, self._members]),
                cold.digest(self.schema.serialize().to_pybytes()), self._refs.retained_pin, self._projection)

    @property
    def path(self):
        return 'sealed:'+self.pin.generation

    def verify(self):
        cold.need(self._bound == self._binding() and self._success == self._bound
                  and self.audit['complete'] and self.audit['rows'] == self.rows
                  and self.audit['parts'] == len(self._members))

    def snapshot_record(self):
        self.verify()
        return dict(pin=asdict(self.pin), lineage_sha256=self._bound[4], references=self._refs.pin,
                    primary_generation=self._row['primary_generation'], dictionary_sha256=self._dictionary,
                    retained_references=self._refs.retained_pin if self.audit['retained_parts'] else None)

    def _path(self, link):
        archive = self._refs.archive
        root = Path(archive.selected_roots[self.pin.market])
        folder = self._row['folder'] if link[4] else self._row['primary_folder']
        path = root/folder/link[0]
        cold.need(str(root) == archive.index['roots'][self.pin.market] and root.name == 'data_'+self.pin.market
                  and path.is_relative_to(root) and '..' not in path.parts)
        return path

    def _pieces(self, audit):
        # One sequential read per file. Overlap I/O of just the next member with typed verification.
        if self._links:
            with ThreadPoolExecutor(max_workers=1) as io:
                def start(index):
                    link = self._links[index]
                    return io.submit(_sequential, self._path(link), link[3])
                pending = start(0)
                for i, link in enumerate(self._links):
                    begin = perf_counter()
                    data, seconds = pending.result()
                    audit['wait_seconds'] += perf_counter()-begin
                    audit['read_seconds'] += seconds
                    audit['sequential_reads'] += 1
                    audit['prefix_bytes'] += len(data)
                    if link[4]:
                        audit['retained_parts'] += 1
                        audit['retained_bytes'] += len(data)
                    pending = start(i+1) if i+1 < len(self._links) else None
                    yield data
                    del data
        start_tail = perf_counter()
        data, self._dictionary = self._refs.tail(self.pin, self._row, self._location, self._members[-1], audit)
        audit['tail_seconds'] = perf_counter()-start_tail
        yield data

    def iter_tables(self, *, columns=None):
        """Consume to exhaustion and call verify before using a result as a completed generation."""
        self._success = None
        cold.need(self._binding() == self._bound)
        if columns is not None:
            cold.need(isinstance(columns, (tuple, list)) and len(columns) == len(set(columns)) > 0
                      and set(columns) <= set(self.schema.names))
        from tools import stockagent_typed_projection as evidence

        engine = evidence.engine()
        proof = self._projection
        if proof is not None and proof.engine != engine:
            proof = None
        audit = self.audit = dict(complete=False, engine=engine, rows=0, parts=0, sequential_reads=0,
                                  prefix_bytes=0, donor_bytes=0, typed_bytes=0, largest_member=0,
                                  retained_bytes=0, retained_parts=0,
                                  read_seconds=0.0, wait_seconds=0.0, decode_seconds=0.0)
        for raw, member in zip(self._pieces(audit), self._members, strict=True):
            started = perf_counter()
            block = (cold.typed(raw, member, self.schema) if proof is None else
                     proof.read(raw, member, self.schema, columns, audit))
            audit['decode_seconds'] += perf_counter()-started
            audit['rows'] += block.num_rows
            audit['typed_bytes'] += block.nbytes
            audit['parts'] += 1
            audit['largest_member'] = max(audit['largest_member'], len(raw))
            del raw
            yield block if columns is None else block.select(columns)
            del block
        cold.need(self._binding() == self._bound and self.audit is audit)
        # Recheck exact immutable names at the end, without reading payloads twice.
        for link in self._links:
            path = self._path(link)
            cold.need(path.resolve(strict=True) == path and cold.stamp(path.lstat()) == link[3])
        if audit.get('reused_checks'):
            cold.need(engine is not None and evidence.engine() == engine)
        audit['complete'] = True
        self._success = self._bound
        self.verify()

    def iter_batches(self, batch_size=65536, columns=None, use_threads=False):
        cold.need(type(batch_size) is int and batch_size > 0)
        for block in self.iter_tables(columns=columns):
            yield from block.to_batches(max_chunksize=batch_size)

    def table(self, *, columns=None, filters=None, tail_rows=None):
        cold.need(filters is None and (tail_rows is None or type(tail_rows) is int and tail_rows > 0))
        blocks = []
        remaining = self.rows
        for block in self.iter_tables(columns=columns):
            remaining -= block.num_rows
            if tail_rows is not None:
                take = min(block.num_rows, tail_rows-remaining)
                if take <= 0:
                    continue
                block = block.slice(block.num_rows-take)
            blocks.append(block)
        self.verify()
        return pa.concat_tables(blocks)

    def scan(self):
        """Expose an actual batch source to the existing Polars predicate reader."""
        import polars as pl
        from polars.io.plugins import register_io_source

        def source(columns, predicate, n_rows, batch_size):
            left = n_rows
            for block in self.iter_tables(columns=None if predicate is not None else columns):
                frame = pl.from_arrow(block, rechunk=False)
                if predicate is not None:
                    frame = frame.filter(predicate)
                    if columns is not None:
                        frame = frame.select(columns)
                if left is not None:
                    frame = frame.head(left)
                    left -= frame.height
                if frame.height:
                    yield frame
            self.verify()

        schema = pl.from_arrow(pa.Table.from_batches([], schema=self.schema)).schema
        return register_io_source(source, schema=schema)
