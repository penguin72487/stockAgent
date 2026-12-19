"""Optional, explicit inventory of retained original prefixes. No replacement, retirement or payload scans."""
from __future__ import annotations

from collections import Counter
from pathlib import Path
import stat
import struct

from tools import stockagent_cold_history as cold
from tools import stockagent_cold_registry as registry

CONTRACT = registry.CONTRACT+'.retained'


def _locations(archive, ordinal, row, required):
    """Extract only exact missing member stats from the previously authenticated C atlas."""
    data = cold.fixed(archive.atlas_root/f'table-{ordinal:05d}.sgz', row['atlas'], 80 << 20)
    cold.need(data[:8] == b'SAGEN01\0')
    at, results, allocated = 8, {}, 0
    while at < len(data):
        cold.need(at+40 <= len(data))
        raw_size, length = struct.unpack_from('>II', data, at)
        cold.need(0 < raw_size <= 80 << 20 and 0 < length <= (80 << 20)+65536 and at+40+length <= len(data))
        raw = cold.pa.Codec('zstd').decompress(memoryview(data)[at+40:at+40+length], raw_size, asbytes=True)
        cold.need(len(raw) == raw_size and cold.sha256(raw).digest() == data[at+8:at+40])
        header, records = cold.msgspec.msgpack.decode(raw)
        cold.need(header[:4] == [archive.index['atlas_scope'], ordinal, row['market'], row['folder']])
        for name, info, payload in records:
            if name not in required:
                continue
            key, size = required[name]
            cold.need(name not in results and payload is None and cold.history._FILE.fullmatch(name)
                      and len(info) == 10 and info[0] == header[4][0] and info[2] == size
                      and stat.S_ISREG(info[6]) and not info[6] & 0o222 and info[7:9] == [1, 0])
            results[name] = [key, size, info[:5]]
            allocated += info[5]
        at += 40+length
    cold.need(results.keys() == required.keys())
    return results, allocated, len(data)


def build(archive, root, references, *, previous=None):
    """Use immutable control metadata. An address still needs per-read signature, bytes and typed checks."""
    root = Path(root)
    info = registry.document(root, references)
    cold.need(info['contract'] == registry.CONTRACT and info['scope'] == archive.index['scope']
              and info['atlas_scope'] == archive.index['atlas_scope'])
    entries, changed = {}, Counter()
    if previous:
        earlier = registry.document(root, previous)
        cold.need(earlier['contract'] == CONTRACT and not earlier['retirement_authority'])
        if earlier['references'] == references:
            return previous, {}
        for key, item in earlier['packs'].items():
            cold.need(item['map'] == info['packs'][key]['index'])
            entries[key] = item
    for key in sorted(info['packs'].keys() - entries.keys()):
        entry = info['packs'][key]
        cold.need(entry['binding'] == cold.history._digest(archive.index['batches'][key]))
        tally, results = Counter(packs=1), {}
        if entry['counts'].get('missing_prefixes'):
            block = registry.document(root, entry['index'])
            cold.need(block['contract'] == registry.CONTRACT+'.pack' and block['batch'] == key)
            for number, part in block['rows'].items():
                row = archive.index['rows'][number]
                cold.need(part['binding'] == cold.history._digest(row) and row['batch'] == key)
                required = {name:(h, n) for name, h, n, sig in part['files'] if sig is None}
                if not required:
                    continue
                records, allocation, amount = _locations(archive, int(number), row, required)
                results[number] = records
                tally.update(files=len(records), tables=1, allocated=allocation, atlas_bytes=amount,
                             logical=sum(n for _, n in required.values()))
        cold.need(tally['files'] == entry['counts'].get('missing_prefixes', 0))
        pin, size = registry.private_write(root, dict(contract=CONTRACT+'.pack', parent=entry['index'], rows=results))
        tally['registry_bytes'] = size
        entries[key] = dict(map=entry['index'], index=pin, counts=dict(tally))
        changed.update(tally)
    totals = Counter()
    for entry in entries.values():
        totals.update(entry['counts'])
    cold.need(info['counts'].get('missing_prefixes', 0) == totals['files'])
    output, _ = registry.private_write(root, dict(contract=CONTRACT, references=references, packs=entries,
                                                    counts=dict(totals), retirement_authority=False))
    return output, dict(changed)
