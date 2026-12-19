"""Build an immutable per-pack map from authorized controls, never from historical payload files."""
from __future__ import annotations

from collections import Counter
import json
import os
from pathlib import Path
import zlib

from tools import stockagent_cold_history as cold

CONTRACT = 'stockagent.history.references.v1'


def private_write(root, value):
    data = zlib.compress(cold.canonical(value), 5)
    fingerprint = cold.digest(data)
    name = Path(root)/(fingerprint+'.zlib')
    cold.need(name.resolve() == name and not name.parent.stat().st_mode & 0o077)
    if name.exists():
        cold.need(cold.fixed(name, fingerprint, 16 << 20) == data)
    else:
        with name.open('xb') as out:
            os.fchmod(out.fileno(), 0o600)
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
    return fingerprint, len(data)


def document(root, pin):
    cold.need(cold.history._HASH.fullmatch(pin))
    raw = cold.fixed(Path(root)/(pin + '.zlib'), pin, 16 << 20)
    return json.loads(cold.inflate(raw, 96 << 20), object_pairs_hook=cold.history._unique)


def selected(archive, market, path, pin):
    """Use the enrolled current selection as a positive list of exact physical names."""
    raw = cold.fixed(path, pin, 8 << 20)
    doc = json.loads(cold.inflate(raw, 128 << 20), object_pairs_hook=cold.history._unique)
    cold.need(doc['dataset'] == market and doc['complete_selected_metadata'] is True
              and doc['root'] == archive.index['roots'][market])
    addresses = {}
    for relative, role, key, size, label, token, stamp in doc['entries']:
        if role not in ('generation', 'member'):
            continue
        cold.need(relative not in addresses and type(size) is int and size > 0
                  and len(stamp) == 5 and stamp[2] == size)
        addresses[relative] = (role, key, size, label, token, stamp)
    return addresses


def _primary(row, addresses):
    folder = row['primary_folder']
    token = row['primary_generation']
    identity = addresses[folder+'/generation_'+token+'.json']
    cold.need(identity[:2] == ('generation', row['primary_control_sha256']) and identity[4] == token)
    if row.get('donor'):
        name, key, size, stamp = row['donor']
        cold.need(addresses[folder+'/'+name] == ('member', key, size, identity[3], token, stamp))
    return identity[3]


def _reference(row, addresses, label, item):
    """An unresolved prefix is a protected dependency, never an implicit fallback."""
    name = item['path'].rsplit('/', 1)[-1]
    link = addresses.get(row['primary_folder']+'/'+name)
    expected = ('member', item['sha256'], item['bytes'], label, row['primary_generation'])
    stamp = link[5] if link and link[:5] == expected else None
    return [name, item['sha256'], item['bytes'], stamp]


def _table(archive, row, ordinal, table, addresses, counts):
    label = _primary(row, addresses)
    cold.need(table['atlas'] == row['atlas'] and table['primary'] == row['primary']
              and table['primary_generation'] == row['primary_generation'] and table['cohort'] == row['cohort']
              and table['donor'] == (row['donor'][:3] if row.get('donor') else None))
    market = row['market']
    lookup = {tuple(m[:3]): i for i, m in enumerate(table['members'])}
    sources, groups, records, refs, group_keys, used = [], [], [], {}, {}, set()
    tokens = set()
    for gen, raw in archive._controls(market, ordinal):
        # Check terminal membership before expanding the exact historical lineage.
        control = cold.msgspec.json.decode(raw)
        if not control['members']:
            continue
        m = control['members'][-1]
        locator = lookup.get((m['path'].rsplit('/', 1)[-1], m['sha256'], m['bytes']))
        if locator is None:
            continue
        cold.need(gen not in tokens)
        tokens.add(gen)
        pin = archive.recipe(market, ordinal, gen, cold.digest(raw))
        try:
            doc, schema, lineage = cold.generation(raw, pin, row)
        except (ValueError, KeyError, TypeError):
            counts['unsupported_controls'] += 1
            continue
        used.add(locator)
        ids = []
        missing = False
        total = m['bytes']
        for link in doc['members'][:-1]:
            address = _reference(row, addresses, label, link)
            key = tuple(address[:3])
            if key not in refs:
                refs[key] = len(sources)
                sources.append(address)
            missing |= address[3] is None
            total += address[2]
            ids.append(refs[key])
        grouping = tuple(ids)
        if grouping not in group_keys:
            group_keys[grouping] = len(groups)
            groups.append(ids)
        records.append([gen, pin.control, group_keys[grouping], locator, doc['rows']])
        counts['generations'] += 1
        counts['prefix_references'] += len(ids)
        shape = 'base' if row['folder'].startswith('1m/_working_') else (
            'daily' if row['folder'].startswith('daily/') else 'hot')
        counts[shape+'_generations'] += 1
        if missing:
            counts['unresolved'] += 1
            counts[shape+'_unresolved'] += 1
        else:
            counts['resolved'] += 1
            counts[shape+'_resolved'] += 1
            counts['resolved_multipart'] += int(bool(ids))
            counts['resolved_over_256MiB'] += int(total > 256 << 20)
            counts['resolved_reference_bytes'] += total
    counts.update(tables=1, tails=len(lookup), linked_tails=len(used),
                  atlas_bytes=archive.audit['atlas_bytes'], prefix_groups=len(groups))
    for _, key, size, stamp in sources:
        status = 'missing' if stamp is None else 'selected'
        counts[status+'_prefixes'] += 1
        counts[status+'_prefix_bytes'] += size
    return dict(binding=cold.history._digest(row), files=sources, groups=groups, versions=records)


def build(archive, root, selection, *, previous=None):
    """Only visit the directory and control indexes of new, disjoint completed packs."""
    root = Path(root)
    catalog = archive.index
    trusted = {ds: pin for ds, (_, pin) in selection.items()}
    previous_doc = document(root, previous) if previous else None
    entries = {}
    if previous_doc is not None:
        cold.need(previous_doc['contract'] == CONTRACT and previous_doc['sources'] == trusted
                  and previous_doc['scope'] == catalog['scope'] and previous_doc['atlas_scope'] == catalog['atlas_scope'])
        for key, old in previous_doc['packs'].items():
            cold.need(old['binding'] == cold.history._digest(catalog['batches'][key]))
            entries[key] = old
    delta = sorted(catalog['batches'].keys() - entries.keys())
    if not delta:
        return previous, {}
    recent = Counter()
    current_market = None
    for key in delta:
        info = catalog['batches'][key]
        market = key.split('-')[0]
        if current_market != market:
            addresses = selected(archive, market, *selection[market])
            current_market = market
        tally = Counter()
        with cold.Ranges(archive.pack_root/(key+'.pack'), 384 << 20,
                         expected=info['signature'], readonly=True) as source:
            tables, _ = cold.directory(source, key, catalog['scope'], info['index_sha256'])
            tally['directory_bytes'] = source.bytes
        rows = {}
        for i, table in tables.items():
            row = catalog['rows'][str(i)]
            cold.need(row['batch'] == key and row['market'] == market)
            rows[str(i)] = _table(archive, row, i, table, addresses, tally)
        binding = cold.history._digest(info)
        pin, size = private_write(root, dict(contract=CONTRACT+'.pack', batch=key, binding=binding, rows=rows))
        tally.update(packs=1, registry_bytes=size)
        entries[key] = dict(binding=binding, index=pin, counts=dict(tally))
        recent.update(tally)
    counts = Counter()
    for entry in entries.values():
        counts.update(entry['counts'])
    cold.need(len(catalog['rows']) == counts['tables'] and catalog['counts']['files'] == counts['tails'])
    pin, _ = private_write(root, dict(contract=CONTRACT, predecessor=previous, packs=entries,
                                     scope=catalog['scope'], atlas_scope=catalog['atlas_scope'],
                                     sources=trusted, counts=dict(counts)))
    fd = os.open(root, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return pin, dict(recent)
