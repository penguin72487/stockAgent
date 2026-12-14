"""Replay a legacy ZIP from its original framing and exact members on cold storage."""
from __future__ import annotations

from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
import gzip
import hashlib
import io
import os
from pathlib import Path
import struct
import zipfile
import zlib

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_member_stream import _signature

CONTRACT = 'stockagent.staged_zip_recipe.v1'
FIXED_MEMBERS_LAYOUT = 'fixed_inventory_members_v1'
MAGIC = b'StockAgent ZIP framing v1\n'
LOCAL_HEADER = struct.Struct('<I5H3I2H')
FRAME = struct.Struct('<BQQ32s')
STORED, DEFLATED_COPY, DEFLATED_REENCODE, INLINE, END = range(5)
ZERO_SHA = bytes(32)
MAX_PART_BYTES = 512 * 1024**2


@dataclass(frozen=True)
class Payload:
    original: bytes
    encoded: bytes
    method: int


def _read_exact(source, count):
    if not 0 <= count <= MAX_PART_BYTES:
        raise SnapshotError('ZIP recipe part exceeds its admitted size')
    value = source.read(count)
    if len(value) != count:
        raise SnapshotError('ZIP recipe part is truncated')
    return value


@contextmanager
def stable_archive(path):
    before = _signature(path)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb', buffering=4*1024**2) as stream:
        def opened():
            value = os.fstat(stream.fileno())
            return (value.st_dev, value.st_ino, value.st_mode, value.st_size,
                    value.st_mtime_ns, value.st_ctime_ns, value.st_nlink)

        if opened() != before:
            raise SnapshotError('ZIP source changed before open')
        with zipfile.ZipFile(stream, 'r') as archive:
            yield archive, before
        if opened() != before or _signature(path) != before:
            raise SnapshotError('ZIP source changed while open')


def data_offset(archive: zipfile.ZipFile, info: zipfile.ZipInfo) -> int:
    if info.flag_bits & 1 or info.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED):
        raise SnapshotError('unsupported legacy ZIP member encoding')
    stream = archive.fp
    stream.seek(info.header_offset)
    signature, _, flags, method, _, _, _, _, _, names, extra = LOCAL_HEADER.unpack(
        _read_exact(stream, LOCAL_HEADER.size))
    offset = info.header_offset + LOCAL_HEADER.size + names + extra
    if (signature != 0x04034b50 or method != info.compress_type or flags != info.flag_bits
            or offset + info.compress_size > archive.start_dir):
        raise SnapshotError('ZIP local header and central directory differ')
    return offset


def wire_bytes(archive, info):
    archive.fp.seek(data_offset(archive, info))
    return _read_exact(archive.fp, info.compress_size)


def _payload(archive, info, digest, size):
    if info.file_size != size or not 0 <= size <= MAX_PART_BYTES:
        raise SnapshotError('cold ZIP member length differs from its fixed inventory')
    encoded = wire_bytes(archive, info)
    if info.compress_type == zipfile.ZIP_STORED:
        original = encoded
    else:
        decoder = zlib.decompressobj(-zlib.MAX_WBITS)
        original = decoder.decompress(encoded, size + 1)
        if not decoder.eof or decoder.unconsumed_tail or decoder.unused_data:
            raise SnapshotError('cold ZIP member DEFLATE framing differs')
    if (len(original) != size or hashlib.sha256(original).hexdigest() != digest
            or zlib.crc32(original) != info.CRC):
        raise SnapshotError('cold ZIP member content differs from its fixed inventory')
    return Payload(original, encoded, info.compress_type)


@contextmanager
def _native_archive(authority, path, descriptor, expected):
    """Avoid thousands of cross-OS seeks in a large, densely matched donor."""
    from stockagent.data_sync.windows_cold_io import binary_reader

    packed._check_native_pack_read_authority(authority)
    count = descriptor['bytes']
    if not 0 < count <= 4*1024**3:
        raise SnapshotError('native ZIP recipe buffer exceeds four GiB')
    digest, read = hashlib.sha256(), 0
    with io.BytesIO() as buffer:
        with binary_reader(path, expected_bytes=count, read_idle_timeout=120) as source:
            while block := source.read(8*1024**2):
                read += len(block)
                if read > count:
                    raise SnapshotError('native ZIP donor grew while reading')
                digest.update(block)
                buffer.write(block)
        if (read != count or digest.hexdigest() != descriptor['sha256']
                or _signature(path) != expected):
            raise SnapshotError('native ZIP donor object SHA or generation differs')
        buffer.seek(0)
        with zipfile.ZipFile(buffer) as archive:
            yield archive, expected
        if _signature(path) != expected:
            raise SnapshotError('native ZIP donor changed while decoding')


def collect_payloads(authority, release, witnesses, *, native=False, progress=lambda _event: None):
    """Read each needed physical member only once, in on-disk ZIP order."""
    sha256 = packed._validate_hash
    descriptors = {item['sha256']: item for item in release.manifest['archive']['objects']}
    groups = defaultdict(list)
    for digest, entry in witnesses.items():
        sha256(digest, 'ZIP recipe member SHA')
        groups[entry['object_sha256']].append((digest, entry))
    paths, generations, result = {}, {}, {}
    for object_sha in groups:
        descriptor = descriptors[object_sha]
        if descriptor['kind'] != 'pack':
            raise SnapshotError('ZIP recipe witness is outside a fixed pack')
        path = packed._read_object_path(authority, descriptor['relpath'])
        before = _signature(path)
        if before[3] != descriptor['bytes']:
            raise SnapshotError('ZIP recipe donor pack length differs')
        paths[object_sha] = path
        generations[object_sha] = before
    for object_sha, rows in groups.items():
        path = paths[object_sha]
        if native:
            source = _native_archive(authority, path, descriptors[object_sha], generations[object_sha])
        else:
            source = stable_archive(path)
        with source as (archive, observation):
            if observation != generations[object_sha]:
                raise SnapshotError('ZIP recipe donor generation changed')
            members = sorted(((archive.getinfo(row['member']), digest, row['size'])
                              for digest, row in rows), key=lambda row: row[0].header_offset)
            for info, digest, size in members:
                result[digest] = _payload(archive, info, digest, size)
            progress({'verified_payloads': len(result), 'payloads_total': len(witnesses),
                      'object_sha256': object_sha})
    for object_sha, path in paths.items():
        if _signature(path) != generations[object_sha]:
            raise SnapshotError('ZIP recipe donor generations changed during the read')
    return result, generations


def collect_fixed_members(authority, release, witnesses):
    """Reuse verified logical members, including packed blobs and chunked files."""
    from stockagent.data_sync.packed_member_stream import stream_members

    by_path = {}
    for sha, member in witnesses.items():
        name = member['member']
        if name in by_path:
            raise SnapshotError('fixed ZIP witness path may only identify one SHA')
        by_path[name] = (sha, member['size'])
    if not by_path:
        return {}
    accepted = {}

    def consume(name, original):
        expected_sha, size = by_path[name]
        if len(original) != size or hashlib.sha256(original).hexdigest() != expected_sha:
            raise SnapshotError('fixed ZIP witness original differs')
        accepted[expected_sha] = Payload(original, original, zipfile.ZIP_STORED)

    names = list(by_path)
    for start in range(0, len(names), 4096):
        stream_members(authority, release, names=names[start:start+4096], consume=consume,
                       maximum_file_bytes=256*1024**2, maximum_total_bytes=2*1024**3)
    if accepted.keys() != witnesses.keys():
        raise SnapshotError('fixed ZIP witness set is incomplete')
    return accepted


def _deflate(original):
    encoder = zlib.compressobj(packed.DEFAULT_COMPRESSION_LEVEL, zlib.DEFLATED, -zlib.MAX_WBITS)
    return encoder.compress(original) + encoder.flush()


def _same_encoding(payload, actual, method):
    if payload is None:
        return INLINE, actual
    if method == zipfile.ZIP_STORED and payload.original == actual:
        return STORED, payload.original
    if method == zipfile.ZIP_DEFLATED:
        if payload.method == method and payload.encoded == actual:
            return DEFLATED_COPY, payload.encoded
        recompressed = _deflate(payload.original)
        if recompressed == actual:
            return DEFLATED_REENCODE, recompressed
    return INLINE, actual


def build(path, recipe_path, members, payloads, *, expected_sha, expected_bytes):
    """Record byte-exact ZIP headers and only wire content absent from a D witness."""
    digest = hashlib.sha256()
    count = 0
    offsets, inline_bytes, inline_members = 0, 0, 0
    modes = defaultdict(int)
    with stable_archive(path) as (archive, generation), gzip.open(recipe_path, 'wb', compresslevel=1) as recipe:
        recipe.write(MAGIC)
        rows = list(archive.infolist())
        if len(rows) != len(members) or generation[3] != expected_bytes:
            raise SnapshotError('legacy ZIP differs from its audited member count or size')
        for info, row in zip(rows, members, strict=True):
            name, size, raw_sha, mode, method = row
            if (name, size, mode, method) != (info.filename, info.file_size, (info.external_attr >> 16) & 0o7777,
                                                  info.compress_type):
                raise SnapshotError('legacy ZIP differs from its audited inventory')
            start = data_offset(archive, info)
            archive.fp.seek(offsets)
            prefix = _read_exact(archive.fp, start-offsets)
            actual = _read_exact(archive.fp, info.compress_size)
            encoder, body = _same_encoding(payloads.get(raw_sha), actual, method)
            modes[encoder] += 1
            recipe.write(FRAME.pack(encoder, len(prefix), len(body), bytes.fromhex(raw_sha)))
            recipe.write(prefix)
            if encoder == INLINE:
                recipe.write(body)
                inline_bytes += len(body)
                inline_members += 1
            offsets = start + len(actual)
            count += len(prefix) + len(body)
            digest.update(prefix)
            digest.update(body)
        archive.fp.seek(offsets)
        suffix = _read_exact(archive.fp, expected_bytes-offsets)
        recipe.write(FRAME.pack(END, len(suffix), 0, ZERO_SHA))
        recipe.write(suffix)
        digest.update(suffix)
        count += len(suffix)
    if (count, digest.hexdigest()) != (expected_bytes, expected_sha):
        raise SnapshotError('reconstructed legacy ZIP differs from its fixed SHA')
    return {'sha256': digest.hexdigest(), 'bytes': count, 'E_signature': generation,
            'members': len(rows), 'inline_bytes': inline_bytes, 'inline_members': inline_members,
            'methods': dict(modes)}


def read_recipe(stream, *, payloads=None, sink=None, on_witness=None, block_bytes=None):
    """Prove one replay or discover witnesses without opening their D packs."""
    if _read_exact(stream, len(MAGIC)) != MAGIC:
        raise SnapshotError('legacy ZIP recipe format differs')
    required = set()
    digest = hashlib.sha256()
    count = 0
    if block_bytes is not None and (type(block_bytes) is not int or not 0 < block_bytes <= MAX_PART_BYTES):
        raise SnapshotError('invalid ZIP recipe block bound')

    def framing(size):
        nonlocal count
        if block_bytes is None:
            return _read_exact(stream, size)
        if not 0 <= size <= MAX_PART_BYTES:
            raise SnapshotError('ZIP recipe part exceeds its admitted size')
        # Windowed callers always write to a private discardable sink.
        while size:
            block = _read_exact(stream, min(size, block_bytes))
            if payloads is not None:
                digest.update(block)
                count += len(block)
                if sink is not None:
                    sink.write(block)
            size -= len(block)
        return b''

    while True:
        method, framing_bytes, body_bytes, raw_sha = FRAME.unpack(_read_exact(stream, FRAME.size))
        prefix = framing(framing_bytes)
        if method == END:
            if body_bytes or raw_sha != ZERO_SHA or stream.read(1):
                raise SnapshotError('legacy ZIP recipe final frame differs')
            body = b''
        elif method == INLINE:
            body = framing(body_bytes)
        elif method in (STORED, DEFLATED_COPY, DEFLATED_REENCODE):
            key = raw_sha.hex()
            required.add(key)
            if on_witness is not None:
                on_witness(key)
            if payloads is None:
                body = b''
            else:
                witness = payloads[key]
                if method == STORED:
                    body = witness.original
                elif method == DEFLATED_COPY and witness.method == zipfile.ZIP_DEFLATED:
                    body = witness.encoded
                elif method == DEFLATED_REENCODE:
                    body = _deflate(witness.original)
                else:
                    raise SnapshotError('legacy ZIP recipe donor compression differs')
                del witness
                if len(body) != body_bytes:
                    raise SnapshotError('legacy ZIP recipe donor length differs')
        else:
            raise SnapshotError('unknown legacy ZIP recipe frame')
        if payloads is not None:
            digest.update(prefix)
            digest.update(body)
            count += len(prefix) + len(body)
            if sink is not None:
                sink.write(prefix)
                sink.write(body)
        del prefix, body
        if method == END:
            break
    return {'sha256': digest.hexdigest(), 'bytes': count, 'witnesses': required}


class StagedRecoveryGenerationChanged(SnapshotError):
    """A fixed staged recovery needs current immutable payload evidence."""


def check_witnesses(reviewed, verify, originals):
    """Bind accepted archive replays to the retained D donor generation."""
    from stockagent.data_sync.stream_repack import _signature_matches
    from stockagent.data_sync import staged_file_range

    if reviewed['kind'] == 'zip_recipe':
        recorded = verify.get('zip_original_replay', {})
        expected_contract = CONTRACT
        if reviewed['donor'].get('layout') == FIXED_MEMBERS_LAYOUT:
            expected_dataset = packed.validate_slug(reviewed['donor']['dataset'], 'reviewed ZIP donor')
        else:
            expected_dataset = 'tw-index-futures'
    elif reviewed['kind'] == 'parquet_recipe':
        from stockagent.data_sync.staged_parquet_recipe import CONTRACT as PARQUET_CONTRACT
        recorded = verify.get('parquet_original_replay', {})
        expected_contract, expected_dataset = PARQUET_CONTRACT, 'bybit'
    elif reviewed['kind'] == staged_file_range.KIND:
        recorded = verify.get(staged_file_range.REPLAY_KEY, {})
        expected_contract = staged_file_range.CONTRACT
        expected_dataset = packed.validate_slug(reviewed['donor']['dataset'], 'reviewed range donor')
        for row in originals:
            staged_file_range.validate_record(reviewed['records'][row['sha256']], row)
        expected_prefixes = {sha:row['source_prefix_sha256'] for sha,row in reviewed['records'].items()}
        if recorded.get('source_prefixes') != expected_prefixes:
            raise SnapshotError('staged replay does not prove every historical source prefix')
    else:
        raise SnapshotError('invalid staged reconstruction contract')
    donor = reviewed['donor']
    expected = {row['sha256']: row['bytes'] for row in originals}
    if (recorded.get('contract') != expected_contract or recorded.get('outputs') != expected
            or recorded.get('replay_manifest_sha256') != reviewed['replay_manifest_sha256']
            or recorded.get('D_generations') != donor['generations']
            or donor.get('dataset') != expected_dataset):
        raise SnapshotError('staged replay does not prove every exact original')
    authority = Path(donor['authority'])
    primary = Path('/srv/stockagent-packed')
    allowed_authority = {primary}
    if (reviewed['kind'] == staged_file_range.KIND
            or (reviewed['kind'] == 'zip_recipe' and donor.get('layout') == FIXED_MEMBERS_LAYOUT)):
        allowed_authority.add(primary/'.local-state/private-history')
    if authority not in allowed_authority:
        raise SnapshotError('staged replay donor must use an enrolled D authority')
    release = packed.resolve_packed_pin(authority, Path(donor['pin_path']),
                                        expected_dataset=donor['dataset'],
                                        require_objects=False)
    if (release.manifest_sha256 != donor['manifest_sha256']
            or release.manifest['snapshot_id'] != donor['snapshot_id']
            or release.manifest['archive']['inventory']['sha256'] != donor['inventory_sha256']):
        raise SnapshotError('staged replay donor pin differs')
    inventory=release.manifest['archive']['inventory']
    if _signature(packed._read_object_path(authority,inventory['relpath']))[3]!=inventory['bytes']:
        raise SnapshotError('staged replay donor inventory differs')
    refs = {item['sha256']: item for item in release.manifest['archive']['objects']}
    if not donor['generations'] or any(
            key not in refs or (reviewed['kind'] == 'zip_recipe' and donor.get('layout') != FIXED_MEMBERS_LAYOUT
                                and refs[key]['kind'] != 'pack')
            or not _signature_matches(packed._read_object_path(authority,refs[key]['relpath']), signature)
            for key, signature in donor['generations'].items()):
        raise StagedRecoveryGenerationChanged('staged replay donor object generation differs')
    return release
