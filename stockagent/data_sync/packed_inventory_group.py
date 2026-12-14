"""Bounded single-inventory verification for an owner's fixed v1 object group.

No files are opened here. The caller supplies an independently authenticated
manifest digest, current ordered member commitments and a generation witness
covering the complete selection. The range provider still has to hold its
normal approval and lease and check the location on every call. No cache,
publication receipt, original payload, or success prefix escapes this call.
"""

from __future__ import annotations

from collections.abc import Callable
import gzip
from hashlib import sha256
import io
import json
import re
from struct import Struct
import zlib

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.packed_object_verification import _index_sha256, verify_object
from stockagent.data_sync.packed_zip_selection import Refused, require, valid_name

__all__ = ["verify_inventory_group"]

_HEX = re.compile("[0-9a-f]{64}")
_ROW = Struct(">HQ32sH")
_MAX_ROWS = 262144
_MAX_LINE = 16384
_MIB = 1 << 20


def _uint(value, high, low=0):
    return type(value) is int and low <= value <= high


def _digest(value):
    return type(value) is str and _HEX.fullmatch(value)


def _unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate metadata field")
    return result


def _constant(_):
    raise Refused("invalid JSON constant")


def _document(data):
    value = json.loads(
        data.decode("utf8"), object_pairs_hook=_unique, parse_constant=_constant
    )
    require(type(value) is dict, "invalid packed document")
    return value


def _preflight(raw, pin, requests, inventory_cap, index_cap, object_cap, logical_cap):
    require(type(raw) is bytes and 0 < len(raw) <= 16 * _MIB, "manifest byte bound")
    require(_digest(pin) and sha256(raw).hexdigest() == pin, "manifest digest")
    require(
        type(requests) is tuple and 1 <= len(requests) <= 256, "object request count"
    )
    required = {}
    for request in requests:
        require(
            type(request) is tuple and len(request) == 2 and all(map(_digest, request)),
            "object request",
        )
        key, expected = request
        require(key not in required, "duplicate physical object")
        required[key] = expected

    manifest = _document(raw)
    require(_uint(manifest["schema_version"], 1, 1), "only v1 inventory groups")
    packed._validate_manifest(manifest)
    source = manifest["source"]
    require(
        all(_uint(source[k], _MAX_ROWS) for k in ("files", "directories", "symlinks")),
        "source count",
    )
    require(
        source["files"] + source["directories"] <= _MAX_ROWS and not source["symlinks"],
        "source shape",
    )
    require(_uint(source["logical_bytes"], (1 << 63) - 1), "source bytes")
    archive = manifest["archive"]
    inv = archive["inventory"]
    require(
        _digest(inv["sha256"]) and _uint(inv["bytes"], inventory_cap, 1),
        "inventory admission",
    )
    objects = {}
    for item in archive["objects"]:
        key = item["sha256"]
        require(
            _digest(key) and key != inv["sha256"] and key not in objects,
            "ambiguous object",
        )
        require(
            _uint(item["file_count"], _MAX_ROWS, 1)
            and _uint(item["logical_bytes"], (1 << 63) - 1),
            "object counts",
        )
        require(
            item.get("member_selection", "full") in ("full", "subset"),
            "object selection",
        )
        objects[key] = item
    require(set(required) <= objects.keys(), "unknown object")
    encoded = decoded = count = 0
    for key in required:
        obj = objects[key]
        visible = obj["file_count"]
        stored = obj.get("stored_file_count", visible)
        subset = obj.get("member_selection") == "subset"
        require(
            _uint(stored, 32768, visible) and (subset or stored == visible),
            "stored members",
        )
        require(
            _uint(obj["bytes"], 8 << 30, 1) and obj["logical_bytes"] <= 16 << 30,
            "object size",
        )
        if obj["kind"] == "blob":
            require(
                not subset
                and stored == 1
                and obj["bytes"] == obj["logical_bytes"] <= 256 * _MIB,
                "unsupported blob",
            )
        count += visible
        encoded += obj["bytes"]
        decoded += obj["logical_bytes"]
    require(
        count <= 131072 and count * (_ROW.size + 1) <= index_cap,
        "member index admission",
    )
    require(encoded <= object_cap and decoded <= logical_cap, "aggregate admission")
    return manifest, objects, required, encoded, decoded


def _members(block):
    offset = 0
    while offset < len(block):
        n, length, digest, mode = _ROW.unpack_from(block, offset)
        offset += _ROW.size
        name = block[offset : offset + n].decode("utf8")
        offset += n
        yield name, length, digest.hex(), mode
    require(offset == len(block), "truncated member index")


def _partition(stream, manifest, requests, objects, cap):
    blocks = {key: bytearray() for key in requests}
    used = lines = expanded = 0

    def rows():
        nonlocal lines, expanded, used
        previous = ""
        with gzip.GzipFile(fileobj=stream, mode="rb") as source:
            while raw := source.readline(_MAX_LINE + 1):
                lines += 1
                expanded += len(raw)
                require(
                    len(raw) <= _MAX_LINE
                    and raw.endswith(b"\n")
                    and lines <= _MAX_ROWS
                    and expanded <= 256 * _MIB,
                    "expanded inventory bounds",
                )
                row = _document(raw)
                name = row["path"]
                valid_name(name)
                require(
                    previous < name and _uint(row["mode"], 0o7777),
                    "inventory order or mode",
                )
                previous = name
                require(row["kind"] in ("file", "directory"), "unsupported entry")
                if row["kind"] == "file":
                    require(
                        _uint(row["size"], (1 << 63) - 1) and _digest(row["sha256"]),
                        "original shape",
                    )
                    ref = row["storage"]
                    require(
                        type(ref) is dict
                        and ref["kind"] in ("pack", "blob")
                        and _digest(ref["object_sha256"]),
                        "object reference",
                    )
                # The original validator must accept even unselected files.
                yield row
                if row["kind"] != "file":
                    continue
                key = row["storage"]["object_sha256"]
                if key not in blocks:
                    continue
                path = name.encode("utf8")
                used += _ROW.size + len(path)
                require(used <= cap, "member index bound")
                blocks[key].extend(
                    _ROW.pack(
                        len(path),
                        row["size"],
                        bytes.fromhex(row["sha256"]),
                        row["mode"],
                    )
                )
                blocks[key].extend(path)

    stats = packed._validate_inventory(manifest, rows(), retain_object_members=False)
    require(not stats["chunked_files"] and not stats["object_members"], "non-v1 index")
    # No object payload is requested before *every* selected index has passed.
    # Only one object's projected tuples need to be materialized at a time.
    tags = {}
    for key, expected in requests.items():
        block = blocks[key]
        current = tuple(_members(block))
        require(
            len(current) == objects[key]["file_count"]
            and _index_sha256(current) == expected,
            "ordered member index differs",
        )
        require(
            sum(len(row[0].encode("utf8")) for row in current) <= 4 * _MIB,
            "object name bytes",
        )
        tags[key] = sha256(block).digest()
        del current
    return blocks, tags, used, lines, expanded


def verify_inventory_group(
    manifest: bytes,
    *,
    manifest_sha256: str,
    requests: tuple[tuple[str, str], ...],
    generation: str,
    witness: Callable[[], str],
    read_at: Callable[[str, int, int], bytes],
    maximum_inventory_bytes: int,
    maximum_index_bytes: int,
    maximum_object_bytes: int,
    maximum_decoded_bytes: int,
    block_size: int = 65536,
) -> dict:
    """Verify selected objects once under an existing owner, in request order.

    Each request pairs the encoded SHA with its independent ordered-member SHA.
    The witness returns the fixed owner/source generation digest. read_at takes
    (encoded SHA, offset, length) for the inventoried gzip and the objects.
    Bind these to authenticated locations before use. Never derive expected
    hashes or a fresh grant from this verifier's output.

    Caps independently charge compressed inventory, temporary packed records
    (44 bytes plus the UTF-8 path), encoded objects, and decoded originals.
    Budget separately for Python, gzip and one object's expanded members. Only
    current files are inflated in subset packs. No cross-attempt continuation.
    """
    require(
        callable(read_at) and callable(witness) and _digest(generation),
        "missing caller protection",
    )
    require(
        _uint(maximum_inventory_bytes, 128 * _MIB, 1)
        and _uint(maximum_index_bytes, 64 * _MIB, 1)
        and _uint(maximum_object_bytes, 256 << 30, 1)
        and _uint(maximum_decoded_bytes, 512 << 30)
        and _uint(block_size, 8 * _MIB, 65536),
        "invalid byte limits",
    )
    reads = total = 0

    def check():
        live = witness()
        require(
            _digest(live) and live == generation, "owner or source generation changed"
        )

    def fetch(key, pos, n, size):
        nonlocal reads, total
        require(_uint(n, block_size, 1) and _uint(pos, size - n), "object extent")
        check()
        value = read_at(key, pos, n)
        check()
        require(type(value) is bytes and len(value) == n, "inexact range")
        reads += 1
        total += n
        return value

    check()
    bad_metadata = (
        KeyError,
        AttributeError,
        TypeError,
        ValueError,
        OverflowError,
        RecursionError,
    )
    try:
        doc, objects, required, cost, decoded = _preflight(
            manifest,
            manifest_sha256,
            requests,
            maximum_inventory_bytes,
            maximum_index_bytes,
            maximum_object_bytes,
            maximum_decoded_bytes,
        )
    except Refused:
        raise
    except bad_metadata as exc:
        raise Refused("invalid v1 manifest") from exc

    inv = doc["archive"]["inventory"]
    with io.BytesIO() as stream:
        sha = sha256()
        for pos in range(0, inv["bytes"], block_size):
            data = fetch(
                inv["sha256"], pos, min(block_size, inv["bytes"] - pos), inv["bytes"]
            )
            sha.update(data)
            stream.write(data)
            del data
        require(sha.hexdigest() == inv["sha256"], "inventory digest")
        stream.seek(0)
        try:
            blocks, tags, used, lines, expanded = _partition(
                stream, doc, required, objects, maximum_index_bytes
            )
        except Refused:
            raise
        except (*bad_metadata, OSError, EOFError, zlib.error) as exc:
            raise Refused("invalid compressed inventory") from exc

    check()
    inventory_reads = reads
    results = []

    def verify(key, expected):
        item = objects[key]
        block = blocks.pop(key)
        require(sha256(block).digest() == tags[key], "private member index changed")
        remaining = item["bytes"]

        def read(pos, n):
            nonlocal remaining
            require(_uint(n, remaining, 1), "object debit")
            remaining -= n
            return fetch(key, pos, n, item["bytes"])

        observed = verify_object(
            read,
            kind=item["kind"],
            mode=item.get("member_selection", "full"),
            stored_count=item.get("stored_file_count", item["file_count"]),
            members=tuple(_members(block)),
            encoded_bytes=item["bytes"],
            logical_bytes=item["logical_bytes"],
            encoded_sha256=key,
            indexed_sha256=expected,
            block_size=block_size,
        )
        require(
            remaining == 0 and observed["indexed_files"] == item["file_count"],
            "object coverage",
        )
        return observed

    for key, expected in required.items():
        check()
        results.append(verify(key, expected))
        check()
    require(
        not blocks
        and total == inv["bytes"] + cost
        and sum(r["decoded_bytes"] for r in results) == decoded,
        "group coverage",
    )
    result = dict(
        generation=generation,
        manifest_sha256=manifest_sha256,
        inventory_sha256=inv["sha256"],
        inventory_bytes=inv["bytes"],
        inventory_reads=inventory_reads,
        inventory_rows=lines,
        expanded_inventory_bytes=expanded,
        index_bytes=used,
        input_bytes=cost,
        decoded_bytes=decoded,
        range_calls=reads,
        objects=tuple(results),
        authorizes_publication=False,
        original_recovery=False,
    )
    check()
    return result
