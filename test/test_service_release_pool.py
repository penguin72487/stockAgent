"""Small native offline capsules. Only the sender's fixture mount check is replaced."""

from dataclasses import replace
import gc
import json
from pathlib import Path
from struct import Struct
import sys
import weakref

import pytest

from stockagent.data_sync.release_capsule_store import (
    CapsulePin,
    CapsuleStore,
    make_receipt,
)
from stockagent.data_sync.release_capsule_verify import verify_release_capsule
from stockagent.live import service_release_capsule as sender
from stockagent.live import service_release_pool as pool
from test_pack_release_capsule import A, B, U, canonical, sample, sha, write

pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="Linux sealed capsule store"
)
FRAME = Struct("<8sI32s")
ROW = Struct("<32s32s32s")
SAC = Struct("<8sBIIQQQ")
WORD = Struct("<I")
REF = 1 << 31


def selection(data, a, b):
    return sha(
        canonical(
            dict(
                purpose="offline_whole_batch_v1",
                pool=sha(data),
                generation=a.generation,
                workspace=str(a.workspace),
                name=b.name,
                request=b.request,
                raw=b.pin.raw_sha256,
                receipt=b.pin.receipt_sha256,
                ticket=b.ticket,
            )
        )
    )


def expected(a, rows):
    """Independent small oracle. Compare bytes directly without a production helper or stored hash."""
    parts = [FRAME.pack(b"SAPOOL01", len(rows), bytes.fromhex(a.generation))]
    seen = {}
    saved = slots = 0
    for b, (_, sac) in rows.items():
        parts.append(
            ROW.pack(
                *(bytes.fromhex(k) for k in (b.pin.receipt_sha256, b.request, b.ticket))
            )
        )
        magic, version, count, *_, recipe = SAC.unpack_from(sac)
        assert magic == b"SACZIP01" and version == 1
        slots += count
        parts.append(sac[: SAC.size])
        pos = SAC.size
        for _ in range(count):
            (n,) = WORD.unpack_from(sac, pos)
            end = pos + WORD.size + n
            payload = sac[pos + WORD.size : end]
            if payload in seen:
                saved += n
                parts.append(WORD.pack(REF | seen[payload]))
            else:
                seen[payload] = len(seen)
                parts.append(sac[pos:end])
            pos = end
        assert pos + recipe == len(sac)
        parts.append(sac[pos:])
    return b"".join(parts), saved, slots, len(seen)


def read(select, a, rows, data, key):
    return select(
        key,
        rows[key][0],
        pin=key.pin,
        expected_selection_sha256=selection(data, a, key),
    )


def flip(data, pos):
    return data[:pos] + bytes([data[pos] ^ 1]) + data[pos + 1 :]


def replace_at(data, pos, value):
    return data[:pos] + value + data[pos + len(value) :]


@pytest.fixture(scope="module")
def native(tmp_path_factory):
    # The same local workspace must serve every selection, including external
    # and in-batch UI owners. Precompute fixture pins before calling the pool.
    home = tmp_path_factory.mktemp("pool")
    root, request, _ = sample(home, ids=(A, B, U), ui=U)
    docs = json.loads(request.read_bytes())
    generation = sha(canonical(docs))
    rows = {}
    archives = {}
    for i, ids in enumerate(((A,), (B,), (A, B), (A, U))):
        name = f"batch{i}"
        case = home / name
        choice = case / "choice.json"
        selected = {rid: docs["releases"][rid] for rid in ids}
        write(choice, canonical({**docs, "releases": selected}), 0o400)
        scratch = case / "scratch"
        scratch.mkdir(mode=0o700)
        for sub in ("objects", "receipts"):
            (scratch / sub).mkdir(mode=0o700)
        request_sha = sha(choice.read_bytes())
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(sender, "_readonly", lambda p: True)
            report = sender.pack_release_capsule(
                root, choice, request_sha256=request_sha, scratch_root=scratch
            )
        pin = CapsulePin(report["raw_sha256"], report["receipt_sha256"])
        store = CapsuleStore(scratch / "objects", scratch / "receipts")
        proof = verify_release_capsule(store, pin=pin)
        assert proof.items() <= report.items()
        blob = (store.objects / (report["blob_sha256"] + ".sac")).read_bytes()
        receipt = (store.receipts / (pin.receipt_sha256 + ".pin")).read_bytes()
        assert sha(blob) == report["blob_sha256"] and sha(receipt) == pin.receipt_sha256
        ticket = sha(
            canonical(
                dict(
                    definition="new_readonly_issuance_v1",
                    generation=generation,
                    batch=name,
                    approval=report,
                )
            )
        )
        batch = pool.Batch(name, request_sha, pin, ticket)
        rows[batch] = (receipt, blob)
        folder = case / "expected"
        folder.mkdir(mode=0o700)
        original, _ = store.restore(folder, pin=pin)
        archives[batch] = original.read_bytes()
    # Only the immutable in-memory fixture and its external pins remain in scope.
    root.rename(home / "source-offline")
    assert not root.exists()
    return pool.Approval(generation, tuple(rows), root), rows, archives


@pytest.mark.parametrize(
    "order", [(0, 1), (1, 0), (0, 2, 3), (0, 1, 2, 3), (3, 2, 1, 0)]
)
def test_matches_native_layout_and_replays_after_release(native, order):
    original, all_rows, archives = native
    keys = tuple(original.ordered[i] for i in order)
    a = replace(original, ordered=keys)
    rows = {k: all_rows[k] for k in keys}
    frozen, saved, slots, unique = expected(a, rows)
    data, stats = pool.seal(a, rows, expected_pool_sha256=sha(frozen))
    assert data == frozen
    native_bytes = sum(len(body) + len(sac) for body, sac in rows.values())
    pooled = len(frozen) + sum(len(body) for body, _ in rows.values())
    assert stats["native_bytes"] == native_bytes
    assert stats["pooled_bytes"] == pooled
    assert stats["duplicate_payload_bytes"] == saved > 0
    assert stats["frame_overhead"] == FRAME.size + ROW.size * len(keys)
    assert native_bytes - pooled == saved - stats["frame_overhead"]
    assert stats["duplicate_references"] == slots - unique > 0
    select, index = pool.open_once(data, sha(frozen), a)
    assert index["pool_bytes"] == len(data)
    assert index["slots"] == slots and index["unique"] == unique
    assert index["packed_offset_bytes"] == 8 * sum(
        q["ranges"] for q in index["sections"].values()
    )
    assert {name: q["sac_bytes"] for name, q in index["sections"].items()} == {
        k.name: len(rows[k][1]) for k in keys
    }
    index.clear()
    for k in (*keys, *reversed(keys)):
        control, blocks = read(select, a, rows, frozen, k)
        assert control.raw == k.pin.raw_sha256 and control.blob == sha(rows[k][1])
        output = bytearray()
        for block in blocks:
            assert block.readonly
            output.extend(block)
            block.release()
        assert output == archives[k] and sha(output) == k.pin.raw_sha256


def test_approval_snapshot_and_verified_iterator_ownership(native):
    a, rows, archives = native
    first, last = a.ordered[0], a.ordered[-1]
    data = expected(a, rows)[0]
    copy = replace(a, ordered=tuple(replace(k, pin=replace(k.pin)) for k in rows))
    select, _ = pool.open_once(data, sha(data), copy)
    object.__setattr__(copy.ordered[0].pin, "receipt_sha256", last.pin.receipt_sha256)
    with pytest.raises(ValueError):
        select(
            copy.ordered[0],
            rows[first][0],
            pin=first.pin,
            expected_selection_sha256=selection(data, a, first),
        )
    _, blocks = read(select, a, rows, data, first)
    ref = weakref.ref(select)
    del select
    gc.collect()
    assert ref() is None
    assert b"".join(blocks) == archives[first]
    assert list(blocks) == []


def test_control_and_pool_must_be_pinned_before_use(native):
    a, rows, _ = native
    data = expected(a, rows)[0]
    digest = sha(data)
    first, second = a.ordered[:2]
    with pytest.raises(ValueError):
        pool.seal(a, dict(reversed(rows.items())), expected_pool_sha256=digest)
    with pytest.raises(ValueError):
        pool.seal(a, rows, expected_pool_sha256=sha(b"another pool"))
    with pytest.raises(ValueError):
        pool.open_once(data, digest, replace(a, ordered=a.ordered[::-1]))
    with pytest.raises(ValueError):
        pool.open_once(data, digest, replace(a, generation=sha(b"another generation")))
    for bad in (bytearray(data), memoryview(data), flip(data, len(data) - 1)):
        with pytest.raises(ValueError):
            pool.open_once(bad, digest, a)
    for ordered in ((), (first,), a.ordered + (first,), (first, first)):
        with pytest.raises(ValueError):
            replace(a, ordered=ordered)
    for field in ("name", "request", "ticket", "pin"):
        with pytest.raises(ValueError):
            replace(
                a, ordered=(first, replace(second, **{field: getattr(first, field)}))
            )
    for root in (Path("/"), Path("relative"), Path("/a/../b")):
        with pytest.raises(ValueError):
            replace(a, workspace=root)
    for pair in (rows[second], (rows[first][0], flip(rows[first][1], 0))):
        with pytest.raises(ValueError):
            pool.seal(a, {**rows, first: pair}, expected_pool_sha256=digest)


def test_selection_does_not_inherit_authority_from_neighbor(native):
    a, rows, _ = native
    first, second = a.ordered[:2]
    data = expected(a, rows)[0]
    select, _ = pool.open_once(data, sha(data), a)
    body = rows[first][0]
    grant = selection(data, a, first)
    for k, receipt, pin, token in (
        (first, body, second.pin, grant),
        (first, rows[second][0], first.pin, grant),
        (first, bytearray(body), first.pin, grant),
        (first, flip(body, 0), first.pin, grant),
        (first, body, first.pin, selection(data, a, second)),
        (
            first,
            body,
            first.pin,
            selection(data, replace(a, generation=sha(b"other")), first),
        ),
        (
            first,
            body,
            first.pin,
            selection(data, replace(a, workspace=Path("/other")), first),
        ),
        (replace(first, name="other"), body, first.pin, grant),
    ):
        with pytest.raises(ValueError):
            select(k, receipt, pin=pin, expected_selection_sha256=token)


def test_even_a_rehashed_pool_must_pass_structure_and_native_checks(native):
    a, rows, _ = native
    first, last = a.ordered[0], a.ordered[-1]
    data = expected(a, rows)[0]
    header = FRAME.size + ROW.size
    start = header + SAC.size
    after = start + WORD.size + WORD.unpack_from(data, start)[0]
    invalid = [
        data + b"x",
        data[:-1],
        data[:header],
        flip(data, 0),
        replace_at(data, start, WORD.pack(REF)),
        replace_at(data, after, WORD.pack(REF)),
        replace_at(data, start, WORD.pack((8 << 20) + 1)),
    ]
    for field, value in [
        (2, 100001),
        (3, 160001),
        (4, (512 << 20) + 1),
        (5, (96 << 20) + 1),
        (6, 32 << 20),
    ]:
        fields = list(SAC.unpack_from(data, header))
        fields[field] = value
        invalid.append(replace_at(data, header, SAC.pack(*fields)))
    for bad in invalid:
        with pytest.raises(ValueError):
            pool.open_once(bad, sha(bad), a)
    # Structure is valid. No selected ZIP prefix may escape even with a replacement outer grant.
    damaged = flip(data, len(data) - 1)
    select, _ = pool.open_once(damaged, sha(damaged), a)
    with pytest.raises(ValueError):
        read(select, a, rows, damaged, last)
    for field in ("ticket", "request"):
        altered = replace(first, **{field: sha(b"untrusted")})
        wrong = replace(a, ordered=(altered, *a.ordered[1:]))
        modified = {k: rows[first if k == altered else k] for k in wrong.ordered}
        encoded = expected(wrong, modified)[0]
        select, _ = pool.open_once(encoded, sha(encoded), wrong)
        with pytest.raises(ValueError):
            read(select, wrong, modified, encoded, altered)
        with pytest.raises(ValueError):
            pool.seal(wrong, modified, expected_pool_sha256=sha(encoded))
    for wrong in (
        replace(a, workspace=Path("/foreign")),
        replace(a, generation=sha(b"mixed")),
    ):
        encoded = expected(wrong, rows)[0]
        select, _ = pool.open_once(encoded, sha(encoded), wrong)
        with pytest.raises(ValueError):
            read(select, wrong, rows, encoded, first)


def test_repeated_reference_to_older_slot_is_invalid(native):
    original, all_rows, _ = native
    first, third = original.ordered[0], original.ordered[2]
    a = replace(original, ordered=(first, third))
    rows = {k: all_rows[k] for k in a.ordered}
    data = expected(a, rows)[0]
    # Batch one has no donor. Repeating its slot ID twice in batch two
    # preserves the frame layout but is not a valid cross-batch reference.
    second = FRAME.size + ROW.size + len(rows[first][1]) + ROW.size
    pos = second + SAC.size
    refs = []
    for _ in range(SAC.unpack_from(data, second)[2]):
        (token,) = WORD.unpack_from(data, pos)
        if token & REF:
            refs.append(pos)
        pos += WORD.size + (0 if token & REF else token)
    assert len(refs) >= 2
    bad = replace_at(data, refs[1], data[refs[0] : refs[0] + WORD.size])
    with pytest.raises(ValueError):
        pool.open_once(bad, sha(bad), a)


def test_new_receipt_cannot_replace_owner_metadata(native):
    a, rows, archives = native
    first = a.ordered[0]
    _, sac = rows[first]
    altered = make_receipt(
        sac,
        raw_sha256=first.pin.raw_sha256,
        raw_bytes=len(archives[first]),
        metadata=b"{}",
    )
    changed = replace(first, pin=CapsulePin(first.pin.raw_sha256, sha(altered)))
    modified = replace(a, ordered=(changed, *a.ordered[1:]))
    items = {changed: (altered, sac), **{k: rows[k] for k in a.ordered[1:]}}
    encoded = expected(modified, items)[0]
    select, _ = pool.open_once(encoded, sha(encoded), modified)
    with pytest.raises(ValueError):
        read(select, modified, items, encoded, changed)
