"""Opt-in verified reads with a smaller per-call encoded byte budget."""

from __future__ import annotations

from collections.abc import Iterable
from itertools import islice
from pathlib import Path

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_read_plan import plan_packed_reads


def read_packed_batches(
    sync_root: Path,
    resolved: packed.ResolvedSnapshot,
    *,
    names: Iterable[str],
    maximum_bytes: int,
    maximum_object_bytes: int,
    batch_object_bytes: int,
    single_scan: bool = False,
) -> dict[str, bytes]:
    """Return the complete selection only after all batches have verified.

    The first two byte limits apply to the entire operation. Encoded bytes
    and the 256-object allowance are charged again across batches. Each
    underlying read uses the same fixed resolution and its own shared lease.
    Retention between calls can therefore cause a clean failure. Never
    re-resolve a pointer, trust an external plan or expose streaming results.

    Use read_packed_files directly when the request already fits one call.
    By default each batch revalidates the full inventory. With single_scan
    validate the full inventory once, pin only this call's selection and
    recheck the fixed generation on each lease and before returning. The
    caps cover payloads, not process RSS or physical I/O.
    """
    if (
        type(single_scan) is not bool
        or type(maximum_object_bytes) is not int
        or type(batch_object_bytes) is not int
        or not 0 < batch_object_bytes <= maximum_object_bytes <= 4 * 1024**3
    ):
        raise SnapshotError("invalid aggregate or per-batch encoded bound")
    if isinstance(names, (str, bytes)):
        raise SnapshotError("expected an iterable of packed member names")
    requested = tuple(islice(names, 4097))
    if single_scan:
        from stockagent.data_sync.packed_read_session import read_verified

        return read_verified(
            sync_root,
            resolved,
            names=requested,
            maximum_bytes=maximum_bytes,
            maximum_object_bytes=maximum_object_bytes,
            batch_object_bytes=batch_object_bytes,
        )
    plan = plan_packed_reads(
        sync_root,
        resolved,
        names=requested,
        maximum_bytes=maximum_bytes,
        maximum_object_bytes=batch_object_bytes,
    )
    planned = [name for batch in plan.batches for name in batch.names]
    if (
        not planned
        or len(planned) != len(requested)
        or set(planned) != set(requested)
        or any(not 0 <= b.encoded_bytes <= batch_object_bytes for b in plan.batches)
        or sum(b.object_count for b in plan.batches) > 256
        or sum(batch.output_bytes for batch in plan.batches) > maximum_bytes
        or sum(batch.encoded_bytes for batch in plan.batches) > maximum_object_bytes
    ):
        raise SnapshotError("packed plan violates selection or resource limits")

    result: dict[str, bytes] = {}
    for batch in plan.batches:
        if resolved.manifest_sha256 != plan.manifest_sha256:
            raise SnapshotError("packed batch resolution changed")
        data = packed.read_packed_files(
            sync_root,
            resolved,
            names=batch.names,
            maximum_bytes=max(1, batch.output_bytes),
            maximum_object_bytes=max(1, batch.encoded_bytes),
        )
        if (
            data.keys() != set(batch.names)
            or not data.keys().isdisjoint(result)
            or sum(map(len, data.values())) != batch.output_bytes
        ):
            raise SnapshotError("packed batch differs from planned selection")
        result.update(data)
    return result
