"""Measured two-part and residual codes for causal decision-rate studies.

The decoder, common actor implementation, calendar, universe order, numeric
ABI and execution engine are shared side information for a fixed cohort.
This is the length of one concrete code, never a minimum description bound.
"""
from __future__ import annotations

import hashlib
import json
import struct
import zlib

import numpy as np
import torch


def frame(metadata, body=b""):
    header = json.dumps(metadata, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return struct.pack("<QQ", len(header), len(body)) + header + body


def model_stream(state, spec):
    """Inference tensors only, with names, shapes, dtypes, and policy config."""
    metadata, body = [], bytearray()
    for name, tensor in sorted(state.items()):
        t = tensor.detach().cpu().contiguous()
        b = t.reshape(-1).view(torch.uint8).numpy().tobytes()
        metadata.append([name, str(t.dtype), list(t.shape), len(b)])
        body.extend(b)
    blob = frame({"spec": spec, "state": metadata}, bytes(body))
    data = zlib.compress(blob, 3)
    if zlib.decompress(data) != blob:
        raise ValueError("model code did not round trip")
    return data


def selector(labels, alphabet):
    """Two bits per symbol, including trailing byte padding."""
    labels = np.asarray(labels).reshape(-1)
    if not 1 <= len(alphabet) <= 4 or len(set(alphabet)) != len(alphabet):
        raise ValueError("invalid alphabet")
    if not np.isin(labels, alphabet).all():
        raise ValueError("unrepresentable label")
    rank = np.argmax(labels[:, None] == np.asarray(alphabet), axis=1)
    data = np.packbits((rank[:, None] >> np.array([1, 0])) & 1).tobytes()
    return data


def unselect(data, alphabet, n):
    if len(data) != (n + 3) // 4:
        raise ValueError("bad selector length")
    raw = np.unpackbits(np.frombuffer(data, dtype=np.uint8))
    if raw[2*n:].any():
        raise ValueError("nonzero padding")
    indices = raw[:2*n].reshape(-1, 2) @ [2, 1]
    if (indices >= len(alphabet)).any():
        raise ValueError("unknown precision")
    return np.asarray(alphabet, dtype=np.uint8)[indices]


def planes_stream(x, depth, magnitude=None, *, decode_device=None):
    """Actual aligned packet and independent reconstruction from its bytes."""
    if x.dtype != np.float32 or x.ndim != 2 or x.shape[1] % 8 or not np.isfinite(x).all():
        raise ValueError("a finite FP32 matrix with byte-aligned rows is required")
    if depth in (16, 32):
        dtype = "<f2" if depth == 16 else "<f4"
        data = x.astype(dtype, copy=False).tobytes()
        y = np.frombuffer(data, dtype=dtype).reshape(x.shape).astype("<f4")
        if not np.isfinite(y).all():
            raise ValueError("overflow in packet")
        return data, y
    if depth not in (2, 4, 6, 8):
        raise ValueError("bad precision")
    scale = np.abs(x).max(axis=-1)
    if magnitude is None:
        f = np.abs(x) / np.where(scale > 0, scale, 1)[:, None]
        magnitude = np.minimum((128 * f).astype(np.int16), 127)
    if magnitude.shape != x.shape or np.any((magnitude < 0) | (magnitude > 127)):
        raise ValueError("bad magnitude")
    code = magnitude.astype("u1") | (np.signbit(x).astype("u1") << 7)
    data = scale.astype("<f4", copy=False).tobytes() + b"".join(
        np.packbits((code >> i) & 1).tobytes() for i in range(7, 7-depth, -1))
    norm = np.frombuffer(data, dtype="<f4", count=len(x))
    bits = np.unpackbits(np.frombuffer(data, dtype="u1", offset=4*len(x))).reshape(depth, *x.shape)
    value = np.zeros_like(x, dtype=np.uint8)
    for plane in bits[1:]:
        value = (value << 1) | plane
    if decode_device is not None:
        # Use the actor's device for FP32 division (reciprocal rounding may
        # differ across CPU and CUDA). Inputs here come from the wire alone.
        amp = torch.from_numpy(norm.copy()).to(decode_device)
        flags = torch.from_numpy(bits[0]).to(decode_device)
        y = torch.from_numpy(value).to(decode_device).float() / ((1 << (depth-1))-1)
        y = y * amp[:,None]
        return data, torch.where(flags.bool(), -y, y).cpu().numpy()
    y = value.astype("<f4") / ((1 << (depth-1))-1) * norm[:, None]
    return data, np.where(bits[0] != 0, -y, y)


def routed_stream(x, rate, magnitude=None, *, decode_device=None):
    """Route symbols within a date slab, then group payloads by decoded depth."""
    if rate.shape != x.shape[:-1]:
        raise ValueError("missing precision decision")
    alphabet = [2, 8, 32]
    raw = selector(rate, alphabet)
    restored = unselect(raw, alphabet, rate.size).reshape(rate.shape)
    data = bytearray(raw)
    y = np.empty_like(x)
    for d in alphabet:
        take = restored == d
        if take.any():
            stream, y[take] = planes_stream(x[take], d, None if magnitude is None else magnitude[take],
                                           decode_device=decode_device)
            data.extend(stream)
    return bytes(data), y


def residual(x, prediction):
    """Exact conditional residual, byte-shuffled XOR, including signed zeros."""
    if x.shape != prediction.shape or x.dtype != np.float32 or prediction.dtype != np.float32:
        raise ValueError("unaligned residual")
    raw = np.ascontiguousarray(x).view("u1").reshape(-1,4)
    side = np.ascontiguousarray(prediction).view("u1").reshape(-1,4)
    payload = zlib.compress((raw ^ side).T.tobytes(), 1)
    recovered = np.frombuffer(zlib.decompress(payload), "u1").reshape(4,-1).T ^ side
    if not np.array_equal(raw, recovered):
        raise ValueError("residual did not round trip")
    return payload


def frontier(rows, cost, utility="log_bp_day", *, other_costs=()):
    """Nondominance on the complete candidate set, with optional time/space costs."""
    if len({r["cohort"] for r in rows.values()}) > 1:
        raise ValueError("different inputs, dates or execution cannot share a frontier")
    costs=(cost,*other_costs)
    for r in rows.values():
        if (not np.isfinite([r[k] for k in (*costs,utility)]).all()
                or any(r[k] < 0 for k in costs)):
            raise ValueError("invalid cost or value")
    def wins(a, b):
        return (all(a[k] <= b[k] for k in costs) and a[utility] >= b[utility]
                and (any(a[k] < b[k] for k in costs) or a[utility] > b[utility]))
    return [key for key in sorted(rows, key=lambda k: (*(rows[k][j] for j in costs),k))
            if not any(wins(peer, rows[key]) for peer in rows.values())]


def workflow_receipt(timing, curve, *, world_size, complete_seconds=None):
    """Keep slow epochs, retries and initialization. Never mix rank-local clocks."""
    if (not timing or world_size<1 or len(timing)!=len(curve)
            or any(t["epoch"]!=i or r["epoch"]!=i or t["timing_rank_count"]!=world_size
                   for i,(t,r) in enumerate(zip(timing,curve,strict=True),1))):
        raise ValueError("incomplete, duplicated or non-collective timing evidence")
    elapsed=np.array([t["complete_epoch_wall_s_max_rank"] for t in timing],dtype=float)
    val=np.array([r["val_mean"] for r in curve],dtype=float)
    if not np.isfinite(elapsed).all() or not np.isfinite(val).all() or min(elapsed)<=0:
        raise ValueError("invalid workflow sample")
    if complete_seconds is not None and (not np.isfinite(complete_seconds)
                                         or complete_seconds+1.e-3 < elapsed.sum()):
        raise ValueError("fold time does not cover the observed epochs")
    best=np.flatnonzero([r["improved"] for r in curve])
    steady=elapsed[2:]
    data=dict(epochs=len(timing),ranks=world_size,first_epoch_s=float(elapsed[0]),
              total_epochs_s=float(elapsed.sum()),complete_fold_s=complete_seconds,
              retries=sum(int(r.get("train_deferred_validation_retries",0)) for r in curve),
              last_improvement_epoch=int(best[-1]+1) if best.size else None,
              epoch_seconds_to_best=float(elapsed[:best[-1]+1].sum()) if best.size else None)
    if steady.size:
        data.update(epoch3_plus_n=len(steady),epoch3_plus_median_s=float(np.median(steady)),
                    epoch3_plus_mean_s=float(np.mean(steady)),epoch3_plus_p95_s=float(np.quantile(steady,.95)),
                    epoch3_plus_max_s=float(np.max(steady)))
    return data


class Meter:
    def __init__(self):
        self.digest = hashlib.sha256()
        self.bits = 0

    def write(self, stream):
        self.bits += len(stream) * 8
        self.digest.update(stream)

    def proof(self):
        return dict(bits=self.bits, sha256=self.digest.hexdigest())


def _sparse_payload(x):
    """Positive zero is implicit. All other IEEE patterns survive verbatim."""
    binary = np.ascontiguousarray(x).view("<u4").reshape(-1)
    active = binary != 0
    support = np.packbits(active).tobytes()
    data = binary[active].view("u1").reshape(-1, 4).T.tobytes()
    return zlib.compress(support + data, 1)


def _sparse_restore(data, shape):
    size = int(np.prod(shape))
    body = zlib.decompress(data)
    boundary = (size + 7) // 8
    support = np.unpackbits(np.frombuffer(body[:boundary], dtype="u1"), count=size).astype(bool)
    values = np.frombuffer(body[boundary:], "u1").reshape(4, -1).T.copy().view("<u4").reshape(-1)
    dest = np.zeros(size, dtype="<u4")
    if len(values) != int(support.sum()):
        raise ValueError("incorrect nonzero count")
    dest[support] = values
    return dest.reshape(shape)


def conditional_tile(x, groups):
    """An exact code for a raw feature rectangle conditional on decoded groups.

    Choose the shorter of a sparse stream in source order and first differences
    in peer order. One mode byte is charged even when the latter is rejected.
    """
    if x.ndim != 3 or x.dtype != np.float32 or groups.shape != x.shape[:2]:
        raise ValueError("mismatched raw tile or peer labels")
    by_peer = groups.argsort(axis=1, kind="stable")
    original = np.ascontiguousarray(x).view("<u4")
    peers = np.take_along_axis(original, by_peer[..., None], axis=1)
    peers[:, 1:] ^= peers[:, :-1].copy()
    identity, residual = _sparse_payload(original), _sparse_payload(peers)
    use = len(residual) < len(identity)
    stream = bytes([use]) + (residual if use else identity)
    check = _sparse_restore(stream[1:], original.shape)
    if stream[0]:
        np.bitwise_xor.accumulate(check, axis=1, out=check)
        check = np.take_along_axis(check, by_peer.argsort(axis=1)[..., None], axis=1)
    if not np.array_equal(check, original):
        raise ValueError("raw feature bit pattern did not round trip")
    return stream


def raw_panel_description(features, rows, groups):
    """Price all original FP32 inputs, with known structural zero columns.

    Both the rectangle coordinates and their payload are transmitted. A decoder
    starts with +0, fills base and individual tiles, and broadcasts common once.
    """
    rows = np.asarray(rows, dtype=np.int64)
    if (not len(rows) or rows.ndim != 1 or np.any(np.diff(rows) != 1)
            or rows[0] < 0 or rows[-1] >= features.shape[0]
            or groups.shape != (len(rows), features.shape[1])):
        raise ValueError("unbound panel rows")
    raw, coded = Meter(), Meter()
    tiles = peer_tiles = 0
    header = frame([list(map(int,features.shape)),int(rows[0]),int(rows[-1]),"raw-f32-rectangles-v1"])
    raw.write(header)
    coded.write(header)
    def consume(block, labels, coords):
        nonlocal tiles, peer_tiles
        values = np.ascontiguousarray(block)
        desc = zlib.compress(frame([coords,list(values.shape)]),1)
        raw.write(desc)
        raw.write(values.tobytes())
        data = conditional_tile(values, labels)
        coded.write(struct.pack("<QQ",len(desc),len(data)) + desc + data)
        peer_tiles += int(data[0])
        tiles += 1
    consume(features.base[rows[:,None],features.symbol_indices[None,:]], groups, "base")
    consume(features.common[rows,None,:], np.zeros((len(rows),1),dtype=int), "common")
    for dates, positions, columns, block in features.compact_transfer_rectangles(rows):
        consume(block, groups[np.ix_(dates,positions)],
                [dates.tolist(), positions.tolist(), columns.tolist()])
    return dict(source=raw.proof(), residual=coded.proof(), rectangles=tiles,
                peer_rectangles=peer_tiles, logical_fp32_bits=len(rows)*features.shape[1]*features.shape[2]*32)


@torch.inference_mode()
def describe_encoder(model, features, rows):
    """Re-encode a contiguous source interval with a frozen, selected encoder.

    Does not mutate a training run or use outcomes. Keep the residual defined
    on the common input, not the particular model's learned embeddings.
    """
    from stockagent.data.factorized_panel import FactorizedPanelSlab
    from stockagent.models.factorized_sparse_projection import project_factorized_sparse_rows

    if model.training or any(m.training for m in model.modules()):
        raise ValueError("cost accounting requires evaluation mode")
    rows = np.asarray(rows, dtype=np.int64)
    if len(rows) < 32 or np.any(np.diff(rows) != 1):
        raise ValueError("need complete source windows")
    encoder = model.decision_rate
    device = next(model.parameters()).device
    z = Meter()
    counts = np.zeros(33, dtype=np.int64)
    clusters = []
    for i in range(0, len(rows), 16):
        slab = FactorizedPanelSlab(features, rows[i:i+16], device=device)
        if getattr(encoder,"uses_prefix",False):
            h = encoder.source_rows(model,features,slab.rows)
        else:
            h = encoder.source(project_factorized_sparse_rows(model,slab).float())
        packet = encoder.pack(h)
        x = h.cpu().numpy()
        depth = packet.precision.cpu().numpy()
        counts += np.bincount(depth.ravel(), minlength=33)
        mag = packet.magnitude.cpu().numpy().astype(np.uint8) if encoder.profile.bits < 32 else None
        if encoder.profile.thirds:
            payload, recon = routed_stream(x, depth, mag, decode_device=device)
        else:
            width = x.shape[-1]
            payload, flat = planes_stream(x.reshape(-1,width), encoder.profile.bits,
                                          None if mag is None else mag.reshape(-1,width), decode_device=device)
            recon = flat.reshape(x.shape)
        if not np.array_equal(recon, packet.value.cpu().numpy()):
            raise ValueError("CPU wire decoder disagrees with actor")
        z.write(payload)
        labels = encoder.group(torch.from_numpy(recon).to(device)).cpu().numpy().astype(np.uint8)
        if not np.array_equal(labels, encoder.group(packet.value).cpu().numpy()):
            raise ValueError("different peer partition after decoding")
        clusters.append(labels)
    groups = np.concatenate(clusters)
    active = np.array([len(np.unique(day)) for day in groups])
    previous = (groups[:-1] != groups[1:]).mean()
    return dict(z=z.proof(), precision_counts={str(i): int(j) for i,j in enumerate(counts) if j},
                active_groups=[int(active.min()),float(active.mean()),int(active.max())],
                peer_change_fraction=float(previous), **raw_panel_description(features, rows, groups))
