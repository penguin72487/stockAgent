"""Single-request CPU input adapter. No global cache or caller-supplied output.
Requires both primary sources independently verified; only decoded codec bytes may be shared.
"""

from pathlib import Path
import math
import numpy as np
import torch
from .score_delta_layout import Endpoint, plan, need
from stockagent.data.factorized_panel import _BlockCache, _ColumnBlock
from stockagent.live import score_attribution_worker as owner
from stockagent.live.completed_inference_cache import identity_digest


class InputAllowanceExceeded(ValueError):
    """An observed bound cannot cover the requested materialization."""


def admitted(root, job):
    # Native authorities are retained. Changing anchors and rolling roots are deliberately unsupported.
    window = job["window"]
    tag = window["factorized"]
    need(
        "_anchor" not in job
        and job.get("retention") is None
        and window["kind"] == "factorized_members"
        and owner._SHA.fullmatch(tag),
        "unsupported input root",
    )
    ref = root / "factorized" / (tag + ".json")
    generation = owner.generation(ref)
    meta = owner.read_object(ref, owner.INPUT_LIMIT)
    need(identity_digest(meta) == tag and generation == owner.generation(ref), "metadata changed")
    src = Path(meta["root"])
    manifest = meta["manifest"]
    ep = Endpoint(
        manifest,
        tuple(window["rows"]),
        tuple(window["symbol_indices"]),
        meta["date_offset"],
        window.get("overlay"),
        meta["base"]["shape"][2],
    )
    need(
        ep.dimensions() == (len(job["window_dates"]), len(job["symbols"]), len(job["features"])),
        "axis lengths",
    )
    # Each endpoint retains its own complete independent readset proof, including skipped duplicates.
    witness = owner._factorized_source_readset(src, manifest, verify=True)
    base_path = root / "input_bases" / (meta["base"]["sha256"] + ".npy")
    base_gen = owner.generation(base_path)
    base = owner._base(root, meta["base"])
    common = np.load(src / manifest["common"]["path"], mmap_mode="r", allow_pickle=False)

    def guard():
        need(
            owner.generation(ref) == generation
            and identity_digest(meta) == tag
            and owner.generation(base_path) == base_gen
            and owner._factorized_source_readset(src, manifest, verify=False) == witness,
            "input changed",
        )

    return Input(ep, witness[0], base, common, guard)


class Input:
    """Private physical endpoint. The production entry point must be prepare(), never raw metadata."""

    def __init__(self, ep, root, base, common, guard):
        t, s, f = ep.dimensions()
        need(
            base.dtype == common.dtype == np.float32
            and base.ndim == 3
            and common.ndim == 2
            and base.shape[-1] == ep.base_width
            and common.shape[-1] == len(ep.manifest["common_channels"])
            and max(ep.rows) < base.shape[0]
            and ep.offset + base.shape[0] <= common.shape[0]
            and max(ep.order) < base.shape[1]
            and not base.flags.writeable
            and not common.flags.writeable,
            "source arrays",
        )
        self.ep, self.root, self.base, self.common, self.guard = ep, root, base, common, guard
        self.overlay = (
            None
            if ep.overlay is None
            else torch.tensor(ep.overlay["values"], dtype=torch.float32).numpy()
        )
        self.guard()

    def decode(self, part):
        # Same SHA/decompression/shape/finite/omitted-column checks as the production codec.
        data = _BlockCache(self.root, [part], 0).get(0)
        need(
            isinstance(data, _ColumnBlock)
            and data.nbytes == part["stored_value_bytes"] + part["stored_column_bytes"],
            "codec",
        )
        return data

    def place(self, j, stock, pos, cols, item, offset, width):
        ep = self.ep
        b = ep.base_width
        c = self.common.shape[-1]
        result = np.zeros((len(pos), len(cols)), np.float32)
        result[:, :b] = self.base[ep.rows[j], np.asarray(ep.order)[pos], :]
        if c:
            result[:, -c:] = self.common[ep.rows[j] + ep.offset, :]
        if len(item.columns):
            target = np.searchsorted(cols, item.columns.astype(np.int64) + b)
            result[:, target] = item.values[offset, stock, :]
        # This runs before the per-window overlay just like the native reader.
        torch.from_numpy(result).nan_to_num_(nan=0.0, posinf=0.0, neginf=0.0)
        if j == len(ep.rows) - 1 and ep.overlay is not None:
            result[:, np.searchsorted(cols, ep.overlay["column"])] = self.overlay[pos]
        return result


class FusedRMS:
    """One mutable private baseline plus packed exceptions. Consume synchronously before next patch."""

    def guard(self):
        c = self.c
        need(
            not c.training
            and not c.causal_feature_window_rms_normalization
            and c.causal_feature_rms_normalization
            and c.causal_feature_compression == "none"
            and not c.categorical_feature_indices
            and not c.feature_svd_components
            and not c.feature_bottleneck_dim
            and not c.extra_continuous_features
            and c.sanitize_inputs == self.sanitize
            and c.num_features == self.f
            and c.causal_feature_rms_scale is self.scale
            and c.causal_feature_active_mask is self.mask
            and self.scale._version == self.sv
            and self.mask._version == self.mv
            and c.joint_projection.proj.weight.device.type == "cpu"
            and c.joint_projection.proj.weight.dtype == torch.float32
            and self.output._version == self.ov
            and not torch.is_autocast_enabled("cpu")
            and not torch.compiler.is_compiling(),
            "unsupported or changed candle",
        )

    @torch.no_grad()
    def __init__(self, observed, reference, candle, *, cap, keep_endpoints=False):
        groups, stats = plan(observed.ep, reference.ep)
        self.shape = stats["shape"]
        self.stats = dict(stats)
        t, s, self.f = self.shape
        self.n = math.prod(self.shape)
        self.tail = self.n % 64
        self.c = candle
        self.sanitize = candle.sanitize_inputs
        self.scale = candle.causal_feature_rms_scale
        self.mask = candle.causal_feature_active_mask
        need(
            not torch.is_inference_mode_enabled()
            and self.n < 2**31
            and self.mask.dtype == torch.bool
            and self.scale.dtype == torch.float32
            and all(
                x.device.type == "cpu"
                and not x.requires_grad
                and not x.is_inference()
                and x.shape == (self.f,)
                for x in [self.scale, self.mask]
            )
            and torch.isfinite(self.scale).all()
            and (self.scale > 0).all(),
            "fixed FP32 scale",
        )
        self.sv = self.scale._version
        self.mv = self.mask._version
        self.output = torch.empty(0)
        self.ov = self.output._version
        self.guard()
        self.valid = False
        self.typed = self.mask.float()
        # Logical array allowance. Python object headers and native allocator overhead are separate.
        max_positions = max(len(key[2]) for key, _, _ in groups)
        self.allowance = stats["wave_allowance"] + 128 * max_positions * self.f + 8 * self.f + 4096
        need(type(keep_endpoints) is bool, "invalid endpoint request")
        self.charge = self.n * (12 if keep_endpoints else 4) + self.allowance
        self.cap = cap
        if type(cap) != int or cap < self.charge:
            raise InputAllowanceExceeded("fixed storage allowance")
        self.output = torch.zeros(self.shape, dtype=torch.float32)
        # These two raw inputs replace the owner's independent window reads.
        # Record before baseline division, masking or updates to the RMS slab.
        self.raw = tuple(torch.zeros_like(self.output) for _ in range(2)) if keep_endpoints else ()
        self.frames = []
        self.encoded = self.changed = self.decodes = 0
        self.tail_pair = [np.zeros(self.tail, np.float32), np.zeros(self.tail, np.float32)]
        inputs = (observed, reference)
        for source in inputs:
            source.guard()
        for record in groups:
            self._group(inputs, record)
        if self.tail:
            ids = np.arange(self.n - self.tail, self.n, dtype=np.int64)
            self._keep(ids, *self.tail_pair, terminal=True)
        del self.tail_pair
        need(self.decodes == stats["shared_decodes"], "decoder count")
        for source in inputs:
            source.guard()
        self.ov = self.output._version
        self.guard()
        self.valid = True

    def _group(self, inputs, record):
        # Free the cache at this call boundary, before the next symbol partition.
        (start, stop, positions), table, objects = record
        values = {code: inputs[j].decode(desc) for code, (j, desc) in objects.items()}
        self.decodes += len(values)
        pos = np.asarray([p[0] for p in positions], dtype=np.int64)
        stock = np.asarray([p[1] for p in positions], dtype=np.int64)
        nrows, nstock, f = self.shape
        b = inputs[0].ep.base_width
        c = inputs[0].common.shape[-1]
        always = np.r_[np.arange(b, dtype=np.int64), np.arange(f - c, f, dtype=np.int64)]
        for j in range(nrows):
            actual = [(values[v[j][0]], v[j][2]) for v in table]
            terms = [always, *[obj.columns.astype(np.int64) + b for obj, off in actual]]
            if j == nrows - 1:
                for z in inputs:
                    if z.ep.overlay is not None:
                        terms.append(np.asarray([z.ep.overlay["column"]], np.int64))
            cols = np.unique(np.concatenate(terms))
            if not cols.size:
                continue
            x, y = [
                source.place(j, stock, pos, cols, obj, off, f)
                for source, (obj, off) in zip(inputs, actual, strict=True)
            ]
            ids = ((j * nstock + pos)[:, None] * f + cols[None, :]).ravel()
            if self.raw:
                for raw, source in zip(self.raw, (x, y), strict=True):
                    raw.view(-1).index_copy_(0, torch.from_numpy(ids), torch.from_numpy(source.ravel()))
            a = x.ravel()
            base = y.ravel()
            ia, ib = a.view(np.int32), base.view(np.int32)
            diff = ia != ib
            self.changed += int(diff.sum())
            encoded = (diff | ((ia != 0) & ((ia & 0x7F800000) == 0))) & (ids < self.n - self.tail)
            if encoded.any():
                self._keep(ids[encoded], a[encoded], base[encoded], terminal=False)
            edge = ids >= self.n - self.tail
            if edge.any():
                tail = ids[edge] - (self.n - self.tail)
                self.tail_pair[0][tail] = a[edge]
                self.tail_pair[1][tail] = base[edge]
            # Native order: divide, then mask, with no scaling of implicit +0 columns.
            ct = torch.from_numpy(cols)
            baseline = torch.from_numpy(y)
            baseline.div_(self.scale.index_select(0, ct))
            baseline.mul_(self.typed.index_select(0, ct))
            self.output.view(-1).index_copy_(0, torch.from_numpy(ids), baseline.view(-1))

    def _keep(self, ids, a, b, *, terminal):
        k = len(ids)
        pad = 0 if terminal else (-k) % 64
        # Native CPU lerp dispatch changes at the tail. Keep the exact final <64 elements separately.
        self.charge += 16 * k + 8 * (k + pad) + 2048
        if self.raw:
            # Retained endpoint grids also own the contiguous keys, sorted
            # indices, permutation, columns and ordered projection deltas.
            self.charge += 48 * k
        if self.charge > self.cap:
            raise InputAllowanceExceeded("exception storage allowance")
        u = torch.zeros(k + pad)
        v = torch.zeros_like(u)
        u[:k].copy_(torch.from_numpy(a))
        v[:k].copy_(torch.from_numpy(b))
        i = torch.from_numpy(ids)
        self.frames.append((i, i.remainder(self.f), u, v))
        self.encoded += k

    @torch.no_grad()
    def patch(self, theta):
        need(self.valid and type(theta) == float and 0 < theta < 1 and math.isfinite(theta), "point")
        self.guard()
        self.valid = False
        visited = 0
        for ids, cols, x, y in self.frames:
            z = torch.lerp(y, x, theta)[: ids.numel()]
            if self.sanitize:
                z.nan_to_num_(nan=0.0, posinf=0.0, neginf=0.0)
            z.div_(self.scale.index_select(0, cols))
            z.mul_(self.typed.index_select(0, cols))
            self.output.view(-1).index_copy_(0, ids, z)
            visited += ids.numel()
        need(visited == self.encoded, "incomplete patch")
        self.ov = self.output._version
        self.guard()
        self.valid = True
        return self.output

    @torch.inference_mode()
    def embedding(self):
        self.guard()
        need(self.valid, "failed patch")
        x = self.output.unsqueeze(0)
        base = self.c._continuous_features(x)
        need(base.data_ptr() == x.data_ptr(), "unsupported projection")
        out = self.c._forward_base_with_zero_extra(base)
        self.guard()
        return out


def prepare(root, directory, candle, *, cap, keep_endpoints=False):
    """Private score-worker candidate for a caller already holding the same pinned CPU candle.
    No model loading, no dispatch or score publication. At return this is input staging only.
    """
    job = owner._prove_object(directory)
    ref = owner._bound_reference(root, directory, job)
    need(
        ref is not None
        and owner._comparable_reference(ref, job)
        and job["symbols"] == ref["symbols"]
        and job["features"] == ref["features"],
        "reference",
    )
    inputs = [admitted(root, r) for r in (job, ref)]
    candidate = FusedRMS(*inputs, candle, cap=cap, keep_endpoints=keep_endpoints)
    need(
        owner._prove_object(directory) == job and owner._bound_reference(root, directory, job) == ref,
        "selection changed",
    )

    def real_inputs():
        need(
            owner._prove_object(directory) == job
            and owner._bound_reference(root, directory, job) == ref,
            "source changed",
        )
        for x in inputs:
            x.guard()

    candidate.prove = real_inputs
    candidate.receipts = job["receipt_id"], ref["receipt_id"]
    candidate.score_field = job["score_field"]
    candidate.eligible = tuple(job["mask"])
    candidate.common = tuple(owner._groups(job)[-1])
    real_inputs()
    return candidate
