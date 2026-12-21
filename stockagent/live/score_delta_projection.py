"""Offline CPU score comparison for a fixed factorized pair.

The full row width participates in LayerNorm and dense projection. Only a
narrow tape lives across the downstream score call. This is an input-only
adjoint. Never route training, CUDA or a publication through this CPU probe.
"""

from __future__ import annotations

import torch

from .score_attribution import _scope_reduce, select_score_vector
from .score_delta_inputs import FusedRMS
from .score_delta_layout import need


def _stamp(m):
    return tuple((id(x), x._version) for x in (*m.parameters(), *m.buffers()))


class FrozenScores:
    """Reuse a normalized pair for consecutive quadrature nodes on one worker."""

    def __init__(self, model, pair: FusedRMS, *, rows=None):
        self.model = model
        self.pair = pair
        c = pair.c
        # Never choose projection geometry from RAM pressure. The legacy
        # factorized adjoint rematerializes whole days under this bound.
        width = pair.shape[1] * pair.f
        chunk = min(pair.shape[0], max(1, 96_000_000 // width)) * pair.shape[1]
        need(rows is None or (type(rows) is int and rows == chunk), "row tile")
        self.rows = rows = chunk
        need(
            model.candle_encoder is c
            and not hasattr(model, "decision_rate")
            and not model._input_basis_enabled()
            and not model._raw_temporal_basis_enabled()
            and model.temporal_basis_feature_encoder is None
            and model.daily_context_encoder is None
            and type(c.input_norm) is torch.nn.LayerNorm
            and c.input_norm.normalized_shape == (pair.f,)
            and c.input_norm.elementwise_affine
            and type(c.joint_projection.proj) is torch.nn.Linear
            and c.joint_projection.proj.in_features == pair.f
            and c.joint_projection.ffn_type == "swiglu"
            and not c.sanitize_inputs
            and not c.extra_continuous_features,
            "unverified model",
        )
        self.pin = _stamp(model)
        self.mask = torch.tensor(pair.eligible, dtype=torch.bool).unsqueeze(0)
        self.common = torch.tensor(pair.common, dtype=torch.bool)
        self.axis = self.mask._version, self.common._version
        self.field = pair.score_field
        need(self.mask.shape == (1, pair.shape[1]) and self.common.shape == (pair.f,), "axes")
        model._check_shapes(pair.output.unsqueeze(0), self.mask, None)
        self._guard()
        self.refs = tuple(_stamp_tensor(x) for rec in pair.frames for x in rec)
        # Every changed feature retains its original position. Sorting once
        # gives each row tile a disjoint, contiguous range of affected cells.
        keys = [r[0] for r in pair.frames]
        if keys:
            ids, order = torch.sort(torch.cat(keys))
            deltas = torch.cat([x[: len(idx)] - b[: len(idx)] for idx, _, x, b in pair.frames])
            self.delta = deltas.index_select(0, order)
            need(ids[0] >= 0 and ids[-1] < pair.n and (ids[1:] > ids[:-1]).all(), "indices")
        else:
            ids = torch.empty(0, dtype=torch.int64)
            self.delta = torch.empty(0)
        need(len(ids) == pair.encoded and torch.isfinite(self.delta).all(), "coverage")
        self.ids = ids
        self.cols = ids.remainder(pair.f)
        self.routes = tuple(map(_stamp_tensor, (self.ids, self.cols, self.delta)))
        self.steps = []
        count = pair.n // pair.f
        for l in range(0, count, rows):
            r = min(l + rows, count)
            self.steps.append(
                (
                    l,
                    r,
                    int(torch.searchsorted(ids, l * pair.f)),
                    int(torch.searchsorted(ids, r * pair.f)),
                )
            )

    def _guard(self):
        self.pair.guard()
        need(
            self.pair.valid
            and _stamp(self.model) == self.pin
            and self.axis == (self.mask._version, self.common._version)
            and self.field == self.pair.score_field
            and not torch.is_inference_mode_enabled()
            and not torch.is_autocast_enabled("cpu")
            and not torch.compiler.is_compiling()
            and not any(m.training for m in self.model.modules())
            and all(
                not x.requires_grad and x.device.type == "cpu" and x.dtype == torch.float32
                for x in self.model.parameters()
            ),
            "changed model",
        )
        if hasattr(self, "routes"):
            need(
                self.routes == tuple(map(_stamp_tensor, (self.ids, self.cols, self.delta)))
                and self.refs == tuple(_stamp_tensor(x) for rec in self.pair.frames for x in rec),
                "changed pair",
            )

    @torch.no_grad()
    def _project(self):
        # The native forward keeps one full GEMM across every time/stock row.
        # Even a different CPU row count can change FP32 score bits.
        return self.pair.embedding().clone()

    def _tail(self, sites):
        f = self.pair
        hidden = self.model._add_window_positions(sites, f.shape[1], None)
        out = self.model._forward_embedded(hidden, self.mask, return_aux=True)
        selected = select_score_vector(out, declared=self.field)
        need(selected is not None and selected[1].shape == self.mask[0].shape, "score axis")
        return sites, selected[1]

    @torch.no_grad()
    def _effects(self, grad, targets):
        f = self.pair
        days, symbols, features = f.shape
        size = symbols * features
        outputs = {t: torch.empty((3, days, features), dtype=torch.float64) for t in targets}
        # Match the original CPU reference's reduction shape, including the
        # shorter last block. The raw endpoints never need to stay live.
        for l, r, i, j in self.steps:
            begin, end = l // symbols, r // symbols
            with torch.enable_grad():
                raw = f.output[begin:end].detach().unsqueeze(0).requires_grad_(True)
                y = f.c._forward_base_with_zero_extra(raw)
                ids = self.ids[i:j] - begin * size
                cols = self.cols[i:j]
                for k, (target, upstream) in enumerate(zip(targets, grad, strict=True)):
                    (dx,) = torch.autograd.grad(
                        y, raw, upstream[:, begin:end], retain_graph=k + 1 < len(targets)
                    )
                    # Preserve signed zero for all unchanged values. The
                    # existing axis sum includes every symbol in the same order.
                    part = dx[0]
                    vals = part.reshape(-1).index_select(0, ids)
                    vals.mul_(f.typed.index_select(0, cols)).div_(f.scale.index_select(0, cols))
                    part.mul_(0.0)
                    part.view(-1).index_copy_(0, ids, vals * self.delta[i:j])
                    outputs[target][:, begin:end].copy_(
                        _scope_reduce(part, stock=target, common=self.common)
                    )
                    del dx, part, vals
                del y, raw
        return outputs

    def evaluate(self, theta: float, targets=(), *, verify_sites=None):
        """Return a full score vector and optional input-only attribution integrands."""
        self._guard()
        need(not torch.is_inference_mode_enabled(), "requires an ordinary context")
        need(
            len(set(targets)) == len(targets)
            and all(
                type(t) is int and 0 <= t < self.mask.shape[1] and self.mask[0, t] for t in targets
            ),
            "targets",
        )
        f = self.pair
        f.patch(theta)
        version = f.ov
        projected = self._project()
        with torch.set_grad_enabled(bool(targets)):
            projected.requires_grad_(bool(targets))
            sites, scores = self._tail(projected)
            if verify_sites is not None:
                verify_sites(sites.detach())
            need(torch.isfinite(scores[self.mask[0]]).all(), "nonfinite score")
            upstream = [
                torch.autograd.grad(scores[t], projected, retain_graph=k + 1 < len(targets))[0]
                for k, t in enumerate(targets)
            ]
        need(all(torch.isfinite(g).all() for g in upstream), "nonfinite upstream")
        out = self._effects(upstream, targets) if targets else {}
        need(all(torch.isfinite(x).all() for x in out.values()), "nonfinite reduction")
        self._guard()
        need(f.ov == version, "concurrent update")
        return scores.detach(), out


def _stamp_tensor(t):
    return id(t), t._version
