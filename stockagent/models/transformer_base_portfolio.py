from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from copy import deepcopy
from functools import partial

import torch
import torch.nn.functional as F
from torch.nn.attention import SDPBackend, sdpa_kernel
from torch import nn
from torch.utils.checkpoint import checkpoint as activation_checkpoint

from stockagent.backtest.tw_execution import normalize_execution_mode
from stockagent.models.latent_factor_market_token_portfolio import _safe_attention_mask
from stockagent.models.normalization import (
    dual_branch_softmax,
    finite_mask_fill_value,
    masked_cash_asset_l1_weights,
    masked_learned_cash_weights,
    masked_decoupled_entmax_cash_weights,
    masked_cash_entmax15_weights,
    masked_score_entmax_log_cash_weights,
    masked_score_entmax_bounded_cash_weights,
    masked_score_entmax_global_cash_weights,
    masked_score_entmax_scale_separated_cash_weights,
    masked_l1_projection_weights,
    masked_cross_sectional_mean_finite,
    masked_signed_action_weights,
    masked_softmax,
    normalize_portfolio_activation,
)
from stockagent.portfolio_contract import normalize_portfolio_mode, normalize_portfolio_output_mode
from stockagent.profiling import PROFILE_RANGES_ENABLED, _torch_is_compiling, profile_range


_ACTION_CHANNEL_NAMES_BY_EXECUTION_MODE: dict[str, tuple[str, ...]] = {
    "naive": ("target",),
    "crypto_perpetual": ("target",),
    "tw_day_trade": ("target",),
    "tw_stock_futures_day_trade": ("target",),
    "tw_stock_futures_day_trade_0900": ("target",),
    "tw_stock_futures_day_trade_0900_integer": ("target",),
    "tw_stock_futures_day_trade_0845_minute": ("target",),
    "tw_minute": ("target",),
    "tw_futures_portfolio_day": ("target",),
    "tw_stock_context_futures_portfolio": ("target",),
    "tw_index_options_tick_long": ("target",),
    "tw_index_options_tick_short": ("target",),
    "tw_cash": ("open_target", "close_target"),
    "tw_overnight": (
        "due_exit_fraction",
        "open_entry_target",
        "close_entry_target",
    ),
}

_ACTION_SCHEMA_BY_EXECUTION_MODE: dict[str, str] = {
    "naive": "single_target_v1",
    "crypto_perpetual": "single_target_v1",
    "tw_day_trade": "single_target_v1",
    "tw_stock_futures_day_trade": "single_target_v1",
    "tw_stock_futures_day_trade_0900": "single_target_v1",
    "tw_stock_futures_day_trade_0900_integer": "single_target_v1",
    "tw_stock_futures_day_trade_0845_minute": "single_target_v1",
    "tw_minute": "single_minute_target_v1",
    "tw_futures_portfolio_day": "single_target_v1",
    "tw_stock_context_futures_portfolio": "fixed_all_futures_target_v1",
    "tw_index_options_tick_long": "single_option_pair_target_v1",
    "tw_index_options_tick_short": "single_option_pair_target_v1",
    "tw_cash": "open_close_targets_v1",
    "tw_overnight": "due_exit_open_close_entries_v2_shared_direction",
}

_TEMPORAL_BASIS_ALIASES: dict[str, str] = {
    "wavelet": "haar",
    "haar_wavelet": "haar",
    "walsh_hadamard": "walsh",
    "hadamard": "walsh",
    "fft": "fourier",
    "real_fourier": "fourier",
    "cosine": "dct",
    "dct_ii": "dct",
    "slepian": "dpss",
    "multitaper": "dpss",
    "ema": "exponential",
    "ewma": "exponential",
    "decay": "exponential",
    "derivative": "difference",
    "trend_filter": "difference",
    "ar": "ar_innovation",
    "innovation": "ar_innovation",
    "burg": "ar_innovation",
    "spline": "bspline",
    "cubic_spline": "bspline",
    "gabor": "local_cosine",
    "mdct": "local_cosine",
    "local_fourier": "local_cosine",
    "morlet_wavelet": "morlet",
    "db2": "swt_db2",
    "stationary_wavelet_db2": "swt_db2",
    "sym4": "swt_sym4",
    "stationary_wavelet_sym4": "swt_sym4",
    "wavelet_packet_db2": "wavelet_packet",
    "shapelet": "learned",
    "dictionary": "learned",
    "learned_shapelet": "learned",
    "polynomial": "legendre",
    "taylor": "legendre",
    "hermite": "discrete_hermite",
    "hermite_discrete": "discrete_hermite",
    "chirp": "chirplet",
    "pca": "pca_klt",
    "klt": "pca_klt",
    "pca/klt": "pca_klt",
}
ONLINE_SAFE_TEMPORAL_BASIS_FAMILIES: tuple[str, ...] = (
    "haar",
    "swt_db2",
    "swt_sym4",
    "wavelet_packet",
    "walsh",
    "fourier",
    "dct",
    "dpss",
    "local_cosine",
    "morlet",
    "exponential",
    "laguerre",
    "difference",
    "ar_innovation",
    "bspline",
    "legendre",
    "chebyshev",
    "learned",
)
FIXED_GRID_TEMPORAL_BASIS_FAMILIES: tuple[str, ...] = (
    "kautz",
    "discrete_hermite",
    "chirplet",
)
TRAINING_ONLY_TEMPORAL_BASIS_FAMILIES: tuple[str, ...] = ("pca_klt",)
DEFAULT_TEMPORAL_BASIS_NOVELTY_THRESHOLD = 1e-4
_TEMPORAL_BASIS_FAMILIES = frozenset(
    (
        *ONLINE_SAFE_TEMPORAL_BASIS_FAMILIES,
        *FIXED_GRID_TEMPORAL_BASIS_FAMILIES,
        *TRAINING_ONLY_TEMPORAL_BASIS_FAMILIES,
    )
)


def action_channels_for_execution_mode(execution_mode: str) -> tuple[str, ...]:
    """Return the fixed model-output channels for one canonical execution mode."""

    canonical = normalize_execution_mode(execution_mode)
    return _ACTION_CHANNEL_NAMES_BY_EXECUTION_MODE[canonical]


def _sanitize_scores_to_dtype(scores: torch.Tensor) -> torch.Tensor:
    """Keep finite scores unchanged and replace non-finite values within dtype bounds."""
    return torch.nan_to_num(scores, nan=0.0)


class PortfolioRMSNorm(nn.Module):
    """RMSNorm for transformer blocks without forcing a PyTorch version dependency."""

    def __init__(self, dim: int, eps: float = 1e-6) -> None:
        super().__init__()
        self.weight = nn.Parameter(torch.ones(int(dim)))
        self.eps = float(eps)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        variance = x.float().pow(2).mean(dim=-1, keepdim=True)
        x_norm = x * torch.rsqrt(variance + self.eps).to(dtype=x.dtype)
        return x_norm * self.weight.to(device=x.device, dtype=x.dtype)


def _normalize_norm_type(norm_type: str) -> str:
    normalized = str(norm_type).strip().lower().replace("-", "_")
    if normalized in {"rms", "rms_norm", "rmsnorm"}:
        return "rmsnorm"
    if normalized in {"layer", "layer_norm", "layernorm"}:
        return "layernorm"
    raise ValueError("norm_type must be 'rmsnorm' or 'layernorm'")


def _normalize_ffn_type(ffn_type: str) -> str:
    normalized = str(ffn_type).strip().lower().replace("-", "_")
    if normalized in {"swiglu", "swi_glu", "silu_glu"}:
        return "swiglu"
    if normalized in {"gelu", "mlp"}:
        return "gelu"
    raise ValueError("ffn_type must be 'swiglu' or 'gelu'")


def _make_norm(dim: int, norm_type: str) -> nn.Module:
    norm_type = _normalize_norm_type(norm_type)
    if norm_type == "rmsnorm":
        return PortfolioRMSNorm(int(dim))
    return nn.LayerNorm(int(dim))


def _round_up_to_multiple(value: float, multiple: int = 8) -> int:
    multiple = max(1, int(multiple))
    return int(math.ceil(float(value) / multiple) * multiple)


def _ffn_hidden_dim(dim: int, ffn_mult: int, ffn_type: str) -> int:
    dim = int(dim)
    ffn_mult = max(1, int(ffn_mult))
    if _normalize_ffn_type(ffn_type) == "swiglu":
        return max(8, _round_up_to_multiple(dim * ffn_mult * 2.0 / 3.0, 8))
    return max(dim, dim * ffn_mult)


class SwiGLUFeedForward(nn.Module):
    def __init__(self, dim: int, hidden_dim: int, dropout: float) -> None:
        super().__init__()
        self.gate_proj = nn.Linear(int(dim), int(hidden_dim))
        self.value_proj = nn.Linear(int(dim), int(hidden_dim))
        self.out_proj = nn.Linear(int(hidden_dim), int(dim))
        self.dropout = nn.Dropout(float(dropout))
        self.out_dropout = nn.Dropout(float(dropout))

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        if bool(getattr(self, "fused_gate_value_projection", False)):
            # Same parameters and complete credit paths. Packing two GEMMs
            # with the same input changes their launch/tile schedule only.
            weight = torch.cat((self.gate_proj.weight, self.value_proj.weight), dim=0)
            bias = torch.cat((self.gate_proj.bias, self.value_proj.bias), dim=0)
            gate, value = F.linear(x, weight, bias).chunk(2, dim=-1)
        else:
            gate, value = self.gate_proj(x), self.value_proj(x)
        kernel = getattr(self, "_kernel_swiglu", None)
        hidden = F.silu(gate) * value if kernel is None else kernel(gate, value)
        hidden = self.dropout(hidden)
        return self.out_dropout(self.out_proj(hidden))


class GELUFeedForward(nn.Module):
    def __init__(self, dim: int, hidden_dim: int, dropout: float) -> None:
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(int(dim), int(hidden_dim)),
            nn.GELU(),
            nn.Dropout(float(dropout)),
            nn.Linear(int(hidden_dim), int(dim)),
            nn.Dropout(float(dropout)),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.net(x)


class GatedProjection(nn.Module):
    def __init__(self, in_dim: int, out_dim: int, dropout: float, ffn_type: str) -> None:
        super().__init__()
        self.ffn_type = _normalize_ffn_type(ffn_type)
        if self.ffn_type == "swiglu":
            self.proj = nn.Linear(int(in_dim), int(out_dim) * 2)
        else:
            self.proj = nn.Linear(int(in_dim), int(out_dim))
        self.dropout = nn.Dropout(float(dropout))

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        projected = self.proj(x)
        if self.ffn_type == "swiglu":
            gate, value = projected.chunk(2, dim=-1)
            projected = F.silu(gate) * value
        else:
            projected = F.gelu(projected)
        return self.dropout(projected)


def _normalize_temporal_basis_families(
    families: Sequence[str] | str | None,
) -> tuple[str, ...]:
    """Normalize the fixed temporal bases without silently accepting no-ops."""

    if families is None:
        return ()
    raw_families = families.split(",") if isinstance(families, str) else families
    normalized: list[str] = []
    seen: set[str] = set()
    for family in raw_families:
        name = str(family).strip().lower().replace("-", "_")
        if not name:
            continue
        name = _TEMPORAL_BASIS_ALIASES.get(name, name)
        if name not in _TEMPORAL_BASIS_FAMILIES:
            supported = ", ".join(sorted(_TEMPORAL_BASIS_FAMILIES))
            raise ValueError(
                f"Unsupported temporal basis family {family!r}; supported: {supported}"
            )
        if name not in seen:
            normalized.append(name)
            seen.add(name)
    return tuple(normalized)


def _normalize_temporal_basis_input(value: str | None) -> str:
    """Resolve which representation is decomposed along the time axis."""

    normalized = str(value or "embedded").strip().lower().replace("-", "_")
    aliases = {
        "embedding": "embedded",
        "embeddings": "embedded",
        "latent": "embedded",
        "raw": "raw_features",
        "raw_feature": "raw_features",
        "features": "raw_features",
        "input": "input_features",
        "input_feature": "input_features",
        "ordinary_features": "input_features",
    }
    normalized = aliases.get(normalized, normalized)
    if normalized not in {"embedded", "raw_features", "input_features"}:
        raise ValueError(
            "temporal_basis_input must be 'embedded', 'raw_features', or "
            "'input_features'"
        )
    return normalized


def _haar_basis(steps: int) -> list[torch.Tensor]:
    if steps < 2 or steps & (steps - 1):
        raise ValueError(
            "Haar temporal basis requires lookback to be a power of two and >= 2"
        )
    rows: list[torch.Tensor] = []
    support = steps
    while support >= 2:
        scale = 1.0 / math.sqrt(float(support))
        half = support // 2
        for start in range(0, steps, support):
            row = torch.zeros(steps, dtype=torch.float64)
            row[start : start + half] = scale
            row[start + half : start + support] = -scale
            rows.append(row)
        support //= 2
    return rows


def _walsh_basis(steps: int) -> list[torch.Tensor]:
    if steps < 2 or steps & (steps - 1):
        raise ValueError(
            "Walsh temporal basis requires lookback to be a power of two and >= 2"
        )
    matrix = torch.ones((1, 1), dtype=torch.float64)
    while int(matrix.size(0)) < steps:
        matrix = torch.cat(
            (
                torch.cat((matrix, matrix), dim=1),
                torch.cat((matrix, -matrix), dim=1),
            ),
            dim=0,
        )
    rows = [row / math.sqrt(float(steps)) for row in matrix[1:]]
    return sorted(
        rows,
        key=lambda row: int((row[1:] != row[:-1]).sum().item()),
    )


def _fourier_basis(steps: int) -> list[torch.Tensor]:
    positions = torch.arange(steps, dtype=torch.float64)
    rows: list[torch.Tensor] = []
    for frequency in range(1, steps // 2 + 1):
        angle = 2.0 * math.pi * float(frequency) * positions / float(steps)
        cosine = torch.cos(angle)
        rows.append(cosine / cosine.norm().clamp_min(1e-12))
        sine = torch.sin(angle)
        if float(sine.norm().item()) > 1e-10:
            rows.append(sine / sine.norm())
    return rows


def _dct_basis(steps: int) -> list[torch.Tensor]:
    positions = torch.arange(steps, dtype=torch.float64) + 0.5
    scale = math.sqrt(2.0 / float(steps))
    return [
        torch.cos(math.pi * float(degree) * positions / float(steps)) * scale
        for degree in range(1, steps)
    ]


def _orthonormal_polynomial_basis(steps: int, family: str) -> list[torch.Tensor]:
    positions = torch.linspace(-1.0, 1.0, steps, dtype=torch.float64)
    raw_rows = [torch.ones_like(positions), positions]
    for degree in range(2, steps):
        if family == "legendre":
            row = (
                (2 * degree - 1) * positions * raw_rows[-1]
                - (degree - 1) * raw_rows[-2]
            ) / float(degree)
        else:
            row = 2.0 * positions * raw_rows[-1] - raw_rows[-2]
        raw_rows.append(row)

    constant = raw_rows[0] / raw_rows[0].norm()
    orthonormal: list[torch.Tensor] = []
    for raw in raw_rows[1:]:
        row = raw - torch.dot(raw, constant) * constant
        for previous in orthonormal:
            row = row - torch.dot(row, previous) * previous
        norm = row.norm()
        if float(norm.item()) <= 1e-10:
            continue
        row = row / norm
        if float(torch.dot(row, raw).item()) < 0.0:
            row = -row
        orthonormal.append(row)
    return orthonormal


def _orthonormalize_non_dc_rows(
    raw_rows: Sequence[torch.Tensor],
    *,
    steps: int,
) -> list[torch.Tensor]:
    """Return a stable ordered orthonormal bank orthogonal to the DC vector."""

    constant = torch.ones(steps, dtype=torch.float64)
    constant = constant / constant.norm()
    orthonormal: list[torch.Tensor] = []
    for raw in raw_rows:
        raw64 = raw.to(dtype=torch.float64).reshape(-1)
        if int(raw64.numel()) != steps or not bool(torch.isfinite(raw64).all()):
            raise ValueError("Temporal basis rows must be finite and match lookback")
        row = raw64 - torch.dot(raw64, constant) * constant
        # Two modified Gram-Schmidt passes keep float32-exported banks stable
        # enough for the fixed-bank orthogonality contract.
        for _ in range(2):
            for previous in orthonormal:
                row = row - torch.dot(row, previous) * previous
        norm = row.norm()
        if float(norm.item()) <= 1e-10:
            continue
        row = row / norm
        # Eigensolvers may choose either sign for the same DPSS vector. Fix the
        # orientation by the largest-magnitude entry so reconstruction after a
        # checkpoint load is deterministic across BLAS implementations.
        pivot = int(row.abs().argmax().item())
        if float(row[pivot].item()) < 0.0:
            row = -row
        orthonormal.append(row)
        if len(orthonormal) >= steps - 1:
            break
    return orthonormal


def _select_novel_temporal_basis_rows(
    raw_rows: Sequence[torch.Tensor],
    *,
    steps: int,
    novelty_threshold: float,
) -> tuple[list[torch.Tensor], list[int], list[float]]:
    """Keep ordered candidates whose residual adds material span."""

    threshold = float(novelty_threshold)
    if not 0.0 <= threshold < 1.0:
        raise ValueError("temporal basis novelty threshold must be in [0, 1)")
    constant = torch.ones(steps, dtype=torch.float64)
    constant = constant / constant.norm()
    selected: list[torch.Tensor] = []
    selected_indices: list[int] = []
    novelty_ratios: list[float] = []
    for candidate_index, raw in enumerate(raw_rows):
        value = raw.to(dtype=torch.float64).reshape(-1)
        if int(value.numel()) != int(steps) or not bool(torch.isfinite(value).all()):
            raise ValueError("Temporal basis rows must be finite and match lookback")
        value = value - torch.dot(value, constant) * constant
        value_norm_squared = float(value.square().sum().item())
        if value_norm_squared <= 1e-20:
            novelty_ratios.append(0.0)
            continue
        value = value / math.sqrt(value_norm_squared)
        residual = value.clone()
        for _ in range(2):
            for previous in selected:
                residual = residual - torch.dot(residual, previous) * previous
        novelty_ratio = float(residual.square().sum().item())
        novelty_ratios.append(novelty_ratio)
        if novelty_ratio < threshold:
            continue
        residual = residual / residual.norm().clamp_min(1e-12)
        pivot = int(residual.abs().argmax().item())
        if float(residual[pivot].item()) < 0.0:
            residual = -residual
        selected.append(residual)
        selected_indices.append(int(candidate_index))
        if len(selected) >= int(steps) - 1:
            break
    return selected, selected_indices, novelty_ratios


def _dpss_basis(steps: int) -> list[torch.Tensor]:
    """Slepian sequences ordered by finite-window spectral concentration."""

    time = torch.arange(steps, dtype=torch.float64)
    offsets = time[:, None] - time[None, :]
    time_bandwidth = min(2.5, max(0.75, float(steps) / 4.0 - 1e-6))
    half_bandwidth = time_bandwidth / float(steps)
    concentration = torch.where(
        offsets == 0,
        torch.full_like(offsets, 2.0 * half_bandwidth),
        torch.sin(2.0 * math.pi * half_bandwidth * offsets)
        / (math.pi * offsets),
    )
    _eigenvalues, eigenvectors = torch.linalg.eigh(concentration)
    return [row for row in eigenvectors.transpose(0, 1).flip(0)]


def _exponential_basis(steps: int, components: int) -> list[torch.Tensor]:
    lags = torch.arange(steps - 1, -1, -1, dtype=torch.float64)
    count = min(steps, max(components * 3, 12))
    half_lives = torch.logspace(
        math.log10(0.5),
        math.log10(max(2.0, float(steps) * 2.0)),
        count,
        dtype=torch.float64,
    )
    return [torch.exp(-math.log(2.0) * lags / half_life) for half_life in half_lives]


def _laguerre_basis(steps: int, components: int) -> list[torch.Tensor]:
    lags = torch.arange(steps - 1, -1, -1, dtype=torch.float64)
    x = lags / max(1.0, float(steps) / 6.0)
    polynomial_rows = [torch.ones_like(x)]
    if steps > 1:
        polynomial_rows.append(1.0 - x)
    for degree in range(2, min(steps, max(components * 2 + 2, 12))):
        polynomial_rows.append(
            (
                (2.0 * degree - 1.0 - x) * polynomial_rows[-1]
                - (degree - 1.0) * polynomial_rows[-2]
            )
            / float(degree)
        )
    envelope = torch.exp(-0.5 * x)
    return [envelope * polynomial for polynomial in polynomial_rows]


def _log_spaced_horizons(steps: int, count: int) -> list[int]:
    if steps <= 1:
        return []
    count = min(max(1, int(count)), steps - 1)
    raw = torch.logspace(
        0.0,
        math.log10(float(steps - 1)),
        count,
        dtype=torch.float64,
    ).round().to(torch.long)
    horizons: list[int] = []
    for value in raw.tolist() + list(range(1, steps)):
        horizon = min(steps - 1, max(1, int(value)))
        if horizon not in horizons:
            horizons.append(horizon)
        if len(horizons) >= count:
            break
    return horizons


def _difference_basis(steps: int, components: int) -> list[torch.Tensor]:
    horizons = _log_spaced_horizons(steps, max(components * 2, 12))
    first_order: list[torch.Tensor] = []
    second_order: list[torch.Tensor] = []
    for horizon in horizons:
        first = torch.zeros(steps, dtype=torch.float64)
        first[-1] = 1.0
        first[-1 - horizon] = -1.0
        first_order.append(first)
        if 2 * horizon < steps:
            second = torch.zeros(steps, dtype=torch.float64)
            second[-1] = 1.0
            second[-1 - horizon] = -2.0
            second[-1 - 2 * horizon] = 1.0
            second_order.append(second)
    return first_order + second_order


def _ar_innovation_basis(steps: int, components: int) -> list[torch.Tensor]:
    if steps < 2:
        return []
    past_lags = torch.arange(steps - 1, 0, -1, dtype=torch.float64)
    count = min(steps - 1, max(components * 3, 12))
    half_lives = torch.logspace(
        math.log10(0.5),
        math.log10(max(2.0, float(steps))),
        count,
        dtype=torch.float64,
    )
    rows: list[torch.Tensor] = []
    for half_life in half_lives:
        past_weights = torch.exp(-math.log(2.0) * past_lags / half_life)
        past_weights = past_weights / past_weights.sum().clamp_min(1e-12)
        row = torch.zeros(steps, dtype=torch.float64)
        row[:-1] = -past_weights
        row[-1] = 1.0
        rows.append(row)
    return rows


def _bspline_basis(steps: int, components: int) -> list[torch.Tensor]:
    positions = torch.linspace(0.0, 1.0, steps, dtype=torch.float64)
    count = min(steps, max(components * 3, 12))
    centers = torch.linspace(-0.1, 1.1, count, dtype=torch.float64)
    width = max(2.0 / float(steps - 1), 1.2 / float(max(2, count - 1)))
    rows: list[torch.Tensor] = []
    for center in centers:
        distance = ((positions - center) / width).abs()
        row = torch.where(
            distance < 1.0,
            (4.0 - 6.0 * distance.square() + 3.0 * distance.pow(3)) / 6.0,
            torch.where(
                distance < 2.0,
                (2.0 - distance).pow(3) / 6.0,
                torch.zeros_like(distance),
            ),
        )
        rows.append(row)
    return rows


def _local_cosine_basis(steps: int, components: int) -> list[torch.Tensor]:
    positions = torch.linspace(0.0, 1.0, steps, dtype=torch.float64)
    rows: list[torch.Tensor] = []
    center_count = min(5, max(3, components // 2 + 1))
    centers = torch.linspace(0.1, 0.9, center_count, dtype=torch.float64)
    for frequency in range(1, max(4, components + 1)):
        for center in centers:
            scale = 0.18 if frequency <= 2 else 0.12
            window = torch.exp(-0.5 * ((positions - center) / scale).square())
            phase = 2.0 * math.pi * float(frequency) * (positions - center)
            rows.append(window * torch.cos(phase))
            rows.append(window * torch.sin(phase))
    return rows


def _morlet_basis(steps: int, components: int) -> list[torch.Tensor]:
    positions = torch.linspace(-1.0, 1.0, steps, dtype=torch.float64)
    rows: list[torch.Tensor] = []
    scales = (0.18, 0.32, 0.55)
    centers = torch.linspace(-0.65, 0.65, 5, dtype=torch.float64)
    for scale in scales:
        for center in centers:
            localized = (positions - center) / scale
            envelope = torch.exp(-0.5 * localized.square())
            rows.append(envelope * torch.cos(5.0 * localized))
            rows.append(envelope * torch.sin(5.0 * localized))
            if len(rows) >= max(components * 3, 12):
                return rows
    return rows


_KAUTZ_HALF_LIVES = (1.0, 2.0, 4.0, 8.0, 16.0)
_KAUTZ_PERIODS = (4.0, 8.0, 16.0, 32.0)
_HERMITE_CENTERS = (-0.5, 0.0, 0.5)
_HERMITE_WIDTHS = (0.2, 0.4)
_HERMITE_DEGREES = (0, 1, 2, 3)
_CHIRPLET_CENTERS = (-0.5, 0.0, 0.5)
_CHIRPLET_BASE_PERIODS = (8.0, 16.0)
_CHIRPLET_RATE_MULTIPLIERS = (-2.0, -1.0, 1.0, 2.0)
_CHIRPLET_WINDOW_WIDTH = 0.4


def _kautz_basis(steps: int) -> list[torch.Tensor]:
    """Damped sinusoidal atoms, ordered by half-life, period, then phase."""

    age = torch.arange(steps - 1, -1, -1, dtype=torch.float64)
    rows: list[torch.Tensor] = []
    for half_life in _KAUTZ_HALF_LIVES:
        decay = 2.0 ** (-1.0 / float(half_life))
        envelope = decay**age
        for period in _KAUTZ_PERIODS:
            phase = 2.0 * math.pi * age / float(period)
            rows.append(envelope * torch.cos(phase))
            rows.append(envelope * torch.sin(phase))
    return rows


def _physicists_hermite(degree: int, x: torch.Tensor) -> torch.Tensor:
    if degree == 0:
        return torch.ones_like(x)
    if degree == 1:
        return 2.0 * x
    previous_previous = torch.ones_like(x)
    previous = 2.0 * x
    for current_degree in range(2, int(degree) + 1):
        current = (
            2.0 * x * previous
            - 2.0 * float(current_degree - 1) * previous_previous
        )
        previous_previous, previous = previous, current
    return previous


def _discrete_hermite_basis(steps: int) -> list[torch.Tensor]:
    """Localized discrete Hermite atoms on normalized time ``[-1, 1]``."""

    time = torch.linspace(-1.0, 1.0, steps, dtype=torch.float64)
    rows: list[torch.Tensor] = []
    for center in _HERMITE_CENTERS:
        for width in _HERMITE_WIDTHS:
            localized = (time - float(center)) / float(width)
            envelope = torch.exp(-0.5 * localized.square())
            for degree in _HERMITE_DEGREES:
                rows.append(
                    _physicists_hermite(int(degree), localized) * envelope
                )
    return rows


def _chirplet_basis(steps: int) -> list[torch.Tensor]:
    """Gaussian-windowed linear chirps with 48 deterministic grid atoms."""

    time = torch.linspace(-1.0, 1.0, steps, dtype=torch.float64)
    samples_per_time_unit = max(1.0, float(steps - 1) / 2.0)
    rows: list[torch.Tensor] = []
    for center in _CHIRPLET_CENTERS:
        delta_time = time - float(center)
        sample_offset = delta_time * samples_per_time_unit
        window = torch.exp(
            -0.5 * (delta_time / float(_CHIRPLET_WINDOW_WIDTH)).square()
        )
        for period in _CHIRPLET_BASE_PERIODS:
            omega0 = 2.0 * math.pi / float(period)
            base_chirp_rate = 2.0 * math.pi / (
                float(period) * max(1.0, float(steps - 1))
            )
            for multiplier in _CHIRPLET_RATE_MULTIPLIERS:
                alpha = float(multiplier) * base_chirp_rate
                phase = (
                    omega0 * sample_offset
                    + 0.5 * alpha * sample_offset.square()
                )
                rows.append(window * torch.cos(phase))
                rows.append(window * torch.sin(phase))
    return rows


def _remove_dc_and_l2_normalize_rows(
    raw_rows: Sequence[torch.Tensor],
    *,
    steps: int,
) -> list[torch.Tensor]:
    """Apply the fixed-candidate contract before component selection."""

    normalized: list[torch.Tensor] = []
    for raw in raw_rows:
        row = raw.to(dtype=torch.float64).reshape(-1)
        if int(row.numel()) != int(steps) or not bool(torch.isfinite(row).all()):
            raise ValueError("Temporal basis candidates must be finite and match lookback")
        row = row - row.mean()
        norm = row.norm()
        if float(norm.item()) <= 1e-10:
            continue
        normalized.append(row / norm)
    return normalized


def temporal_basis_candidate_parameters(
    family: str,
    *,
    steps: int,
) -> list[dict[str, float | int | str]]:
    """Return auditable grid parameters in the raw candidate order."""

    family = _normalize_temporal_basis_families((family,))[0]
    if family == "kautz":
        return [
            {
                "half_life": float(half_life),
                "period": float(period),
                "phase": phase,
                "decay_r": float(2.0 ** (-1.0 / float(half_life))),
            }
            for half_life in _KAUTZ_HALF_LIVES
            for period in _KAUTZ_PERIODS
            for phase in ("cos", "sin")
        ]
    if family == "discrete_hermite":
        return [
            {
                "center": float(center),
                "width": float(width),
                "degree": int(degree),
                "polynomial": "physicists_hermite",
            }
            for center in _HERMITE_CENTERS
            for width in _HERMITE_WIDTHS
            for degree in _HERMITE_DEGREES
        ]
    if family == "chirplet":
        parameters: list[dict[str, float | int | str]] = []
        for center in _CHIRPLET_CENTERS:
            for period in _CHIRPLET_BASE_PERIODS:
                base_chirp_rate = 2.0 * math.pi / (
                    float(period) * max(1.0, float(steps - 1))
                )
                for multiplier in _CHIRPLET_RATE_MULTIPLIERS:
                    for phase in ("cos", "sin"):
                        parameters.append(
                            {
                                "center": float(center),
                                "base_period": float(period),
                                "chirp_rate_multiplier": float(multiplier),
                                "base_chirp_rate": float(base_chirp_rate),
                                "alpha": float(multiplier * base_chirp_rate),
                                "phase": phase,
                                "gaussian_width": float(_CHIRPLET_WINDOW_WIDTH),
                            }
                        )
        return parameters
    if family == "pca_klt":
        return [
            {"eigen_rank": int(index + 1), "training_only": "true"}
            for index in range(max(0, int(steps) - 1))
        ]
    return []


def _qmf_high_pass(low_pass: torch.Tensor) -> torch.Tensor:
    signs = torch.where(
        torch.arange(low_pass.numel()) % 2 == 0,
        torch.ones(low_pass.numel(), dtype=torch.float64),
        -torch.ones(low_pass.numel(), dtype=torch.float64),
    )
    return low_pass.flip(0) * signs


def _place_filter_at_end(
    filter_values: torch.Tensor,
    *,
    steps: int,
    dilation: int = 1,
    end: int | None = None,
) -> torch.Tensor | None:
    end = steps - 1 if end is None else int(end)
    indices = end - torch.arange(filter_values.numel(), dtype=torch.long) * int(dilation)
    if int(indices.min().item()) < 0 or end >= steps:
        return None
    row = torch.zeros(steps, dtype=torch.float64)
    row[indices] = filter_values
    return row


def _stationary_wavelet_basis(
    steps: int,
    low_pass: Sequence[float],
) -> list[torch.Tensor]:
    low = torch.tensor(tuple(low_pass), dtype=torch.float64)
    high = _qmf_high_pass(low)
    levels: list[tuple[int, tuple[int, int]]] = []
    dilation = 1
    while (int(low.numel()) - 1) * dilation + 1 <= steps:
        effective_width = (int(low.numel()) - 1) * dilation + 1
        levels.append(
            (
                dilation,
                (steps - 1, steps - 1 - max(1, effective_width // 2)),
            )
        )
        dilation *= 2

    rows: list[torch.Tensor] = []
    # Round-robin by scale before adding shifted/low-pass atoms. A compact
    # four-component bank must still see all feasible wavelet scales.
    for filter_values, end_index in (
        (high, 0),
        (low, 0),
        (high, 1),
        (low, 1),
    ):
        for dilation, ends in levels:
            end = ends[end_index]
            row = _place_filter_at_end(
                filter_values,
                steps=steps,
                dilation=dilation,
                end=end,
            )
            if row is not None:
                rows.append(row)
    return rows


def _full_convolve(left: torch.Tensor, right: torch.Tensor) -> torch.Tensor:
    result = torch.zeros(
        int(left.numel()) + int(right.numel()) - 1,
        dtype=torch.float64,
    )
    for index in range(int(left.numel())):
        result[index : index + int(right.numel())] += left[index] * right
    return result


def _wavelet_packet_basis(steps: int, components: int) -> list[torch.Tensor]:
    low = torch.tensor(
        (
            -0.12940952255126034,
            0.2241438680420134,
            0.8365163037378079,
            0.48296291314453416,
        ),
        dtype=torch.float64,
    )
    high = _qmf_high_pass(low)
    paths = [torch.ones(1, dtype=torch.float64)]
    depth_rows: list[list[torch.Tensor]] = []
    for depth in range(1, 5):
        dilation = 2 ** (depth - 1)
        next_paths: list[torch.Tensor] = []
        rows: list[torch.Tensor] = []
        for path in paths:
            for filter_values in (low, high):
                dilated = torch.zeros(
                    (int(filter_values.numel()) - 1) * dilation + 1,
                    dtype=torch.float64,
                )
                dilated[::dilation] = filter_values
                effective = _full_convolve(path, dilated)
                if int(effective.numel()) <= steps:
                    next_paths.append(effective)
                    row = _place_filter_at_end(effective, steps=steps)
                    if row is not None:
                        rows.append(row)
        if not next_paths:
            break
        depth_rows.append(rows)
        paths = next_paths
    if not depth_rows:
        return []
    eligible = [rows for rows in depth_rows if len(rows) <= components]
    primary = max(eligible, key=len) if eligible else depth_rows[0]
    return primary + [
        row
        for rows in reversed(depth_rows)
        if rows is not primary
        for row in rows
    ]


_DB2_LOW_PASS = (
    -0.12940952255126034,
    0.2241438680420134,
    0.8365163037378079,
    0.48296291314453416,
)
_SYM4_LOW_PASS = (
    -0.07576571478927333,
    -0.02963552764599851,
    0.49761866763201545,
    0.8037387518059161,
    0.29785779560527736,
    -0.09921954357684722,
    -0.012603967262037833,
    0.0322231006040427,
)


def _fixed_temporal_basis_candidates(
    family: str,
    *,
    steps: int,
    components_hint: int,
) -> list[torch.Tensor]:
    """Build the fixed candidate pool after DC removal and L2 normalization."""

    normalized = _normalize_temporal_basis_families((family,))
    if len(normalized) != 1:
        raise ValueError("Exactly one temporal basis family is required")
    family = normalized[0]
    if family == "pca_klt":
        raise ValueError(
            "PCA/KLT temporal basis requires a fold-training covariance override"
        )
    if family == "haar":
        rows = _haar_basis(steps)
    elif family == "walsh":
        rows = _walsh_basis(steps)
    elif family == "fourier":
        rows = _fourier_basis(steps)
    elif family == "dct":
        rows = _dct_basis(steps)
    elif family == "dpss":
        rows = _dpss_basis(steps)
    elif family == "exponential":
        rows = _exponential_basis(steps, components_hint)
    elif family == "laguerre":
        rows = _laguerre_basis(steps, components_hint)
    elif family == "difference":
        rows = _difference_basis(steps, components_hint)
    elif family == "ar_innovation":
        rows = _ar_innovation_basis(steps, components_hint)
    elif family == "bspline":
        rows = _bspline_basis(steps, components_hint)
    elif family == "local_cosine":
        rows = _local_cosine_basis(steps, components_hint)
    elif family == "morlet":
        rows = _morlet_basis(steps, components_hint)
    elif family == "swt_db2":
        rows = _stationary_wavelet_basis(steps, _DB2_LOW_PASS)
    elif family == "swt_sym4":
        rows = _stationary_wavelet_basis(steps, _SYM4_LOW_PASS)
    elif family == "wavelet_packet":
        rows = _wavelet_packet_basis(steps, components_hint)
    elif family in {"legendre", "chebyshev"}:
        rows = _orthonormal_polynomial_basis(steps, family)
    elif family == "kautz":
        rows = _kautz_basis(steps)
    elif family == "discrete_hermite":
        rows = _discrete_hermite_basis(steps)
    elif family == "chirplet":
        rows = _chirplet_basis(steps)
    else:
        # The learned dictionary starts from a stable non-DC DCT bank and is
        # registered as a parameter by TemporalBasisFeatureEncoder.
        rows = _dct_basis(steps)
    return _remove_dc_and_l2_normalize_rows(rows, steps=steps)


def _temporal_basis_matrix(
    family: str,
    *,
    steps: int,
    components: int,
    novelty_threshold: float | None = None,
) -> torch.Tensor:
    """Build a deterministic non-DC analysis bank for one causal window."""

    normalized = _normalize_temporal_basis_families((family,))
    if len(normalized) != 1:
        raise ValueError("Exactly one temporal basis family is required")
    family = normalized[0]
    steps = int(steps)
    components = int(components)
    if steps < 2:
        raise ValueError("Temporal basis decomposition requires lookback >= 2")
    if components < 1:
        raise ValueError("temporal_basis_components must be positive")

    rows = _fixed_temporal_basis_candidates(
        family,
        steps=steps,
        components_hint=(steps - 1 if novelty_threshold is not None else components),
    )
    if novelty_threshold is None:
        rows = _orthonormalize_non_dc_rows(rows, steps=steps)
    else:
        rows, _selected_indices, _novelty_ratios = (
            _select_novel_temporal_basis_rows(
                rows,
                steps=steps,
                novelty_threshold=float(novelty_threshold),
            )
        )
    if not rows:
        raise ValueError(
            f"Temporal basis family {family!r} has no non-constant components "
            f"for lookback={steps}"
        )

    keep = min(components, len(rows))
    if family == "haar" and keep < len(rows):
        # Haar rows are ordered coarse-to-fine.  Even spacing retains both
        # long-horizon and local changes when the configured bank is compact.
        indices = torch.linspace(0, len(rows) - 1, keep).round().to(torch.long)
        selected = [rows[int(index)] for index in indices]
    else:
        selected = rows[:keep]
    return torch.stack(selected, dim=0).to(dtype=torch.float32)


def _validated_temporal_basis_override(
    matrix: torch.Tensor,
    *,
    family: str,
    steps: int,
    components: int,
) -> torch.Tensor:
    """Validate one fold-fitted bank without changing its eigenvalue order."""

    value = torch.as_tensor(matrix, dtype=torch.float64).detach().cpu()
    if value.ndim != 2 or int(value.size(1)) != int(steps):
        raise ValueError(
            f"Temporal basis override {family!r} must have shape [K,{steps}]"
        )
    if int(value.size(0)) < 1 or int(value.size(0)) > int(steps) - 1:
        raise ValueError(
            f"Temporal basis override {family!r} must contain 1..{steps - 1} rows"
        )
    if not bool(torch.isfinite(value).all()):
        raise ValueError(f"Temporal basis override {family!r} must be finite")
    keep = min(int(components), int(value.size(0)))
    value = value[:keep]
    dc_error = float(value.sum(dim=1).abs().max().item())
    if dc_error > 2e-6:
        raise ValueError(
            f"Temporal basis override {family!r} contains a DC component "
            f"(max row sum={dc_error:.3e})"
        )
    gram_error = float(
        (
            value @ value.transpose(0, 1)
            - torch.eye(keep, dtype=torch.float64)
        )
        .abs()
        .max()
        .item()
    )
    if gram_error > 2e-6:
        raise ValueError(
            f"Temporal basis override {family!r} must be orthonormal "
            f"(max Gram error={gram_error:.3e})"
        )
    return value.to(dtype=torch.float32)


class TemporalBasisFeatureEncoder(nn.Module):
    """Fuse a time-domain model path with per-input temporal coefficients.

    ``source_dim`` may differ from ``dim``.  That is the important distinction
    for raw-feature decomposition: the ordinary temporal Transformer still
    produces ``z_base [B,S,D]``, while every original feature independently
    produces one coefficient per basis component.

    The no-aux hot path contracts the basis and the final linear projection
    before applying them to the input.  It is exactly the same linear map as
    materializing ``[B,S,K*F]`` coefficients, but avoids retaining that very
    large tensor for full-universe training.
    """

    def __init__(
        self,
        *,
        lookback: int,
        dim: int,
        source_dim: int | None = None,
        families: Sequence[str] | str,
        components: int,
        disabled_families: Sequence[str] | str | None = None,
        components_by_family: Mapping[str, int] | None = None,
        novelty_threshold: float = DEFAULT_TEMPORAL_BASIS_NOVELTY_THRESHOLD,
        sanitize_inputs: bool = True,
        fuse_projection: bool = False,
        basis_overrides: Mapping[str, torch.Tensor] | None = None,
    ) -> None:
        super().__init__()
        self.lookback = int(lookback)
        self.dim = int(dim)
        self.source_dim = self.dim if source_dim is None else int(source_dim)
        if self.source_dim <= 0:
            raise ValueError("TemporalBasisFeatureEncoder source_dim must be positive")
        self.sanitize_inputs = bool(sanitize_inputs)
        self.fuse_projection = bool(fuse_projection)
        self.fp32_contraction = False
        self.family_names = _normalize_temporal_basis_families(families)
        if not self.family_names:
            raise ValueError("TemporalBasisFeatureEncoder requires at least one family")
        self.disabled_family_names = _normalize_temporal_basis_families(
            disabled_families
        )
        unexpected_disabled = set(self.disabled_family_names).difference(
            self.family_names
        )
        if unexpected_disabled:
            raise ValueError(
                "Disabled temporal basis families are not enabled: "
                f"{sorted(unexpected_disabled)}"
            )

        self.family_component_counts: dict[str, int] = {}
        normalized_component_limits = {
            _normalize_temporal_basis_families((name,))[0]: int(value)
            for name, value in dict(components_by_family or {}).items()
        }
        unexpected_component_limits = set(normalized_component_limits).difference(
            self.family_names
        )
        if unexpected_component_limits:
            raise ValueError(
                "Temporal basis component limits are not enabled families: "
                f"{sorted(unexpected_component_limits)}"
            )
        if any(value < 1 for value in normalized_component_limits.values()):
            raise ValueError("Per-family temporal basis components must be positive")
        self.components_by_family = normalized_component_limits
        self.novelty_threshold = float(novelty_threshold)
        normalized_overrides = {
            _normalize_temporal_basis_families((name,))[0]: matrix
            for name, matrix in dict(basis_overrides or {}).items()
        }
        for family in self.family_names:
            family_components = self.components_by_family.get(
                family,
                int(components),
            )
            if family in normalized_overrides:
                matrix = _validated_temporal_basis_override(
                    normalized_overrides[family],
                    family=family,
                    steps=self.lookback,
                    components=family_components,
                )
            else:
                matrix = _temporal_basis_matrix(
                    family,
                    steps=self.lookback,
                    components=family_components,
                    novelty_threshold=(
                        self.novelty_threshold
                        if family in self.components_by_family
                        else None
                    ),
                )
            if family == "learned":
                self.register_parameter(
                    f"{family}_basis",
                    nn.Parameter(matrix),
                )
            else:
                self.register_buffer(
                    f"{family}_basis",
                    matrix,
                    persistent=family in normalized_overrides,
                )
            self.family_component_counts[family] = int(matrix.size(0))

        self.total_basis_components = sum(self.family_component_counts.values())
        self.input_feature_dim = self.dim + (
            self.source_dim * self.total_basis_components
        )
        self.feature_projection = nn.Linear(
            self.input_feature_dim,
            self.dim,
        )

    def prepare_source(self, source: torch.Tensor) -> torch.Tensor:
        """Move and sanitize raw source rows once before rolling-window views."""

        weight = self.feature_projection.weight
        prepared = source.to(device=weight.device, dtype=weight.dtype)
        if self.sanitize_inputs:
            prepared = torch.nan_to_num(
                prepared,
                nan=0.0,
                posinf=0.0,
                neginf=0.0,
            )
        return prepared

    def _basis(self, family: str, source: torch.Tensor) -> torch.Tensor:
        basis_source = getattr(self, f"{family}_basis")
        if family == "learned":
            basis_source = basis_source - basis_source.mean(dim=-1, keepdim=True)
            basis_source = F.normalize(
                basis_source.float(),
                dim=-1,
                eps=1e-6,
            ).to(dtype=basis_source.dtype)
        basis_source = basis_source.to(device=source.device, dtype=source.dtype)
        if family in self.disabled_family_names:
            # Preserve every parameter, buffer, projection column and RMS
            # width while removing this family's signal.  The state_dict ABI
            # is therefore identical to the completed baseline checkpoint.
            return torch.zeros_like(basis_source)
        return basis_source

    def _fused_projection(
        self,
        temporal_source: torch.Tensor,
        z_base: torch.Tensor,
        effective_kernel: torch.Tensor | None = None,
        *, lag_batched: bool = False,
    ) -> torch.Tensor:
        """Apply the concatenated coefficient projection without materializing it."""

        if self.fp32_contraction:
            with torch.autocast(temporal_source.device.type,enabled=False):
                output=F.linear(z_base.float(),self.feature_projection.weight[:,:self.dim].float(),
                    self.feature_projection.bias.float())
                if effective_kernel is None:
                    effective_kernel=self.fused_effective_kernel(temporal_source.float())
                if lag_batched:
                    return output+self._lag_batched_projection(effective_kernel.float(),temporal_source.float())
                return output+torch.einsum("olf,blsf->bso",effective_kernel.float(),temporal_source.float())
        if lag_batched:
            raise ValueError("lag-batched contraction requires the explicit FP32 basis precision contract")

        weight = self.feature_projection.weight
        output = F.linear(
            z_base,
            weight[:, : self.dim],
            self.feature_projection.bias,
        )
        # The feature projection stores every family consecutively in exactly
        # the same [component, source-feature] order used by the materialized
        # coefficient path.  Contract the complete bank at once instead of
        # launching one contraction and one accumulation per family.  The
        # learned dictionary remains differentiable through ``torch.cat`` and
        # ``_basis``; only the execution schedule changes.
        if effective_kernel is None:
            effective_kernel=self.fused_effective_kernel(temporal_source)
        return output + torch.einsum("olf,blsf->bso",effective_kernel,temporal_source)

    def _lag_batched_projection(self,kernel:torch.Tensor,source:torch.Tensor)->torch.Tensor:
        """Same linear map without B*L replicated raw rows for overlapping windows.

        A prepared slab's [B,L,S,F] windows have strides [S*F,S*F,F,1].
        Moving L first leaves B*S contiguous within each lag, so reshape is
        a view and batched GEMM only allocates [L,B*S,D], not [B*S,L*F].
        FP32 lag summation is explicitly numerical-oracle tested; it does not
        remove any feature, family, parameter or optimizer state.
        """
        batch,steps,stocks,features=source.shape
        if (source.stride(-1)!=1 or source.stride(0)!=stocks*features or source.stride(2)!=features):
            raise ValueError("lag-batched basis requires canonical contiguous slab rolling views")
        by_lag=source.permute(1,0,2,3).reshape(steps,batch*stocks,features)
        products=torch.bmm(by_lag,kernel.permute(1,2,0))
        return products.sum(dim=0).reshape(batch,stocks,self.dim)

    def fused_effective_kernel(self,source: torch.Tensor) -> torch.Tensor:
        """Shared exact contraction, reusable across independent stock chunks."""
        if self.fp32_contraction:
            with torch.autocast(source.device.type,enabled=False):
                return self._effective_kernel_contraction(source.float())
        return self._effective_kernel_contraction(source)

    def _effective_kernel_contraction(self,source:torch.Tensor)->torch.Tensor:
        weight=self.feature_projection.weight
        basis_bank = torch.cat(
            [self._basis(family, source) for family in self.family_names],
            dim=0,
        )
        basis_weight = weight[:, self.dim :].reshape(
            self.dim,
            self.total_basis_components,
            self.source_dim,
        )
        return torch.einsum(
            "okf,kl->olf",
            basis_weight,
            basis_bank,
        )

    def explainability_decomposition(
        self,
        temporal_source: torch.Tensor,
        z_base: torch.Tensor,
        mask: torch.Tensor,
        *,
        source_is_prepared: bool = False,
    ) -> dict[str, object]:
        """Return faithful fusion-path counterfactuals and analytical audits.

        This method is deliberately outside the training hot path.  It keeps
        the ordinary temporal representation, bias, and every basis family as
        separate ``[B,S,D]`` tensors so explainability can intervene on one
        path at a time without changing checkpoint parameters or model
        semantics.  Each reported family contribution is the finite-precision
        marginal ``full_fusion - fusion_without_family`` evaluated with the
        same compact-kernel path as inference.  The separately accumulated
        additive reconstruction remains available only as a BF16 roundoff
        audit.  Family kernels are the exact analytical contraction of the
        learned projection weights with each temporal analysis bank.
        """

        if not self.fuse_projection:
            raise RuntimeError(
                "Exact temporal-basis path decomposition requires "
                "fuse_projection=True (raw-feature basis input)."
            )
        if temporal_source.ndim != 4:
            raise ValueError("temporal_source must have shape [B,L,S,F]")
        if int(temporal_source.size(1)) != self.lookback:
            raise ValueError(
                f"Expected temporal lookback={self.lookback}, "
                f"got {int(temporal_source.size(1))}"
            )
        if int(temporal_source.size(-1)) != self.source_dim:
            raise ValueError(
                f"Expected temporal source_dim={self.source_dim}, "
                f"got {int(temporal_source.size(-1))}"
            )
        if not source_is_prepared:
            temporal_source = self.prepare_source(temporal_source)

        mask_bool = mask.to(device=z_base.device, dtype=torch.bool)
        output_mask = mask_bool.unsqueeze(-1)
        weight = self.feature_projection.weight
        original_signal = F.linear(z_base, weight[:, : self.dim], None).masked_fill(
            ~output_mask, 0.0
        )
        if self.feature_projection.bias is None:
            bias = z_base.new_zeros(self.dim)
        else:
            bias = self.feature_projection.bias.to(
                device=z_base.device,
                dtype=z_base.dtype,
            )
        bias_contribution = bias.view(1, 1, self.dim).expand_as(original_signal).masked_fill(
            ~output_mask, 0.0
        )

        family_contributions: dict[str, torch.Tensor] = {}
        family_ablated: dict[str, torch.Tensor] = {}
        family_kernels: dict[str, torch.Tensor] = {}
        family_projection_weights: dict[str, torch.Tensor] = {}
        additive_reconstructed = original_signal + bias_contribution
        total_kernel: torch.Tensor | None = None
        offset = self.dim
        for family in self.family_names:
            component_count = self.family_component_counts[family]
            width = component_count * self.source_dim
            family_weight = weight[:, offset : offset + width].reshape(
                self.dim,
                component_count,
                self.source_dim,
            )
            basis = self._basis(family, temporal_source)
            family_kernel = torch.einsum(
                "okf,kl->olf",
                family_weight,
                basis,
            )
            analytical_contribution = torch.einsum(
                "olf,blsf->bso",
                family_kernel,
                temporal_source,
            ).masked_fill(~output_mask, 0.0)
            family_kernels[family] = family_kernel
            family_projection_weights[family] = family_weight
            additive_reconstructed = additive_reconstructed + analytical_contribution
            total_kernel = (
                family_kernel
                if total_kernel is None
                else total_kernel + family_kernel
            )
            offset += width

        fused = self._fused_projection(temporal_source, z_base).masked_fill(
            ~output_mask, 0.0
        )
        if total_kernel is None:
            raise RuntimeError("Temporal-basis decomposition has no family kernel")
        base_with_bias = F.linear(
            z_base,
            weight[:, : self.dim],
            self.feature_projection.bias,
        ).masked_fill(~output_mask, 0.0)
        basis_only = torch.einsum(
            "olf,blsf->bso",
            total_kernel,
            temporal_source,
        ).masked_fill(~output_mask, 0.0)
        original_ablated = (bias_contribution + basis_only).masked_fill(
            ~output_mask, 0.0
        )
        original_contribution = fused - original_ablated
        for family in self.family_names:
            alternative = (
                base_with_bias
                + torch.einsum(
                    "olf,blsf->bso",
                    total_kernel - family_kernels[family],
                    temporal_source,
                )
            ).masked_fill(~output_mask, 0.0)
            family_ablated[family] = alternative
            # This is the faithful finite-precision marginal used by the
            # actual hot path, not a separately evaluated algebraic term.
            family_contributions[family] = fused - alternative
        return {
            "temporal_source": temporal_source,
            "z_base": z_base.masked_fill(~output_mask, 0.0),
            "original_contribution": original_contribution,
            "bias_contribution": bias_contribution,
            "family_contributions": family_contributions,
            "family_ablated": family_ablated,
            "family_kernels": family_kernels,
            "family_projection_weights": family_projection_weights,
            "original_ablated": original_ablated,
            "all_basis_ablated": base_with_bias,
            "additive_reconstructed": additive_reconstructed.masked_fill(
                ~output_mask, 0.0
            ),
            "reconstructed": fused,
            "fused": fused,
        }

    def forward(
        self,
        temporal_embeddings: torch.Tensor,
        z_base: torch.Tensor,
        mask: torch.Tensor,
        *,
        collect_aux: bool,
        source_is_prepared: bool = False,
        materialize_aux: bool = True,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor | None]]:
        if temporal_embeddings.ndim != 4:
            raise ValueError("temporal_embeddings must have shape [B,L,S,F]")
        if int(temporal_embeddings.size(1)) != self.lookback:
            raise ValueError(
                f"Expected temporal lookback={self.lookback}, "
                f"got {int(temporal_embeddings.size(1))}"
            )
        if int(temporal_embeddings.size(-1)) != self.source_dim:
            raise ValueError(
                f"Expected temporal source_dim={self.source_dim}, "
                f"got {int(temporal_embeddings.size(-1))}"
            )
        if not _torch_is_compiling() and tuple(z_base.shape) != (
            int(temporal_embeddings.size(0)),
            int(temporal_embeddings.size(2)),
            self.dim,
        ):
            raise ValueError("z_base must have shape [B,S,D]")

        # Embedded is the historical path and is already sanitized/projected.
        # Keep its native AMP dtype and exact coefficient calculation.  Raw
        # sources are prepared explicitly before rolling-window views.
        if not source_is_prepared and self.fuse_projection:
            temporal_embeddings = self.prepare_source(temporal_embeddings)
        aux: dict[str, torch.Tensor | None] = {}
        input_features: torch.Tensor | None = None
        # A fused projection never consumes the explicit coefficient/feature
        # diagnostics. Keep the same projection and attention numeric route;
        # a non-fused projection still needs its full numeric input below.
        if (collect_aux and materialize_aux) or not self.fuse_projection:
            feature_parts = [z_base]
            for family in self.family_names:
                basis = self._basis(family, temporal_embeddings)
                coefficients = torch.einsum(
                    "kl,blsf->bksf",
                    basis,
                    temporal_embeddings,
                )
                feature_parts.append(
                    coefficients.permute(0, 2, 1, 3).flatten(start_dim=2)
                )
                if collect_aux and materialize_aux:
                    aux[f"temporal_basis_{family}_coefficients"] = coefficients
            input_features = torch.cat(feature_parts, dim=-1)
        if self.fuse_projection:
            augmented = self._fused_projection(temporal_embeddings, z_base)
        else:
            assert input_features is not None
            augmented = self.feature_projection(input_features)
        mask_bool = mask.to(device=z_base.device, dtype=torch.bool)
        augmented = augmented.masked_fill(
            ~mask_bool.unsqueeze(-1), 0.0
        )
        if collect_aux and materialize_aux:
            assert input_features is not None
            aux["temporal_basis_input_features"] = input_features.masked_fill(
                ~mask_bool.unsqueeze(-1), 0.0
            )
            aux["temporal_basis_original_path"] = z_base.masked_fill(
                ~mask_bool.unsqueeze(-1), 0.0
            )
            aux["temporal_basis_output"] = augmented
        elif collect_aux:
            aux = dict.fromkeys([
                *(f"temporal_basis_{family}_coefficients" for family in self.family_names),
                "temporal_basis_input_features", "temporal_basis_original_path", "temporal_basis_output",
            ])
        return augmented, aux


def _masked_market_summary_parts(z_stock: torch.Tensor, mask: torch.Tensor) -> torch.Tensor:
    mask_bool = mask.to(device=z_stock.device, dtype=torch.bool)
    weights = mask_bool.to(dtype=z_stock.dtype).unsqueeze(-1)
    denom = weights.sum(dim=1).clamp_min(1.0)
    mean = (z_stock * weights).sum(dim=1) / denom
    centered = (z_stock - mean.unsqueeze(1)) * weights
    variance = centered.float().pow(2).sum(dim=1) / denom.float()
    std = torch.sqrt(variance.clamp_min(0.0) + 1e-6).to(dtype=z_stock.dtype)
    dispersion = centered.abs().sum(dim=1) / denom
    return torch.stack([mean, std, dispersion], dim=1)


class LegacyDynamicTokenGenerator(nn.Module):
    """Exact inference compatibility for checkpoints trained before static tokens."""

    def __init__(
        self,
        *,
        dim: int,
        num_tokens: int,
        hidden_dim: int,
        norm_type: str,
        ffn_type: str,
    ) -> None:
        super().__init__()
        summary_dim = int(dim) * 3
        self.dim = int(dim)
        self.num_tokens = int(num_tokens)
        self.summary_norm = _make_norm(summary_dim, norm_type)
        self.summary_proj = GatedProjection(summary_dim, int(hidden_dim), 0.0, ffn_type)
        self.out_proj = nn.Linear(int(hidden_dim), self.num_tokens * self.dim)
        self.delta_dropout = nn.Dropout(0.0)
        self.gate_logit = nn.Parameter(torch.zeros((), dtype=torch.float32))

    def forward(
        self,
        base_queries: torch.Tensor,
        z_stock: torch.Tensor,
        mask: torch.Tensor,
        *,
        collect_aux: bool = True,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        bsz = int(z_stock.size(0))
        summary_parts = _masked_market_summary_parts(z_stock, mask)
        summary = summary_parts.flatten(start_dim=1)
        hidden = self.summary_proj(self.summary_norm(summary))
        delta = self.out_proj(hidden).reshape(bsz, self.num_tokens, self.dim)
        delta = self.delta_dropout(delta)
        gate = torch.sigmoid(self.gate_logit).to(device=delta.device, dtype=delta.dtype)
        dynamic = base_queries.expand(bsz, -1, -1) + gate * delta
        if not collect_aux:
            return dynamic, {}
        return dynamic, {
            "delta": delta,
            "gate": gate.reshape(1),
            "summary_parts": summary_parts,
            "queries": dynamic,
        }


def _apply_rope(x: torch.Tensor, positions: torch.Tensor, base: float = 10000.0) -> torch.Tensor:
    rot_dim = (int(x.size(-1)) // 2) * 2
    if rot_dim <= 0:
        return x
    positions = positions.to(device=x.device, dtype=torch.float32)
    inv_freq = torch.arange(0, rot_dim, 2, device=x.device, dtype=torch.float32)
    inv_freq = torch.pow(float(base), -inv_freq / float(rot_dim))
    angles = positions[:, None] * inv_freq[None, :]
    cos = angles.cos().to(dtype=x.dtype)[None, None, :, :]
    sin = angles.sin().to(dtype=x.dtype)[None, None, :, :]

    x_rot = x[..., :rot_dim]
    x_pass = x[..., rot_dim:]
    x_even = x_rot[..., 0::2]
    x_odd = x_rot[..., 1::2]
    rotated = torch.stack((x_even * cos - x_odd * sin, x_even * sin + x_odd * cos), dim=-1)
    rotated = rotated.flatten(start_dim=-2)
    if x_pass.numel() == 0:
        return rotated
    return torch.cat([rotated, x_pass], dim=-1)


def _build_rope_cache(max_steps: int, dim: int, base: float) -> tuple[torch.Tensor, torch.Tensor]:
    rot_dim = (int(dim) // 2) * 2
    max_steps = max(0, int(max_steps))
    if max_steps <= 0 or rot_dim <= 0:
        empty = torch.empty(0, dtype=torch.float32)
        return empty, empty
    positions = torch.arange(max_steps, dtype=torch.float32)
    inv_freq = torch.arange(0, rot_dim, 2, dtype=torch.float32)
    inv_freq = torch.pow(float(base), -inv_freq / float(rot_dim))
    angles = positions[:, None] * inv_freq[None, :]
    return angles.cos(), angles.sin()


def _rms_normalize_last_dim(x: torch.Tensor, eps: float = 1e-6) -> torch.Tensor:
    variance = x.float().pow(2).mean(dim=-1, keepdim=True)
    return x * torch.rsqrt(variance + eps).to(dtype=x.dtype)


def _compiled_cross_attention_requires_blackwell_workaround(
    device: torch.device | str | int | None = None,
) -> bool:
    """Keep the known compiled-BF16 workaround scoped to Blackwell GPUs."""
    if not torch.cuda.is_available():
        return False
    if isinstance(device, (torch.device, str)) and torch.device(device).type != "cuda":
        return False
    try:
        major, _minor = (
            torch.cuda.get_device_capability()
            if device is None
            else torch.cuda.get_device_capability(device)
        )
    except (AssertionError, RuntimeError):
        return False
    return int(major) >= 12


def _compiled_cross_attention_is_manual(backend,dtype,query_steps,key_steps,workaround):
    """Select the opt-in last-query FP32 reduction without changing auto.

    Called only at the existing compiled CUDA cross-attention boundary. The
    extended mode retains manual's half-precision behavior; FP32 uses direct
    reductions only for one query, not large latent/market-token attentions.
    """
    # Legacy sdpa retains its historical Blackwell workaround. A new label
    # owns explicit dispatch and a distinct checkpoint configuration fingerprint.
    if backend in {"sdpa_explicit", "sdpa_padded"}:
        return False
    if dtype==torch.float32:
        return backend=="manual_fp32_last" and query_steps==1
    if dtype not in {torch.float16,torch.bfloat16}:
        return False
    return (backend in {"manual","manual_fp32_last"} or workaround
            or (backend=="auto" and query_steps*key_steps<=4096))


def _compiled_padded_sdpa_requires_rejection(device=None):
    if str(torch.__version__).split("+", 1)[0] != "2.11.0":
        return False
    if not torch.cuda.is_available():
        return False
    if isinstance(device, (torch.device, str)) and torch.device(device).type != "cuda":
        return False
    try:
        capability = torch.cuda.get_device_capability(device)
    except (AssertionError, RuntimeError):
        return False
    return tuple(capability) == (12, 0)


def _mask_safe_explicit_sdpa(query, key, value, **kwargs):
    # Fused BF16 backward on the installed SM120 stack failed exact masked
    # credit. Scope a MATH-only dispatch to the explicit experiment.
    with sdpa_kernel(SDPBackend.MATH):
        return F.scaled_dot_product_attention(query, key, value, **kwargs)


def _padded_explicit_sdpa(query, key, value, **kwargs):
    # Physical padding retains the logical scale and exact source mask. CUDA
    # credit admission is required on the installed stack before full training.
    with sdpa_kernel([SDPBackend.FLASH_ATTENTION, SDPBackend.EFFICIENT_ATTENTION, SDPBackend.MATH]):
        return _aligned_narrow_fp32_sdpa(query, key, value, **kwargs)


def _aligned_narrow_fp32_sdpa(query, key, value, *, attn_mask=None,
                              dropout_p=0.0, is_causal=False):
    """Preserve small-head attention while giving compiled SDPA safe tiles.

    On SM120 the actual d16/H4 FP32 compiled adjoint corrupts K/V gradients
    with an unaligned long key axis. Padding just channels OR just key rows
    does not repair it. Pad both physical axes, but retain the logical scale,
    mask all extra keys, and discard the extra value channels. Normalization
    and RoPE have already run over the original, unpadded head dimensions.
    This is still Inductor/native SDPA, with no eager or CPU escape hatch.
    """
    if is_causal:
        raise ValueError("aligned narrow FP32 SDPA is only admitted for non-causal cross attention")
    logical_dim = int(query.size(-1))
    key_steps = int(key.size(-2))
    # Long stock contexts need 128-key tiles. The 16-token latent/market
    # contexts are already aligned: do not inflate those reads by 8x.
    key_tile = 128 if key_steps > 128 else 16
    extra_keys = (-key_steps) % key_tile
    extra_channels = (-logical_dim) % 16
    query = F.pad(query, (0, extra_channels))
    key = F.pad(key, (0, extra_channels, 0, extra_keys))
    value = F.pad(value, (0, extra_channels, 0, extra_keys))
    if attn_mask is None:
        attn_mask = (torch.arange(key_steps + extra_keys, device=query.device) < key_steps).view(1,1,1,-1)
    else:
        # The shared FlashSDPAAttention caller supplies a boolean key mask.
        attn_mask = F.pad(attn_mask, (0, extra_keys), value=False)
    result = F.scaled_dot_product_attention(
        query.contiguous(), key.contiguous(), value.contiguous(),
        attn_mask=attn_mask, dropout_p=dropout_p, is_causal=False,
        scale=float(logical_dim) ** -0.5,
    )
    return result[..., :logical_dim]


class FlashSDPAAttention(nn.Module):
    """Multi-head attention backed by PyTorch SDPA.

    On CUDA, PyTorch chooses flash / memory-efficient / math kernels according
    to dtype, shape, and backend flags. The module also has a manual fallback so
    tests can disable SDPA deterministically.
    """

    def __init__(
        self,
        dim: int,
        num_heads: int,
        dropout: float,
        use_flash_attention: bool = True,
        sdpa_batch_limit: int = 4096,
        qk_norm: bool = True,
        rope_base: float = 10000.0,
        max_rope_steps: int = 0,
    ) -> None:
        super().__init__()
        self.dim = int(dim)
        self.num_heads = max(1, int(num_heads))
        if self.dim % self.num_heads != 0:
            raise ValueError("dim must be divisible by num_heads")
        self.head_dim = self.dim // self.num_heads
        self.scale = float(self.head_dim) ** -0.5
        self.use_flash_attention = bool(use_flash_attention)
        self.sdpa_batch_limit = int(sdpa_batch_limit)
        self.qk_norm = bool(qk_norm)
        self.rope_base = float(rope_base)
        self.compiled_cross_attention_blackwell_workaround = (
            _compiled_cross_attention_requires_blackwell_workaround()
        )
        self.compiled_cross_attention_backend = "auto"
        self.compiled_padded_sdpa_rejected = _compiled_padded_sdpa_requires_rejection()
        # Assigned by the portfolio model only to its latent/market head.
        # Temporal last-query attention has a different proven fast path;
        # padding that large stock/time batch is unnecessary workspace.
        self.compiled_narrow_fp32_portfolio_head = False

        self.in_proj = nn.Linear(self.dim, self.dim * 3)
        self.out_proj = nn.Linear(self.dim, self.dim)
        self.dropout_p = float(dropout)
        rope_cos, rope_sin = _build_rope_cache(int(max_rope_steps), self.head_dim, self.rope_base)
        self.register_buffer("rope_cos_cached", rope_cos, persistent=False)
        self.register_buffer("rope_sin_cached", rope_sin, persistent=False)
        self.capture_attention = False
        self.capture_name = ""
        self.capture_max_rows = 4
        self.capture_max_elements = 2_000_000
        self.captured_attention: torch.Tensor | None = None
        self.captured_attention_shape: tuple[int, ...] | None = None
        # A one-key, zero-dropout attention has softmax([x]) == [1]
        # identically.  Keeping this as a runtime (non-state-dict) switch makes
        # it possible for equivalence tests to compare the algebraic fast path
        # with the generic SDPA implementation.
        self.single_key_value_fast_path = True

    def _apply(self, fn, recurse: bool = True):
        module = super()._apply(fn, recurse=recurse)
        module.compiled_cross_attention_blackwell_workaround = (
            _compiled_cross_attention_requires_blackwell_workaround(module.in_proj.weight.device)
        )
        module.compiled_padded_sdpa_rejected = _compiled_padded_sdpa_requires_rejection(module.in_proj.weight.device)
        return module

    def _reshape_heads(self, tensor: torch.Tensor) -> torch.Tensor:
        bsz, steps, _ = tensor.shape
        return (
            tensor
            .reshape(bsz, steps, self.num_heads, self.head_dim)
            .transpose(1, 2)
        )

    def _project_self(self, tensor: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor, torch.Tensor]:
        bsz, steps, _ = tensor.shape
        qkv = self.in_proj(tensor).reshape(bsz, steps, 3, self.num_heads, self.head_dim)
        qkv = qkv.permute(2, 0, 3, 1, 4)
        q, k, v = qkv.unbind(dim=0)
        return q, k, v

    def _project_cross(
        self,
        query: torch.Tensor,
        context: torch.Tensor,
    ) -> tuple[torch.Tensor, torch.Tensor, torch.Tensor]:
        q_weight = self.in_proj.weight[: self.dim]
        kv_weight = self.in_proj.weight[self.dim :]
        if self.in_proj.bias is None:
            q_bias = None
            kv_bias = None
        else:
            q_bias = self.in_proj.bias[: self.dim]
            kv_bias = self.in_proj.bias[self.dim :]
        q = self._reshape_heads(F.linear(query, q_weight, q_bias))
        bsz, key_steps, _ = context.shape
        kv = F.linear(context, kv_weight, kv_bias).reshape(bsz, key_steps, 2, self.num_heads, self.head_dim)
        kv = kv.permute(2, 0, 3, 1, 4)
        k, v = kv.unbind(dim=0)
        return q, k, v

    def _apply_cached_rope(self, x: torch.Tensor, positions: torch.Tensor) -> torch.Tensor:
        rot_dim = (int(x.size(-1)) // 2) * 2
        if rot_dim <= 0:
            return x
        positions = positions.to(device=x.device)
        if int(self.rope_cos_cached.numel()) == 0:
            positions = positions.to(dtype=torch.float32)
            return _apply_rope(x, positions, base=self.rope_base)
        pos_idx = positions.to(dtype=torch.long)
        cos_cache = self.rope_cos_cached.to(device=x.device, dtype=x.dtype)
        sin_cache = self.rope_sin_cached.to(device=x.device, dtype=x.dtype)
        cos = cos_cache.index_select(0, pos_idx)[None, None, :, :]
        sin = sin_cache.index_select(0, pos_idx)[None, None, :, :]
        x_rot = x[..., :rot_dim]
        x_pass = x[..., rot_dim:]
        x_even = x_rot[..., 0::2]
        x_odd = x_rot[..., 1::2]
        rotated = torch.stack((x_even * cos - x_odd * sin, x_even * sin + x_odd * cos), dim=-1)
        rotated = rotated.flatten(start_dim=-2)
        if x_pass.numel() == 0:
            return rotated
        return torch.cat([rotated, x_pass], dim=-1)

    def forward(
        self,
        query: torch.Tensor,
        context: torch.Tensor | None = None,
        key_mask: torch.Tensor | None = None,
        rope_positions: torch.Tensor | None = None,
        query_rope_positions: torch.Tensor | None = None,
        key_rope_positions: torch.Tensor | None = None,
    ) -> torch.Tensor:
        bsz, query_steps, _ = query.shape
        if (self.compiled_cross_attention_backend == "sdpa_padded"
                and self.compiled_padded_sdpa_rejected
                and query.device.type == "cuda" and _torch_is_compiling()):
            raise RuntimeError("sdpa_padded failed masked-gradient admission on Torch 2.11.0 / SM120")
        key_steps = query_steps if context is None else int(context.size(1))
        if (
            bool(self.single_key_value_fast_path)
            and context is None
            and query_steps == 1
            and key_steps == 1
            and (not self.training or self.dropout_p == 0.0)
            and key_mask is None
            and not bool(self.capture_attention)
        ):
            # First principles: for one self-attention key, softmax has one
            # element and is exactly one. Q/K, their normalization, RoPE, and
            # SDPA cannot affect the result; only the V and output projections
            # remain. Preserve a zero-valued autograd edge to the unused Q/K
            # slices so AdamW/DDP see the same explicit zero gradients as the
            # combined generic QKV projection rather than grad=None.
            value_weight = self.in_proj.weight[2 * self.dim :]
            value_bias = (
                None
                if self.in_proj.bias is None
                else self.in_proj.bias[2 * self.dim :]
            )
            value = F.linear(query, value_weight, value_bias)
            qk_zero = self.in_proj.weight[: 2 * self.dim].sum() * 0.0
            if self.in_proj.bias is not None:
                qk_zero = qk_zero + self.in_proj.bias[: 2 * self.dim].sum() * 0.0
            value = value + qk_zero.to(dtype=value.dtype)
            return self.out_proj(value)
        if context is None:
            q, k, v = self._project_self(query)
        else:
            q, k, v = self._project_cross(query, context)
        if rope_positions is not None and int(rope_positions.numel()) >= max(query_steps, key_steps):
            query_positions = rope_positions[:query_steps] if query_rope_positions is None else query_rope_positions
            key_positions = rope_positions[:key_steps] if key_rope_positions is None else key_rope_positions
            q = self._apply_cached_rope(q, query_positions)
            k = self._apply_cached_rope(k, key_positions)
        if self.qk_norm:
            q = _rms_normalize_last_dim(q)
            k = _rms_normalize_last_dim(k)

        attn_mask = None
        if key_mask is not None:
            key_mask = key_mask.to(device=query.device, dtype=torch.bool)
            attn_mask = key_mask[:, None, None, :]

        if bool(self.capture_attention):
            # Attention capture is an explainability-only opt-in.  Do not
            # mutate module state on the normal training path: activation
            # checkpointing is a Dynamo higher-order operator and rejects
            # side effects on modules outside the checkpoint scope.
            self.captured_attention = None
            self.captured_attention_shape = None
            cap_rows = max(1, min(int(self.capture_max_rows), int(q.size(0))))
            capture_elements = cap_rows * int(query_steps) * int(key_steps)
            if capture_elements <= max(1, int(self.capture_max_elements)):
                capture_scores = torch.matmul(q[:cap_rows], k[:cap_rows].transpose(-2, -1)) * self.scale
                if attn_mask is not None:
                    capture_scores = capture_scores.masked_fill(
                        ~attn_mask[:cap_rows],
                        torch.finfo(capture_scores.dtype).min,
                    )
                capture_attn = torch.softmax(capture_scores, dim=-1)
                self.captured_attention = capture_attn.mean(dim=1).detach().float().cpu()
                self.captured_attention_shape = tuple(int(dim) for dim in capture_attn.shape)

        use_sdpa_attention = bool(self.use_flash_attention)
        if (
            use_sdpa_attention
            and context is not None
            and query.device.type == "cuda"
            and _torch_is_compiling()
        ):
            # Small temporal last-query attention is faster through the explicit
            # path on Ada, while the large market-token cross-attention benefits
            # from SDPA. Blackwell keeps the conservative workaround because its
            # compiled BF16 cross-attention kernel is unstable in this stack.
            backend = str(self.compiled_cross_attention_backend)
            if _compiled_cross_attention_is_manual(backend,q.dtype,
                int(query_steps),int(key_steps),self.compiled_cross_attention_blackwell_workaround):
                use_sdpa_attention = False

        kernel_attention = getattr(self, "_kernel_attention", None)
        if kernel_attention is not None:
            y = kernel_attention(q, k, v, attn_mask=attn_mask,
                dropout_p=self.dropout_p if self.training else 0.0, scale=self.scale)
        elif use_sdpa_attention:
            sdpa = (_mask_safe_explicit_sdpa if self.compiled_cross_attention_backend == "sdpa_explicit"
                else F.scaled_dot_product_attention)
            if self.compiled_cross_attention_backend == "sdpa_padded":
                sdpa = _padded_explicit_sdpa
            if (context is not None and q.dtype == torch.float32
                    and self.head_dim < 8
                    and self.compiled_narrow_fp32_portfolio_head
                    and self.compiled_cross_attention_blackwell_workaround
                    and _torch_is_compiling()):
                sdpa = _aligned_narrow_fp32_sdpa
            if self.sdpa_batch_limit > 0 and int(q.size(0)) > self.sdpa_batch_limit:
                chunks: list[torch.Tensor] = []
                for start in range(0, int(q.size(0)), self.sdpa_batch_limit):
                    end = min(start + self.sdpa_batch_limit, int(q.size(0)))
                    mask_chunk = attn_mask[start:end] if attn_mask is not None else None
                    chunks.append(
                        sdpa(
                            q[start:end],
                            k[start:end],
                            v[start:end],
                            attn_mask=mask_chunk,
                            dropout_p=self.dropout_p if self.training else 0.0,
                            is_causal=False,
                        )
                    )
                y = torch.cat(chunks, dim=0)
            else:
                y = sdpa(
                    q,
                    k,
                    v,
                    attn_mask=attn_mask,
                    dropout_p=self.dropout_p if self.training else 0.0,
                    is_causal=False,
                )
        else:
            if query_steps == 1 and _torch_is_compiling() and not bool(self.capture_attention):
                # The active temporal fast path has N=B*S independent
                # [1 x L] attentions. Two batched GEMMs materialize tiny matrices
                # and scale poorly at that very large N, while direct reductions
                # express the identical dot-product/weighted-sum algebra and let
                # Inductor fuse the elementwise work around them.
                scores = (q * k).sum(dim=-1) * self.scale
                if attn_mask is not None:
                    scores = scores.masked_fill(
                        ~attn_mask.squeeze(-2),
                        torch.finfo(scores.dtype).min,
                    )
                kernel_softmax = getattr(self, "_kernel_softmax", None)
                attn = kernel_softmax(scores) if kernel_softmax is not None else torch.softmax(scores, dim=-1)
                if attn_mask is not None and self.compiled_cross_attention_backend == "manual_fp32_last":
                    attn = torch.where(attn_mask.squeeze(-2).any(dim=-1, keepdim=True), attn, 0.0)
                attn = F.dropout(attn, p=self.dropout_p, training=self.training)
                y = (attn.unsqueeze(-1) * v).sum(dim=-2, keepdim=True)
            else:
                scores = torch.matmul(q, k.transpose(-2, -1)) * self.scale
                if attn_mask is not None:
                    scores = scores.masked_fill(~attn_mask, torch.finfo(scores.dtype).min)
                kernel_softmax = getattr(self, "_kernel_softmax", None)
                attn = kernel_softmax(scores) if kernel_softmax is not None else torch.softmax(scores, dim=-1)
                attn = F.dropout(attn, p=self.dropout_p, training=self.training)
                y = torch.matmul(attn, v)

        y = y.transpose(1, 2).contiguous().reshape(bsz, query_steps, self.dim)
        return self.out_proj(y)


class TransformerPortfolioBlock(nn.Module):
    """Pre-norm self/cross attention block for portfolio token mixing."""

    def __init__(
        self,
        *,
        dim: int,
        num_heads: int,
        ffn_mult: int,
        dropout: float,
        use_flash_attention: bool,
        sdpa_batch_limit: int,
        norm_type: str,
        ffn_type: str,
        qk_norm: bool,
        rope_base: float,
        max_rope_steps: int = 0,
    ) -> None:
        super().__init__()
        norm_type = _normalize_norm_type(norm_type)
        ffn_type = _normalize_ffn_type(ffn_type)
        self.norm_query = _make_norm(int(dim), norm_type)
        self.norm_context = _make_norm(int(dim), norm_type)
        self.attn = FlashSDPAAttention(
            dim=int(dim),
            num_heads=int(num_heads),
            dropout=float(dropout),
            use_flash_attention=bool(use_flash_attention),
            sdpa_batch_limit=int(sdpa_batch_limit),
            qk_norm=bool(qk_norm),
            rope_base=float(rope_base),
            max_rope_steps=int(max_rope_steps),
        )
        self.resid_dropout = nn.Dropout(float(dropout))
        self.norm_ffn = _make_norm(int(dim), norm_type)
        hidden_dim = _ffn_hidden_dim(int(dim), int(ffn_mult), ffn_type)
        if ffn_type == "swiglu":
            self.ffn = SwiGLUFeedForward(int(dim), hidden_dim, float(dropout))
        else:
            self.ffn = GELUFeedForward(int(dim), hidden_dim, float(dropout))

    def forward(
        self,
        query: torch.Tensor,
        context: torch.Tensor | None = None,
        key_mask: torch.Tensor | None = None,
        rope_positions: torch.Tensor | None = None,
        query_rope_positions: torch.Tensor | None = None,
        key_rope_positions: torch.Tensor | None = None,
        context_is_self_sequence: bool = False,
    ) -> torch.Tensor:
        if context is None:
            attn_out = self.attn(
                self.norm_query(query),
                None,
                key_mask=key_mask,
                rope_positions=rope_positions,
                query_rope_positions=query_rope_positions,
                key_rope_positions=key_rope_positions,
            )
        else:
            normalized_context = (
                self.norm_query(context)
                if bool(context_is_self_sequence)
                else self.norm_context(context)
            )
            attn_out = self.attn(
                self.norm_query(query),
                normalized_context,
                key_mask=key_mask,
                rope_positions=rope_positions,
                query_rope_positions=query_rope_positions,
                key_rope_positions=key_rope_positions,
            )
        query = query + self.resid_dropout(attn_out)
        query = query + self.ffn(self.norm_ffn(query))
        return query


class TransformerBasePortfolioModel(nn.Module):
    """Configurable Transformer-base portfolio model.

    The same class can represent a full joint spatio-temporal Transformer or
    progressively cheaper approximations:

    - full:       O((L*S)^2), most complete, for small universes.
    - axial:      O(S*L^2 + L*S^2), temporal then cross-stock attention.
    - latent:     O(S*L^2 + S*K + K*M + S*(K+M)), factor + market bottlenecks.
    - latent_only: O(S*L^2 + S*K), latent-factor bottleneck without market tokens.
    - market_token: O(S*L^2 + S*M), market-token bottleneck.
    - temporal_only: O(S*L^2), no cross-stock attention.

    ``use_latent_factors`` and ``use_market_tokens`` independently select the
    compact bottlenecks.  When omitted, ``attention_mode`` keeps its historical
    preset semantics so existing configs and checkpoints remain compatible.
    """

    _supports_temporal_basis_input_features = False

    def __init__(
        self,
        lookback: int,
        num_features: int,
        num_symbols: int,
        d_model: int = 64,
        attention_mode: str = "latent",
        use_flash_attention: bool = True,
        use_time_pos: bool = True,
        use_symbol_pos: bool = True,
        symbol_position_capacity: int | None = None,
        input_dropout: float = 0.0,
        sanitize_inputs: bool = True,
        amp_native_position_add: bool = False,
        temporal_self_attention_fast_path: bool = False,
        compiled_cross_attention_backend: str = "auto",
        sdpa_batch_limit: int = 4096,
        norm_type: str = "rmsnorm",
        ffn_type: str = "swiglu",
        qk_norm: bool = True,
        rope_temporal: bool = True,
        rope_base: float = 10000.0,
        temporal_layers: int = 2,
        temporal_heads: int = 4,
        temporal_ffn_mult: int = 2,
        temporal_pooling: str = "attention",
        temporal_query_mode: str = "full_then_last",
        temporal_basis_families: Sequence[str] | str | None = None,
        temporal_basis_disabled_families: Sequence[str] | str | None = None,
        temporal_basis_components: int = 8,
        temporal_basis_components_by_family: Mapping[str, int] | None = None,
        temporal_basis_novelty_threshold: float = (
            DEFAULT_TEMPORAL_BASIS_NOVELTY_THRESHOLD
        ),
        temporal_basis_input: str = "embedded",
        temporal_basis_overrides: Mapping[str, torch.Tensor] | None = None,
        cross_layers: int = 1,
        cross_heads: int = 4,
        cross_ffn_mult: int = 2,
        joint_layers: int = 2,
        joint_heads: int = 4,
        joint_ffn_mult: int = 2,
        latent_layers: int = 1,
        num_latent_factors: int = 16,
        num_market_tokens: int = 4,
        market_layers: int = 1,
        head_hidden_dim: int = 64,
        head_layers: int = 1,
        dropout: float = 0.1,
        default_temperature: float = 1.0,
        entmax_dense_backward: bool = False,
        portfolio_mode: str = "long_short",
        portfolio_activation: str = "identity",
        portfolio_output_mode: str = "activation_l1",
        portfolio_risk_calibration: str = "off",
        center_long_short_logits: bool = True,
        projection_l1_scale_by_active_count: bool = False,
        max_full_tokens: int = 4096,
        checkpoint_blocks: bool = False,
        return_aux: bool = True,
        return_aux_details: bool = False,
        runtime_shape_check: bool = False,
        allow_dynamic_symbols: bool = True,
        categorical_feature_indices: Sequence[int] | None = None,
        categorical_embedding_dim: int = 4,
        categorical_embedding_cardinality: int = 512,
        use_latent_factors: bool | None = None,
        use_market_tokens: bool | None = None,
        execution_mode: str = "naive",
        overnight_fixed_close_to_open: bool = False,
    ) -> None:
        super().__init__()
        self.lookback = int(lookback)
        self.entmax_dense_backward = bool(entmax_dense_backward)
        self.num_features = int(num_features)
        self.num_symbols = int(num_symbols)
        self.d_model = int(d_model)
        self.execution_mode = normalize_execution_mode(execution_mode)
        self.overnight_fixed_close_to_open = bool(overnight_fixed_close_to_open)
        if self.overnight_fixed_close_to_open and self.execution_mode != "tw_overnight":
            raise ValueError("fixed close-to-open actions require tw_overnight")
        self.action_channel_names = action_channels_for_execution_mode(
            self.execution_mode
        )
        self.num_action_channels = len(self.action_channel_names)
        self.action_schema = _ACTION_SCHEMA_BY_EXECUTION_MODE[self.execution_mode]
        resolved_symbol_capacity = (
            self.num_symbols if symbol_position_capacity is None else int(symbol_position_capacity)
        )
        if resolved_symbol_capacity <= 0:
            raise ValueError("symbol_position_capacity must be positive")
        self.symbol_position_capacity = resolved_symbol_capacity
        self.requested_attention_mode = self._normalize_attention_mode(attention_mode)
        self.attention_mode = self._resolve_attention_mode(
            self.requested_attention_mode,
            use_latent_factors=use_latent_factors,
            use_market_tokens=use_market_tokens,
        )
        self.use_latent_factors = self.attention_mode in {"latent", "latent_only"}
        self.use_market_tokens = self.attention_mode in {"latent", "market_token"}
        self.temporal_pooling = self._normalize_pooling(temporal_pooling)
        self.temporal_query_mode = self._normalize_temporal_query_mode(temporal_query_mode)
        self.temporal_basis_families = _normalize_temporal_basis_families(
            temporal_basis_families
        )
        self.temporal_basis_disabled_families = (
            _normalize_temporal_basis_families(
                temporal_basis_disabled_families
            )
        )
        unexpected_disabled_families = set(
            self.temporal_basis_disabled_families
        ).difference(self.temporal_basis_families)
        if unexpected_disabled_families:
            raise ValueError(
                "Disabled temporal basis families are not enabled: "
                f"{sorted(unexpected_disabled_families)}"
            )
        self.temporal_basis_components = int(temporal_basis_components)
        self.temporal_basis_components_by_family = {
            _normalize_temporal_basis_families((name,))[0]: int(value)
            for name, value in dict(
                temporal_basis_components_by_family or {}
            ).items()
        }
        unexpected_component_limits = set(
            self.temporal_basis_components_by_family
        ).difference(self.temporal_basis_families)
        if unexpected_component_limits:
            raise ValueError(
                "Temporal basis component limits are not enabled families: "
                f"{sorted(unexpected_component_limits)}"
            )
        if any(
            value < 1
            for value in self.temporal_basis_components_by_family.values()
        ):
            raise ValueError("Per-family temporal basis components must be positive")
        self.temporal_basis_novelty_threshold = float(
            temporal_basis_novelty_threshold
        )
        if not 0.0 <= self.temporal_basis_novelty_threshold < 1.0:
            raise ValueError(
                "temporal_basis_novelty_threshold must be in [0, 1)"
            )
        self.temporal_basis_input = _normalize_temporal_basis_input(
            temporal_basis_input
        )
        self.temporal_basis_overrides = {
            _normalize_temporal_basis_families((name,))[0]: torch.as_tensor(
                matrix
            ).detach().cpu()
            for name, matrix in dict(temporal_basis_overrides or {}).items()
        }
        unexpected_basis_overrides = set(self.temporal_basis_overrides).difference(
            self.temporal_basis_families
        )
        if unexpected_basis_overrides:
            raise ValueError(
                "Temporal basis overrides are not enabled in the configured "
                f"families: {sorted(unexpected_basis_overrides)}"
            )
        if (
            self.temporal_basis_families
            and self.temporal_basis_input == "input_features"
            and not self._supports_temporal_basis_input_features
        ):
            raise ValueError(
                "temporal_basis_input='input_features' requires the Financial "
                "Transformer CandleEncoder; transformer_base_portfolio has no "
                "shared raw-feature input projection"
            )
        self.default_temperature = float(default_temperature)
        self.portfolio_mode = normalize_portfolio_mode(portfolio_mode, allow_short_only=True)
        self.portfolio_activation = normalize_portfolio_activation(portfolio_activation)
        self.portfolio_output_mode = normalize_portfolio_output_mode(portfolio_output_mode)
        self.portfolio_risk_calibration = str(portfolio_risk_calibration).strip().lower()
        if self.portfolio_risk_calibration not in {"off", "constant", "linear"}:
            raise ValueError("portfolio_risk_calibration must be off, constant or linear")
        if self.portfolio_risk_calibration != "off" and (
                self.portfolio_output_mode != "score_entmax_scale_separated_cash"
                or self.num_action_channels != 1):
            raise ValueError("risk calibration requires single-action scale-separated cash")
        if self.portfolio_mode == "short_only" and (
            self.portfolio_output_mode not in {
                "cash_entmax15", "score_entmax_cash", "score_entmax_cash_v2",
            } or self.num_action_channels != 1
        ):
            raise ValueError("short_only requires a single-target score_entmax_cash family output")
        if (
            self.portfolio_output_mode in {
                "cash_l1", "learned_cash", "score_entmax_cash_v2",
                "score_entmax_global_cash", "score_entmax_bounded_cash",
                "score_entmax_log_cash",
                "score_entmax_scale_separated_cash",
                "decoupled_entmax_cash",
                "decoupled_entmax_cash_v2",
                "score_entmax_scale_separated_cash_v2",
            }
            and self.num_action_channels != 1
        ):
            raise ValueError(
                "cash portfolio output modes support only a single target "
                "channel; carrying-mode phase heads require a separate cash contract"
            )
        self.center_long_short_logits = bool(center_long_short_logits)
        self.projection_l1_scale_by_active_count = bool(
            projection_l1_scale_by_active_count
        )
        self.max_full_tokens = int(max_full_tokens)
        self.checkpoint_blocks = bool(checkpoint_blocks)
        # Runtime executors may place a larger checkpoint around the intraday
        # model path. Keep that optimization separate from checkpoint_blocks:
        # FinancialTransformer's much larger daily-history encoder still needs
        # its own block checkpoints even when the minute path does not.
        self.minute_checkpoint_blocks = self.checkpoint_blocks
        self.return_aux = bool(return_aux)
        self.return_aux_details = bool(return_aux_details)
        self.runtime_shape_check = bool(runtime_shape_check)
        self.allow_dynamic_symbols = bool(allow_dynamic_symbols)
        self.use_time_pos = bool(use_time_pos)
        self.use_symbol_pos = bool(use_symbol_pos)
        self.sanitize_inputs = bool(sanitize_inputs)
        self.amp_native_position_add = bool(amp_native_position_add)
        self.temporal_self_attention_fast_path = bool(temporal_self_attention_fast_path)
        compiled_cross_backend = str(compiled_cross_attention_backend).strip().lower().replace("-", "_")
        if compiled_cross_backend not in {"auto", "manual", "sdpa", "sdpa_explicit", "sdpa_padded", "manual_fp32_last"}:
            raise ValueError("compiled_cross_attention_backend must be 'auto', 'manual', 'sdpa', 'sdpa_explicit', 'sdpa_padded', or 'manual_fp32_last'")
        self.compiled_cross_attention_backend = compiled_cross_backend
        self.sdpa_batch_limit = int(sdpa_batch_limit)
        self.norm_type = _normalize_norm_type(norm_type)
        self.ffn_type = _normalize_ffn_type(ffn_type)
        self.qk_norm = bool(qk_norm)
        self.rope_temporal = bool(rope_temporal)
        self.rope_base = float(rope_base)

        raw_categorical_indices = tuple(int(idx) for idx in (categorical_feature_indices or ()))
        categorical_indices: list[int] = []
        seen_categorical: set[int] = set()
        for idx in raw_categorical_indices:
            if idx < 0 or idx >= self.num_features or idx in seen_categorical:
                continue
            categorical_indices.append(idx)
            seen_categorical.add(idx)
        self.categorical_feature_indices = tuple(categorical_indices)
        self.categorical_embedding_dim = max(1, int(categorical_embedding_dim))
        self.categorical_embedding_cardinality = max(2, int(categorical_embedding_cardinality))

        self.feature_proj = nn.Linear(self.num_features, self.d_model)
        if self.categorical_feature_indices:
            self.register_buffer(
                "categorical_feature_index_tensor",
                torch.tensor(self.categorical_feature_indices, dtype=torch.long),
                persistent=False,
            )
            self.categorical_embeddings = nn.ModuleList(
                [
                    nn.Embedding(self.categorical_embedding_cardinality + 1, self.categorical_embedding_dim)
                    for _ in self.categorical_feature_indices
                ]
            )
            self.categorical_proj = nn.Linear(
                len(self.categorical_feature_indices) * self.categorical_embedding_dim,
                self.d_model,
                bias=False,
            )
        else:
            self.register_buffer(
                "categorical_feature_index_tensor",
                torch.empty((0,), dtype=torch.long),
                persistent=False,
            )
            self.categorical_embeddings = nn.ModuleList()
            self.categorical_proj = None
        self.input_dropout = nn.Dropout(float(input_dropout))
        self.time_position = nn.Parameter(torch.randn(1, self.lookback, 1, self.d_model) * 0.02)
        self.symbol_position = nn.Parameter(
            torch.randn(1, 1, self.symbol_position_capacity, self.d_model) * 0.02
        )
        self.register_buffer(
            "symbol_position_prefix_indices",
            torch.arange(self.symbol_position_capacity, dtype=torch.long),
            persistent=False,
        )
        self.register_buffer(
            "temporal_rope_positions",
            torch.arange(self.lookback, dtype=torch.float32),
            persistent=False,
        )

        def make_block(num_heads: int, ffn_mult: int) -> TransformerPortfolioBlock:
            block = TransformerPortfolioBlock(
                dim=self.d_model,
                num_heads=int(num_heads),
                ffn_mult=int(ffn_mult),
                dropout=float(dropout),
                use_flash_attention=bool(use_flash_attention),
                sdpa_batch_limit=self.sdpa_batch_limit,
                norm_type=self.norm_type,
                ffn_type=self.ffn_type,
                qk_norm=self.qk_norm,
                rope_base=self.rope_base,
                max_rope_steps=self.lookback,
            )
            block.attn.compiled_cross_attention_backend = self.compiled_cross_attention_backend
            return block

        self.temporal_blocks = nn.ModuleList(
            [
                make_block(int(temporal_heads), int(temporal_ffn_mult))
                for _ in range(max(0, int(temporal_layers)))
            ]
        )
        self.cross_blocks = nn.ModuleList(
            [
                make_block(int(cross_heads), int(cross_ffn_mult))
                for _ in range(max(0, int(cross_layers)))
            ]
            if self.attention_mode == "axial"
            else []
        )
        self.joint_blocks = nn.ModuleList(
            [
                make_block(int(joint_heads), int(joint_ffn_mult))
                for _ in range(max(0, int(joint_layers)))
            ]
            if self.attention_mode == "full"
            else []
        )

        latent_count = max(1, int(num_latent_factors))
        market_count = max(1, int(num_market_tokens))
        self.latent_queries = (
            nn.Parameter(torch.randn(1, latent_count, self.d_model) * 0.02)
            if self.use_latent_factors
            else None
        )
        self.market_queries = (
            nn.Parameter(torch.randn(1, market_count, self.d_model) * 0.02)
            if self.use_market_tokens
            else None
        )
        # Populated only by strict legacy-checkpoint reconstruction.
        self.dynamic_latent_generator: LegacyDynamicTokenGenerator | None = None
        self.dynamic_market_generator: LegacyDynamicTokenGenerator | None = None
        self.latent_blocks = nn.ModuleList(
            [
                make_block(int(cross_heads), int(cross_ffn_mult))
                for _ in range(max(1, int(latent_layers)))
            ]
            if self.use_latent_factors
            else []
        )
        self.market_blocks = nn.ModuleList(
            [
                make_block(int(cross_heads), int(cross_ffn_mult))
                for _ in range(max(1, int(market_layers)))
            ]
            if self.use_market_tokens
            else []
        )
        self.stock_read_latent_blocks = nn.ModuleList(
            [
                make_block(int(cross_heads), int(cross_ffn_mult))
                for _ in range(max(1, int(market_layers)))
            ]
            if self.use_latent_factors
            else []
        )
        self.stock_read_market_blocks = nn.ModuleList(
            [
                make_block(int(cross_heads), int(cross_ffn_mult))
                for _ in range(max(1, int(market_layers)))
            ]
            if self.use_market_tokens
            else []
        )
        for blocks in (self.latent_blocks, self.market_blocks,
                       self.stock_read_latent_blocks, self.stock_read_market_blocks):
            for block in blocks:
                block.attn.compiled_narrow_fp32_portfolio_head = True

        self.temporal_pool_score = nn.Linear(self.d_model, 1) if self.temporal_pooling == "attention" else None
        self.temporal_basis_feature_encoder = (
            TemporalBasisFeatureEncoder(
                lookback=self.lookback,
                dim=self.d_model,
                source_dim=(
                    self.num_features
                    if self.temporal_basis_input == "raw_features"
                    else self.d_model
                ),
                families=self.temporal_basis_families,
                disabled_families=self.temporal_basis_disabled_families,
                components=self.temporal_basis_components,
                components_by_family=self.temporal_basis_components_by_family,
                novelty_threshold=self.temporal_basis_novelty_threshold,
                sanitize_inputs=self.sanitize_inputs,
                fuse_projection=(self.temporal_basis_input == "raw_features"),
                basis_overrides=self.temporal_basis_overrides,
            )
            if (
                self.temporal_basis_families
                and self.temporal_basis_input != "input_features"
            )
            else None
        )
        self.output_norm = _make_norm(self.d_model, self.norm_type)
        self.stock_market_gate = nn.Sequential(
            GatedProjection(self.d_model * 2, self.d_model, float(dropout), self.ffn_type),
            nn.Linear(self.d_model, 1),
        )
        self.stock_market_norm = _make_norm(self.d_model, self.norm_type)
        if self.attention_mode == "latent_only":
            # The new factor-only path deliberately bypasses the market gate.
            # Freeze only this new mode so every historical preset retains its
            # exact trainable-parameter contract.
            self.stock_market_gate.requires_grad_(False)

        def make_score_head(output_dim: int) -> nn.Sequential:
            head: list[nn.Module] = []
            in_dim = self.d_model
            for _ in range(max(0, int(head_layers))):
                head.append(GatedProjection(in_dim, int(head_hidden_dim), float(dropout), self.ffn_type))
                in_dim = int(head_hidden_dim)
            head.append(nn.Linear(in_dim, int(output_dim)))
            return nn.Sequential(*head)

        # P=1 deliberately reconstructs the exact historical module tree and
        # parameter shapes so old strict checkpoints remain byte-for-byte
        # schema compatible.  Multi-action modes widen only the final head.
        self.score_head = make_score_head(self.num_action_channels)
        self.direction_score_head = (
            make_score_head(1)
            if self.portfolio_output_mode in {"decoupled_entmax_cash", "decoupled_entmax_cash_v2"}
            else None
        )
        # Zero delta preserves the exact old allocation before any update.
        # A distinct head changes risk odds without changing relative stock legs.
        self.risk_calibration_head = None
        if self.portfolio_risk_calibration != "off":
            width = 1 if self.portfolio_risk_calibration == "constant" else 3 * self.d_model
            self.risk_calibration_head = nn.Linear(width, 1, bias=width != 1)
            nn.init.zeros_(self.risk_calibration_head.weight)
            if self.risk_calibration_head.bias is not None:
                nn.init.zeros_(self.risk_calibration_head.bias)
        # Cash-aware modes treat cash as one additional model-scored asset. Its
        # token receives the current masked market context. Legacy cash_l1 then
        # reuses the stock score head; learned_cash uses the independent gate
        # below. Disabled modes create no new parameters and preserve their
        # historical checkpoint schema.
        self.cash_asset_token = (
            nn.Parameter(torch.randn(1, self.d_model) * 0.02)
            if self.portfolio_output_mode in {"cash_l1", "learned_cash", "decoupled_entmax_cash", "decoupled_entmax_cash_v2"}
            else None
        )
        self.cash_asset_norm = (
            _make_norm(self.d_model, self.norm_type)
            if self.portfolio_output_mode in {"cash_l1", "learned_cash", "decoupled_entmax_cash", "decoupled_entmax_cash_v2"}
            else None
        )
        # ``learned_cash`` must not inherit the arbitrary common bias/scale of
        # a projection-trained stock score head. Its independent zero-initialized
        # gate starts at 50% cash and learns gross exposure from market context.
        # Historical cash_l1 keeps the shared score head for exact replay.
        self.learned_cash_score_head = (
            nn.Linear(self.d_model, 1)
            if self.portfolio_output_mode in {"learned_cash", "decoupled_entmax_cash", "decoupled_entmax_cash_v2"}
            else None
        )
        if self.learned_cash_score_head is not None:
            nn.init.zeros_(self.learned_cash_score_head.weight)
            nn.init.zeros_(self.learned_cash_score_head.bias)

    def enable_legacy_dynamic_token_checkpoint_compatibility(
        self,
        state_dict: dict[str, torch.Tensor],
    ) -> None:
        """Reconstruct removed token generators from their complete saved schema."""

        def build(prefix: str, base_queries: torch.Tensor | None) -> LegacyDynamicTokenGenerator | None:
            keys = {
                "gate_logit",
                "summary_norm.weight",
                "summary_proj.proj.weight",
                "summary_proj.proj.bias",
                "out_proj.weight",
                "out_proj.bias",
            }
            present = {key[len(prefix) :] for key in state_dict if key.startswith(prefix)}
            if not present:
                return None
            if present != keys:
                missing = sorted(keys - present)
                unexpected = sorted(present - keys)
                raise RuntimeError(
                    f"Incomplete legacy dynamic-token checkpoint schema for {prefix}: "
                    f"missing={missing}, unexpected={unexpected}"
                )
            if base_queries is None:
                raise RuntimeError(f"Legacy dynamic-token checkpoint has {prefix} but no base queries")

            summary_dim = self.d_model * 3
            norm_weight = state_dict[prefix + "summary_norm.weight"]
            proj_weight = state_dict[prefix + "summary_proj.proj.weight"]
            out_weight = state_dict[prefix + "out_proj.weight"]
            out_bias = state_dict[prefix + "out_proj.bias"]
            gate = state_dict[prefix + "gate_logit"]
            num_tokens = int(base_queries.size(1))
            if tuple(norm_weight.shape) != (summary_dim,) or gate.numel() != 1:
                raise RuntimeError(f"Invalid legacy dynamic-token norm/gate shape for {prefix}")
            if int(out_weight.size(0)) != num_tokens * self.d_model:
                raise RuntimeError(f"Invalid legacy dynamic-token output shape for {prefix}")
            hidden_dim = int(out_weight.size(1))
            if tuple(out_bias.shape) != (num_tokens * self.d_model,):
                raise RuntimeError(f"Invalid legacy dynamic-token output bias shape for {prefix}")
            if int(proj_weight.size(1)) != summary_dim:
                raise RuntimeError(f"Invalid legacy dynamic-token projection input shape for {prefix}")
            if int(proj_weight.size(0)) == hidden_dim * 2:
                ffn_type = "swiglu"
            elif int(proj_weight.size(0)) == hidden_dim:
                ffn_type = "gelu"
            else:
                raise RuntimeError(f"Invalid legacy dynamic-token projection output shape for {prefix}")
            if tuple(state_dict[prefix + "summary_proj.proj.bias"].shape) != (int(proj_weight.size(0)),):
                raise RuntimeError(f"Invalid legacy dynamic-token projection bias shape for {prefix}")

            module = LegacyDynamicTokenGenerator(
                dim=self.d_model,
                num_tokens=num_tokens,
                hidden_dim=hidden_dim,
                norm_type=self.norm_type,
                ffn_type=ffn_type,
            )
            return module.to(device=base_queries.device, dtype=base_queries.dtype)

        latent = build("dynamic_latent_generator.", self.latent_queries)
        market = build("dynamic_market_generator.", self.market_queries)
        if latent is not None:
            self.dynamic_latent_generator = latent
        if market is not None:
            self.dynamic_market_generator = market

    @staticmethod
    def _normalize_attention_mode(attention_mode: str) -> str:
        normalized = str(attention_mode).strip().lower().replace("-", "_")
        aliases = {
            "complete": "full",
            "joint": "full",
            "joint_full": "full",
            "factorized": "axial",
            "axis": "axial",
            "low_rank": "latent",
            "latent_factor": "latent",
            "factor_only": "latent_only",
            "latent_factor_only": "latent_only",
            "market": "market_token",
            "market_tokens": "market_token",
            "none": "temporal_only",
            "temporal": "temporal_only",
        }
        normalized = aliases.get(normalized, normalized)
        if normalized in {
            "full",
            "axial",
            "latent",
            "latent_only",
            "market_token",
            "temporal_only",
        }:
            return normalized
        raise ValueError(
            "attention_mode must be one of: full, axial, latent, latent_only, "
            "market_token, temporal_only"
        )

    @classmethod
    def _resolve_attention_mode(
        cls,
        attention_mode: str,
        *,
        use_latent_factors: bool | None,
        use_market_tokens: bool | None,
    ) -> str:
        """Resolve legacy presets plus the two independent bottleneck switches."""
        requested = cls._normalize_attention_mode(attention_mode)
        for name, value in (
            ("use_latent_factors", use_latent_factors),
            ("use_market_tokens", use_market_tokens),
        ):
            if value is not None and type(value) is not bool:
                raise TypeError(f"{name} must be bool or None, got {type(value).__name__}")

        preset_latent = requested in {"latent", "latent_only"}
        preset_market = requested in {"latent", "market_token"}
        resolved_latent = preset_latent if use_latent_factors is None else use_latent_factors
        resolved_market = preset_market if use_market_tokens is None else use_market_tokens

        if requested in {"full", "axial"}:
            if resolved_latent or resolved_market:
                raise ValueError(
                    "use_latent_factors/use_market_tokens cannot enable compact bottlenecks "
                    f"with attention_mode={requested}; set both to false/null or choose a "
                    "compact attention_mode"
                )
            return requested
        if resolved_latent and resolved_market:
            return "latent"
        if resolved_latent:
            return "latent_only"
        if resolved_market:
            return "market_token"
        return "temporal_only"

    @staticmethod
    def _normalize_pooling(pooling: str) -> str:
        normalized = str(pooling).strip().lower().replace("-", "_")
        if normalized in {"last", "mean", "attention", "attn"}:
            return "attention" if normalized == "attn" else normalized
        raise ValueError("temporal_pooling must be one of: last, mean, attention")

    @staticmethod
    def _normalize_temporal_query_mode(mode: str) -> str:
        normalized = str(mode).strip().lower().replace("-", "_")
        if normalized in {"full_then_last", "default", "current"}:
            return "full_then_last"
        if normalized in {"last_only", "last_query_only"}:
            return "last_only"
        raise ValueError("temporal_query_mode must be 'full_then_last' or 'last_only'")

    def _check_symbol_indices(self, symbol_indices: torch.Tensor | None, n_symbols: int) -> None:
        if symbol_indices is None:
            return
        if symbol_indices.dim() != 1:
            raise ValueError(f"Expected symbol_indices shape [S], got ndim={symbol_indices.dim()}")
        # The compiled panel-slab graph already guards the shared symbol axis
        # through feature_slab, mask, and symbol_indices tensor shapes. Calling
        # int(numel()) here forces Dynamo to specialize a symbolic S during a
        # later DDP trace even when the pre-DDP compile probe was static.
        # Preserve all value/range diagnostics in eager mode only.
        if _torch_is_compiling():
            return
        if int(symbol_indices.numel()) != int(n_symbols):
            raise ValueError(
                f"Expected symbol_indices length {int(n_symbols)}, got {int(symbol_indices.numel())}"
            )
        if int(symbol_indices.numel()) == 0:
            return
        idx_cpu = symbol_indices.detach().to(device="cpu", dtype=torch.long)
        min_idx = int(idx_cpu.min().item())
        max_idx = int(idx_cpu.max().item())
        if min_idx < 0 or max_idx >= self.num_symbols:
            raise ValueError(
                f"symbol_indices must be in [0, {self.num_symbols}), got min={min_idx}, max={max_idx}"
            )

    def _check_shapes(
        self,
        x: torch.Tensor,
        mask: torch.Tensor | None,
        symbol_indices: torch.Tensor | None = None,
    ) -> None:
        if x.dim() != 4:
            raise ValueError(f"Expected x shape [B,L,S,F], got ndim={x.dim()}")
        if int(x.size(1)) != self.lookback:
            raise ValueError(f"Expected lookback={self.lookback}, got {int(x.size(1))}")
        if (not self.allow_dynamic_symbols) and symbol_indices is None and int(x.size(2)) != self.num_symbols:
            raise ValueError(f"Expected num_symbols={self.num_symbols}, got {int(x.size(2))}")
        self._check_symbol_indices(symbol_indices, int(x.size(2)))
        if int(x.size(3)) != self.num_features:
            raise ValueError(f"Expected num_features={self.num_features}, got {int(x.size(3))}")
        if mask is not None and tuple(mask.shape) != (int(x.size(0)), int(x.size(2))):
            raise ValueError(f"Expected mask shape {(int(x.size(0)), int(x.size(2)))}, got {tuple(mask.shape)}")

    def _check_panel_shapes(
        self,
        features: torch.Tensor,
        date_indices: torch.Tensor,
        mask: torch.Tensor | None,
        symbol_indices: torch.Tensor | None = None,
    ) -> None:
        if features.dim() != 3:
            raise ValueError(f"Expected features shape [T,S,F], got ndim={features.dim()}")
        if date_indices.dim() != 1:
            raise ValueError(f"Expected date_indices shape [B], got ndim={date_indices.dim()}")
        if (not self.allow_dynamic_symbols) and symbol_indices is None and int(features.size(1)) != self.num_symbols:
            raise ValueError(f"Expected num_symbols={self.num_symbols}, got {int(features.size(1))}")
        self._check_symbol_indices(symbol_indices, int(features.size(1)))
        if int(features.size(2)) != self.num_features:
            raise ValueError(f"Expected num_features={self.num_features}, got {int(features.size(2))}")
        if mask is not None and tuple(mask.shape) != (int(date_indices.numel()), int(features.size(1))):
            raise ValueError(
                f"Expected mask shape {(int(date_indices.numel()), int(features.size(1)))}, got {tuple(mask.shape)}"
            )
        if int(date_indices.numel()) == 0:
            return
        idx_cpu = date_indices.detach().to(device="cpu", dtype=torch.long)
        min_idx = int(idx_cpu.min().item())
        max_idx = int(idx_cpu.max().item())
        if min_idx < self.lookback - 1:
            raise ValueError(
                f"date_indices must be >= lookback - 1 ({self.lookback - 1}), got min={min_idx}"
            )
        if max_idx >= int(features.size(0)):
            raise ValueError(f"date_indices must be < T ({int(features.size(0))}), got max={max_idx}")

    def _check_panel_slab_shapes(
        self,
        feature_slab: torch.Tensor,
        mask: torch.Tensor | None,
        symbol_indices: torch.Tensor | None = None,
    ) -> None:
        if feature_slab.dim() != 3:
            raise ValueError(f"Expected feature_slab shape [U,S,F], got ndim={feature_slab.dim()}")
        if int(feature_slab.size(0)) < self.lookback:
            raise ValueError(
                f"Expected feature_slab rows >= lookback={self.lookback}, got {int(feature_slab.size(0))}"
            )
        if (not self.allow_dynamic_symbols) and symbol_indices is None and int(feature_slab.size(1)) != self.num_symbols:
            raise ValueError(f"Expected num_symbols={self.num_symbols}, got {int(feature_slab.size(1))}")
        self._check_symbol_indices(symbol_indices, int(feature_slab.size(1)))
        if int(feature_slab.size(2)) != self.num_features:
            raise ValueError(f"Expected num_features={self.num_features}, got {int(feature_slab.size(2))}")
        batch_rows = int(feature_slab.size(0)) - self.lookback + 1
        if mask is not None and tuple(mask.shape) != (batch_rows, int(feature_slab.size(1))):
            raise ValueError(f"Expected mask shape {(batch_rows, int(feature_slab.size(1)))}, got {tuple(mask.shape)}")

    def _check_batched_panel_slab_shapes(
        self,
        feature_slabs: torch.Tensor,
        mask: torch.Tensor | None,
        symbol_indices: torch.Tensor | None = None,
    ) -> None:
        if feature_slabs.dim() != 4:
            raise ValueError(
                "Expected feature_slabs shape [D,U,S,F], "
                f"got ndim={feature_slabs.dim()}"
            )
        if int(feature_slabs.size(1)) < self.lookback:
            raise ValueError(
                f"Expected slab rows >= lookback={self.lookback}, "
                f"got {int(feature_slabs.size(1))}"
            )
        if (
            not self.allow_dynamic_symbols
            and symbol_indices is None
            and int(feature_slabs.size(2)) != self.num_symbols
        ):
            raise ValueError(
                f"Expected num_symbols={self.num_symbols}, "
                f"got {int(feature_slabs.size(2))}"
            )
        self._check_symbol_indices(symbol_indices, int(feature_slabs.size(2)))
        if int(feature_slabs.size(3)) != self.num_features:
            raise ValueError(
                f"Expected num_features={self.num_features}, "
                f"got {int(feature_slabs.size(3))}"
            )
        decision_rows = int(feature_slabs.size(1)) - self.lookback + 1
        expected_mask = (
            int(feature_slabs.size(0)),
            decision_rows,
            int(feature_slabs.size(2)),
        )
        if mask is not None and tuple(mask.shape) != expected_mask:
            raise ValueError(
                f"Expected batched slab mask shape {expected_mask}, "
                f"got {tuple(mask.shape)}"
            )

    def configure_attention_capture(
        self,
        enabled: bool,
        *,
        max_rows: int = 4,
        max_elements: int = 2_000_000,
    ) -> None:
        """Opt-in attention capture for explainability without changing normal training."""
        for name, module in self.named_modules():
            if isinstance(module, FlashSDPAAttention):
                module.capture_attention = bool(enabled)
                module.capture_name = str(name)
                module.capture_max_rows = max(1, int(max_rows))
                module.capture_max_elements = max(1, int(max_elements))
                module.captured_attention = None
                module.captured_attention_shape = None

    def pop_attention_capture(self) -> list[dict[str, object]]:
        captures: list[dict[str, object]] = []
        for name, module in self.named_modules():
            if isinstance(module, FlashSDPAAttention) and module.captured_attention is not None:
                captures.append(
                    {
                        "name": module.capture_name or name,
                        "attention": module.captured_attention,
                        "shape": module.captured_attention_shape,
                    }
                )
                module.captured_attention = None
                module.captured_attention_shape = None
        return captures

    def _run_block(
        self,
        block: TransformerPortfolioBlock,
        *args,
        checkpoint_blocks_override: bool | None = None,
    ) -> torch.Tensor:
        checkpoint_blocks = (
            bool(self.minute_checkpoint_blocks)
            if checkpoint_blocks_override is None
            else bool(checkpoint_blocks_override)
        )
        if checkpoint_blocks and self.training and torch.is_grad_enabled():
            return activation_checkpoint(block, *args, use_reentrant=False)
        return block(*args)

    def _temporal_rope_positions(self, steps: int, device: torch.device) -> torch.Tensor | None:
        if not self.rope_temporal:
            return None
        if steps <= int(self.temporal_rope_positions.numel()):
            return self.temporal_rope_positions[:steps].to(device=device)
        return torch.arange(steps, device=device, dtype=torch.float32)

    @staticmethod
    def _prefixed_aux(prefix: str, values: dict[str, torch.Tensor]) -> dict[str, torch.Tensor]:
        return {f"{prefix}_{name}": value for name, value in values.items()}

    def _symbol_position(self, n_symbols: int, symbol_indices: torch.Tensor | None = None) -> torch.Tensor:
        if symbol_indices is not None:
            indices = symbol_indices.to(device=self.symbol_position.device, dtype=torch.long)
            capacity = int(self.symbol_position.size(2))
            valid = indices.ge(0) & indices.lt(capacity)
            safe_indices = indices.clamp(0, capacity - 1)
            positions = self.symbol_position.index_select(2, safe_indices)
            return positions * valid.view(1, 1, -1, 1).to(dtype=positions.dtype)
        if n_symbols <= int(self.symbol_position.size(2)):
            return self.symbol_position[:, :, :n_symbols, :]
        # ``cat([parameter, zeros])`` returns the correct forward value, but its
        # backward slices the larger runtime-universe gradient.  That gives the
        # fixed-capacity parameter a leading stride based on ``n_symbols`` and
        # violates DDP's gradient-layout contract whenever the runtime universe
        # exceeds ``symbol_position_capacity``.  Indexed copy has the same
        # value/checkpoint ABI and produces a gradient whose strides exactly
        # match the parameter and its DDP bucket view.
        expanded = self.symbol_position.new_zeros(
            1,
            1,
            n_symbols,
            self.d_model,
        )
        return expanded.index_copy(
            2,
            self.symbol_position_prefix_indices,
            self.symbol_position,
        )

    def _project_features(self, x: torch.Tensor) -> torch.Tensor:
        model_device = self.feature_proj.weight.device
        if not self.sanitize_inputs and not self.categorical_feature_indices:
            return self.feature_proj(x.to(device=model_device))
        clean_fp32 = x.to(device=model_device, dtype=torch.float32)
        if self.sanitize_inputs:
            clean_fp32 = torch.nan_to_num(
                clean_fp32,
                nan=0.0,
                posinf=0.0,
                neginf=0.0,
            )
        clean = clean_fp32.to(dtype=self.feature_proj.weight.dtype)
        if not self.categorical_feature_indices:
            return self.feature_proj(clean)

        cat_idx = self.categorical_feature_index_tensor
        cat_values = clean_fp32.index_select(-1, cat_idx)
        continuous = clean.clone()
        continuous.index_fill_(-1, cat_idx, 0.0)
        projected = self.feature_proj(continuous)

        cat_ids = torch.round(cat_values).to(dtype=torch.long).clamp_(0, self.categorical_embedding_cardinality)
        cat_parts = [
            embedding(cat_ids[..., idx])
            for idx, embedding in enumerate(self.categorical_embeddings)
        ]
        cat_embedding = torch.cat(cat_parts, dim=-1)
        if self.categorical_proj is None:
            return projected
        return projected + self.categorical_proj(cat_embedding).to(dtype=projected.dtype)

    def _embed_inputs(self, x: torch.Tensor, symbol_indices: torch.Tensor | None = None) -> torch.Tensor:
        h = self._project_features(x)
        if self.use_time_pos:
            time_position = self.time_position[:, : int(x.size(1)), :, :]
            if self.amp_native_position_add:
                time_position = time_position.to(dtype=h.dtype)
            h = h + time_position
        if self.use_symbol_pos:
            symbol_position = self._symbol_position(int(x.size(2)), symbol_indices)
            if self.amp_native_position_add:
                symbol_position = symbol_position.to(dtype=h.dtype)
            h = h + symbol_position
        return self.input_dropout(h)

    def project_features_for_explainability(self, x: torch.Tensor) -> torch.Tensor:
        """Project features once for exact counterfactual embedding reuse.

        Explainability evaluates thousands of inputs that differ in only one
        feature/time cell.  Exposing the canonical projector lets that path
        recompute only the changed slice while preserving categorical embedding
        and input-sanitization semantics.
        """
        return self._project_features(x)

    def supports_embedded_explainability_reuse(self) -> bool:
        """Whether projected embeddings contain every active model input path."""

        return not (
            self.temporal_basis_families
            and self.temporal_basis_input in {"raw_features", "input_features"}
        )

    def embed_projected_for_explainability(
        self,
        projected: torch.Tensor,
        symbol_indices: torch.Tensor | None = None,
    ) -> torch.Tensor:
        """Add the canonical position/dropout layers to preprojected inputs."""
        if projected.ndim != 4 or int(projected.size(-1)) != self.d_model:
            raise ValueError("projected explainability inputs must have shape [B,L,S,d_model]")
        if self.training:
            raise RuntimeError("embedded explainability reuse requires model.eval() for deterministic dropout")
        return self._add_window_positions(projected, int(projected.size(2)), symbol_indices)

    def forward_from_embedded_explainability(
        self,
        embedded: torch.Tensor,
        mask: torch.Tensor | None = None,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        return_scores: bool = False,
    ):
        """Run the unchanged Transformer/head from canonical input embeddings."""
        if embedded.ndim != 4 or int(embedded.size(-1)) != self.d_model:
            raise ValueError("embedded explainability inputs must have shape [B,L,S,d_model]")
        if mask is None:
            mask_bool = torch.ones(
                embedded.size(0), embedded.size(2), dtype=torch.bool, device=embedded.device
            )
        else:
            mask_bool = mask.to(device=embedded.device, dtype=torch.bool)
        if tuple(mask_bool.shape) != (int(embedded.size(0)), int(embedded.size(2))):
            raise ValueError("embedded explainability mask must have shape [B,S]")
        return self._forward_embedded(
            embedded,
            mask_bool,
            temperature=temperature,
            return_aux=return_aux,
            return_scores=return_scores,
        )

    def _require_compact_explainability_mode(self) -> None:
        if self.attention_mode in {"full", "axial"}:
            raise RuntimeError(
                "temporal stock-embedding reuse is only supported for compact "
                "attention modes: latent, latent_only, market_token, and temporal_only; "
                f"got attention_mode={self.attention_mode!r}"
            )

    def temporal_stock_embeddings_for_explainability(
        self,
        embedded: torch.Tensor,
        mask: torch.Tensor | None = None,
    ) -> torch.Tensor:
        """Run the separable temporal stage once and return ``[B,S,D]`` stocks.

        Compact attention modes first encode every stock independently over
        time and only then run their latent/market cross-stock bottleneck.  A
        source-counterfactual therefore needs to recompute the temporal encoder
        for the changed stock only; all unchanged stock embeddings can be
        reused exactly.
        """
        self._require_compact_explainability_mode()
        if (
            self.temporal_basis_families
            and self.temporal_basis_input in {"raw_features", "input_features"}
        ):
            raise RuntimeError(
                "embedded-only explainability reuse is unavailable when "
                f"temporal_basis_input={self.temporal_basis_input!r}; use the "
                "ordinary raw-input model forward so every basis feature remains exact"
            )
        if embedded.ndim != 4 or int(embedded.size(-1)) != self.d_model:
            raise ValueError("embedded explainability inputs must have shape [B,L,S,d_model]")
        if self.training:
            raise RuntimeError("temporal explainability reuse requires model.eval()")
        if mask is None:
            mask_bool = torch.ones(
                embedded.size(0), embedded.size(2), dtype=torch.bool, device=embedded.device
            )
        else:
            mask_bool = mask.to(device=embedded.device, dtype=torch.bool)
        if tuple(mask_bool.shape) != (int(embedded.size(0)), int(embedded.size(2))):
            raise ValueError("embedded explainability mask must have shape [B,S]")
        safe_mask = _safe_attention_mask(mask_bool)
        temporal = self._apply_temporal_blocks(embedded, keep_all_steps=False)
        pooled = self._pool_temporal(temporal, safe_mask)
        pooled, _ = self._apply_temporal_basis(
            pooled,
            embedded,
            safe_mask,
            collect_aux=False,
        )
        return pooled

    def temporal_basis_decomposition_for_explainability(
        self,
        x: torch.Tensor,
        mask: torch.Tensor | None = None,
        symbol_indices: torch.Tensor | None = None,
    ) -> dict[str, object]:
        """Expose the exact raw-feature basis fusion paths for interventions.

        Only compact modes are eligible because their cross-stock stage starts
        after the additive temporal-basis fusion.  This lets explainability
        remove one family and rerun the unchanged market-token/latent/head
        stack, while the production ``forward`` signature remains untouched.
        """

        self._require_compact_explainability_mode()
        if not self._raw_temporal_basis_enabled():
            raise RuntimeError(
                "Raw temporal-basis decomposition requires "
                "temporal_basis_input='raw_features'."
            )
        if self.training:
            raise RuntimeError("temporal-basis explainability requires model.eval()")
        self._check_shapes(x, mask, symbol_indices)
        if mask is None:
            mask_bool = torch.ones(
                x.size(0), x.size(2), dtype=torch.bool, device=x.device
            )
        else:
            mask_bool = mask.to(device=x.device, dtype=torch.bool)
        safe_mask = _safe_attention_mask(mask_bool)
        embedded = self._embed_inputs(x, symbol_indices)
        temporal = self._apply_temporal_blocks(embedded, keep_all_steps=False)
        z_base = self._pool_temporal(temporal, safe_mask)
        raw_source = self._prepare_raw_temporal_basis_source(x)
        if raw_source is None or self.temporal_basis_feature_encoder is None:
            raise RuntimeError("Raw temporal-basis source was not prepared")
        decomposition = self.temporal_basis_feature_encoder.explainability_decomposition(
            raw_source,
            z_base,
            safe_mask,
            source_is_prepared=True,
        )
        decomposition["safe_mask"] = safe_mask
        return decomposition

    def forward_from_stock_embeddings_explainability(
        self,
        stock_embeddings: torch.Tensor,
        mask: torch.Tensor | None = None,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        return_scores: bool = False,
    ):
        """Run the compact cross-stock bottleneck/head from cached ``[B,S,D]`` inputs."""
        self._require_compact_explainability_mode()
        if stock_embeddings.ndim != 3 or int(stock_embeddings.size(-1)) != self.d_model:
            raise ValueError("stock explainability embeddings must have shape [B,S,d_model]")
        if self.training:
            raise RuntimeError("stock-embedding explainability reuse requires model.eval()")
        if mask is None:
            mask_bool = torch.ones(
                stock_embeddings.size(0),
                stock_embeddings.size(1),
                dtype=torch.bool,
                device=stock_embeddings.device,
            )
        else:
            mask_bool = mask.to(device=stock_embeddings.device, dtype=torch.bool)
        if tuple(mask_bool.shape) != (
            int(stock_embeddings.size(0)),
            int(stock_embeddings.size(1)),
        ):
            raise ValueError("stock explainability mask must have shape [B,S]")
        return self._forward_stock_embeddings(
            stock_embeddings,
            mask_bool,
            temperature=temperature,
            return_aux=return_aux,
            return_scores=return_scores,
        )

    def forward_from_embedded_explainability_compiled(
        self,
        embedded: torch.Tensor,
        mask: torch.Tensor,
    ):
        """Lazily compile the fixed-shape no-aux counterfactual hotpath."""
        compiled = self.__dict__.get("_compiled_explainability_forward")
        if compiled is None:
            def forward_fn(h: torch.Tensor, m: torch.Tensor):
                return self._forward_embedded(
                    h,
                    m.to(device=h.device, dtype=torch.bool),
                    return_aux=False,
                    return_scores=True,
                )

            compiled = torch.compile(
                forward_fn,
                dynamic=False,
                fullgraph=False,
                # Explainability keeps compiled outputs only long enough to
                # reduce them to CPU tables, but CUDA Graph Trees can still
                # retain a fresh private pool for each outer date chunk.  On
                # the full TW universe that grows by several GiB per chunk
                # and eventually OOMs even though the tensor shape is fixed.
                # Inductor kernels remain compiled with CUDA graphs disabled.
                options={"triton.cudagraphs": False},
            )
            # Avoid registering a self-referential OptimizedModule as a child.
            object.__setattr__(self, "_compiled_explainability_forward", compiled)
        return compiled(embedded, mask)

    def forward_from_stock_embeddings_explainability_compiled(
        self,
        stock_embeddings: torch.Tensor,
        mask: torch.Tensor,
    ):
        """Lazily compile the fixed-shape post-temporal counterfactual hotpath."""
        self._require_compact_explainability_mode()
        compiled = self.__dict__.get("_compiled_stock_explainability_forward")
        if compiled is None:
            def forward_fn(z: torch.Tensor, m: torch.Tensor):
                return self._forward_stock_embeddings(
                    z,
                    m.to(device=z.device, dtype=torch.bool),
                    return_aux=False,
                    return_scores=True,
                )

            compiled = torch.compile(
                forward_fn,
                dynamic=False,
                fullgraph=False,
                options={"triton.cudagraphs": False},
            )
            # Avoid registering a self-referential OptimizedModule as a child.
            object.__setattr__(self, "_compiled_stock_explainability_forward", compiled)
        return compiled(stock_embeddings, mask)

    def forward_explainability_compiled(
        self,
        x: torch.Tensor,
        mask: torch.Tensor,
    ):
        """Compile the fixed-shape raw-input counterfactual forward.

        Raw-feature temporal bases cannot reuse a cached embedded window:
        perturbing one raw feature changes both the CandleEncoder projection
        and the temporal-basis fusion path.  This method preserves that full
        dependency while avoiding thousands of eager Python-dispatched model
        forwards during feature-by-lag intervention.
        """

        compiled = self.__dict__.get("_compiled_raw_explainability_forward")
        if compiled is None:
            # J-Lens temporarily registers forward hooks on the live model for
            # every date chunk.  Dynamo guards on hook registries, so compiling
            # the live module would invalidate/recompile this hot path after
            # each J-Lens pass and eventually fall back to eager execution.
            # A checkpoint-identical eval snapshot isolates the counterfactual
            # graph while leaving all reported interventions semantically
            # unchanged.
            frozen_model = deepcopy(self)
            frozen_model.eval()
            frozen_model.requires_grad_(False)
            object.__setattr__(self, "_raw_explainability_model", frozen_model)

            def forward_fn(raw_x: torch.Tensor, raw_mask: torch.Tensor):
                return frozen_model.forward(
                    raw_x,
                    raw_mask.to(device=raw_x.device, dtype=torch.bool),
                    return_aux=False,
                    return_scores=True,
                )

            compiled = torch.compile(
                forward_fn,
                dynamic=False,
                fullgraph=False,
                options={"triton.cudagraphs": False},
            )
            # Avoid registering a self-referential OptimizedModule as a child.
            object.__setattr__(self, "_compiled_raw_explainability_forward", compiled)
        return compiled(x, mask)

    def _add_window_positions(
        self,
        h: torch.Tensor,
        n_symbols: int,
        symbol_indices: torch.Tensor | None = None,
    ) -> torch.Tensor:
        if self.use_time_pos:
            time_position = self.time_position[:, : self.lookback, :, :]
            if self.amp_native_position_add:
                time_position = time_position.to(dtype=h.dtype)
            h = h + time_position
        if self.use_symbol_pos:
            symbol_position = self._symbol_position(int(n_symbols), symbol_indices)
            if self.amp_native_position_add:
                symbol_position = symbol_position.to(dtype=h.dtype)
            h = h + symbol_position
        return self.input_dropout(h)

    def _project_panel_rows(self, features: torch.Tensor, row_indices: torch.Tensor) -> torch.Tensor:
        row_indices = row_indices.to(device=features.device, dtype=torch.long)
        selected = features.index_select(0, row_indices)
        return self._project_features(selected)

    def _embed_windowed_from_panel_slab(
        self,
        feature_slab: torch.Tensor,
        symbol_indices: torch.Tensor | None = None,
    ) -> torch.Tensor:
        projected = self._project_features(feature_slab)
        h = projected.unfold(0, self.lookback, 1).permute(0, 3, 1, 2).contiguous()
        return self._add_window_positions(h, int(feature_slab.size(1)), symbol_indices)

    def _embed_windowed_from_batched_panel_slabs(
        self,
        feature_slabs: torch.Tensor,
        symbol_indices: torch.Tensor | None = None,
    ) -> torch.Tensor:
        """Project overlapping windows once per unique row and independent slab.

        ``D`` is an independence axis (for example, separate trading days), not
        a time axis.  The returned batch is flattened in ``[D,C]`` order while
        every window retains the canonical ``[L,S,F]`` chronology.
        """
        projected = self._project_features(feature_slabs)
        windows = projected.unfold(1, self.lookback, 1)
        # unfold appends the rolling dimension: [D,C,S,H,L] -> [D,C,L,S,H].
        h = windows.permute(0, 1, 4, 2, 3).contiguous()
        days, decision_rows, lookback, symbols, width = h.shape
        h = h.reshape(days * decision_rows, lookback, symbols, width)
        return self._add_window_positions(h, int(feature_slabs.size(2)), symbol_indices)

    def _embed_windowed_from_panel(
        self,
        features: torch.Tensor,
        date_indices: torch.Tensor,
        symbol_indices: torch.Tensor | None = None,
    ) -> torch.Tensor:
        date_indices_source = date_indices.to(device=features.device, dtype=torch.long)
        batch_rows = int(date_indices_source.numel())
        if batch_rows <= 0:
            h = self.time_position.new_empty(
                (0, self.lookback, int(features.size(1)), self.d_model)
            )
        else:
            is_contiguous = True
            if batch_rows > 1:
                diffs = date_indices_source[1:] - date_indices_source[:-1]
                is_contiguous = bool(torch.all(diffs == 1).detach().cpu().item())

            if is_contiguous:
                start = int(date_indices_source[0].detach().cpu().item()) - self.lookback + 1
                end = int(date_indices_source[-1].detach().cpu().item()) + 1
                return self._embed_windowed_from_panel_slab(
                    features.narrow(0, start, end - start),
                    symbol_indices,
                )
            else:
                offsets = torch.arange(
                    self.lookback - 1,
                    -1,
                    -1,
                    device=features.device,
                    dtype=torch.long,
                )
                window_idx = date_indices_source[:, None] - offsets[None, :]
                unique_idx, inverse = torch.unique(window_idx.reshape(-1), sorted=True, return_inverse=True)
                projected = self._project_panel_rows(features, unique_idx)
                h = projected.index_select(0, inverse.to(device=projected.device, dtype=torch.long))
                h = h.reshape(batch_rows, self.lookback, int(features.size(1)), self.d_model).contiguous()

        return self._add_window_positions(h, int(features.size(1)), symbol_indices)

    def _raw_temporal_basis_enabled(self) -> bool:
        return bool(
            self.temporal_basis_feature_encoder is not None
            and self.temporal_basis_input == "raw_features"
        )

    def _prepare_raw_temporal_basis_source(
        self,
        source: torch.Tensor,
    ) -> torch.Tensor | None:
        if not self._raw_temporal_basis_enabled():
            return None
        encoder = self.temporal_basis_feature_encoder
        if encoder is None:
            raise RuntimeError("raw temporal basis encoder is unexpectedly missing")
        return encoder.prepare_source(source)

    def _raw_temporal_basis_windows_from_panel_slab(
        self,
        feature_slab: torch.Tensor,
    ) -> torch.Tensor | None:
        prepared = self._prepare_raw_temporal_basis_source(feature_slab)
        if prepared is None:
            return None
        # Move/sanitize the unique slab first, then create a rolling view.  Doing
        # this in the opposite order would materialize B*L repeated raw rows.
        return prepared.unfold(0, self.lookback, 1).permute(0, 3, 1, 2)

    def _raw_temporal_basis_windows_from_batched_panel_slabs(
        self,
        feature_slabs: torch.Tensor,
    ) -> torch.Tensor | None:
        prepared = self._prepare_raw_temporal_basis_source(feature_slabs)
        if prepared is None:
            return None
        windows = prepared.unfold(1, self.lookback, 1).permute(0, 1, 4, 2, 3)
        days, decision_rows, lookback, symbols, features = windows.shape
        return windows.reshape(
            days * decision_rows,
            lookback,
            symbols,
            features,
        )

    def _raw_temporal_basis_windows_from_panel(
        self,
        features: torch.Tensor,
        date_indices: torch.Tensor,
    ) -> torch.Tensor | None:
        if not self._raw_temporal_basis_enabled():
            return None
        date_indices_source = date_indices.to(
            device=features.device,
            dtype=torch.long,
        )
        batch_rows = int(date_indices_source.numel())
        if batch_rows <= 0:
            encoder = self.temporal_basis_feature_encoder
            if encoder is None:
                raise RuntimeError("raw temporal basis encoder is unexpectedly missing")
            return encoder.feature_projection.weight.new_empty(
                (0, self.lookback, int(features.size(1)), self.num_features)
            )

        is_contiguous = True
        if batch_rows > 1:
            diffs = date_indices_source[1:] - date_indices_source[:-1]
            is_contiguous = bool(torch.all(diffs == 1).detach().cpu().item())
        if is_contiguous:
            start = (
                int(date_indices_source[0].detach().cpu().item())
                - self.lookback
                + 1
            )
            end = int(date_indices_source[-1].detach().cpu().item()) + 1
            return self._raw_temporal_basis_windows_from_panel_slab(
                features.narrow(0, start, end - start)
            )

        offsets = torch.arange(
            self.lookback - 1,
            -1,
            -1,
            device=features.device,
            dtype=torch.long,
        )
        window_idx = date_indices_source[:, None] - offsets[None, :]
        unique_idx, inverse = torch.unique(
            window_idx.reshape(-1),
            sorted=True,
            return_inverse=True,
        )
        selected = features.index_select(0, unique_idx)
        prepared = self._prepare_raw_temporal_basis_source(selected)
        if prepared is None:
            return None
        gathered = prepared.index_select(
            0,
            inverse.to(device=prepared.device, dtype=torch.long),
        )
        return gathered.reshape(
            batch_rows,
            self.lookback,
            int(features.size(1)),
            self.num_features,
        )

    def _apply_temporal_blocks(self, h: torch.Tensor, *, keep_all_steps: bool = False) -> torch.Tensor:
        bsz, steps, n_symbols, dim = h.shape
        seq = h.permute(0, 2, 1, 3).contiguous().reshape(bsz * n_symbols, steps, dim)
        rope_positions = self._temporal_rope_positions(steps, h.device)
        if (
            self.temporal_query_mode == "last_only"
            and self.temporal_pooling == "last"
            and not bool(keep_all_steps)
            and len(self.temporal_blocks) > 0
            and steps > 1
        ):
            last_query = seq[:, -1:, :]
            last_pos = None if rope_positions is None else rope_positions[-1:]
            for block in self.temporal_blocks:
                last_query = self._run_block(
                    block,
                    last_query,
                    seq,
                    None,
                    rope_positions,
                    last_pos,
                    rope_positions,
                    self.temporal_self_attention_fast_path,
                )
            return last_query.reshape(bsz, n_symbols, 1, dim).permute(0, 2, 1, 3).contiguous()
        use_last_query_fast_path = (
            self.temporal_pooling == "last"
            and not bool(keep_all_steps)
            and len(self.temporal_blocks) > 0
            and steps > 1
        )
        blocks = list(self.temporal_blocks)
        full_blocks = blocks[:-1] if use_last_query_fast_path else blocks
        for block in full_blocks:
            seq = self._run_block(block, seq, None, None, rope_positions)
        if use_last_query_fast_path:
            last_query = seq[:, -1:, :]
            last_pos = None if rope_positions is None else rope_positions[-1:]
            seq = self._run_block(
                blocks[-1],
                last_query,
                seq,
                None,
                rope_positions,
                last_pos,
                rope_positions,
                self.temporal_self_attention_fast_path,
            )
            steps = 1
        return seq.reshape(bsz, n_symbols, steps, dim).permute(0, 2, 1, 3).contiguous()

    def _apply_cross_blocks(self, h: torch.Tensor, safe_mask: torch.Tensor) -> torch.Tensor:
        bsz, steps, n_symbols, dim = h.shape
        seq = h.reshape(bsz * steps, n_symbols, dim)
        key_mask = safe_mask[:, None, :].expand(bsz, steps, n_symbols).reshape(bsz * steps, n_symbols)
        for block in self.cross_blocks:
            seq = self._run_block(block, seq, None, key_mask)
        return seq.reshape(bsz, steps, n_symbols, dim)

    def _pool_temporal(self, h: torch.Tensor, mask_bool: torch.Tensor) -> torch.Tensor:
        if self.temporal_pooling == "last":
            pooled = h[:, -1, :, :]
        elif self.temporal_pooling == "mean":
            pooled = h.mean(dim=1)
        else:
            if self.temporal_pool_score is None:
                raise RuntimeError("temporal_pool_score is unexpectedly None")
            scores = self.temporal_pool_score(h).squeeze(-1).transpose(1, 2)
            weights = torch.softmax(scores, dim=-1)
            pooled = (h.permute(0, 2, 1, 3) * weights.unsqueeze(-1)).sum(dim=2)
        return self.output_norm(pooled).masked_fill(~mask_bool.unsqueeze(-1), 0.0)

    def _apply_temporal_basis(
        self,
        z_base: torch.Tensor,
        temporal_source: torch.Tensor,
        safe_mask: torch.Tensor,
        *,
        collect_aux: bool,
        source_is_prepared: bool = False,
        materialize_aux: bool = True,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        if self.temporal_basis_feature_encoder is None:
            return z_base, {}
        return self.temporal_basis_feature_encoder(
            temporal_source,
            z_base,
            safe_mask,
            collect_aux=collect_aux,
            source_is_prepared=source_is_prepared,
            materialize_aux=materialize_aux,
        )

    def _temporal_basis_source(
        self,
        embedded_source: torch.Tensor,
        raw_source: torch.Tensor | None,
    ) -> torch.Tensor:
        if self.temporal_basis_feature_encoder is None:
            return embedded_source
        if self.temporal_basis_input == "embedded":
            return embedded_source
        if raw_source is None:
            raise RuntimeError(
                "temporal_basis_input='raw_features' requires the canonical "
                "raw [B,L,S,F] window"
            )
        return raw_source

    def _apply_stock_market_gate(
        self,
        z_base: torch.Tensor,
        z_market_context: torch.Tensor,
        safe_mask: torch.Tensor,
    ) -> tuple[torch.Tensor, torch.Tensor, torch.Tensor]:
        market_delta = z_market_context - z_base
        gate_logits = self.stock_market_gate(torch.cat([z_base, z_market_context], dim=-1))
        gate = torch.sigmoid(gate_logits)
        z_stock = self.stock_market_norm(z_base + gate * market_delta)
        z_stock = z_stock.masked_fill(~safe_mask.unsqueeze(-1), 0.0)
        return z_stock, gate.masked_fill(~safe_mask.unsqueeze(-1), 0.0), market_delta

    def _forward_full(
        self,
        h: torch.Tensor,
        safe_mask: torch.Tensor,
        *,
        collect_aux: bool,
        temporal_basis_source: torch.Tensor | None = None,
        materialize_basis_aux: bool = True,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        basis_source = self._temporal_basis_source(h, temporal_basis_source)
        bsz, steps, n_symbols, dim = h.shape
        token_count = steps * n_symbols
        if self.max_full_tokens > 0 and token_count > self.max_full_tokens:
            raise ValueError(
                f"attention_mode=full would create {token_count} tokens; "
                f"increase max_full_tokens={self.max_full_tokens} only if VRAM is sufficient"
            )
        tokens = h.reshape(bsz, token_count, dim)
        key_mask = safe_mask[:, None, :].expand(bsz, steps, n_symbols).reshape(bsz, token_count)
        for block in self.joint_blocks:
            tokens = self._run_block(block, tokens, None, key_mask)
        h_full = tokens.reshape(bsz, steps, n_symbols, dim)
        aux = {"token_embedding": h_full} if collect_aux else {}
        z_base = self._pool_temporal(h_full, safe_mask)
        z_base, basis_aux = self._apply_temporal_basis(
            z_base,
            basis_source,
            safe_mask,
            collect_aux=collect_aux,
            source_is_prepared=(self.temporal_basis_input == "raw_features"),
            materialize_aux=materialize_basis_aux,
        )
        if collect_aux:
            aux.update(basis_aux)
        return z_base, aux

    def _forward_axial(
        self,
        h: torch.Tensor,
        safe_mask: torch.Tensor,
        *,
        collect_aux: bool,
        temporal_basis_source: torch.Tensor | None = None,
        materialize_basis_aux: bool = True,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        basis_source = self._temporal_basis_source(h, temporal_basis_source)
        h = self._apply_temporal_blocks(
            h,
            keep_all_steps=(collect_aux and self.temporal_query_mode != "last_only"),
        )
        h = self._apply_cross_blocks(h, safe_mask)
        aux = {"token_embedding": h} if collect_aux else {}
        z_base = self._pool_temporal(h, safe_mask)
        z_base, basis_aux = self._apply_temporal_basis(
            z_base,
            basis_source,
            safe_mask,
            collect_aux=collect_aux,
            source_is_prepared=(self.temporal_basis_input == "raw_features"),
            materialize_aux=materialize_basis_aux,
        )
        if collect_aux:
            aux.update(basis_aux)
        return z_base, aux

    def _forward_temporal_only(
        self,
        h: torch.Tensor,
        safe_mask: torch.Tensor,
        *,
        collect_aux: bool,
        temporal_basis_source: torch.Tensor | None = None,
        materialize_basis_aux: bool = True,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        basis_source = self._temporal_basis_source(h, temporal_basis_source)
        h = self._apply_temporal_blocks(
            h,
            keep_all_steps=(collect_aux and self.temporal_query_mode != "last_only"),
        )
        aux = {"token_embedding": h} if collect_aux else {}
        z_base = self._pool_temporal(h, safe_mask)
        z_base, basis_aux = self._apply_temporal_basis(
            z_base,
            basis_source,
            safe_mask,
            collect_aux=collect_aux,
            source_is_prepared=(self.temporal_basis_input == "raw_features"),
            materialize_aux=materialize_basis_aux,
        )
        if collect_aux:
            aux.update(basis_aux)
        return z_base, aux

    def _forward_latent_or_market(
        self,
        h: torch.Tensor,
        safe_mask: torch.Tensor,
        *,
        use_latent: bool,
        collect_aux: bool,
        use_market: bool = True,
        temporal_basis_source: torch.Tensor | None = None,
        materialize_basis_aux: bool = True,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        basis_source = self._temporal_basis_source(h, temporal_basis_source)
        h = self._apply_temporal_blocks(
            h,
            keep_all_steps=(collect_aux and self.temporal_query_mode != "last_only"),
        )
        z_base = self._pool_temporal(h, safe_mask)
        z_base, basis_aux = self._apply_temporal_basis(
            z_base,
            basis_source,
            safe_mask,
            collect_aux=collect_aux,
            source_is_prepared=(self.temporal_basis_input == "raw_features"),
            materialize_aux=materialize_basis_aux,
        )
        z_stock, aux = self._forward_latent_or_market_from_stock_embeddings(
            z_base,
            safe_mask,
            use_latent=use_latent,
            collect_aux=collect_aux,
            use_market=use_market,
            token_embedding=h,
        )
        if collect_aux:
            aux.update(basis_aux)
        return z_stock, aux

    def _forward_latent_or_market_from_stock_embeddings(
        self,
        z_base: torch.Tensor,
        safe_mask: torch.Tensor,
        *,
        use_latent: bool,
        collect_aux: bool,
        use_market: bool = True,
        token_embedding: torch.Tensor | None = None,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        bsz = int(z_base.size(0))
        aux: dict[str, torch.Tensor] = {}

        if use_latent:
            if self.latent_queries is None:
                raise RuntimeError("latent_queries are required for attention_mode=latent")
            if self.dynamic_latent_generator is not None:
                factor_tokens, dynamic_aux = self.dynamic_latent_generator(
                    self.latent_queries,
                    z_base,
                    safe_mask,
                    collect_aux=collect_aux,
                )
                if collect_aux:
                    aux.update(self._prefixed_aux("dynamic_latent", dynamic_aux))
            else:
                factor_tokens = self.latent_queries.expand(bsz, -1, -1)
            for block in self.latent_blocks:
                factor_tokens = self._run_block(block, factor_tokens, z_base, safe_mask)
            market_context = factor_tokens
            market_key_mask = None
            z_factor_context = z_base
            for block in self.stock_read_latent_blocks:
                z_factor_context = self._run_block(block, z_factor_context, factor_tokens, None)
            z_gate_base = z_factor_context
        else:
            factor_tokens = z_base.new_empty(bsz, 0, self.d_model)
            market_context = z_base
            market_key_mask = safe_mask
            z_factor_context = z_base
            z_gate_base = z_base

        if not use_market:
            if not use_latent:
                raise RuntimeError("latent/market forward requires at least one enabled bottleneck")
            z_stock = self.stock_market_norm(z_factor_context)
            z_stock = z_stock.masked_fill(~safe_mask.unsqueeze(-1), 0.0)
            if collect_aux:
                aux.update({
                    "stock_embedding": z_base,
                    "factor_tokens": factor_tokens,
                    "latent_factors": factor_tokens,
                    "z_factor_context": z_factor_context,
                })
                if token_embedding is not None:
                    aux["token_embedding"] = token_embedding
            return z_stock, aux

        if self.market_queries is None:
            raise RuntimeError("market_queries are required for latent/market_token attention")
        if self.dynamic_market_generator is not None:
            market_tokens, dynamic_aux = self.dynamic_market_generator(
                self.market_queries,
                z_base,
                safe_mask,
                collect_aux=collect_aux,
            )
            if collect_aux:
                aux.update(self._prefixed_aux("dynamic_market", dynamic_aux))
        else:
            market_tokens = self.market_queries.expand(bsz, -1, -1)
        for block in self.market_blocks:
            market_tokens = self._run_block(block, market_tokens, market_context, market_key_mask)

        z_market_context = z_base
        for block in self.stock_read_market_blocks:
            z_market_context = self._run_block(block, z_market_context, market_tokens, None)

        z_stock, stock_market_gate, z_market_delta = self._apply_stock_market_gate(
            z_gate_base,
            z_market_context,
            safe_mask,
        )
        if collect_aux:
            aux.update({
                "stock_embedding": z_base,
                "factor_tokens": factor_tokens,
                "latent_factors": factor_tokens,
                "market_tokens": market_tokens,
                "z_factor_context": z_factor_context,
                "z_market_context": z_market_context,
                "z_market_delta": z_market_delta,
                "stock_market_gate": stock_market_gate,
            })
            if token_embedding is not None:
                aux["token_embedding"] = token_embedding
        return z_stock, aux

    def _forward_market_token_fast(
        self,
        h: torch.Tensor,
        safe_mask: torch.Tensor,
        *,
        collect_aux: bool,
        temporal_basis_source: torch.Tensor | None = None,
        materialize_basis_aux: bool = True,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        basis_source = self._temporal_basis_source(h, temporal_basis_source)
        h = self._apply_temporal_blocks(
            h,
            keep_all_steps=(collect_aux and self.temporal_query_mode != "last_only"),
        )
        z_base = self._pool_temporal(h, safe_mask)
        z_base, basis_aux = self._apply_temporal_basis(
            z_base,
            basis_source,
            safe_mask,
            collect_aux=collect_aux,
            source_is_prepared=(self.temporal_basis_input == "raw_features"),
            materialize_aux=materialize_basis_aux,
        )
        z_stock, aux = self._forward_market_token_from_stock_embeddings(
            z_base,
            safe_mask,
            collect_aux=collect_aux,
            token_embedding=h,
        )
        if collect_aux:
            aux.update(basis_aux)
        return z_stock, aux

    def _forward_market_token_from_stock_embeddings(
        self,
        z_base: torch.Tensor,
        safe_mask: torch.Tensor,
        *,
        collect_aux: bool,
        token_embedding: torch.Tensor | None = None,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        bsz = int(z_base.size(0))
        aux: dict[str, torch.Tensor] = {}

        if self.market_queries is None:
            raise RuntimeError("market_queries are required for attention_mode=market_token")
        if self.dynamic_market_generator is not None:
            market_tokens, dynamic_aux = self.dynamic_market_generator(
                self.market_queries,
                z_base,
                safe_mask,
                collect_aux=collect_aux,
            )
            if collect_aux:
                aux.update(self._prefixed_aux("dynamic_market", dynamic_aux))
        else:
            market_tokens = self.market_queries.expand(bsz, -1, -1)

        for block in self.market_blocks:
            market_tokens = self._run_block(block, market_tokens, z_base, safe_mask)

        z_market_context = z_base
        for block in self.stock_read_market_blocks:
            z_market_context = self._run_block(block, z_market_context, market_tokens, None)

        z_stock, stock_market_gate, z_market_delta = self._apply_stock_market_gate(
            z_base,
            z_market_context,
            safe_mask,
        )
        if collect_aux:
            aux.update({
                "stock_embedding": z_base,
                "market_tokens": market_tokens,
                "z_market_context": z_market_context,
                "z_market_delta": z_market_delta,
                "stock_market_gate": stock_market_gate,
            })
            if token_embedding is not None:
                aux["token_embedding"] = token_embedding
        return z_stock, aux

    def _forward_stock_embeddings(
        self,
        stock_embeddings: torch.Tensor,
        mask_bool: torch.Tensor,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        return_scores: bool = False,
        portfolio_context: dict[str, torch.Tensor] | None = None,
        _risk_calibration_inputs_only: bool = False,
    ):
        if hasattr(self, "decision_control"):
            if _risk_calibration_inputs_only or return_scores:
                raise ValueError("state control supplies final decisions only")
            return self.decision_control(
                stock_embeddings, mask_bool, portfolio_context, temperature=temperature,
                return_aux=return_aux is True or (return_aux is None and self.return_aux and self.return_aux_details),
            )
        self._require_compact_explainability_mode()
        safe_mask = _safe_attention_mask(mask_bool)
        collect_aux = bool(
            return_aux is True
            or (return_aux is None and self.return_aux and self.return_aux_details)
        )
        if self.attention_mode == "latent":
            z_stock, aux = self._forward_latent_or_market_from_stock_embeddings(
                stock_embeddings,
                safe_mask,
                use_latent=True,
                use_market=True,
                collect_aux=collect_aux,
            )
        elif self.attention_mode == "latent_only":
            z_stock, aux = self._forward_latent_or_market_from_stock_embeddings(
                stock_embeddings,
                safe_mask,
                use_latent=True,
                use_market=False,
                collect_aux=collect_aux,
            )
        elif self.attention_mode == "market_token":
            z_stock, aux = self._forward_market_token_from_stock_embeddings(
                stock_embeddings,
                safe_mask,
                collect_aux=collect_aux,
            )
        else:
            z_stock = stock_embeddings.masked_fill(~safe_mask.unsqueeze(-1), 0.0)
            aux = {"stock_embedding": stock_embeddings} if collect_aux else {}
        return self._portfolio_outputs_from_stock_embeddings(
            z_stock,
            mask_bool,
            aux,
            temperature=temperature,
            return_aux=return_aux,
            return_scores=return_scores,
            portfolio_context=portfolio_context,
            _risk_calibration_inputs_only=_risk_calibration_inputs_only,
        )

    def _forward_embedded(
        self,
        h: torch.Tensor,
        mask_bool: torch.Tensor,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        return_scores: bool = False,
        temporal_basis_source: torch.Tensor | None = None,
        portfolio_context: dict[str, torch.Tensor] | None = None,
        materialize_basis_aux: bool = True,
    ):
        safe_mask = _safe_attention_mask(mask_bool)
        collect_aux = bool(return_aux is True or (return_aux is None and self.return_aux and self.return_aux_details))

        if self.attention_mode == "full":
            z_stock, aux = self._forward_full(
                h,
                safe_mask,
                collect_aux=collect_aux,
                temporal_basis_source=temporal_basis_source,
                materialize_basis_aux=materialize_basis_aux,
            )
        elif self.attention_mode == "axial":
            z_stock, aux = self._forward_axial(
                h,
                safe_mask,
                collect_aux=collect_aux,
                temporal_basis_source=temporal_basis_source,
                materialize_basis_aux=materialize_basis_aux,
            )
        elif self.attention_mode == "latent":
            z_stock, aux = self._forward_latent_or_market(
                h,
                safe_mask,
                use_latent=True,
                use_market=True,
                collect_aux=collect_aux,
                temporal_basis_source=temporal_basis_source,
                materialize_basis_aux=materialize_basis_aux,
            )
        elif self.attention_mode == "latent_only":
            z_stock, aux = self._forward_latent_or_market(
                h,
                safe_mask,
                use_latent=True,
                use_market=False,
                collect_aux=collect_aux,
                temporal_basis_source=temporal_basis_source,
                materialize_basis_aux=materialize_basis_aux,
            )
        elif self.attention_mode == "market_token":
            z_stock, aux = self._forward_market_token_fast(
                h,
                safe_mask,
                collect_aux=collect_aux,
                temporal_basis_source=temporal_basis_source,
                materialize_basis_aux=materialize_basis_aux,
            )
        else:
            z_stock, aux = self._forward_temporal_only(
                h,
                safe_mask,
                collect_aux=collect_aux,
                temporal_basis_source=temporal_basis_source,
                materialize_basis_aux=materialize_basis_aux,
            )

        return self._portfolio_outputs_from_stock_embeddings(
            z_stock,
            mask_bool,
            aux,
            temperature=temperature,
            return_aux=return_aux,
            return_scores=return_scores,
            portfolio_context=portfolio_context,
        )

    def _postprocess_flat_target_logits(
        self,
        target_logits: torch.Tensor,
        mask_bool: torch.Tensor,
        *,
        output_mode: str,
        portfolio_activation: str,
        return_parts: bool,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        """Apply the existing single-portfolio transform to ``[N,S]`` logits."""

        resolved_mode = normalize_portfolio_output_mode(output_mode)
        if self.portfolio_mode == "short_only" and resolved_mode not in {
            "cash_entmax15", "score_entmax_cash", "score_entmax_cash_v2",
        }:
            raise ValueError("short_only requires a score_entmax_cash family output")
        if resolved_mode == "logits":
            # This helper is the explicit logits -> executable-target boundary.
            # Callers that want raw logits do not call it.
            resolved_mode = "activation_l1"
        if resolved_mode in {"cash_l1", "learned_cash", "decoupled_entmax_cash", "decoupled_entmax_cash_v2"}:
            raise ValueError(
                f"{resolved_mode} requires the contextual cash token and is resolved "
                "inside model forward; raw stock logits alone are insufficient"
            )

        output_aux: dict[str, torch.Tensor] = {}
        long_only = self.portfolio_mode == "long_only"
        if resolved_mode in {
            "signed_softmax",
            "signed_sparsemax",
            "signed_entmax15",
        }:
            transform = {
                "signed_softmax": "softmax",
                "signed_sparsemax": "sparsemax",
                "signed_entmax15": "entmax15",
            }[resolved_mode]
            action_output = masked_signed_action_weights(
                target_logits,
                mask_bool,
                transform=transform,
                long_only=long_only,
                return_parts=return_parts,
            )
            if return_parts:
                weights, output_aux = action_output
            else:
                weights = action_output
        elif resolved_mode in {"cash_entmax15", "score_entmax_cash", "score_entmax_cash_v2"}:
            cash_output = masked_cash_entmax15_weights(
                target_logits,
                mask_bool,
                short_mask=(
                    torch.zeros_like(mask_bool) if long_only else mask_bool
                ),
                long_mask=(torch.zeros_like(mask_bool) if self.portfolio_mode == "short_only" else None),
                return_parts=return_parts,
                preserve_fp32_output=(resolved_mode != "cash_entmax15"),
                preserve_zero_score_gradient=(resolved_mode == "score_entmax_cash_v2"),
            )
            if return_parts:
                weights, output_aux = cash_output
            else:
                weights = cash_output
        elif resolved_mode in {
            "score_entmax_global_cash", "score_entmax_bounded_cash",
            "score_entmax_log_cash",
            "score_entmax_scale_separated_cash",
            "score_entmax_scale_separated_cash_v2",
        }:
            allocator = {
                "score_entmax_global_cash": masked_score_entmax_global_cash_weights,
                "score_entmax_bounded_cash": masked_score_entmax_bounded_cash_weights,
                "score_entmax_log_cash": masked_score_entmax_log_cash_weights,
                "score_entmax_scale_separated_cash": (
                    self._scale_separated_cash_weights
                ),
                "score_entmax_scale_separated_cash_v2": partial(
                    self._scale_separated_cash_weights, implicit_backward=True
                ),
            }[resolved_mode]
            cash_output = allocator(
                target_logits,
                mask_bool,
                short_mask=(
                    torch.zeros_like(mask_bool) if long_only else mask_bool
                ),
                return_parts=return_parts,
            )
            if return_parts:
                weights, output_aux = cash_output
            else:
                weights = cash_output
        elif resolved_mode == "score_entmax_log_cash":
            cash_output = masked_score_entmax_log_cash_weights(
                target_logits,
                mask_bool,
                short_mask=torch.zeros_like(mask_bool) if long_only else mask_bool,
                return_parts=return_parts,
            )
            if return_parts:
                weights, output_aux = cash_output
            else:
                weights = cash_output
        elif resolved_mode == "projection_l1":
            weights = masked_l1_projection_weights(
                target_logits,
                mask_bool,
                long_only=long_only,
                scale_by_active_count=self.projection_l1_scale_by_active_count,
            )
            if return_parts:
                output_aux = {
                    "projection_gross_exposure": weights.abs().sum(dim=1),
                    "implicit_cash_weight": (
                        1.0 - weights.abs().sum(dim=1)
                    ).clamp_min(0.0),
                }
        else:
            activation = (
                "identity"
                if resolved_mode == "l1"
                else normalize_portfolio_activation(portfolio_activation)
            )
            if long_only:
                weights = masked_softmax(
                    target_logits,
                    mask_bool,
                    activation=activation,
                )
            else:
                weights = dual_branch_softmax(
                    target_logits,
                    mask_bool,
                    activation=activation,
                )

        weights = weights.masked_fill(~mask_bool, 0.0)
        return weights, output_aux

    @staticmethod
    def _reshape_phase_aux(
        values: dict[str, torch.Tensor],
        *,
        batch_size: int,
        phases: int,
        symbols: int,
    ) -> dict[str, torch.Tensor]:
        reshaped: dict[str, torch.Tensor] = {}
        phase_rows = int(batch_size) * int(phases)
        for name, value in values.items():
            if int(value.size(0)) != phase_rows:
                reshaped[name] = value
            elif value.dim() == 1:
                reshaped[name] = value.reshape(batch_size, phases)
            elif value.dim() == 2 and int(value.size(1)) == int(symbols):
                reshaped[name] = value.reshape(batch_size, phases, symbols)
            else:
                reshaped[name] = value
        return reshaped

    def _scale_separated_cash_weights(self, logits, mask, **kwargs):
        return masked_score_entmax_scale_separated_cash_weights(
            logits, mask, dense_backward=self.entmax_dense_backward and self.training, **kwargs
        )

    def postprocess_action_logits(
        self,
        action_logits: torch.Tensor,
        mask: torch.Tensor | None = None,
        *,
        output_mode: str | None = None,
        portfolio_activation: str | None = None,
        return_parts: bool = False,
    ) -> torch.Tensor | tuple[torch.Tensor, dict[str, torch.Tensor]]:
        """Convert raw action logits into executable action-schema values.

        ``portfolio_output_mode="logits"`` deliberately leaves model forward
        outputs raw.  Canonical loss/execution code can call this method at the
        explicit post-processing boundary.  For ``tw_cash`` each phase owns a
        separate gross budget.  For ``tw_overnight`` the two entry phases share
        one budget across ``phase * symbol`` while channel 0 becomes an
        independent per-symbol due-exit fraction in ``[0, 1]``.
        """

        if self.num_action_channels == 1:
            if action_logits.dim() != 2:
                raise ValueError(
                    "single-target action_logits must have shape [B,S]"
                )
            batch_size, symbols = action_logits.shape
        else:
            if action_logits.dim() != 3:
                raise ValueError(
                    "multi-action action_logits must have shape [B,P,S]"
                )
            batch_size, phases, symbols = action_logits.shape
            if int(phases) != self.num_action_channels:
                raise ValueError(
                    f"expected P={self.num_action_channels} action channels, "
                    f"got {int(phases)}"
                )

        if mask is None:
            mask_bool = torch.ones(
                (int(batch_size), int(symbols)),
                device=action_logits.device,
                dtype=torch.bool,
            )
        else:
            expected = (int(batch_size), int(symbols))
            if tuple(mask.shape) != expected:
                raise ValueError(
                    f"expected action mask shape {expected}, got {tuple(mask.shape)}"
                )
            mask_bool = mask.to(device=action_logits.device, dtype=torch.bool)

        resolved_mode = normalize_portfolio_output_mode(
            self.portfolio_output_mode if output_mode is None else output_mode
        )
        resolved_activation = normalize_portfolio_activation(
            self.portfolio_activation
            if portfolio_activation is None
            else portfolio_activation
        )

        if self.num_action_channels == 1:
            weights, parts = self._postprocess_flat_target_logits(
                action_logits,
                mask_bool,
                output_mode=resolved_mode,
                portfolio_activation=resolved_activation,
                return_parts=return_parts,
            )
        elif self.execution_mode == "tw_cash":
            phase_mask = mask_bool[:, None, :].expand(
                int(batch_size),
                self.num_action_channels,
                int(symbols),
            )
            flat_weights, flat_parts = self._postprocess_flat_target_logits(
                action_logits.reshape(
                    int(batch_size) * self.num_action_channels,
                    int(symbols),
                ),
                phase_mask.reshape(
                    int(batch_size) * self.num_action_channels,
                    int(symbols),
                ),
                output_mode=resolved_mode,
                portfolio_activation=resolved_activation,
                return_parts=return_parts,
            )
            weights = flat_weights.reshape(
                int(batch_size),
                self.num_action_channels,
                int(symbols),
            )
            parts = self._reshape_phase_aux(
                flat_parts,
                batch_size=int(batch_size),
                phases=self.num_action_channels,
                symbols=int(symbols),
            )
        elif self.execution_mode == "tw_overnight" and self.overnight_fixed_close_to_open:
            # Only the close allocation is learned. The morning liquidation is
            # unconditional and cannot depend on this afternoon's observations.
            close_weights, parts = self._postprocess_flat_target_logits(
                action_logits[:, 2], mask_bool,
                output_mode=resolved_mode,
                portfolio_activation=resolved_activation,
                return_parts=return_parts,
            )
            weights = torch.stack((torch.ones_like(close_weights),
                                   torch.zeros_like(close_weights), close_weights), dim=1)
        elif self.execution_mode == "tw_overnight":
            due_exit_fraction = torch.sigmoid(action_logits[:, 0]).masked_fill(
                ~mask_bool,
                0.0,
            )
            raw_open_entry = action_logits[:, 1]
            raw_close_entry = action_logits[:, 2]
            # A strict one-session cohort cannot be long and short in the same
            # symbol at two entry events on the same date: netting those orders
            # would silently create a same-day round trip.  Parameterize one
            # signed daily direction plus a differentiable OPEN/CLOSE timing
            # split, then expose the resolved pair through the public P3 ABI.
            direction_logits = 0.5 * (raw_open_entry + raw_close_entry)
            close_entry_fraction = torch.sigmoid(
                raw_close_entry - raw_open_entry
            )
            entry_logits = torch.stack(
                (
                    direction_logits * (1.0 - close_entry_fraction),
                    direction_logits * close_entry_fraction,
                ),
                dim=1,
            )
            entry_mask = mask_bool[:, None, :].expand(
                int(batch_size),
                2,
                int(symbols),
            )
            flat_entry_weights, flat_parts = self._postprocess_flat_target_logits(
                entry_logits.reshape(int(batch_size), 2 * int(symbols)),
                entry_mask.reshape(int(batch_size), 2 * int(symbols)),
                output_mode=resolved_mode,
                portfolio_activation=resolved_activation,
                return_parts=return_parts,
            )
            entry_weights = flat_entry_weights.reshape(
                int(batch_size),
                2,
                int(symbols),
            )
            weights = torch.cat(
                [due_exit_fraction.unsqueeze(1), entry_weights],
                dim=1,
            )
            parts = {}
            if return_parts:
                parts = {
                    "due_exit_fraction": due_exit_fraction,
                    "entry_gross_exposure": entry_weights.abs().sum(dim=(1, 2)),
                    "close_entry_fraction": close_entry_fraction.masked_fill(
                        ~mask_bool,
                        0.0,
                    ),
                    "implicit_entry_cash_weight": (
                        1.0 - entry_weights.abs().sum(dim=(1, 2))
                    ).clamp_min(0.0),
                }
                for name, value in flat_parts.items():
                    entry_name = f"entry_{name}"
                    if value.dim() == 2 and int(value.size(1)) == 2 * int(symbols):
                        parts[entry_name] = value.reshape(
                            int(batch_size),
                            2,
                            int(symbols),
                        )
                    else:
                        parts[entry_name] = value
        else:
            raise AssertionError(
                f"unhandled multi-action execution mode {self.execution_mode!r}"
            )

        if return_parts:
            return weights, parts
        return weights

    def _multi_action_outputs_from_stock_embeddings(
        self,
        z_stock: torch.Tensor,
        mask_bool: torch.Tensor,
        aux: dict[str, torch.Tensor],
        *,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        return_scores: bool = False,
    ):
        z_stock = z_stock.masked_fill(~mask_bool.unsqueeze(-1), 0.0)
        scores = self.score_head(z_stock).movedim(-1, 1)
        scores = _sanitize_scores_to_dtype(scores)
        phase_mask = mask_bool[:, None, :].expand_as(scores)
        masked_scores = scores.masked_fill(
            ~phase_mask,
            finite_mask_fill_value(scores),
        )

        if temperature is None:
            temp = masked_scores.new_tensor(self.default_temperature)
        elif isinstance(temperature, torch.Tensor):
            temp = temperature.to(
                device=masked_scores.device,
                dtype=masked_scores.dtype,
            )
        else:
            temp = masked_scores.new_tensor(float(temperature))
        temp = torch.clamp(temp, min=0.05)

        centered_scores = scores
        if self.portfolio_mode == "long_short" and self.center_long_short_logits:
            first_entry_channel = 1 if self.execution_mode == "tw_overnight" else 0
            entry_scores = scores[:, first_entry_channel:]
            entry_mask = phase_mask[:, first_entry_channel:]
            batch_size, phases, symbols = entry_scores.shape
            flat_scores = entry_scores.reshape(
                int(batch_size) * int(phases),
                int(symbols),
            )
            flat_mask = entry_mask.reshape(
                int(batch_size) * int(phases),
                int(symbols),
            )
            centered_entries = (
                flat_scores
                - masked_cross_sectional_mean_finite(flat_scores, flat_mask)
            ).reshape(int(batch_size), int(phases), int(symbols))
            if first_entry_channel:
                centered_scores = torch.cat(
                    [scores[:, :first_entry_channel], centered_entries],
                    dim=1,
                )
            else:
                centered_scores = centered_entries

        action_logits = (centered_scores / temp).masked_fill(~phase_mask, 0.0)
        include_action_aux = bool(
            return_aux is True
            or (
                return_aux is None
                and self.return_aux
                and self.return_aux_details
            )
        )
        output_aux: dict[str, torch.Tensor] = {}
        if self.portfolio_output_mode == "logits":
            actions = action_logits
        else:
            processed = self.postprocess_action_logits(
                action_logits,
                mask_bool,
                output_mode=self.portfolio_output_mode,
                portfolio_activation=self.portfolio_activation,
                return_parts=include_action_aux,
            )
            if include_action_aux:
                actions, output_aux = processed
            else:
                actions = processed

        if return_scores:
            return actions, masked_scores
        if return_aux is True:
            aux = dict(aux)
            aux.update(
                {
                    "z_stock": z_stock,
                    "scores": masked_scores,
                    "score_logits": scores,
                    "rank_logits": scores,
                    "centered_score_logits": centered_scores,
                    "action_logits": action_logits,
                }
            )
            aux.update(output_aux)
            return actions, masked_scores, aux
        if return_aux is None and self.return_aux:
            output = {
                "weights": actions,
                "scores": masked_scores,
                "score_logits": scores,
                "rank_logits": scores,
                "centered_score_logits": centered_scores,
                "action_logits": action_logits,
            }
            if self.return_aux_details:
                aux = dict(aux)
                aux.update(output)
                aux.update(output_aux)
                output["aux"] = aux
                output.update(aux)
            return output
        return actions

    def _cash_asset_score_logit(
        self,
        z_stock: torch.Tensor,
        mask_bool: torch.Tensor,
    ) -> torch.Tensor:
        """Score one contextual cash token under the selected output contract."""

        if self.cash_asset_token is None or self.cash_asset_norm is None:
            raise RuntimeError(
                "cash asset score requested while cash-aware output is disabled"
            )
        mask_f = mask_bool.unsqueeze(-1).to(dtype=z_stock.dtype)
        valid_count = mask_f.sum(dim=1).clamp_min(1.0)
        market_context = (z_stock * mask_f).sum(dim=1) / valid_count
        cash_embedding = self.cash_asset_norm(
            market_context + self.cash_asset_token.to(dtype=market_context.dtype)
        )
        cash_head = (
            self.learned_cash_score_head
            if self.portfolio_output_mode in {"learned_cash", "decoupled_entmax_cash", "decoupled_entmax_cash_v2"}
            else self.score_head
        )
        if cash_head is None:
            raise AssertionError("learned-cash score head was not constructed")
        cash_score = cash_head(cash_embedding)
        if tuple(cash_score.shape) != (int(z_stock.size(0)), 1):
            raise RuntimeError("cash-aware score head must emit one cash score")
        return _sanitize_scores_to_dtype(cash_score.squeeze(-1))

    def _portfolio_risk_features(self, z_stock, mask_bool):
        with torch.autocast(z_stock.device.type, enabled=False):
            return (z_stock.new_ones((z_stock.size(0), 1), dtype=torch.float32)
                if self.portfolio_risk_calibration == "constant" else
                _masked_market_summary_parts(z_stock.float(), mask_bool).flatten(1))

    def _calibrate_portfolio_risk(self, weights, z_stock, mask_bool):
        return self._calibrate_portfolio_risk_from_features(
            weights, self._portfolio_risk_features(z_stock, mask_bool), mask_bool)

    def _calibrate_portfolio_risk_from_features(self, weights, features, mask_bool):
        # FP32 odds arithmetic keeps a small learned correction observable
        # under BF16 AMP. Existing exact execution/fees still receive weights.
        with torch.autocast(weights.device.type, enabled=False):
            delta = self.risk_calibration_head(features).clamp(-12.0, 12.0)
            base_gross = weights.float().abs().sum(dim=1, keepdim=True)
            gross = base_gross.clamp(0.0, 1.0)
            # sigmoid(logit(gross)+delta), expressed as a scale on the old
            # weights: exact identity at delta=0, stable at cash/full risk.
            scale = (gross + (1.0 - gross) * torch.exp(-delta)).reciprocal()
            calibrated = weights.float() * scale
            calibrated = calibrated.masked_fill(~mask_bool, 0.0)
        return calibrated, base_gross.squeeze(1), delta.squeeze(1)

    def _portfolio_outputs_from_stock_embeddings(
        self,
        z_stock: torch.Tensor,
        mask_bool: torch.Tensor,
        aux: dict[str, torch.Tensor],
        *,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        return_scores: bool = False,
        portfolio_context: dict[str, torch.Tensor] | None = None,
        _risk_calibration_inputs_only: bool = False,
    ):
        del portfolio_context
        if self.num_action_channels > 1:
            return self._multi_action_outputs_from_stock_embeddings(
                z_stock,
                mask_bool,
                aux,
                temperature=temperature,
                return_aux=return_aux,
                return_scores=return_scores,
            )

        if PROFILE_RANGES_ENABLED:
            with profile_range("model.portfolio.mask_z_stock"):
                z_stock = z_stock.masked_fill(~mask_bool.unsqueeze(-1), 0.0)
            with profile_range("model.portfolio.score_head"):
                scores = self.score_head(z_stock).squeeze(-1)
            with profile_range("model.portfolio.score_sanitize"):
                scores = _sanitize_scores_to_dtype(scores)
            with profile_range("model.portfolio.score_mask_fill"):
                masked_scores = scores.masked_fill(~mask_bool, finite_mask_fill_value(scores))
        else:
            z_stock = z_stock.masked_fill(~mask_bool.unsqueeze(-1), 0.0)
            scores = self.score_head(z_stock).squeeze(-1)
            scores = _sanitize_scores_to_dtype(scores)
            masked_scores = scores.masked_fill(~mask_bool, finite_mask_fill_value(scores))

        if temperature is None:
            temp = masked_scores.new_tensor(self.default_temperature)
        elif isinstance(temperature, torch.Tensor):
            temp = temperature.to(device=masked_scores.device, dtype=masked_scores.dtype)
        else:
            temp = masked_scores.new_tensor(float(temperature))
        temp = torch.clamp(temp, min=0.05)

        output_aux: dict[str, torch.Tensor] = {}
        include_action_aux = bool(return_aux is True or (return_aux is None and self.return_aux and self.return_aux_details))
        cash_score_logits: torch.Tensor | None = None
        cash_target_logits: torch.Tensor | None = None
        cash_aware_output = self.portfolio_output_mode in {
            "cash_l1",
            "learned_cash",
            "decoupled_entmax_cash",
            "decoupled_entmax_cash_v2",
        }
        if cash_aware_output:
            cash_score_logits = self._cash_asset_score_logit(z_stock, mask_bool)
            cash_target_logits = cash_score_logits / temp

        if self.portfolio_output_mode in {"decoupled_entmax_cash", "decoupled_entmax_cash_v2"}:
            if self.direction_score_head is None or cash_target_logits is None:
                raise AssertionError("decoupled output heads were not constructed")
            centered_scores = scores
            target_logits = (scores / temp).masked_fill(~mask_bool, 0.0)
            direction_logits = _sanitize_scores_to_dtype(
                self.direction_score_head(z_stock).squeeze(-1)
            ) / temp
            weights, output_aux = masked_decoupled_entmax_cash_weights(
                target_logits, direction_logits, cash_target_logits, mask_bool,
                long_only=self.portfolio_mode == "long_only",
                normalize_direction=self.portfolio_output_mode == "decoupled_entmax_cash_v2",
            )
            output_aux.update(cash_score_logits=cash_score_logits,
                              cash_target_logits=cash_target_logits)
        elif self.portfolio_mode in {"long_only", "short_only"}:
            centered_scores = scores
            if PROFILE_RANGES_ENABLED:
                with profile_range("model.portfolio.target_logits"):
                    target_logits = (scores / temp).masked_fill(~mask_bool, 0.0)
            else:
                target_logits = (scores / temp).masked_fill(~mask_bool, 0.0)
            if self.portfolio_output_mode == "logits":
                weights = target_logits
            elif cash_aware_output:
                if cash_target_logits is None or cash_score_logits is None:
                    raise AssertionError("cash-aware logits were not prepared")
                cash_allocator = (
                    masked_learned_cash_weights
                    if self.portfolio_output_mode == "learned_cash"
                    else masked_cash_asset_l1_weights
                )
                weights, cash_weight, cash_allocation_state = cash_allocator(
                    target_logits,
                    cash_target_logits,
                    mask_bool,
                    long_only=True,
                    activation="identity",
                )
                output_aux = {
                    "cash_score_logits": cash_score_logits,
                    "cash_target_logits": cash_target_logits,
                    "cash_weight": cash_weight,
                    "risky_gross_weight": weights.abs().sum(dim=1),
                }
                if self.portfolio_output_mode == "learned_cash":
                    output_aux["cash_gate_risky_gross"] = cash_allocation_state
                else:
                    output_aux["positive_cash_score"] = cash_allocation_state
            elif self.portfolio_output_mode == "signed_softmax":
                action_output = masked_signed_action_weights(
                    target_logits,
                    mask_bool,
                    transform="softmax",
                    long_only=True,
                    return_parts=include_action_aux,
                )
                if include_action_aux:
                    weights, output_aux = action_output
                else:
                    weights = action_output
            elif self.portfolio_output_mode == "signed_sparsemax":
                action_output = masked_signed_action_weights(
                    target_logits,
                    mask_bool,
                    transform="sparsemax",
                    long_only=True,
                    return_parts=include_action_aux,
                )
                if include_action_aux:
                    weights, output_aux = action_output
                else:
                    weights = action_output
            elif self.portfolio_output_mode == "signed_entmax15":
                action_output = masked_signed_action_weights(
                    target_logits,
                    mask_bool,
                    transform="entmax15",
                    long_only=True,
                    return_parts=include_action_aux,
                )
                if include_action_aux:
                    weights, output_aux = action_output
                else:
                    weights = action_output
            elif self.portfolio_output_mode in {"cash_entmax15", "score_entmax_cash", "score_entmax_cash_v2"}:
                cash_output = masked_cash_entmax15_weights(
                    target_logits,
                    mask_bool,
                    short_mask=(mask_bool if self.portfolio_mode == "short_only" else torch.zeros_like(mask_bool)),
                    long_mask=(torch.zeros_like(mask_bool) if self.portfolio_mode == "short_only" else None),
                    return_parts=include_action_aux,
                    preserve_fp32_output=(self.portfolio_output_mode != "cash_entmax15"),
                    preserve_zero_score_gradient=(self.portfolio_output_mode == "score_entmax_cash_v2"),
                )
                if include_action_aux:
                    weights, output_aux = cash_output
                else:
                    weights = cash_output
            elif self.portfolio_output_mode in {
                "score_entmax_global_cash", "score_entmax_bounded_cash",
                "score_entmax_log_cash",
                "score_entmax_scale_separated_cash",
                "score_entmax_scale_separated_cash_v2",
            }:
                allocator = {
                    "score_entmax_global_cash": masked_score_entmax_global_cash_weights,
                    "score_entmax_bounded_cash": masked_score_entmax_bounded_cash_weights,
                    "score_entmax_log_cash": masked_score_entmax_log_cash_weights,
                    "score_entmax_scale_separated_cash": (
                        self._scale_separated_cash_weights
                    ),
                    "score_entmax_scale_separated_cash_v2": partial(
                        self._scale_separated_cash_weights, implicit_backward=True
                    ),
                }[self.portfolio_output_mode]
                cash_output = allocator(
                    target_logits,
                    mask_bool,
                    short_mask=torch.zeros_like(mask_bool),
                    return_parts=include_action_aux,
                )
                if include_action_aux:
                    weights, output_aux = cash_output
                else:
                    weights = cash_output
            elif self.portfolio_output_mode == "score_entmax_log_cash":
                cash_output = masked_score_entmax_log_cash_weights(
                    target_logits,
                    mask_bool,
                    short_mask=torch.zeros_like(mask_bool),
                    return_parts=include_action_aux,
                )
                if include_action_aux:
                    weights, output_aux = cash_output
                else:
                    weights = cash_output
            elif self.portfolio_output_mode == "projection_l1":
                weights = masked_l1_projection_weights(
                    target_logits,
                    mask_bool,
                    long_only=True,
                    scale_by_active_count=(
                        self.projection_l1_scale_by_active_count
                    ),
                )
                if include_action_aux:
                    output_aux = {
                        "projection_gross_exposure": weights.abs().sum(dim=1),
                        "implicit_cash_weight": (1.0 - weights.abs().sum(dim=1)).clamp_min(0.0),
                    }
            else:
                weight_activation = "identity" if self.portfolio_output_mode == "l1" else self.portfolio_activation
                weights = masked_softmax(masked_scores / temp, mask_bool, activation=weight_activation)
        else:
            if PROFILE_RANGES_ENABLED:
                with profile_range("model.portfolio.center_scores"):
                    centered_scores = (
                        scores - masked_cross_sectional_mean_finite(scores, mask_bool)
                        if self.center_long_short_logits
                        else scores
                    )
                with profile_range("model.portfolio.target_logits"):
                    target_logits = (centered_scores / temp).masked_fill(~mask_bool, 0.0)
            else:
                centered_scores = (
                    scores - masked_cross_sectional_mean_finite(scores, mask_bool)
                    if self.center_long_short_logits
                    else scores
                )
                target_logits = (centered_scores / temp).masked_fill(~mask_bool, 0.0)
            if self.portfolio_output_mode == "logits":
                weights = target_logits
            elif cash_aware_output:
                if cash_target_logits is None or cash_score_logits is None:
                    raise AssertionError("cash-aware logits were not prepared")
                cash_allocator = (
                    masked_learned_cash_weights
                    if self.portfolio_output_mode == "learned_cash"
                    else masked_cash_asset_l1_weights
                )
                weights, cash_weight, cash_allocation_state = cash_allocator(
                    target_logits,
                    cash_target_logits,
                    mask_bool,
                    long_only=False,
                    activation="identity",
                )
                output_aux = {
                    "cash_score_logits": cash_score_logits,
                    "cash_target_logits": cash_target_logits,
                    "cash_weight": cash_weight,
                    "risky_gross_weight": weights.abs().sum(dim=1),
                }
                if self.portfolio_output_mode == "learned_cash":
                    output_aux["cash_gate_risky_gross"] = cash_allocation_state
                else:
                    output_aux["positive_cash_score"] = cash_allocation_state
            elif self.portfolio_output_mode == "signed_softmax":
                action_output = masked_signed_action_weights(
                    target_logits,
                    mask_bool,
                    transform="softmax",
                    long_only=False,
                    return_parts=include_action_aux,
                )
                if include_action_aux:
                    weights, output_aux = action_output
                else:
                    weights = action_output
            elif self.portfolio_output_mode == "signed_sparsemax":
                action_output = masked_signed_action_weights(
                    target_logits,
                    mask_bool,
                    transform="sparsemax",
                    long_only=False,
                    return_parts=include_action_aux,
                )
                if include_action_aux:
                    weights, output_aux = action_output
                else:
                    weights = action_output
            elif self.portfolio_output_mode == "signed_entmax15":
                action_output = masked_signed_action_weights(
                    target_logits,
                    mask_bool,
                    transform="entmax15",
                    long_only=False,
                    return_parts=include_action_aux,
                )
                if include_action_aux:
                    weights, output_aux = action_output
                else:
                    weights = action_output
            elif self.portfolio_output_mode in {"cash_entmax15", "score_entmax_cash", "score_entmax_cash_v2"}:
                cash_output = masked_cash_entmax15_weights(
                    target_logits,
                    mask_bool,
                    short_mask=mask_bool,
                    return_parts=include_action_aux,
                    preserve_fp32_output=(self.portfolio_output_mode != "cash_entmax15"),
                    preserve_zero_score_gradient=(self.portfolio_output_mode == "score_entmax_cash_v2"),
                )
                if include_action_aux:
                    weights, output_aux = cash_output
                else:
                    weights = cash_output
            elif self.portfolio_output_mode in {
                "score_entmax_global_cash", "score_entmax_bounded_cash",
                "score_entmax_log_cash",
                "score_entmax_scale_separated_cash",
                "score_entmax_scale_separated_cash_v2",
            }:
                allocator = {
                    "score_entmax_global_cash": masked_score_entmax_global_cash_weights,
                    "score_entmax_bounded_cash": masked_score_entmax_bounded_cash_weights,
                    "score_entmax_log_cash": masked_score_entmax_log_cash_weights,
                    "score_entmax_scale_separated_cash": (
                        self._scale_separated_cash_weights
                    ),
                    "score_entmax_scale_separated_cash_v2": partial(
                        self._scale_separated_cash_weights, implicit_backward=True
                    ),
                }[self.portfolio_output_mode]
                cash_output = allocator(
                    target_logits,
                    mask_bool,
                    short_mask=mask_bool,
                    return_parts=include_action_aux,
                )
                if include_action_aux:
                    weights, output_aux = cash_output
                else:
                    weights = cash_output
            elif self.portfolio_output_mode == "score_entmax_log_cash":
                cash_output = masked_score_entmax_log_cash_weights(
                    target_logits,
                    mask_bool,
                    short_mask=mask_bool,
                    return_parts=include_action_aux,
                )
                if include_action_aux:
                    weights, output_aux = cash_output
                else:
                    weights = cash_output
            elif self.portfolio_output_mode == "projection_l1":
                weights = masked_l1_projection_weights(
                    target_logits,
                    mask_bool,
                    long_only=False,
                    scale_by_active_count=(
                        self.projection_l1_scale_by_active_count
                    ),
                )
                if include_action_aux:
                    output_aux = {
                        "projection_gross_exposure": weights.abs().sum(dim=1),
                        "implicit_cash_weight": (1.0 - weights.abs().sum(dim=1)).clamp_min(0.0),
                    }
            else:
                weight_activation = "identity" if self.portfolio_output_mode == "l1" else self.portfolio_activation
                weights = dual_branch_softmax(centered_scores / temp, mask_bool, activation=weight_activation)
        if PROFILE_RANGES_ENABLED:
            with profile_range("model.portfolio.weights_final_mask"):
                weights = weights.masked_fill(~mask_bool, 0.0)
        else:
            weights = weights.masked_fill(~mask_bool, 0.0)

        if _risk_calibration_inputs_only:
            if self.risk_calibration_head is None or return_aux is not False or return_scores:
                raise ValueError("frozen risk inputs require a risk head and tensor-only output")
            return weights, self._portfolio_risk_features(z_stock, mask_bool)

        if self.risk_calibration_head is not None:
            weights, base_gross, risk_delta = self._calibrate_portfolio_risk(
                weights, z_stock, mask_bool)
            calibrated_gross = weights.abs().sum(dim=1)
            output_aux.update({
                "risk_calibration_base_gross": base_gross,
                "risk_calibration_log_odds_delta": risk_delta,
                "risky_gross_weight": calibrated_gross,
                "score_entmax_scale_separated_risk_fraction": calibrated_gross,
                "score_entmax_scale_separated_cash_fraction": (1.0-calibrated_gross).clamp_min(0.0),
                "implicit_cash_weight": (1.0-calibrated_gross).clamp_min(0.0),
            })

        if cash_aware_output:
            cash_weight = output_aux["cash_weight"]
            if cash_score_logits is None:
                raise AssertionError("cash-aware score logits were not prepared")
            if self.portfolio_output_mode in {"learned_cash", "decoupled_entmax_cash", "decoupled_entmax_cash_v2"}:
                # The cash gate and final signed stock weights are the actual
                # allocation coordinates; no projected pre-weight exists.
                stock_allocation_scores = weights.float()
                cash_allocation_score = cash_weight
            else:
                stock_allocation_scores = target_logits.float().masked_fill(
                    ~mask_bool, 0.0
                )
                cash_allocation_score = output_aux["positive_cash_score"]
            output_aux.update(
                {
                    # Cash is the final asset column in all three auditable
                    # vectors. For learned_cash the allocation vector is the
                    # final stock/cash decision; legacy cash_l1 retains its
                    # historical pre-normalization positive cash score.
                    "score_logits_with_cash": torch.cat(
                        (scores, cash_score_logits.unsqueeze(1)), dim=1
                    ),
                    "allocation_scores_with_cash": torch.cat(
                        (
                            stock_allocation_scores,
                            cash_allocation_score.unsqueeze(1),
                        ),
                        dim=1,
                    ),
                    "weights_with_cash": torch.cat(
                        (weights, cash_weight.unsqueeze(1)), dim=1
                    ),
                }
            )

        if return_scores:
            return weights, masked_scores
        if return_aux is True:
            aux = dict(aux)
            aux.update(
                {
                    "z_stock": z_stock,
                    "score_logits": scores,
                    "rank_logits": scores,
                    "centered_score_logits": centered_scores,
                }
            )
            aux.update(output_aux)
            return weights, masked_scores, aux
        if return_aux is None and self.return_aux:
            output = {
                "weights": weights,
                "scores": masked_scores,
                "score_logits": scores,
                "rank_logits": scores,
                "centered_score_logits": centered_scores,
            }
            output.update(output_aux)
            if self.return_aux_details:
                aux = dict(aux)
                aux.update(
                    {
                        "z_stock": z_stock,
                        "score_logits": scores,
                        "rank_logits": scores,
                        "centered_score_logits": centered_scores,
                    }
                )
                aux.update(output_aux)
                output["aux"] = aux
                output.update(aux)
            return output
        return weights

    def forward(
        self,
        x: torch.Tensor,
        mask: torch.Tensor | None = None,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        symbol_indices: torch.Tensor | None = None,
        return_scores: bool = False,
        portfolio_context: dict[str, torch.Tensor] | None = None,
    ):
        self._check_shapes(x, mask, symbol_indices)
        if mask is None:
            mask_bool = torch.ones(x.size(0), x.size(2), dtype=torch.bool, device=x.device)
        else:
            mask_bool = mask.to(device=x.device, dtype=torch.bool)
        h = self._embed_inputs(x, symbol_indices)
        raw_basis_source = self._prepare_raw_temporal_basis_source(x)
        return self._forward_embedded(
            h,
            mask_bool,
            temperature=temperature,
            return_aux=return_aux,
            return_scores=return_scores,
            temporal_basis_source=raw_basis_source,
            portfolio_context=portfolio_context,
        )

    def forward_from_panel(
        self,
        features: torch.Tensor,
        date_indices: torch.Tensor,
        mask: torch.Tensor | None = None,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        symbol_indices: torch.Tensor | None = None,
        portfolio_context: dict[str, torch.Tensor] | None = None,
    ):
        self._check_panel_shapes(features, date_indices, mask, symbol_indices)
        h = self._embed_windowed_from_panel(features, date_indices, symbol_indices)
        if mask is None:
            mask_bool = torch.ones(h.size(0), h.size(2), dtype=torch.bool, device=h.device)
        else:
            mask_bool = mask.to(device=h.device, dtype=torch.bool)
        raw_basis_source = self._raw_temporal_basis_windows_from_panel(
            features,
            date_indices,
        )
        return self._forward_embedded(
            h,
            mask_bool,
            temperature=temperature,
            return_aux=return_aux,
            temporal_basis_source=raw_basis_source,
            portfolio_context=portfolio_context,
        )

    def forward_from_panel_slab(
        self,
        feature_slab: torch.Tensor,
        mask: torch.Tensor | None = None,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        symbol_indices: torch.Tensor | None = None,
        portfolio_context: dict[str, torch.Tensor] | None = None,
    ):
        self._check_panel_slab_shapes(feature_slab, mask, symbol_indices)
        h = self._embed_windowed_from_panel_slab(feature_slab, symbol_indices)
        if mask is None:
            mask_bool = torch.ones(h.size(0), h.size(2), dtype=torch.bool, device=h.device)
        else:
            mask_bool = mask.to(device=h.device, dtype=torch.bool)
        raw_basis_source = self._raw_temporal_basis_windows_from_panel_slab(
            feature_slab
        )
        return self._forward_embedded(
            h,
            mask_bool,
            temperature=temperature,
            return_aux=return_aux,
            temporal_basis_source=raw_basis_source,
            portfolio_context=portfolio_context,
        )

    def forward_from_batched_panel_slabs(
        self,
        feature_slabs: torch.Tensor,
        mask: torch.Tensor | None = None,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        symbol_indices: torch.Tensor | None = None,
        portfolio_context: dict[str, torch.Tensor] | None = None,
    ):
        """Forward independent contiguous panel slabs without repeated projection.

        Inputs use ``[D,U,S,F]`` and masks use ``[D,C,S]``, where
        ``C = U - lookback + 1``.  Outputs follow the ordinary flattened model
        batch order ``[D*C,S]``.
        """
        self._check_batched_panel_slab_shapes(feature_slabs, mask, symbol_indices)
        h = self._embed_windowed_from_batched_panel_slabs(
            feature_slabs, symbol_indices
        )
        if mask is None:
            mask_bool = torch.ones(
                h.size(0), h.size(2), dtype=torch.bool, device=h.device
            )
        else:
            mask_bool = mask.to(device=h.device, dtype=torch.bool).reshape(
                h.size(0), h.size(2)
            )
        raw_basis_source = (
            self._raw_temporal_basis_windows_from_batched_panel_slabs(
                feature_slabs
            )
        )
        return self._forward_embedded(
            h,
            mask_bool,
            temperature=temperature,
            return_aux=return_aux,
            temporal_basis_source=raw_basis_source,
            portfolio_context=portfolio_context,
        )
