from __future__ import annotations

from collections.abc import Mapping, Sequence
from copy import deepcopy

import torch
import torch.nn.functional as F
from torch import nn

from stockagent.models.transformer_base_portfolio import (
    DEFAULT_TEMPORAL_BASIS_NOVELTY_THRESHOLD,
    GatedProjection,
    PortfolioRMSNorm,
    TransformerBasePortfolioModel,
    _build_rope_cache,
    _make_norm,
    _normalize_temporal_basis_families,
    _validated_temporal_basis_override,
    _temporal_basis_matrix,
)


class CandleEncoder(nn.Module):
    """Jointly encode every candle feature into one abstract model vector."""

    def __init__(
        self,
        *,
        num_features: int,
        d_model: int,
        dropout: float,
        norm_type: str,
        ffn_type: str,
        sanitize_inputs: bool,
        categorical_feature_indices: Sequence[int] | None = None,
        categorical_embedding_dim: int = 4,
        categorical_embedding_cardinality: int = 512,
        extra_continuous_features: int = 0,
        causal_feature_rms_normalization: bool = False,
        causal_feature_window_rms_normalization: bool = False,
        window_rms_observation_pairs: Sequence[tuple[int, int]] | None = None,
        window_rms_passthrough_indices: Sequence[int] | None = None,
        window_rms_epsilon: float = 1.0e-6,
        causal_feature_compression: str = "none",
        causal_feature_compression_indices: Sequence[int] | None = None,
        feature_bottleneck_dim: int = 0,
        feature_svd_components: int = 0,
        projection_fp32: bool = False,
    ) -> None:
        super().__init__()
        self.num_features = int(num_features)
        self.d_model = int(d_model)
        self.sanitize_inputs = bool(sanitize_inputs)
        self.projection_fp32 = bool(projection_fp32)
        self.categorical_embedding_dim = max(1, int(categorical_embedding_dim))
        self.categorical_embedding_cardinality = max(
            2, int(categorical_embedding_cardinality)
        )

        categorical_indices = tuple(int(idx) for idx in (categorical_feature_indices or ()))
        categorical_index_set = set(categorical_indices)
        continuous_indices = tuple(
            idx for idx in range(self.num_features) if idx not in categorical_index_set
        )
        self.categorical_feature_indices = categorical_indices
        self.continuous_feature_indices = continuous_indices
        requested_bottleneck = max(0, int(feature_bottleneck_dim))
        if requested_bottleneck > 0 and not continuous_indices:
            raise ValueError(
                "feature_bottleneck_dim requires at least one continuous feature"
            )
        self.feature_bottleneck_dim = requested_bottleneck
        self.feature_svd_components = int(feature_svd_components)
        self._feature_svd_fitted = False
        if self.feature_svd_components:
            if (not 1 <= self.feature_svd_components <= self.num_features
                    or categorical_indices or requested_bottleneck
                    or extra_continuous_features or not causal_feature_rms_normalization
                    or causal_feature_window_rms_normalization or causal_feature_compression != "none"):
                raise ValueError("feature SVD requires a fixed continuous train-RMS input without another bottleneck")
            self.register_buffer("feature_svd_directions", torch.zeros(
                self.feature_svd_components, self.num_features, dtype=torch.float32))
            self.register_buffer("feature_svd_ready", torch.tensor(False))
        self.causal_feature_rms_normalization = bool(
            causal_feature_rms_normalization
        )
        self.causal_feature_window_rms_normalization = bool(
            causal_feature_window_rms_normalization
        )
        self.window_rms_epsilon = float(window_rms_epsilon)
        if not (0.0 < self.window_rms_epsilon < float("inf")):
            raise ValueError("window RMS epsilon must be finite and positive")
        if self.causal_feature_window_rms_normalization and not self.causal_feature_rms_normalization:
            raise ValueError("window RMS requires the train-only active-feature mask")
        observation_pairs = tuple(window_rms_observation_pairs or ())
        value_indices = tuple(int(value) for value, _ in observation_pairs)
        flag_indices = tuple(int(flag) for _, flag in observation_pairs)
        passthrough_indices = tuple(sorted(set(
            int(index) for index in (window_rms_passthrough_indices or ())
        ).union(categorical_index_set)))
        if not self.causal_feature_window_rms_normalization and (
            observation_pairs or window_rms_passthrough_indices
        ):
            raise ValueError("window RMS mappings require window RMS mode")
        if any(index < 0 or index >= self.num_features for index in (
            *value_indices, *flag_indices, *passthrough_indices
        )):
            raise ValueError("window RMS feature index is out of range")
        if len(set(value_indices)) != len(value_indices):
            raise ValueError("window RMS observation values must be unique")
        self.register_buffer(
            "window_rms_value_indices",
            torch.tensor(value_indices, dtype=torch.long),
            persistent=False,
        )
        self.register_buffer(
            "window_rms_flag_indices",
            torch.tensor(flag_indices, dtype=torch.long),
            persistent=False,
        )
        self.register_buffer(
            "window_rms_passthrough_indices",
            torch.tensor(passthrough_indices, dtype=torch.long),
            persistent=False,
        )
        self.causal_feature_compression = str(causal_feature_compression)
        compression_indices = tuple(
            int(index) for index in (causal_feature_compression_indices or ())
        )
        if self.causal_feature_compression not in {"none", "signed_log1p", "asinh"}:
            raise ValueError("unsupported causal feature compression")
        if self.causal_feature_compression != "none" and (
            not self.causal_feature_rms_normalization or not compression_indices
        ):
            raise ValueError("causal feature compression needs train-only RMS and indices")
        if self.causal_feature_compression == "none" and compression_indices:
            raise ValueError("causal feature compression indices require an enabled method")
        if any(index < 0 or index >= self.num_features for index in compression_indices):
            raise ValueError("causal feature compression index is out of range")
        if set(compression_indices).intersection(categorical_index_set):
            raise ValueError("categorical feature IDs cannot be compressed")
        self.register_buffer(
            "causal_feature_compression_index_tensor",
            torch.tensor(compression_indices, dtype=torch.long),
            persistent=False,
        )
        self.register_buffer(
            "categorical_feature_index_tensor",
            torch.tensor(categorical_indices, dtype=torch.long),
            persistent=False,
        )
        self.register_buffer(
            "continuous_feature_index_tensor",
            torch.tensor(continuous_indices, dtype=torch.long),
            persistent=False,
        )
        self.categorical_embeddings = nn.ModuleList(
            [
                nn.Embedding(
                    self.categorical_embedding_cardinality + 1,
                    self.categorical_embedding_dim,
                )
                for _ in categorical_indices
            ]
        )

        self.continuous_feature_bottleneck: nn.Linear | None = (
            nn.Linear(
                len(continuous_indices),
                self.feature_bottleneck_dim,
                bias=False,
            )
            if self.feature_bottleneck_dim > 0
            else None
        )

        continuous_output_dim = (
            self.feature_svd_components
            if self.feature_svd_components > 0 else self.feature_bottleneck_dim
            if self.feature_bottleneck_dim > 0
            else len(continuous_indices)
        )
        self.base_joint_input_dim = continuous_output_dim + (
            len(categorical_indices) * self.categorical_embedding_dim
        )
        self.extra_continuous_features = max(0, int(extra_continuous_features))
        self.joint_input_dim = (
            self.base_joint_input_dim + self.extra_continuous_features
        )
        if self.joint_input_dim <= 0:
            raise ValueError("CandleEncoder requires at least one input feature")

        self.input_norm = _make_norm(self.joint_input_dim, norm_type)
        self.joint_projection = GatedProjection(
            self.joint_input_dim,
            self.d_model,
            float(dropout),
            ffn_type,
        )
        self.candle_query = nn.Parameter(torch.randn(1, self.d_model) * 0.02)
        self.output_norm = _make_norm(self.d_model, norm_type)

        if self.causal_feature_rms_normalization:
            self.register_buffer(
                "causal_feature_rms_scale",
                torch.ones(self.num_features, dtype=torch.float32),
            )
            self.register_buffer(
                "causal_feature_active_mask",
                torch.ones(self.num_features, dtype=torch.bool),
            )

    def set_causal_feature_rms_normalizer(
        self,
        scale: torch.Tensor,
        active_mask: torch.Tensor,
    ) -> None:
        """Install training-only scales without making categorical IDs numeric."""

        if not self.causal_feature_rms_normalization:
            raise RuntimeError(
                "causal feature RMS normalization is disabled for this model"
            )
        normalized_scale = torch.as_tensor(
            scale,
            dtype=torch.float32,
            device=self.causal_feature_rms_scale.device,
        ).reshape(-1)
        normalized_active = torch.as_tensor(
            active_mask,
            dtype=torch.bool,
            device=self.causal_feature_active_mask.device,
        ).reshape(-1)
        if (
            int(normalized_scale.numel()) != self.num_features
            or int(normalized_active.numel()) != self.num_features
        ):
            raise ValueError(
                "causal feature RMS scale/mask must match num_features"
            )
        if not bool(torch.isfinite(normalized_scale).all().item()) or bool(
            (normalized_scale <= 0.0).any().item()
        ):
            raise ValueError("causal feature RMS scales must be finite and positive")
        if self.categorical_feature_indices:
            categorical = self.categorical_feature_index_tensor.to(
                device=normalized_scale.device
            )
            normalized_scale = normalized_scale.clone()
            normalized_active = normalized_active.clone()
            normalized_scale.index_fill_(0, categorical, 1.0)
            normalized_active.index_fill_(0, categorical, True)
        if self.causal_feature_window_rms_normalization and not bool(
            (normalized_scale == 1.0).all().item()
        ):
            raise ValueError("window RMS uses only the train-fitted active mask, not global scales")
        self.causal_feature_rms_scale.copy_(normalized_scale)
        self.causal_feature_active_mask.copy_(normalized_active)

    def set_feature_svd_projection(self, directions: torch.Tensor) -> None:
        if not self.feature_svd_components:
            raise RuntimeError("feature SVD is disabled")
        value = torch.as_tensor(directions, dtype=torch.float32,
                                device=self.feature_svd_directions.device)
        if (value.shape != self.feature_svd_directions.shape
                or not bool(torch.isfinite(value).all())):
            raise ValueError("feature SVD directions have invalid shape or values")
        identity = torch.eye(self.feature_svd_components, device=value.device)
        if not torch.allclose(value @ value.T, identity, rtol=0., atol=1e-4):
            raise ValueError("feature SVD directions must be orthonormal")
        self.feature_svd_directions.copy_(value)
        self.feature_svd_ready.fill_(True)
        self._feature_svd_fitted = True

    def _load_from_state_dict(self, state_dict, prefix, local_metadata, strict,
                              missing_keys, unexpected_keys, error_msgs):
        super()._load_from_state_dict(state_dict, prefix, local_metadata, strict,
                                      missing_keys, unexpected_keys, error_msgs)
        if self.feature_svd_components:
            try:
                if not bool(self.feature_svd_ready):
                    raise ValueError("checkpoint feature SVD was never fitted")
                self.set_feature_svd_projection(self.feature_svd_directions)
            except (ValueError, RuntimeError) as error:
                error_msgs.append(f"{prefix}feature SVD: {error}")

    def _normalize_raw_features(self, x: torch.Tensor, *, owned_inference: bool = False) -> torch.Tensor:
        if not self.causal_feature_rms_normalization:
            return x
        scale = self.causal_feature_rms_scale.to(
            device=x.device,
            dtype=x.dtype,
        )
        active = self.causal_feature_active_mask.to(
            device=x.device,
            dtype=x.dtype,
        )
        if owned_inference:
            if (self.training or not torch.is_inference_mode_enabled()
                    or self.causal_feature_compression != "none"):
                raise RuntimeError("owned normalization requires plain, inference-only features")
            # Two ordinary FP32 kernels, in the original order. x is a
            # caller-owned clone; do not mutate the panel/window or merge the
            # operations into a differently-rounded contraction.
            normalized = x.div_(scale).mul_(active)
        else:
            normalized = (x / scale) * active
        if self.causal_feature_compression == "none":
            return normalized
        indices = self.causal_feature_compression_index_tensor
        selected = normalized.index_select(-1, indices)
        if self.causal_feature_compression == "signed_log1p":
            compressed = torch.sign(selected) * torch.log1p(torch.abs(selected))
        else:
            compressed = torch.asinh(selected)
        return normalized.index_copy(-1, indices, compressed)

    def _window_scaled_features(self, x: torch.Tensor) -> torch.Tensor:
        """Scale each decision window from its own visible rows only.

        Paired availability flags determine the denominator for sparse public
        values. The flags and categorical IDs themselves retain their units.
        This runs before the train-only active mask and optional compression.
        """

        if not self.causal_feature_window_rms_normalization:
            return x
        if x.ndim != 4 or int(x.size(-1)) != self.num_features:
            raise ValueError("window RMS requires [batch, lookback, symbols, features]")
        clean = x.float()
        if self.sanitize_inputs:
            clean = torch.nan_to_num(clean, nan=0.0, posinf=0.0, neginf=0.0)
        squared_sum = clean.square().sum(dim=1)
        counts = torch.full_like(squared_sum, float(x.size(1)))
        value_indices = self.window_rms_value_indices
        if int(value_indices.numel()):
            flags = clean.index_select(-1, self.window_rms_flag_indices) > 0.0
            observed_values = clean.index_select(-1, value_indices)
            observed_squared = torch.where(
                flags, observed_values.square(), 0.0
            ).sum(dim=1)
            squared_sum = squared_sum.index_copy(-1, value_indices, observed_squared)
            counts = counts.index_copy(-1, value_indices, flags.sum(dim=1).float())
        scale = torch.sqrt(squared_sum / counts.clamp_min(1.0))
        scale = torch.where(
            (counts > 0.0) & (scale > self.window_rms_epsilon),
            scale,
            torch.ones_like(scale),
        )
        passthrough = self.window_rms_passthrough_indices
        if int(passthrough.numel()):
            scale = scale.index_fill(-1, passthrough, 1.0)
        result = clean / scale.unsqueeze(1)
        if int(value_indices.numel()):
            result = result.index_copy(
                -1,
                value_indices,
                torch.where(flags, result.index_select(-1, value_indices), 0.0),
            )
        return result

    def _base_joint_features(
        self,
        x: torch.Tensor,
        *,
        input_is_normalized: bool = False,
        owned_inference: bool = False,
    ) -> torch.Tensor:
        model_dtype = self.joint_projection.proj.weight.dtype
        model_device = self.joint_projection.proj.weight.device
        clean_fp32 = x.to(device=model_device, dtype=torch.float32)
        owned_normalization = bool(
            not input_is_normalized and self.causal_feature_rms_normalization
            and self.causal_feature_compression == "none"
            # Host-only workspace ownership checks are not traceable by
            # Dynamo. Compiled eval keeps the original out-of-place FP32
            # normalization; eager inference retains its owned clone fast path.
            and not torch.compiler.is_compiling()
            and not self.training and torch.is_inference_mode_enabled()
        )
        if owned_inference and (not owned_normalization or clean_fp32 is not x):
            raise RuntimeError("owned candle input requires plain FP32 inference normalization")
        if owned_normalization and not owned_inference:
            clean_fp32 = clean_fp32.clone()
        if self.sanitize_inputs:
            clean_fp32 = (torch.nan_to_num_(clean_fp32, nan=0.0, posinf=0.0, neginf=0.0)
                          if owned_normalization else
                          torch.nan_to_num(clean_fp32, nan=0.0, posinf=0.0, neginf=0.0))
        if not input_is_normalized:
            clean_fp32 = self._normalize_raw_features(clean_fp32, owned_inference=owned_normalization)

        continuous = self._continuous_features(clean_fp32)
        if not self.categorical_feature_indices:
            return continuous

        categorical_values = clean_fp32.index_select(
            -1, self.categorical_feature_index_tensor
        )
        categorical_ids = (
            torch.round(categorical_values)
            .to(dtype=torch.long)
            .clamp_(0, self.categorical_embedding_cardinality)
        )
        categorical = torch.cat(
            [
                embedding(categorical_ids[..., idx])
                for idx, embedding in enumerate(self.categorical_embeddings)
            ],
            dim=-1,
        ).to(dtype=model_dtype)
        return torch.cat((continuous, categorical), dim=-1)

    def _continuous_features(self, normalized_raw: torch.Tensor) -> torch.Tensor:
        """Return every continuous raw feature or its learned low-rank mix.

        The optional bottleneck is a parameter-efficient feature mixer, not a
        selector: every causally active input column remains connected to every
        bottleneck coordinate and receives gradient.  Categorical IDs stay on
        their separate embedding path and are never interpreted numerically.
        """

        model_dtype = self.joint_projection.proj.weight.dtype
        # Without categorical channels this selection is exactly the identity.
        # Keep the non-contiguous case on its original materializing path.
        continuous = (normalized_raw if not self.categorical_feature_indices and normalized_raw.is_contiguous()
                      else normalized_raw.index_select(-1, self.continuous_feature_index_tensor)).to(dtype=model_dtype)
        if self.feature_svd_components:
            if not self._feature_svd_fitted:
                raise RuntimeError("feature SVD must be fitted on training rows before model forward")
            # Directions are frozen FP32 buffers, not trainable low-rank weights.
            # Keep projection precision independent of the subsequent BF16 AMP.
            with torch.autocast(continuous.device.type, enabled=False):
                return F.linear(continuous.float(), self.feature_svd_directions.float())
        if self.continuous_feature_bottleneck is None:
            return continuous
        return self.continuous_feature_bottleneck(continuous)

    def _joint_features(self, x: torch.Tensor) -> torch.Tensor:
        """Materialize the complete ordinary feature row for diagnostics only."""

        base = self._base_joint_features(x)
        if self.extra_continuous_features <= 0:
            return base
        zeros = base.new_zeros(*base.shape[:-1], self.extra_continuous_features)
        return torch.cat((base, zeros), dim=-1)

    def _activate_projected(self, projected: torch.Tensor) -> torch.Tensor:
        if self.joint_projection.ffn_type == "swiglu":
            gate, value = projected.chunk(2, dim=-1)
            projected = F.silu(gate) * value
        else:
            projected = F.gelu(projected)
        return self.joint_projection.dropout(projected)

    def _finish_embedding(self, projected: torch.Tensor) -> torch.Tensor:
        candle_query = self.candle_query.to(
            device=projected.device,
            dtype=projected.dtype,
        )
        return self.output_norm(projected + candle_query)

    def _forward_base_with_zero_extra(self, base: torch.Tensor) -> torch.Tensor:
        """Project ``[base, zeros]`` without allocating the wide zero columns."""

        if self.projection_fp32:
            with torch.autocast(base.device.type, enabled=False):
                return self._forward_base_with_zero_extra_native(base.float())
        return self._forward_base_with_zero_extra_native(base)

    def _owned_layernorm_projection(self, base: torch.Tensor) -> torch.Tensor:
        """Keep whole feature reductions and one full GEMM. Mutate only the private live input."""
        with torch.autocast(base.device.type, enabled=False):
            for rows in base.view(-1, base.size(-1)).split(4096):
                rows.copy_(self.input_norm(rows))
            return self._finish_embedding(self.joint_projection(base))

    def _forward_base_with_zero_extra_native(self, base: torch.Tensor) -> torch.Tensor:

        if self.extra_continuous_features <= 0:
            return self._finish_embedding(
                self.joint_projection(self.input_norm(base))
            )
        if not isinstance(self.input_norm, PortfolioRMSNorm):
            raise RuntimeError(
                "wide temporal input features require rmsnorm for the fused "
                "zero-column projection"
            )
        norm_weight = self.input_norm.weight.to(
            device=base.device,
            dtype=base.dtype,
        )
        variance = base.float().square().sum(dim=-1, keepdim=True)
        variance = variance / float(self.joint_input_dim)
        inverse_rms = torch.rsqrt(variance + self.input_norm.eps).to(
            dtype=base.dtype
        )
        normalized_base = (
            base * inverse_rms * norm_weight[: self.base_joint_input_dim]
        )
        projection = self.joint_projection.proj
        projected = F.linear(
            normalized_base,
            projection.weight[:, : self.base_joint_input_dim],
            projection.bias,
        )
        return self._finish_embedding(self._activate_projected(projected))

    def forward(
        self,
        x: torch.Tensor,
        *,
        return_aux: bool = False,
        owned_inference: bool = False,
        materialize_aux: bool = True,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor | None]]:
        joint_features = self._base_joint_features(x, owned_inference=owned_inference)
        # A live factorized window here is caller-owned and disposed after inference.
        # The original full LayerNorm output otherwise reserves a second FP32 window.
        if (owned_inference and not self.training and torch.is_inference_mode_enabled()
                and self.projection_fp32 and self.extra_continuous_features == 0
                and joint_features is x and x.is_cuda and x.dtype == torch.float32
                and x.is_contiguous() and x.ndim == 4 and x.numel() >= 2**28
                and type(self.input_norm) is nn.LayerNorm
                and self.input_norm.normalized_shape == (x.size(-1),)
                and not self.input_norm._forward_hooks and not self.input_norm._forward_pre_hooks):
            embedding = self._owned_layernorm_projection(joint_features)
        else:
            embedding = self._forward_base_with_zero_extra(joint_features)
        if not return_aux:
            return embedding, {}
        if not materialize_aux:
            return embedding, dict.fromkeys(
                ("candle_tokens", "candle_token_weights", "candle_embedding")
            )
        return embedding, {
            "candle_tokens": embedding.unsqueeze(-2),
            "candle_token_weights": embedding.new_ones(*embedding.shape[:-1], 1),
            "candle_embedding": embedding,
        }

    def forward_compact_columns(
        self, values: torch.Tensor, columns: torch.Tensor,
    ) -> torch.Tensor:
        """Contract the full dense stem from lossless positive-zero columns.

        All F parameters, LayerNorm's F-wide moments, and the affine effect of
        omitted zeros remain present. This is not feature selection, a learned
        bottleneck, or a sparse attention/execution policy. Only the immutable
        storage codec may certify omitted columns. A transport bucket pads
        positive zeros with sentinel F, whose gathered affine weights are zero.
        Reordered FP32 reductions
        have a separately versioned experiment contract.
        """
        if (not self.projection_fp32 or self.categorical_feature_indices
                or self.feature_bottleneck_dim or self.feature_svd_components
                or self.extra_continuous_features
                or self.causal_feature_window_rms_normalization
                or self.causal_feature_compression != "none"):
            raise ValueError("compact projection requires the direct continuous FP32 stem")
        if values.size(-1) != columns.numel() or columns.dtype != torch.long:
            raise ValueError("compact values require matching Int64 logical columns")
        # The verified codec's union is sorted and unique. If it already owns
        # all F columns there are no zeros to contract, and the native dense
        # norm preserves its Welford schedule for near-constant large rows.
        if columns.numel() == self.num_features:
            return self(values, return_aux=False)[0]
        with torch.autocast(values.device.type, enabled=False):
            valid = columns < self.num_features
            safe_columns = columns.clamp_max(self.num_features-1)
            x = values.float()
            if self.sanitize_inputs:
                x = torch.nan_to_num(x, nan=0., posinf=0., neginf=0.)
            if self.causal_feature_rms_normalization:
                scale = self.causal_feature_rms_scale.index_select(0, safe_columns)
                active = self.causal_feature_active_mask.index_select(0, safe_columns) & valid
                x = (x / scale) * active
            norm = self.input_norm
            gamma = norm.weight.float()
            projection = self.joint_projection.proj
            weight = projection.weight.float()
            selected_gamma = gamma.index_select(0, safe_columns) * valid
            selected_weight = weight.index_select(1, safe_columns)
            # Never form E[x²] - E[x]²: that cancels for near-constant rows.
            # Omitted zeros contribute (F-K)*mean² to centered variance.
            if isinstance(norm, nn.LayerNorm):
                mean = x.sum(dim=-1, keepdim=True) / float(self.num_features)
                centered = x - mean
                variance = (centered.square().sum(dim=-1, keepdim=True)
                    + (self.num_features - columns.numel()) * mean.square()) / float(self.num_features)
                inverse = torch.rsqrt(variance + norm.eps)
                # Center before GEMM, as the dense LayerNorm does. Subtracting
                # two large projected means instead would lose significant
                # digits for near-constant observations, even in FP32.
                selected = (centered * inverse) * selected_gamma
                zero_shift = ((weight * gamma).sum(dim=-1)
                    - (selected_weight * selected_gamma).sum(dim=-1))
                selected_bias=None
                if norm.bias is not None:
                    selected_bias=norm.bias.float().index_select(0,safe_columns)*valid
                    # Keep observed-column beta inside the same GEMM input as
                    # dense LayerNorm. Moving every beta outside TF32's input
                    # rounding unnecessarily amplifies the operation reorder.
                    selected=selected+selected_bias
                projected = self._compact_projection_linear(selected, selected_weight)
                projected = projected - mean * inverse * zero_shift
                # Beta acts on every logical column, including positive zeros.
                if norm.bias is not None:
                    projected = projected + (F.linear(norm.bias.float(),weight)
                        - F.linear(selected_bias,selected_weight))
            elif isinstance(norm, PortfolioRMSNorm):
                variance = x.square().sum(dim=-1, keepdim=True) / float(self.num_features)
                inverse = torch.rsqrt(variance + norm.eps)
                projected = self._compact_projection_linear((x * inverse) * selected_gamma, selected_weight)
            else:
                raise ValueError("compact projection requires LayerNorm or PortfolioRMSNorm")
            if projection.bias is not None:
                projected = projected + projection.bias.float()
            return self._finish_embedding(self._activate_projected(projected))

    def _compact_projection_linear(self, x, weight):
        # Statistics, affine zero-column corrections and master parameters stay
        # FP32. The explicitly versioned trial changes only this GEMM compute.
        if getattr(self, "compact_projection_compute_dtype", "fp32") == "bf16":
            x, weight = x.to(torch.bfloat16), weight.to(torch.bfloat16)
        kernel = getattr(self, "_compact_linear", F.linear)
        return kernel(x, weight).float()


class TemporalBasisInputFeatureBuilder(nn.Module):
    """Append causal basis coefficients to the ordinary CandleEncoder row.

    Semantically, the endpoint row is ``[base_features, basis_coefficients]``
    and all columns pass through one RMSNorm and one CandleEncoder projection.
    The no-aux path contracts that same wide linear map algebraically so the
    full ``[B,S,base+K*F]`` tensor never needs to be materialized.
    """

    def __init__(
        self,
        *,
        lookback: int,
        source_dim: int,
        families: Sequence[str] | str,
        components: int,
        disabled_families: Sequence[str] | str | None = None,
        sanitize_inputs: bool,
        components_by_family: Mapping[str, int] | None = None,
        novelty_threshold: float = DEFAULT_TEMPORAL_BASIS_NOVELTY_THRESHOLD,
        basis_overrides: Mapping[str, torch.Tensor] | None = None,
        algebraic_contraction: bool = False,
    ) -> None:
        super().__init__()
        self.lookback = int(lookback)
        self.source_dim = int(source_dim)
        self.sanitize_inputs = bool(sanitize_inputs)
        self.algebraic_contraction = bool(algebraic_contraction)
        self.family_names = _normalize_temporal_basis_families(families)
        if not self.family_names:
            raise ValueError(
                "TemporalBasisInputFeatureBuilder requires at least one family"
            )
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
                self.register_parameter(f"{family}_basis", nn.Parameter(matrix))
            else:
                self.register_buffer(
                    f"{family}_basis",
                    matrix,
                    persistent=family in normalized_overrides,
                )
            self.family_component_counts[family] = int(matrix.size(0))
        self.total_basis_components = sum(self.family_component_counts.values())
        self.extra_feature_dim = self.source_dim * self.total_basis_components

    def _basis(self, family: str, source: torch.Tensor) -> torch.Tensor:
        basis = getattr(self, f"{family}_basis")
        if family == "learned":
            basis = basis - basis.mean(dim=-1, keepdim=True)
            basis = F.normalize(basis.float(), dim=-1, eps=1e-6).to(
                dtype=basis.dtype
            )
        basis = basis.to(device=source.device, dtype=source.dtype)
        if family in self.disabled_family_names:
            return torch.zeros_like(basis)
        return basis

    def _prepare_source(
        self,
        source: torch.Tensor,
        candle_encoder: CandleEncoder,
    ) -> tuple[torch.Tensor, torch.Tensor]:
        weight = candle_encoder.joint_projection.proj.weight
        prepared = source.to(device=weight.device, dtype=weight.dtype)
        if self.sanitize_inputs:
            prepared = torch.nan_to_num(
                prepared,
                nan=0.0,
                posinf=0.0,
                neginf=0.0,
            )
        prepared = candle_encoder._normalize_raw_features(prepared)
        basis_source = candle_encoder._continuous_features(prepared)
        if int(basis_source.size(-1)) != self.source_dim:
            raise RuntimeError(
                "temporal basis continuous source width differs from its "
                f"contract: actual={int(basis_source.size(-1))} "
                f"expected={self.source_dim}"
            )
        return prepared, basis_source

    def _combined_basis(self, source: torch.Tensor) -> torch.Tensor:
        """Return all enabled basis rows in their checkpoint column order."""

        return torch.cat(
            [self._basis(family, source) for family in self.family_names],
            dim=0,
        )

    def _forward_algebraic_no_aux(
        self,
        *,
        basis_source: torch.Tensor,
        base: torch.Tensor,
        candle_encoder: CandleEncoder,
        norm_weight: torch.Tensor,
    ) -> torch.Tensor:
        """Contract the wide basis map through its rank-``lookback`` axis.

        The ordinary wide formulation first builds ``K`` coefficients for
        every source feature and then applies the learned projection.  Both
        operations are linear, so their exact real-valued contraction is::

            W[o,k,f] (B[k,l] x[b,l,s,f])
              == (W[o,k,f] B[k,l]) x[b,l,s,f]

        The RMS denominator has the matching quadratic contraction
        ``||B x||^2 == x' (B' B) x``.  This keeps every basis row and every
        learned wide-projection parameter, including gradients through the
        learned basis, while making production cost depend on lookback rather
        than on the much larger total component count.  Explainability keeps
        the explicit family path because it owns the coefficient tensors.
        """

        norm = candle_encoder.input_norm
        if not isinstance(norm, PortfolioRMSNorm):
            raise RuntimeError(
                "algebraic temporal-basis contraction requires rmsnorm"
            )
        projection = candle_encoder.joint_projection.proj
        base_width = candle_encoder.base_joint_input_dim
        source_dim = self.source_dim
        components = self.total_basis_components

        base_weighted = base * norm_weight[:base_width]
        linear_sum = F.linear(
            base_weighted,
            projection.weight[:, :base_width],
            None,
        )

        combined_basis = self._combined_basis(basis_source)
        feature_weight = norm_weight[base_width:].reshape(
            components,
            source_dim,
        )
        projection_weight = projection.weight[:, base_width:].reshape(
            projection.out_features,
            components,
            source_dim,
        )
        # [O,K,F] -> [O,F,K] @ [K,L] -> [O,L,F].  F.linear then uses a
        # tensor-core-friendly [B*S,L*F] x [O,L*F] contraction instead of
        # materializing or retaining [B,K,S,F] coefficients.
        temporal_kernel = torch.matmul(
            (projection_weight * feature_weight.unsqueeze(0)).permute(0, 2, 1),
            combined_basis,
        ).permute(0, 2, 1)
        source_by_symbol = basis_source.permute(0, 2, 1, 3).flatten(start_dim=2)
        linear_sum = linear_sum + F.linear(
            source_by_symbol,
            temporal_kernel.flatten(start_dim=1),
            None,
        )

        # Compute all basis coefficient energy without constructing the K
        # coefficient rows.  Keeping the final reduction in FP32 matches the
        # numerical contract used by the explicit path's RMS accumulation.
        basis_gram = combined_basis.transpose(0, 1).matmul(combined_basis)
        source_by_feature = basis_source.permute(0, 2, 3, 1)
        basis_squared_sum = (
            F.linear(source_by_feature, basis_gram) * source_by_feature
        ).float().sum(dim=(2, 3))
        squared_sum = (
            base.float().square().sum(dim=-1)
            + basis_squared_sum.clamp_min(0.0)
        )

        inverse_rms = torch.rsqrt(
            squared_sum / float(candle_encoder.joint_input_dim) + norm.eps
        ).to(dtype=linear_sum.dtype)
        projected = linear_sum * inverse_rms.unsqueeze(-1)
        if projection.bias is not None:
            projected = projected + projection.bias
        return candle_encoder._finish_embedding(
            candle_encoder._activate_projected(projected)
        )

    def forward(
        self,
        raw_window: torch.Tensor,
        candle_encoder: CandleEncoder,
        *,
        collect_aux: bool,
        materialize_aux: bool = True,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor | None]]:
        """Keep the numeric route independent of diagnostic materialization.

        ``collect_aux`` also selects the established full-aux arithmetic route.
        A completed signal may omit diagnostic values, but must not thereby
        switch to the differently ordered algebraic no-aux contraction. None
        explicitly records an unmaterialized diagnostic; default calls still
        return every original tensor for training and explainability.
        """
        if raw_window.ndim != 4:
            raise ValueError("raw_window must have shape [B,L,S,F]")
        if int(raw_window.size(1)) != self.lookback:
            raise ValueError(
                f"expected temporal lookback={self.lookback}, "
                f"got {int(raw_window.size(1))}"
            )
        if int(raw_window.size(-1)) != candle_encoder.num_features:
            raise ValueError(
                f"expected raw feature width={candle_encoder.num_features}, "
                f"got {int(raw_window.size(-1))}"
            )
        if not isinstance(candle_encoder.input_norm, PortfolioRMSNorm):
            raise RuntimeError(
                "temporal_basis_input='input_features' currently requires "
                "norm_type='rmsnorm' for the exact fused wide projection"
            )
        if candle_encoder.extra_continuous_features != self.extra_feature_dim:
            raise RuntimeError(
                "CandleEncoder extra feature width does not match temporal basis"
            )

        source, basis_source = self._prepare_source(raw_window, candle_encoder)
        base = candle_encoder._base_joint_features(
            source[:, -1], input_is_normalized=True
        )
        norm = candle_encoder.input_norm
        projection = candle_encoder.joint_projection.proj
        norm_weight = norm.weight.to(device=base.device, dtype=base.dtype)

        if not collect_aux and self.algebraic_contraction:
            return (
                self._forward_algebraic_no_aux(
                    basis_source=basis_source,
                    base=base,
                    candle_encoder=candle_encoder,
                    norm_weight=norm_weight,
                ),
                {},
            )

        base_weighted = base * norm_weight[: candle_encoder.base_joint_input_dim]
        linear_sum = F.linear(
            base_weighted,
            projection.weight[:, : candle_encoder.base_joint_input_dim],
            None,
        )
        squared_sum = base.float().square().sum(dim=-1)
        aux: dict[str, torch.Tensor | None] = {}
        save_values = collect_aux and materialize_aux
        aux_parts: list[torch.Tensor] = [base] if save_values else []
        offset = candle_encoder.base_joint_input_dim

        for family in self.family_names:
            basis = self._basis(family, basis_source)
            component_count = self.family_component_counts[family]
            width = component_count * self.source_dim
            coefficients = torch.einsum(
                "kl,blsf->bksf",
                basis,
                basis_source,
            )
            squared_sum = squared_sum + coefficients.float().square().sum(
                dim=(1, 3)
            )

            feature_weight = norm_weight[offset : offset + width].reshape(
                component_count,
                self.source_dim,
            )
            projection_weight = projection.weight[:, offset : offset + width].reshape(
                projection.out_features,
                component_count,
                self.source_dim,
            )
            effective_weight = projection_weight * feature_weight.unsqueeze(0)
            linear_sum = linear_sum + torch.einsum(
                "okf,bksf->bso",
                effective_weight,
                coefficients,
            )
            if collect_aux:
                aux[f"temporal_basis_{family}_coefficients"] = coefficients if save_values else None
                if save_values:
                    aux_parts.append(
                        coefficients.permute(0, 2, 1, 3).flatten(start_dim=2)
                    )
            offset += width

        inverse_rms = torch.rsqrt(
            squared_sum / float(candle_encoder.joint_input_dim) + norm.eps
        ).to(dtype=linear_sum.dtype)
        projected = linear_sum * inverse_rms.unsqueeze(-1)
        if projection.bias is not None:
            projected = projected + projection.bias
        embedding = candle_encoder._finish_embedding(
            candle_encoder._activate_projected(projected)
        )

        if collect_aux:
            input_features = torch.cat(aux_parts, dim=-1) if save_values else None
            original = candle_encoder._forward_base_with_zero_extra(base) if save_values else None
            aux.update(
                {
                    "temporal_basis_input_features": input_features,
                    "temporal_basis_original_path": original,
                    "temporal_basis_output": embedding if save_values else None,
                }
            )
        return embedding, aux

    def explainability_decomposition(
        self,
        raw_window: torch.Tensor,
        candle_encoder: CandleEncoder,
    ) -> dict[str, object]:
        """Build exact endpoint counterfactuals for every ordinary basis family.

        The wide input uses one shared RMS denominator and a nonlinear CandleEncoder
        activation, so family effects are not additive.  This routine retains the
        production operation order for the full endpoint, then recomputes that same
        path with the original endpoint columns, one basis family, or every basis
        family removed.  It stores only projected family terms rather than every
        ``[B,K,S,F]`` coefficient tensor.
        """

        if raw_window.ndim != 4:
            raise ValueError("raw_window must have shape [B,L,S,F]")
        if int(raw_window.size(1)) != self.lookback:
            raise ValueError(
                f"expected temporal lookback={self.lookback}, "
                f"got {int(raw_window.size(1))}"
            )
        if int(raw_window.size(-1)) != candle_encoder.num_features:
            raise ValueError(
                f"expected raw feature width={candle_encoder.num_features}, "
                f"got {int(raw_window.size(-1))}"
            )
        if not isinstance(candle_encoder.input_norm, PortfolioRMSNorm):
            raise RuntimeError(
                "input-feature temporal-basis explainability requires rmsnorm"
            )

        source, basis_source = self._prepare_source(raw_window, candle_encoder)
        base = candle_encoder._base_joint_features(
            source[:, -1], input_is_normalized=True
        )
        norm = candle_encoder.input_norm
        projection = candle_encoder.joint_projection.proj
        norm_weight = norm.weight.to(device=base.device, dtype=base.dtype)
        base_weighted = base * norm_weight[: candle_encoder.base_joint_input_dim]
        base_linear = F.linear(
            base_weighted,
            projection.weight[:, : candle_encoder.base_joint_input_dim],
            None,
        )
        base_squared = base.float().square().sum(dim=-1)

        family_linear: dict[str, torch.Tensor] = {}
        family_squared: dict[str, torch.Tensor] = {}
        family_projection_weights: dict[str, torch.Tensor] = {}
        family_kernels: dict[str, torch.Tensor] = {}
        offset = candle_encoder.base_joint_input_dim
        for family in self.family_names:
            basis = self._basis(family, basis_source)
            component_count = self.family_component_counts[family]
            width = component_count * self.source_dim
            coefficients = torch.einsum("kl,blsf->bksf", basis, basis_source)
            feature_weight = norm_weight[offset : offset + width].reshape(
                component_count,
                self.source_dim,
            )
            projection_weight = projection.weight[:, offset : offset + width].reshape(
                projection.out_features,
                component_count,
                self.source_dim,
            )
            effective_weight = projection_weight * feature_weight.unsqueeze(0)
            family_linear[family] = torch.einsum(
                "okf,bksf->bso",
                effective_weight,
                coefficients,
            )
            family_squared[family] = coefficients.float().square().sum(dim=(1, 3))
            family_projection_weights[family] = effective_weight
            family_kernels[family] = torch.einsum(
                "okf,kl->olf",
                effective_weight.float(),
                basis.float(),
            )
            offset += width
            del coefficients

        def encode_endpoint(
            *,
            include_base: bool,
            excluded_family: str | None = None,
        ) -> torch.Tensor:
            linear_sum = base_linear.clone() if include_base else torch.zeros_like(base_linear)
            squared_sum = base_squared.clone() if include_base else torch.zeros_like(base_squared)
            for family in self.family_names:
                if family == excluded_family:
                    continue
                linear_sum = linear_sum + family_linear[family]
                squared_sum = squared_sum + family_squared[family]
            inverse_rms = torch.rsqrt(
                squared_sum / float(candle_encoder.joint_input_dim) + norm.eps
            ).to(dtype=linear_sum.dtype)
            projected = linear_sum * inverse_rms.unsqueeze(-1)
            if projection.bias is not None:
                projected = projected + projection.bias
            return candle_encoder._finish_embedding(
                candle_encoder._activate_projected(projected)
            )

        full = encode_endpoint(include_base=True)
        family_ablated = {
            family: encode_endpoint(include_base=True, excluded_family=family)
            for family in self.family_names
        }
        original_ablated = encode_endpoint(include_base=False)
        all_basis_ablated = candle_encoder._forward_base_with_zero_extra(base)
        production_full, _ = self(raw_window, candle_encoder, collect_aux=False)
        return {
            # Basis diagnostics must keep their feature axis aligned to the
            # continuous-only basis source.  The complete source is retained
            # separately because the ordinary endpoint still includes learned
            # categorical embeddings.
            "source": basis_source,
            "full_source": source,
            "continuous_feature_indices": candle_encoder.continuous_feature_indices,
            "base": base,
            "full": full,
            "production_full": production_full,
            "family_ablated": family_ablated,
            "original_ablated": original_ablated,
            "all_basis_ablated": all_basis_ablated,
            "family_projection_weights": family_projection_weights,
            "family_kernels": family_kernels,
            "original_projection_weight": (
                projection.weight[:, : candle_encoder.base_joint_input_dim]
                * norm_weight[: candle_encoder.base_joint_input_dim].unsqueeze(0)
            ),
        }


class FinancialTransformerModel(TransformerBasePortfolioModel):
    """Transformer whose raw-feature stem is a learned joint Candle Encoder."""

    _supports_temporal_basis_input_features = True

    def __init__(
        self,
        *args,
        candle_dropout: float = 0.0,
        causal_feature_rms_normalization: bool = False,
        causal_feature_window_rms_normalization: bool = False,
        window_rms_observation_pairs: Sequence[tuple[int, int]] | None = None,
        window_rms_passthrough_indices: Sequence[int] | None = None,
        window_rms_epsilon: float = 1.0e-6,
        causal_feature_compression: str = "none",
        causal_feature_compression_indices: Sequence[int] | None = None,
        feature_bottleneck_dim: int = 0,
        feature_svd_components: int = 0,
        temporal_basis_algebraic_contraction: bool = False,
        temporal_basis_fp32_contraction: bool = False,
        temporal_blocks_fp32: bool = False,
        portfolio_blocks_fp32: bool = False,
        candle_projection_fp32: bool = False,
        factorized_compact_projection: bool = False,
        factorized_sparse_projection: bool = False,
        factorized_sparse_cache_bytes: int = 8 * 1024**3,
        factorized_compact_stream_chunk_bytes: int = 0,
        factorized_input_compile: bool = True,
        factorized_frozen_encoder_cache_bytes: int = 0,
        daily_context_num_features: int = 0,
        daily_context_categorical_feature_indices: Sequence[int] | None = None,
        daily_context_lookback: int = 1,
        daily_context_layers: int = 0,
        daily_context_pooling: str = "last",
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.factorized_input_compile=bool(factorized_input_compile)
        self.factorized_frozen_encoder_cache_bytes = int(factorized_frozen_encoder_cache_bytes)
        if self.factorized_frozen_encoder_cache_bytes < 0:
            raise ValueError("frozen encoder cache requires nonnegative bytes")
        self.factorized_compact_projection=bool(factorized_compact_projection)
        self.factorized_sparse_projection=bool(factorized_sparse_projection)
        self.factorized_sparse_cache_bytes=int(factorized_sparse_cache_bytes)
        if self.factorized_sparse_cache_bytes < 1:
            raise ValueError("sparse source cache requires a positive byte budget")
        if self.factorized_sparse_projection and not self.factorized_compact_projection:
            raise ValueError("sparse projection requires the admitted compact FP32 stem")
        self.factorized_compact_stream_chunk_bytes=int(factorized_compact_stream_chunk_bytes)
        if self.factorized_compact_stream_chunk_bytes < 0 or (
            self.factorized_compact_stream_chunk_bytes and not self.factorized_compact_projection
        ):
            raise ValueError("compact stream budget requires nonnegative bytes and compact projection")
        if self.factorized_compact_projection and (
                not candle_projection_fp32 or self.temporal_basis_families
                or feature_bottleneck_dim or feature_svd_components
                or self.categorical_feature_indices or daily_context_num_features
                or causal_feature_window_rms_normalization
                or causal_feature_compression != "none"):
            raise ValueError("factorized compact projection requires no basis/bottleneck, continuous FP32 input")
        if feature_svd_components and self.temporal_basis_families:
            raise ValueError("feature SVD does not append temporal basis banks")
        self.temporal_blocks_fp32 = bool(temporal_blocks_fp32)
        self.portfolio_blocks_fp32 = bool(portfolio_blocks_fp32)
        if temporal_basis_fp32_contraction:
            if not self._raw_temporal_basis_enabled():
                raise ValueError("FP32 basis contraction requires the explicit raw_features basis experiment")
            self.temporal_basis_feature_encoder.fp32_contraction=True
        self.temporal_basis_input_feature_builder = (
            TemporalBasisInputFeatureBuilder(
                lookback=self.lookback,
                source_dim=(
                    int(feature_bottleneck_dim)
                    if int(feature_bottleneck_dim) > 0
                    else self.num_features
                    - len(self.categorical_feature_indices)
                ),
                families=self.temporal_basis_families,
                disabled_families=self.temporal_basis_disabled_families,
                components=self.temporal_basis_components,
                components_by_family=self.temporal_basis_components_by_family,
                novelty_threshold=self.temporal_basis_novelty_threshold,
                sanitize_inputs=self.sanitize_inputs,
                basis_overrides=self.temporal_basis_overrides,
                algebraic_contraction=temporal_basis_algebraic_contraction,
            )
            if (
                self.temporal_basis_families
                and self.temporal_basis_input == "input_features"
            )
            else None
        )
        if causal_feature_window_rms_normalization and (
            self.temporal_basis_input_feature_builder is None
            or int(daily_context_num_features) > 0
        ):
            raise ValueError(
                "window RMS requires input_features temporal basis without daily context"
            )
        basis_input_width = (
            0
            if self.temporal_basis_input_feature_builder is None
            else self.temporal_basis_input_feature_builder.extra_feature_dim
        )
        self.candle_encoder = CandleEncoder(
            num_features=self.num_features,
            d_model=self.d_model,
            dropout=candle_dropout,
            norm_type=self.norm_type,
            ffn_type=self.ffn_type,
            sanitize_inputs=self.sanitize_inputs,
            categorical_feature_indices=self.categorical_feature_indices,
            categorical_embedding_dim=self.categorical_embedding_dim,
            categorical_embedding_cardinality=self.categorical_embedding_cardinality,
            extra_continuous_features=basis_input_width,
            causal_feature_rms_normalization=(
                causal_feature_rms_normalization
            ),
            causal_feature_window_rms_normalization=(
                causal_feature_window_rms_normalization
            ),
            window_rms_observation_pairs=window_rms_observation_pairs,
            window_rms_passthrough_indices=window_rms_passthrough_indices,
            window_rms_epsilon=window_rms_epsilon,
            causal_feature_compression=causal_feature_compression,
            causal_feature_compression_indices=causal_feature_compression_indices,
            feature_bottleneck_dim=feature_bottleneck_dim,
            feature_svd_components=feature_svd_components,
            projection_fp32=candle_projection_fp32,
        )
        if basis_input_width > 0 and not isinstance(
            self.candle_encoder.input_norm,
            PortfolioRMSNorm,
        ):
            raise ValueError(
                "temporal_basis_input='input_features' requires norm_type='rmsnorm'"
            )

        # CandleEncoder replaces the inherited F -> D projection completely.
        # Removing these modules also prevents unused parameters entering the
        # optimizer or checkpoint.
        del self.feature_proj
        del self.categorical_embeddings
        del self.categorical_proj
        del self.categorical_feature_index_tensor

        self.daily_context_num_features = max(0, int(daily_context_num_features))
        self.daily_context_lookback = max(1, int(daily_context_lookback))
        self.daily_context_layers = max(0, int(daily_context_layers))
        self.daily_context_pooling = self._normalize_pooling(daily_context_pooling)
        # The daily branch has its own encoder, temporal blocks, position
        # table, and shape checks. Its history length is therefore an
        # independent clock and must not be bounded by the minute lookback.
        if self.daily_context_layers > len(self.temporal_blocks):
            raise ValueError(
                "daily_context_layers cannot exceed temporal_layers; "
                f"got daily={self.daily_context_layers} "
                f"temporal={len(self.temporal_blocks)}"
            )
        if self.daily_context_num_features > 0:
            self.daily_context_encoder: CandleEncoder | None = CandleEncoder(
                num_features=self.daily_context_num_features,
                d_model=self.d_model,
                dropout=candle_dropout,
                norm_type=self.norm_type,
                ffn_type=self.ffn_type,
                sanitize_inputs=self.sanitize_inputs,
                categorical_feature_indices=(
                    daily_context_categorical_feature_indices or ()
                ),
                categorical_embedding_dim=self.categorical_embedding_dim,
                categorical_embedding_cardinality=(
                    self.categorical_embedding_cardinality
                ),
            )
            # A separate encoder preserves the ordinary daily feature contract
            # without copying its wide input across all minute rows.  The
            # learned per-channel gate lets optimization decide how much daily
            # state to mix into the causal minute embedding.
            self.daily_context_gate: nn.Parameter | None = nn.Parameter(
                torch.zeros(self.d_model)
            )
            self.daily_context_fusion_norm: nn.Module | None = _make_norm(
                self.d_model, self.norm_type
            )
            if self.daily_context_lookback > 1:
                # A distinct encoder is essential: sharing the minute temporal
                # blocks would force one set of weights to model two clocks
                # with very different autocorrelation and signal-to-noise.
                self.daily_context_temporal_blocks = nn.ModuleList(
                    [
                        deepcopy(block)
                        for block in list(self.temporal_blocks)[
                            : self.daily_context_layers
                        ]
                    ]
                )
                # Cloned minute blocks inherit a RoPE cache sized for the
                # minute lookback. Rebuild only their non-persistent cache for
                # the independent daily clock; learned weights stay identical.
                for block in self.daily_context_temporal_blocks:
                    attention = block.attn
                    rope_cos, rope_sin = _build_rope_cache(
                        self.daily_context_lookback,
                        attention.head_dim,
                        attention.rope_base,
                    )
                    attention.rope_cos_cached = rope_cos
                    attention.rope_sin_cached = rope_sin
                self.daily_context_time_position: nn.Parameter | None = (
                    nn.Parameter(
                        torch.randn(
                            1,
                            self.daily_context_lookback,
                            1,
                            self.d_model,
                        )
                        * 0.02
                    )
                    if self.use_time_pos
                    else None
                )
                self.daily_context_pool_score: nn.Linear | None = (
                    nn.Linear(self.d_model, 1)
                    if self.daily_context_pooling == "attention"
                    else None
                )
                self.daily_context_output_norm: nn.Module | None = _make_norm(
                    self.d_model, self.norm_type
                )
            else:
                self.daily_context_temporal_blocks = nn.ModuleList()
                self.register_parameter("daily_context_time_position", None)
                self.daily_context_pool_score = None
                self.daily_context_output_norm = None
        else:
            self.daily_context_encoder = None
            self.register_parameter("daily_context_gate", None)
            self.daily_context_fusion_norm = None
            self.daily_context_temporal_blocks = nn.ModuleList()
            self.register_parameter("daily_context_time_position", None)
            self.daily_context_pool_score = None
            self.daily_context_output_norm = None

    def set_causal_feature_rms_normalizer(
        self,
        scale: torch.Tensor,
        active_mask: torch.Tensor,
    ) -> None:
        self.candle_encoder.set_causal_feature_rms_normalizer(
            scale,
            active_mask,
        )

    def _encode_daily_context_history(
        self,
        daily_context_features: torch.Tensor,
    ) -> torch.Tensor:
        if self.daily_context_encoder is None:
            raise RuntimeError(
                "financial transformer was not built with daily context features"
            )
        if self.daily_context_lookback == 1:
            if daily_context_features.dim() != 3:
                raise ValueError(
                    "single-row daily context must have shape [D,S,Fd]"
                )
            projected, _aux = self.daily_context_encoder(
                daily_context_features,
                return_aux=False,
            )
            return projected
        if daily_context_features.dim() != 4:
            raise ValueError(
                "daily context history must have shape [D,Ld,S,Fd]"
            )
        days, steps, symbols, features = daily_context_features.shape
        if int(steps) != self.daily_context_lookback:
            raise ValueError(
                f"expected daily context lookback={self.daily_context_lookback}, "
                f"got {int(steps)}"
            )
        if int(features) != self.daily_context_num_features:
            raise ValueError(
                f"expected {self.daily_context_num_features} daily features, "
                f"got {int(features)}"
            )
        projected, _aux = self.daily_context_encoder(
            daily_context_features,
            return_aux=False,
        )
        if self.daily_context_time_position is not None:
            projected = projected + self.daily_context_time_position.to(
                device=projected.device,
                dtype=projected.dtype,
            )
        sequence = (
            projected.permute(0, 2, 1, 3)
            .contiguous()
            .reshape(days * symbols, steps, self.d_model)
        )
        rope_positions = self._temporal_rope_positions(
            int(steps), sequence.device
        )
        for block in self.daily_context_temporal_blocks:
            sequence = self._run_block(
                block,
                sequence,
                None,
                None,
                rope_positions,
                checkpoint_blocks_override=self.checkpoint_blocks,
            )
        if self.daily_context_pooling == "last":
            pooled = sequence[:, -1]
        elif self.daily_context_pooling == "mean":
            pooled = sequence.mean(dim=1)
        else:
            if self.daily_context_pool_score is None:
                raise RuntimeError(
                    "daily context attention pooling is unexpectedly missing"
                )
            scores = self.daily_context_pool_score(sequence).squeeze(-1)
            weights = torch.softmax(scores, dim=1)
            pooled = torch.sum(sequence * weights.unsqueeze(-1), dim=1)
        if self.daily_context_output_norm is not None:
            pooled = self.daily_context_output_norm(pooled)
        return pooled.reshape(days, symbols, self.d_model)

    def encode_daily_context_history(
        self,
        daily_context_features: torch.Tensor,
    ) -> torch.Tensor:
        """Encode one invariant daily history per independent minute session."""

        if self.daily_context_encoder is None:
            raise RuntimeError(
                "financial transformer was not built with daily context features"
            )
        if self.daily_context_lookback == 1:
            expected_rank = 3
        else:
            expected_rank = 4
        if daily_context_features.dim() != expected_rank:
            raise ValueError(
                "daily context features have the wrong history rank; "
                f"expected={expected_rank} got={daily_context_features.dim()}"
            )
        if int(daily_context_features.size(-1)) != self.daily_context_num_features:
            raise ValueError(
                "daily context feature width does not match the model contract"
            )
        if (
            self.daily_context_lookback > 1
            and int(daily_context_features.size(1)) != self.daily_context_lookback
        ):
            raise ValueError(
                "daily context history length does not match the model contract"
            )
        return self._encode_daily_context_history(daily_context_features)

    def _candle_project_features(
        self,
        x: torch.Tensor,
        *,
        return_token_aux: bool,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        return self.candle_encoder(x, return_aux=return_token_aux)

    def _input_basis_enabled(self) -> bool:
        return self.temporal_basis_input_feature_builder is not None

    def candle_diagnostic_aux_fields(self) -> tuple[str, ...]:
        """Inventory of candle and input-basis values the inference option omits."""
        fields = ("candle_tokens", "candle_token_weights", "candle_embedding")
        builder = self.temporal_basis_input_feature_builder
        if builder is None:
            builder = self.temporal_basis_feature_encoder
        if builder is not None:
            fields += tuple(f"temporal_basis_{family}_coefficients" for family in builder.family_names)
            fields += ("temporal_basis_input_features", "temporal_basis_original_path",
                       "temporal_basis_output")
        return fields

    def temporal_basis_input_decomposition_for_explainability(
        self,
        x: torch.Tensor,
        symbol_indices: torch.Tensor | None = None,
    ) -> dict[str, object]:
        """Expose exact ordinary-input basis endpoint interventions."""

        if self.training:
            raise RuntimeError("temporal-basis explainability requires model.eval()")
        if not self._input_basis_enabled():
            raise RuntimeError(
                "Input temporal-basis decomposition requires "
                "temporal_basis_input='input_features'."
            )
        self._check_shapes(x, None, symbol_indices)
        builder = self.temporal_basis_input_feature_builder
        if builder is None:
            raise RuntimeError("input temporal basis builder is unexpectedly missing")
        prepared = self.candle_encoder._window_scaled_features(x)
        ordinary_projected, _ = self.candle_encoder(prepared, return_aux=False)
        decomposition = builder.explainability_decomposition(prepared, self.candle_encoder)
        decomposition["ordinary_projected"] = ordinary_projected
        decomposition["symbol_indices"] = symbol_indices
        return decomposition

    def _candle_project_window_features(
        self,
        x: torch.Tensor,
        *,
        return_token_aux: bool,
        materialize_aux: bool = True,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor | None]]:
        """Encode a window with its causal coefficients as endpoint columns."""

        prepared = self.candle_encoder._window_scaled_features(x)
        h, _ = self.candle_encoder(prepared, return_aux=False)
        basis_encoder = self.temporal_basis_input_feature_builder
        if basis_encoder is None:
            if not return_token_aux:
                return h, {}
            if not materialize_aux:
                return h, dict.fromkeys(
                    ("candle_tokens", "candle_token_weights", "candle_embedding")
                )
            return h, {
                "candle_tokens": h.unsqueeze(-2),
                "candle_token_weights": h.new_ones(*h.shape[:-1], 1),
                "candle_embedding": h,
            }

        endpoint, basis_aux = basis_encoder(
            prepared,
            self.candle_encoder,
            collect_aux=return_token_aux,
            materialize_aux=materialize_aux,
        )
        h = torch.cat((h[:, :-1], endpoint.unsqueeze(1)), dim=1)
        if not return_token_aux:
            return h, {}
        if not materialize_aux:
            return h, {
                **dict.fromkeys(("candle_tokens", "candle_token_weights", "candle_embedding")),
                **basis_aux,
            }
        token_aux = {
            "candle_tokens": h.unsqueeze(-2),
            "candle_token_weights": h.new_ones(*h.shape[:-1], 1),
            "candle_embedding": h,
        }
        token_aux.update(basis_aux)
        return h, token_aux

    def _project_features(self, x: torch.Tensor) -> torch.Tensor:
        projected, _aux = self._candle_project_features(x, return_token_aux=False)
        return projected

    def _apply_temporal_blocks(self, h: torch.Tensor, *, keep_all_steps: bool = False) -> torch.Tensor:
        # BF16 temporal GEMMs can round differently when an independent stock
        # axis is split. A small upstream FP32 normalization difference may
        # cross a BF16 rounding boundary and be amplified by allocation. Keep
        # this opt-in island identical for dense and factorized callers; do not
        # change the head AMP policy, parameter storage, or attention topology.
        if self.temporal_blocks_fp32:
            with torch.autocast(h.device.type, enabled=False):
                return super()._apply_temporal_blocks(h.float(), keep_all_steps=keep_all_steps)
        return super()._apply_temporal_blocks(h, keep_all_steps=keep_all_steps)

    def _forward_latent_or_market_from_stock_embeddings(self, z_base, safe_mask, **kwargs):
        if self.portfolio_blocks_fp32:
            with torch.autocast(z_base.device.type, enabled=False):
                return super()._forward_latent_or_market_from_stock_embeddings(
                    z_base.float(), safe_mask, **kwargs)
        return super()._forward_latent_or_market_from_stock_embeddings(z_base, safe_mask, **kwargs)

    def _forward_market_token_from_stock_embeddings(self, z_base, safe_mask, **kwargs):
        if self.portfolio_blocks_fp32:
            with torch.autocast(z_base.device.type, enabled=False):
                return super()._forward_market_token_from_stock_embeddings(z_base.float(), safe_mask, **kwargs)
        return super()._forward_market_token_from_stock_embeddings(z_base, safe_mask, **kwargs)

    def _portfolio_outputs_from_stock_embeddings(self, z_stock, mask_bool, aux, **kwargs):
        if self.portfolio_blocks_fp32:
            with torch.autocast(z_stock.device.type, enabled=False):
                return super()._portfolio_outputs_from_stock_embeddings(z_stock.float(), mask_bool, aux, **kwargs)
        return super()._portfolio_outputs_from_stock_embeddings(z_stock, mask_bool, aux, **kwargs)

    def forward_from_panel_slab(self,feature_slab,mask=None,temperature=None,
                               return_aux=None,symbol_indices=None,portfolio_context=None):
        if getattr(feature_slab,"_stockagent_factorized_slab",False):
            from stockagent.models.factorized_input import forward_factorized_slab
            if mask is None:raise ValueError("factorized streaming requires the ordinary executable mask")
            return forward_factorized_slab(self,feature_slab,mask,temperature=temperature,
                return_aux=return_aux,symbol_indices=symbol_indices,portfolio_context=portfolio_context)
        if hasattr(self, "decision_rate"):
            raise ValueError("decision-rate research requires a complete factorized slab")
        return super().forward_from_panel_slab(feature_slab,mask,temperature=temperature,
            return_aux=return_aux,symbol_indices=symbol_indices,portfolio_context=portfolio_context)

    def forward_from_factorized_live_window(self, window, mask, **kwargs):
        from stockagent.models.factorized_input import forward_factorized_live_window
        return forward_factorized_live_window(self, window, mask, **kwargs)

    def _prepare_raw_temporal_basis_source(
        self,
        source: torch.Tensor,
    ) -> torch.Tensor | None:
        """Keep the raw-basis path on the same normalized feature contract."""

        if not self._raw_temporal_basis_enabled():
            return None
        encoder = self.temporal_basis_feature_encoder
        if encoder is None:
            raise RuntimeError("raw temporal basis encoder is unexpectedly missing")
        prepared = encoder.prepare_source(source)
        return self.candle_encoder._normalize_raw_features(prepared)

    def _embed_windowed_from_panel_slab(
        self,
        feature_slab: torch.Tensor,
        symbol_indices: torch.Tensor | None = None,
    ) -> torch.Tensor:
        if self.candle_encoder.causal_feature_window_rms_normalization:
            raw_windows = feature_slab.unfold(0, self.lookback, 1).permute(
                0, 3, 1, 2
            )
            h, _ = self._candle_project_window_features(
                raw_windows, return_token_aux=False
            )
            return self._add_window_positions(
                h, int(feature_slab.size(1)), symbol_indices
            )
        if not self._input_basis_enabled():
            return super()._embed_windowed_from_panel_slab(
                feature_slab,
                symbol_indices,
            )
        projected = self._project_features(feature_slab)
        h = projected.unfold(0, self.lookback, 1).permute(
            0, 3, 1, 2
        ).contiguous()
        raw_windows = feature_slab.unfold(0, self.lookback, 1).permute(
            0, 3, 1, 2
        )
        basis_encoder = self.temporal_basis_input_feature_builder
        if basis_encoder is None:
            raise RuntimeError("input temporal basis encoder is unexpectedly missing")
        endpoint, _ = basis_encoder(
            raw_windows,
            self.candle_encoder,
            collect_aux=False,
        )
        h = torch.cat((h[:, :-1], endpoint.unsqueeze(1)), dim=1)
        return self._add_window_positions(
            h,
            int(feature_slab.size(1)),
            symbol_indices,
        )

    def _embed_windowed_from_batched_panel_slabs(
        self,
        feature_slabs: torch.Tensor,
        symbol_indices: torch.Tensor | None = None,
    ) -> torch.Tensor:
        if self.candle_encoder.causal_feature_window_rms_normalization:
            raw_windows = feature_slabs.unfold(1, self.lookback, 1).permute(
                0, 1, 4, 2, 3
            )
            days, decision_rows, lookback, symbols, features = raw_windows.shape
            windows = raw_windows.reshape(
                days * decision_rows, lookback, symbols, features
            )
            h, _ = self._candle_project_window_features(
                windows, return_token_aux=False
            )
            return self._add_window_positions(
                h, int(feature_slabs.size(2)), symbol_indices
            )
        if not self._input_basis_enabled():
            return super()._embed_windowed_from_batched_panel_slabs(
                feature_slabs,
                symbol_indices,
            )
        projected = self._project_features(feature_slabs)
        projected_windows = projected.unfold(1, self.lookback, 1).permute(
            0, 1, 4, 2, 3
        )
        raw_windows = feature_slabs.unfold(1, self.lookback, 1).permute(
            0, 1, 4, 2, 3
        )
        days, decision_rows, lookback, symbols, width = projected_windows.shape
        h = projected_windows.reshape(
            days * decision_rows,
            lookback,
            symbols,
            width,
        ).contiguous()
        raw_windows = raw_windows.reshape(
            days * decision_rows,
            lookback,
            symbols,
            int(feature_slabs.size(-1)),
        )
        basis_encoder = self.temporal_basis_input_feature_builder
        if basis_encoder is None:
            raise RuntimeError("input temporal basis encoder is unexpectedly missing")
        endpoint, _ = basis_encoder(
            raw_windows,
            self.candle_encoder,
            collect_aux=False,
        )
        h = torch.cat((h[:, :-1], endpoint.unsqueeze(1)), dim=1)
        return self._add_window_positions(
            h,
            int(feature_slabs.size(2)),
            symbol_indices,
        )

    def _embed_windowed_from_panel(
        self,
        features: torch.Tensor,
        date_indices: torch.Tensor,
        symbol_indices: torch.Tensor | None = None,
    ) -> torch.Tensor:
        if not self._input_basis_enabled():
            return super()._embed_windowed_from_panel(
                features,
                date_indices,
                symbol_indices,
            )
        endpoints = date_indices.to(device=features.device, dtype=torch.long)
        batch_rows = int(endpoints.numel())
        if batch_rows <= 0:
            h = self.candle_encoder.candle_query.new_empty(
                (0, self.lookback, int(features.size(1)), self.d_model)
            )
            return self._add_window_positions(
                h,
                int(features.size(1)),
                symbol_indices,
            )
        if batch_rows == 1 or bool(
            torch.all(endpoints[1:] - endpoints[:-1] == 1).detach().cpu().item()
        ):
            start = int(endpoints[0].detach().cpu().item()) - self.lookback + 1
            end = int(endpoints[-1].detach().cpu().item()) + 1
            return self._embed_windowed_from_panel_slab(
                features.narrow(0, start, end - start),
                symbol_indices,
            )
        offsets = torch.arange(
            self.lookback - 1,
            -1,
            -1,
            device=features.device,
            dtype=torch.long,
        )
        window_indices = endpoints[:, None] - offsets[None, :]
        windows = features.index_select(0, window_indices.reshape(-1)).reshape(
            batch_rows,
            self.lookback,
            int(features.size(1)),
            int(features.size(2)),
        )
        h, _ = self._candle_project_window_features(
            windows,
            return_token_aux=False,
        )
        return self._add_window_positions(
            h,
            int(features.size(1)),
            symbol_indices,
        )

    @staticmethod
    def _attach_candle_aux(output, token_aux: dict[str, torch.Tensor], return_aux: bool | None):
        if not token_aux:
            return output
        if return_aux is True and isinstance(output, tuple) and len(output) == 3:
            weights, scores, aux = output
            merged = dict(aux)
            merged.update(token_aux)
            return weights, scores, merged
        if return_aux is None and isinstance(output, dict):
            output = dict(output)
            if "aux" in output and isinstance(output["aux"], dict):
                aux = dict(output["aux"])
                aux.update(token_aux)
                output["aux"] = aux
                output.update(token_aux)
            return output
        return output

    def forward(
        self,
        x: torch.Tensor,
        mask: torch.Tensor | None = None,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        symbol_indices: torch.Tensor | None = None,
        return_scores: bool = False,
        portfolio_context: dict[str, torch.Tensor] | None = None,
        materialize_candle_aux: bool = True,
    ):
        if hasattr(self, "decision_rate"):
            raise ValueError("decision-rate research requires a complete factorized slab")
        # Per-call, inference-only selection: never change a shared model flag,
        # its state_dict, training gradients or the default explainability ABI.
        if not materialize_candle_aux and (self.training or not torch.is_inference_mode_enabled()):
            raise RuntimeError("omitting candle diagnostics requires eval and inference mode")
        self._check_shapes(x, mask, symbol_indices)
        if mask is None:
            mask_bool = torch.ones(x.size(0), x.size(2), dtype=torch.bool, device=x.device)
        else:
            mask_bool = mask.to(device=x.device, dtype=torch.bool)
        collect_token_aux = bool(
            return_aux is True or (return_aux is None and self.return_aux and self.return_aux_details)
        )
        h, token_aux = self._candle_project_window_features(
            x,
            return_token_aux=collect_token_aux,
            materialize_aux=materialize_candle_aux,
        )
        h = self._add_window_positions(h, int(x.size(2)), symbol_indices)
        raw_basis_source = self._prepare_raw_temporal_basis_source(x)
        output = self._forward_embedded(
            h,
            mask_bool,
            temperature=temperature,
            return_aux=return_aux,
            return_scores=return_scores,
            temporal_basis_source=raw_basis_source,
            portfolio_context=portfolio_context,
            materialize_basis_aux=materialize_candle_aux,
        )
        return self._attach_candle_aux(output, token_aux, return_aux)

    def forward_from_batched_panel_slabs_with_daily_context(
        self,
        feature_slabs: torch.Tensor,
        daily_context_features: torch.Tensor,
        mask: torch.Tensor | None = None,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        symbol_indices: torch.Tensor | None = None,
    ):
        """Fuse a separately encoded causal daily history into minute slabs.

        ``feature_slabs`` is ``[D,U,S,Fm]``. Daily context is ``[D,S,Fd]`` for
        the legacy one-row contract or ``[D,Ld,S,Fd]`` for the dual-timescale
        contract. The daily branch is pooled once before its embedding is
        broadcast across minute rows.
        """

        self._check_batched_panel_slab_shapes(feature_slabs, mask, symbol_indices)
        if self.daily_context_encoder is None or self.daily_context_gate is None:
            raise RuntimeError(
                "financial transformer was not built with daily context features"
            )
        expected = (
            (
                int(feature_slabs.size(0)),
                int(feature_slabs.size(2)),
                self.daily_context_num_features,
            )
            if self.daily_context_lookback == 1
            else (
                int(feature_slabs.size(0)),
                self.daily_context_lookback,
                int(feature_slabs.size(2)),
                self.daily_context_num_features,
            )
        )
        if tuple(daily_context_features.shape) != expected:
            raise ValueError(
                "daily context features do not match the configured causal "
                "history shape; "
                f"expected {expected}, got {tuple(daily_context_features.shape)}"
            )
        context_projected = self.encode_daily_context_history(
            daily_context_features
        )
        return self.forward_from_batched_panel_slabs_with_encoded_daily_context(
            feature_slabs,
            context_projected,
            mask,
            temperature=temperature,
            return_aux=return_aux,
            symbol_indices=symbol_indices,
        )

    def forward_from_batched_panel_slabs_with_encoded_daily_context(
        self,
        feature_slabs: torch.Tensor,
        encoded_daily_context: torch.Tensor,
        mask: torch.Tensor | None = None,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        symbol_indices: torch.Tensor | None = None,
    ):
        """Fuse one pre-encoded daily state into all minute decision rows."""

        self._check_batched_panel_slab_shapes(feature_slabs, mask, symbol_indices)
        expected = (
            int(feature_slabs.size(0)),
            int(feature_slabs.size(2)),
            self.d_model,
        )
        if tuple(encoded_daily_context.shape) != expected:
            raise ValueError(
                "encoded daily context does not match minute slabs; "
                f"expected {expected}, got {tuple(encoded_daily_context.shape)}"
            )
        minute_projected = self._project_features(feature_slabs)
        gate = torch.sigmoid(self.daily_context_gate).to(
            dtype=minute_projected.dtype
        )
        fused = minute_projected + (
            encoded_daily_context.to(dtype=minute_projected.dtype).unsqueeze(1)
            * gate.view(1, 1, 1, -1)
        )
        if self.daily_context_fusion_norm is not None:
            fused = self.daily_context_fusion_norm(fused)
        windows = fused.unfold(1, self.lookback, 1)
        h = windows.permute(0, 1, 4, 2, 3).contiguous()
        days, decision_rows, lookback, symbols, width = h.shape
        h = h.reshape(days * decision_rows, lookback, symbols, width)
        basis_encoder = self.temporal_basis_input_feature_builder
        if basis_encoder is not None:
            raw_windows = feature_slabs.unfold(1, self.lookback, 1).permute(
                0, 1, 4, 2, 3
            ).reshape(
                days * decision_rows,
                lookback,
                symbols,
                int(feature_slabs.size(-1)),
            )
            endpoint, _ = basis_encoder(
                raw_windows,
                self.candle_encoder,
                collect_aux=False,
            )
            endpoint_context = encoded_daily_context.to(
                dtype=endpoint.dtype
            ).unsqueeze(1).expand(
                days,
                decision_rows,
                symbols,
                self.d_model,
            ).reshape(days * decision_rows, symbols, self.d_model)
            endpoint = endpoint + endpoint_context * gate.view(1, 1, -1)
            if self.daily_context_fusion_norm is not None:
                endpoint = self.daily_context_fusion_norm(endpoint)
            h = torch.cat((h[:, :-1], endpoint.unsqueeze(1)), dim=1)
        h = self._add_window_positions(
            h,
            int(feature_slabs.size(2)),
            symbol_indices,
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
        )
