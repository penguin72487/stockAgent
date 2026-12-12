"""Epoch telemetry formatting and the phase-boundary distributed reduction.

The trainer retains event flushing, process coordination and the public timing
dataclass so checkpoint identities and existing consumer imports remain stable.
"""
from __future__ import annotations

import os
from typing import TYPE_CHECKING

import torch
import torch.distributed as dist

if TYPE_CHECKING:
    from stockagent.training.trainer import TimingBreakdown


def epoch_max_rank_wall_times(
    payload: dict, device: torch.device, *, distributed: bool,
) -> dict[str, float]:
    """One phase-boundary reduction, not hot-path CUDA profiling/synchronization."""
    elapsed = torch.tensor(
        [float(payload.get("epoch_total_s", 0.0)),
         float(payload.get("train_total_s", 0.0))],
        dtype=torch.float64, device=device,
    )
    if distributed:
        dist.all_reduce(elapsed, op=dist.ReduceOp.MAX)
    max_epoch, max_train = elapsed.cpu().tolist()
    return {"epoch_max_rank_s": max_epoch, "train_max_rank_s": max_train}


def _cuda_allocator_curve_payload() -> dict[str, int]:
    """Opt-in process-local allocator evidence without initializing CUDA."""
    if os.environ.get("STOCKAGENT_CUDA_ALLOCATOR_TELEMETRY", "0") != "1":
        return {}
    if not torch.cuda.is_initialized():
        return {}
    device = torch.cuda.current_device()
    stats = torch.cuda.memory_stats(device)
    fields = {
        "allocated_bytes": "allocated_bytes.all.current",
        "active_bytes": "active_bytes.all.current",
        "reserved_bytes": "reserved_bytes.all.current",
        "inactive_split_bytes": "inactive_split_bytes.all.current",
        "peak_allocated_bytes": "allocated_bytes.all.peak",
        "peak_reserved_bytes": "reserved_bytes.all.peak",
        "num_alloc_retries": "num_alloc_retries",
        "num_ooms": "num_ooms",
    }
    payload = {
        "cuda_allocator_device": int(device),
        "cuda_allocator_process_rank": int(dist.get_rank()) if dist.is_initialized() else 0,
        **{f"cuda_allocator_{name}": int(stats.get(key, 0)) for name, key in fields.items()},
    }
    # Host pinning has its own allocator: device empty_cache does not measure
    # or release it. Observe owned (active + cached) separately from active
    # bytes, without synchronizing transfers or changing their lifetimes.
    host_stats = getattr(torch.cuda.memory, "host_memory_stats", None)
    if callable(host_stats):
        host = host_stats()
        host_fields = {
            "owned_bytes": "allocated_bytes.current",
            "active_bytes": "active_bytes.current",
            "peak_owned_bytes": "allocated_bytes.peak",
            "peak_active_bytes": "active_bytes.peak",
            "num_host_alloc": "num_host_alloc",
            "num_host_free": "num_host_free",
        }
        payload.update({f"host_pinned_allocator_{name}": int(host[key])
                        for name, key in host_fields.items() if key in host})
    return payload


def format_epoch_timing(
    *,
    train_timing: TimingBreakdown,
    val_timing: TimingBreakdown,
    test_curve_timing: TimingBreakdown,
    val_eval_s: float = 0.0,
    val_loss_s: float = 0.0,
    val_metrics_s: float | None = None,
    test_curve_s: float = 0.0,
    test_curve_loss_s: float = 0.0,
    fold_checkpoint_save_s: float = 0.0,
    group_checkpoint_save_s: float = 0.0,
    checkpoint_save_s: float = 0.0,
    scheduler_s: float = 0.0,
    progress_update_s: float = 0.0,
    curve_record_s: float = 0.0,
    scalar_sync_s: float = 0.0,
    cuda_sync_s: float = 0.0,
    gc_s: float = 0.0,
    parallel_eval_overlap_s: float = 0.0,
    epoch_wall_s: float | None = None,
    timing_synchronized: bool = False,
    backtest_compile_stats: dict[str, int] | None = None,
    backtest_prep_compile_stats: dict[str, int] | None = None,
    tw_dual_session_compile_stats: dict[str, int] | None = None,
    day_trade_carry_compile_stats: dict[str, int] | None = None,
    train_day_trade_carry_compile_stats: dict[str, int] | None = None,
    backtest_runtime_stats: dict[str, float] | None = None,
    train_backtest_runtime_stats: dict[str, float] | None = None,
    loss_runtime_stats: dict[str, float] | None = None,
) -> dict[str, float | int]:
    from stockagent.backtest.futures_cuda_graph import get_futures_cuda_graph_stats

    backtest_compile_stats = backtest_compile_stats or {}
    backtest_prep_compile_stats = backtest_prep_compile_stats or {}
    tw_dual_session_compile_stats = tw_dual_session_compile_stats or {}
    backtest_runtime_stats = backtest_runtime_stats or {}
    train_backtest_runtime_stats = train_backtest_runtime_stats or backtest_runtime_stats
    loss_runtime_stats = loss_runtime_stats or {}
    batches = max(1, int(train_timing.batches))
    bt_calls = max(1.0, float(backtest_runtime_stats.get("calls", 0.0)))

    def _avg_ms(value_s: float) -> float:
        return float(value_s) * 1000.0 / float(batches)

    def _bt_avg_ms(key: str) -> float:
        return float(backtest_runtime_stats.get(key, 0.0)) * 1000.0 / bt_calls

    def _train_bt_avg_batch_ms(key: str) -> float:
        return float(train_backtest_runtime_stats.get(key, 0.0)) * 1000.0 / float(batches)

    def _train_bt_avg_call_ms(key: str) -> float:
        calls = max(1.0, float(train_backtest_runtime_stats.get("calls", 0.0)))
        return float(train_backtest_runtime_stats.get(key, 0.0)) * 1000.0 / calls

    gradient_norm_observations = max(
        0, int(train_timing.gradient_norm_observations)
    )
    gradient_norm_mean = (
        float(train_timing.gradient_norm_before_clip_sum)
        / float(gradient_norm_observations)
        if gradient_norm_observations > 0
        else 0.0
    )

    def _loss_avg_ms(key: str) -> float:
        return float(loss_runtime_stats.get(key, 0.0)) * 1000.0 / float(batches)

    def _timing_ms_per_call(total_s: float, calls: int | float) -> float:
        denom = max(1.0, float(calls))
        return float(total_s) * 1000.0 / denom

    def _epoch_percent(value_s: float) -> float:
        return float(value_s) * 100.0 / max(1e-12, float(epoch_total_s))

    train_prepare_child_s = (
        float(train_timing.prepare_index_build_s)
        + float(train_timing.prepare_window_slice_s)
        + float(train_timing.prepare_feature_gather_s)
        + float(train_timing.prepare_target_gather_s)
        + float(train_timing.prepare_mask_build_s)
        + float(train_timing.prepare_nan_fill_s)
        + float(train_timing.prepare_dtype_cast_s)
        + float(train_timing.prepare_contiguous_s)
        + float(train_timing.prepare_clone_s)
        + float(train_timing.prepare_device_move_s)
    )
    train_prepare_unaccounted_s = float(train_timing.batch_prepare_s) - train_prepare_child_s

    val_metrics_value = float(val_loss_s if val_metrics_s is None else val_metrics_s)
    checkpoint_total_s = (
        float(checkpoint_save_s)
        + float(fold_checkpoint_save_s)
        + float(group_checkpoint_save_s)
    )
    measured_total_s = (
        float(train_timing.total_s)
        + float(val_eval_s)
        + val_metrics_value
        + float(test_curve_s)
        + checkpoint_total_s
        + float(scheduler_s)
        + float(progress_update_s)
        + float(curve_record_s)
        + float(scalar_sync_s)
        + float(cuda_sync_s)
        + float(gc_s)
        - max(0.0, float(parallel_eval_overlap_s))
    )
    epoch_total_s = float(epoch_wall_s) if epoch_wall_s is not None else measured_total_s
    unattributed_s = max(0.0, epoch_total_s - measured_total_s)
    return {
        **_cuda_allocator_curve_payload(),
        "train_batches": int(train_timing.batches),
        "train_optimizer_steps": int(train_timing.optimizer_steps),
        "timing_synchronized": int(bool(timing_synchronized)),
        "train_total_s": float(train_timing.total_s),
        "train_return_adjoint_record_s": float(train_timing.return_adjoint_record_s),
        "train_return_adjoint_metric_s": float(train_timing.return_adjoint_metric_s),
        "train_return_adjoint_replay_max_abs_error": float(train_timing.return_adjoint_replay_max_abs_error),
        **{f"train_multiobjective_{key}": float(value)
           for key, value in train_timing.multiobjective_diagnostics.items()},
        "train_resident_input_cache_hits": train_timing.resident_input_cache_hits,
        "train_resident_input_cache_misses": train_timing.resident_input_cache_misses,
        "train_resident_input_cache_bytes": train_timing.resident_input_cache_bytes,
        "train_deferred_validation_checks": train_timing.deferred_validation_checks,
        "train_deferred_validation_retries": train_timing.deferred_validation_retries,
        "train_total_ms_per_batch": _avg_ms(train_timing.total_s),
        "train_fetch_ms_per_batch": _avg_ms(train_timing.fetch_s),
        "train_transfer_ms_per_batch": _avg_ms(train_timing.transfer_s),
        "train_batch_prepare_ms_per_batch": _avg_ms(train_timing.batch_prepare_s),
        "train_prepare_index_build_ms_per_batch": _avg_ms(train_timing.prepare_index_build_s),
        "train_prepare_window_slice_ms_per_batch": _avg_ms(train_timing.prepare_window_slice_s),
        "train_prepare_feature_gather_ms_per_batch": _avg_ms(train_timing.prepare_feature_gather_s),
        "train_prepare_target_gather_ms_per_batch": _avg_ms(train_timing.prepare_target_gather_s),
        "train_prepare_mask_build_ms_per_batch": _avg_ms(train_timing.prepare_mask_build_s),
        "train_prepare_nan_fill_ms_per_batch": _avg_ms(train_timing.prepare_nan_fill_s),
        "train_prepare_dtype_cast_ms_per_batch": _avg_ms(train_timing.prepare_dtype_cast_s),
        "train_prepare_contiguous_ms_per_batch": _avg_ms(train_timing.prepare_contiguous_s),
        "train_prepare_clone_ms_per_batch": _avg_ms(train_timing.prepare_clone_s),
        "train_prepare_device_move_ms_per_batch": _avg_ms(train_timing.prepare_device_move_s),
        "train_prepare_panel_slab_batch_ms_per_batch": _avg_ms(train_timing.prepare_panel_slab_batch_s),
        "train_prepare_metadata_batch_ms_per_batch": _avg_ms(train_timing.prepare_metadata_batch_s),
        "train_prepare_materialized_batch_ms_per_batch": _avg_ms(train_timing.prepare_materialized_batch_s),
        "train_prepare_move_windowed_batch_ms_per_batch": _avg_ms(train_timing.prepare_move_windowed_batch_s),
        "train_prepare_unaccounted_ms_per_batch": _avg_ms(train_prepare_unaccounted_s),
        "train_iter_start_sync_ms_per_batch": _avg_ms(train_timing.iter_start_sync_s),
        "train_after_prepare_sync_ms_per_batch": _avg_ms(train_timing.after_prepare_sync_s),
        "train_after_forward_sync_ms_per_batch": _avg_ms(train_timing.after_forward_sync_s),
        "train_after_loss_sync_ms_per_batch": _avg_ms(train_timing.after_loss_sync_s),
        "train_after_backward_sync_ms_per_batch": _avg_ms(train_timing.after_backward_sync_s),
        "train_after_step_sync_ms_per_batch": _avg_ms(train_timing.after_step_sync_s),
        "train_window_materialize_ms_per_batch": _avg_ms(train_timing.window_materialize_s),
        "train_h2d_transfer_ms_per_batch": _avg_ms(train_timing.h2d_transfer_s),
        "train_forward_ms_per_batch": _avg_ms(train_timing.forward_s),
        "train_model_forward_ms_per_batch": _avg_ms(train_timing.model_forward_s),
        "train_model_forward_cuda_ms_per_batch": _avg_ms(train_timing.model_forward_cuda_s),
        "train_factor_aug_ms_per_batch": _avg_ms(train_timing.factor_aug_s),
        "train_factor_aug_cuda_ms_per_batch": _avg_ms(train_timing.factor_aug_cuda_s),
        "train_loss_ms_per_batch": _avg_ms(train_timing.loss_s),
        "train_loss_cuda_ms_per_batch": _avg_ms(train_timing.loss_cuda_s),
        "train_loss_bt_calls": int(train_backtest_runtime_stats.get("calls", 0.0)),
        "train_loss_bt_calls_per_batch": float(train_backtest_runtime_stats.get("calls", 0.0)) / float(batches),
        "train_loss_bt_runtime_ms_per_batch": _train_bt_avg_batch_ms("total_s"),
        "train_loss_bt_runtime_cuda_ms_per_batch": _train_bt_avg_batch_ms("total_cuda_s"),
        "train_loss_bt_prep_ms_per_batch": _train_bt_avg_batch_ms("prep_s"),
        "train_loss_bt_prep_cuda_ms_per_batch": _train_bt_avg_batch_ms("prep_cuda_s"),
        "train_loss_bt_prev_init_ms_per_batch": _train_bt_avg_batch_ms("prev_init_s"),
        "train_loss_bt_prev_init_cuda_ms_per_batch": _train_bt_avg_batch_ms("prev_init_cuda_s"),
        "train_loss_bt_runner_resolve_ms_per_batch": _train_bt_avg_batch_ms("runner_resolve_s"),
        "train_loss_bt_runner_call_ms_per_batch": _train_bt_avg_batch_ms("runner_call_s"),
        "train_loss_bt_runner_call_cuda_ms_per_batch": _train_bt_avg_batch_ms("runner_call_cuda_s"),
        "train_loss_bt_runtime_fallback_ms_per_batch": _train_bt_avg_batch_ms("runtime_fallback_s"),
        "train_loss_bt_checkpoint_ms_per_batch": _train_bt_avg_batch_ms("checkpoint_s"),
        "train_loss_bt_checkpoint_cuda_ms_per_batch": _train_bt_avg_batch_ms("checkpoint_cuda_s"),
        "train_loss_bt_finalize_ms_per_batch": _train_bt_avg_batch_ms("finalize_s"),
        "train_loss_bt_finalize_cuda_ms_per_batch": _train_bt_avg_batch_ms("finalize_cuda_s"),
        "train_loss_bt_runtime_cuda_ms_per_call": _train_bt_avg_call_ms("total_cuda_s"),
        "train_loss_bt_prep_cuda_ms_per_call": _train_bt_avg_call_ms("prep_cuda_s"),
        "train_loss_bt_runner_call_cuda_ms_per_call": _train_bt_avg_call_ms("runner_call_cuda_s"),
        "train_loss_bt_compiled_runner_calls": int(train_backtest_runtime_stats.get("compiled_runner_calls", 0.0)),
        "train_loss_bt_eager_runner_calls": int(train_backtest_runtime_stats.get("eager_runner_calls", 0.0)),
        "train_loss_bt_compiled_prep_calls": int(train_backtest_runtime_stats.get("compiled_prep_calls", 0.0)),
        "train_loss_bt_eager_prep_calls": int(train_backtest_runtime_stats.get("eager_prep_calls", 0.0)),
        "train_loss_bt_stateful_calls": int(train_backtest_runtime_stats.get("stateful_calls", 0.0)),
        "train_loss_bt_stateful_compiled_runner_calls": int(train_backtest_runtime_stats.get("stateful_compiled_runner_calls", 0.0)),
        "train_loss_bt_stateful_eager_runner_calls": int(train_backtest_runtime_stats.get("stateful_eager_runner_calls", 0.0)),
        "train_loss_bt_runtime_fallback_calls": int(train_backtest_runtime_stats.get("runtime_fallback_calls", 0.0)),
        "train_portfolio_state_ms_per_batch": _avg_ms(train_timing.portfolio_state_s),
        "train_backward_total_ms_per_batch": _avg_ms(train_timing.backward_s),
        "train_backward_autograd_ms_per_batch": _avg_ms(train_timing.grad_s),
        "train_backward_autograd_cuda_ms_per_batch": _avg_ms(train_timing.grad_cuda_s),
        "train_grad_ms_per_batch": _avg_ms(train_timing.grad_s),
        "train_grad_cuda_ms_per_batch": _avg_ms(train_timing.grad_cuda_s),
        # These are actual pre-clip L2 gradient norms, not timing fields.  The
        # measured flag prevents an unavailable norm from being mistaken for
        # a genuine all-zero gradient epoch when clipping is disabled.
        "train_grad_norm_measured": int(gradient_norm_observations > 0),
        "train_grad_norm_before_clip_mean": gradient_norm_mean,
        "train_zero_grad_batches": int(
            train_timing.gradient_norm_zero_batches
        ),
        "train_grad_norm_observations": gradient_norm_observations,
        "train_first_zero_grad_batch": int(
            train_timing.gradient_norm_first_zero_batch
        ),
        "train_first_dead_portfolio_batch": int(
            train_timing.portfolio_first_dead_batch
        ),
        "train_first_settlement_default_row": int(
            train_timing.portfolio_first_default_row
        ),
        "train_first_settlement_default_reason": int(
            train_timing.portfolio_first_default_reason
        ),
        "train_portfolio_final_alive": int(
            train_timing.portfolio_final_alive
        ),
        "train_clip_ms_per_batch": _avg_ms(train_timing.clip_s),
        "train_clip_cuda_ms_per_batch": _avg_ms(train_timing.clip_cuda_s),
        "train_finite_check_ms_per_batch": _avg_ms(train_timing.finite_check_s),
        "train_step_ms_per_batch": _avg_ms(train_timing.step_s),
        "train_step_cuda_ms_per_batch": _avg_ms(train_timing.step_cuda_s),
        "train_scheduler_ms_per_batch": _avg_ms(train_timing.scheduler_s),
        "val_eval_s": float(val_eval_s),
        "val_transfer_s": float(val_timing.transfer_s),
        "val_eval_transfer_to_gpu_s": float(val_timing.transfer_s),
        "val_batch_prepare_s": float(val_timing.batch_prepare_s),
        "val_eval_batch_prepare_s": float(val_timing.batch_prepare_s),
        "val_prepare_index_build_s": float(val_timing.prepare_index_build_s),
        "val_prepare_window_slice_s": float(val_timing.prepare_window_slice_s),
        "val_prepare_feature_gather_s": float(val_timing.prepare_feature_gather_s),
        "val_prepare_target_gather_s": float(val_timing.prepare_target_gather_s),
        "val_prepare_mask_build_s": float(val_timing.prepare_mask_build_s),
        "val_prepare_nan_fill_s": float(val_timing.prepare_nan_fill_s),
        "val_prepare_dtype_cast_s": float(val_timing.prepare_dtype_cast_s),
        "val_prepare_contiguous_s": float(val_timing.prepare_contiguous_s),
        "val_prepare_clone_s": float(val_timing.prepare_clone_s),
        "val_prepare_device_move_s": float(val_timing.prepare_device_move_s),
        "val_prepare_panel_slab_batch_s": float(val_timing.prepare_panel_slab_batch_s),
        "val_prepare_metadata_batch_s": float(val_timing.prepare_metadata_batch_s),
        "val_prepare_materialized_batch_s": float(val_timing.prepare_materialized_batch_s),
        "val_prepare_move_windowed_batch_s": float(val_timing.prepare_move_windowed_batch_s),
        "val_window_materialize_s": float(val_timing.window_materialize_s),
        "val_eval_window_materialize_s": float(val_timing.window_materialize_s),
        "val_h2d_transfer_s": float(val_timing.h2d_transfer_s),
        "val_eval_h2d_transfer_s": float(val_timing.h2d_transfer_s),
        "val_forward_s": float(val_timing.forward_s),
        "val_eval_model_forward_s": float(val_timing.model_forward_s),
        "val_model_forward_s": float(val_timing.model_forward_s),
        "val_loss_compute_s": float(val_timing.loss_s),
        "val_backtest_s": float(val_timing.backtest_s),
        "val_eval_backtest_prepare_s": float(val_timing.backtest_prepare_s),
        "val_eval_backtest_runner_s": float(val_timing.backtest_runner_s),
        "val_eval_backtest_finalize_s": float(val_timing.backtest_finalize_s),
        "val_ic_s": float(val_timing.ic_s),
        "val_metrics_reduce_s": float(val_timing.metrics_s),
        "val_eval_metrics_s": float(val_timing.metrics_s),
        "val_concat_s": float(val_timing.concat_s),
        "val_eval_concat_s": float(val_timing.concat_s),
        "val_eval_cpu_gpu_sync_s": float(val_timing.cpu_gpu_sync_s),
        "val_loss_s": float(val_loss_s),
        "val_metrics_s": val_metrics_value,
        "test_curve_s": float(test_curve_s),
        "test_curve_loss_s": float(test_curve_loss_s),
        "test_curve_transfer_s": float(test_curve_timing.transfer_s),
        "test_curve_eval_transfer_to_gpu_s": float(test_curve_timing.transfer_s),
        "test_curve_batch_prepare_s": float(test_curve_timing.batch_prepare_s),
        "test_curve_eval_batch_prepare_s": float(test_curve_timing.batch_prepare_s),
        "test_curve_prepare_index_build_s": float(test_curve_timing.prepare_index_build_s),
        "test_curve_prepare_window_slice_s": float(test_curve_timing.prepare_window_slice_s),
        "test_curve_prepare_feature_gather_s": float(test_curve_timing.prepare_feature_gather_s),
        "test_curve_prepare_target_gather_s": float(test_curve_timing.prepare_target_gather_s),
        "test_curve_prepare_mask_build_s": float(test_curve_timing.prepare_mask_build_s),
        "test_curve_prepare_nan_fill_s": float(test_curve_timing.prepare_nan_fill_s),
        "test_curve_prepare_dtype_cast_s": float(test_curve_timing.prepare_dtype_cast_s),
        "test_curve_prepare_contiguous_s": float(test_curve_timing.prepare_contiguous_s),
        "test_curve_prepare_clone_s": float(test_curve_timing.prepare_clone_s),
        "test_curve_prepare_device_move_s": float(test_curve_timing.prepare_device_move_s),
        "test_curve_prepare_panel_slab_batch_s": float(test_curve_timing.prepare_panel_slab_batch_s),
        "test_curve_prepare_metadata_batch_s": float(test_curve_timing.prepare_metadata_batch_s),
        "test_curve_prepare_materialized_batch_s": float(test_curve_timing.prepare_materialized_batch_s),
        "test_curve_prepare_move_windowed_batch_s": float(test_curve_timing.prepare_move_windowed_batch_s),
        "test_curve_window_materialize_s": float(test_curve_timing.window_materialize_s),
        "test_curve_eval_window_materialize_s": float(test_curve_timing.window_materialize_s),
        "test_curve_h2d_transfer_s": float(test_curve_timing.h2d_transfer_s),
        "test_curve_eval_h2d_transfer_s": float(test_curve_timing.h2d_transfer_s),
        "test_curve_forward_s": float(test_curve_timing.forward_s),
        "test_curve_model_forward_s": float(test_curve_timing.model_forward_s),
        "test_curve_eval_model_forward_s": float(test_curve_timing.model_forward_s),
        "test_curve_loss_compute_s": float(test_curve_timing.loss_s),
        "test_curve_backtest_s": float(test_curve_timing.backtest_s),
        "test_curve_eval_backtest_prepare_s": float(test_curve_timing.backtest_prepare_s),
        "test_curve_eval_backtest_runner_s": float(test_curve_timing.backtest_runner_s),
        "test_curve_eval_backtest_finalize_s": float(test_curve_timing.backtest_finalize_s),
        "test_curve_ic_s": float(test_curve_timing.ic_s),
        "test_curve_metrics_reduce_s": float(test_curve_timing.metrics_s),
        "test_curve_eval_metrics_s": float(test_curve_timing.metrics_s),
        "test_curve_concat_s": float(test_curve_timing.concat_s),
        "test_curve_eval_concat_s": float(test_curve_timing.concat_s),
        "test_curve_eval_cpu_gpu_sync_s": float(test_curve_timing.cpu_gpu_sync_s),
        "bt_compile_hits": int(backtest_compile_stats.get("hits", 0)),
        "bt_compile_misses": int(backtest_compile_stats.get("misses", 0)),
        "bt_compile_failures": int(backtest_compile_stats.get("failures", 0)),
        "bt_compile_disabled": int(backtest_compile_stats.get("disabled", 0)),
        "bt_compile_nonhit": int(
            backtest_compile_stats.get("misses", 0)
            + backtest_compile_stats.get("failures", 0)
            + backtest_compile_stats.get("disabled", 0)
        ),
        "bt_prep_compile_hits": int(backtest_prep_compile_stats.get("hits", 0)),
        "bt_prep_compile_misses": int(backtest_prep_compile_stats.get("misses", 0)),
        "bt_prep_compile_failures": int(backtest_prep_compile_stats.get("failures", 0)),
        "bt_prep_compile_disabled": int(backtest_prep_compile_stats.get("disabled", 0)),
        "bt_prep_compile_nonhit": int(
            backtest_prep_compile_stats.get("misses", 0)
            + backtest_prep_compile_stats.get("failures", 0)
            + backtest_prep_compile_stats.get("disabled", 0)
        ),
        "tw_dual_compiled_block_calls": int(
            tw_dual_session_compile_stats.get("compiled_block_calls", 0)
        ),
        "tw_dual_compiled_day_calls": int(
            tw_dual_session_compile_stats.get("compiled_day_calls", 0)
        ),
        "tw_dual_eager_tail_calls": int(
            tw_dual_session_compile_stats.get("eager_tail_calls", 0)
        ),
        "tw_dual_eager_fallback_calls": int(
            tw_dual_session_compile_stats.get("eager_fallback_calls", 0)
        ),
        "tw_dual_cuda_graph_constructors": int(
            tw_dual_session_compile_stats.get("cuda_graph_constructors", 0)
        ),
        "tw_dual_cuda_graph_calls": int(
            tw_dual_session_compile_stats.get("cuda_graph_calls", 0)
        ),
        "tw_dual_cuda_graph_fallback_calls": int(
            tw_dual_session_compile_stats.get("cuda_graph_fallback_calls", 0)
        ),
        **{f"futures_cuda_graph_{key}": value
           for key, value in get_futures_cuda_graph_stats().items()},
        "bt_runtime_calls": int(backtest_runtime_stats.get("calls", 0.0)),
        "bt_runtime_ms_per_call": _bt_avg_ms("total_s"),
        "bt_runtime_cuda_ms_per_call": _bt_avg_ms("total_cuda_s"),
        "bt_runtime_calls_per_train_batch": float(backtest_runtime_stats.get("calls", 0.0)) / float(batches),
        "bt_prep_ms_per_call": _bt_avg_ms("prep_s"),
        "bt_prep_cuda_ms_per_call": _bt_avg_ms("prep_cuda_s"),
        "bt_prev_init_ms_per_call": _bt_avg_ms("prev_init_s"),
        "bt_prev_init_cuda_ms_per_call": _bt_avg_ms("prev_init_cuda_s"),
        "bt_runner_resolve_ms_per_call": _bt_avg_ms("runner_resolve_s"),
        "bt_runner_call_ms_per_call": _bt_avg_ms("runner_call_s"),
        "bt_runner_call_cuda_ms_per_call": _bt_avg_ms("runner_call_cuda_s"),
        "bt_runtime_fallback_ms_per_call": _bt_avg_ms("runtime_fallback_s"),
        "bt_checkpoint_ms_per_call": _bt_avg_ms("checkpoint_s"),
        "bt_checkpoint_cuda_ms_per_call": _bt_avg_ms("checkpoint_cuda_s"),
        "bt_finalize_ms_per_call": _bt_avg_ms("finalize_s"),
        "bt_finalize_cuda_ms_per_call": _bt_avg_ms("finalize_cuda_s"),
        "bt_compiled_runner_calls": int(backtest_runtime_stats.get("compiled_runner_calls", 0.0)),
        **({
            "day_trade_carry_telemetry_schema_version": 1,
            "day_trade_carry_telemetry_process_rank": dist.get_rank() if dist.is_initialized() else 0,
            **{f"day_trade_carry_{key}": int(value)
               for key, value in day_trade_carry_compile_stats.items()},
            **{f"train_loss_day_trade_carry_{key}": int(value)
               for key, value in (train_day_trade_carry_compile_stats or {}).items()},
        } if day_trade_carry_compile_stats is not None else {}),
        "bt_eager_runner_calls": int(backtest_runtime_stats.get("eager_runner_calls", 0.0)),
        "bt_stateful_calls": int(backtest_runtime_stats.get("stateful_calls", 0.0)),
        "bt_stateful_compiled_runner_calls": int(backtest_runtime_stats.get("stateful_compiled_runner_calls", 0.0)),
        "bt_stateful_eager_runner_calls": int(backtest_runtime_stats.get("stateful_eager_runner_calls", 0.0)),
        "bt_nonstateful_compiled_runner_calls": int(backtest_runtime_stats.get("nonstateful_compiled_runner_calls", 0.0)),
        "bt_nonstateful_eager_runner_calls": int(backtest_runtime_stats.get("nonstateful_eager_runner_calls", 0.0)),
        "bt_runtime_fallback_calls": int(backtest_runtime_stats.get("runtime_fallback_calls", 0.0)),
        "bt_checkpoint_calls": int(backtest_runtime_stats.get("checkpoint_calls", 0.0)),
        "bt_compiled_prep_calls": int(backtest_runtime_stats.get("compiled_prep_calls", 0.0)),
        "bt_eager_prep_calls": int(backtest_runtime_stats.get("eager_prep_calls", 0.0)),
        "bt_return_weights_history_calls": int(backtest_runtime_stats.get("return_weights_history_calls", 0.0)),
        "loss_initial_weights_clone_ms_per_batch": _loss_avg_ms("initial_weights_clone_s"),
        "loss_initial_weights_clone_calls": int(loss_runtime_stats.get("initial_weights_clone_calls", 0.0)),
        "loss_final_weights_clone_ms_per_batch": _loss_avg_ms("final_weights_clone_s"),
        "loss_final_weights_clone_calls": int(loss_runtime_stats.get("final_weights_clone_calls", 0.0)),
        "loss_prepare_inputs_ms_per_batch": _loss_avg_ms("prepare_inputs_s"),
        "loss_prepare_inputs_calls": int(loss_runtime_stats.get("prepare_inputs_calls", 0.0)),
        "loss_normalize_weights_ms_per_batch": _loss_avg_ms("normalize_weights_s"),
        "loss_normalize_weights_calls": int(loss_runtime_stats.get("normalize_weights_calls", 0.0)),
        "loss_build_orders_ms_per_batch": _loss_avg_ms("build_orders_s"),
        "loss_build_orders_calls": int(loss_runtime_stats.get("build_orders_calls", 0.0)),
        "loss_backtest_ms_per_batch": _loss_avg_ms("backtest_s"),
        "loss_backtest_calls": int(loss_runtime_stats.get("backtest_calls", 0.0)),
        "loss_returns_postprocess_ms_per_batch": _loss_avg_ms("returns_postprocess_s"),
        "loss_returns_postprocess_calls": int(loss_runtime_stats.get("returns_postprocess_calls", 0.0)),
        "loss_log_utility_ms_per_batch": _loss_avg_ms("log_utility_s"),
        "loss_log_utility_calls": int(loss_runtime_stats.get("log_utility_calls", 0.0)),
        "loss_nan_to_num_ms_per_batch": _loss_avg_ms("nan_to_num_s"),
        "loss_nan_to_num_calls": int(loss_runtime_stats.get("nan_to_num_calls", 0.0)),
        "loss_mask_apply_ms_per_batch": _loss_avg_ms("mask_apply_s"),
        "loss_mask_apply_calls": int(loss_runtime_stats.get("mask_apply_calls", 0.0)),
        "loss_reduce_ms_per_batch": _loss_avg_ms("reduce_s"),
        "loss_reduce_calls": int(loss_runtime_stats.get("reduce_calls", 0.0)),
        "loss_clone_ms_per_batch": _loss_avg_ms("clone_s"),
        "loss_clone_calls": int(loss_runtime_stats.get("clone_calls", 0.0)),
        "loss_state_update_ms_per_batch": _loss_avg_ms("state_update_s"),
        "loss_state_update_calls": int(loss_runtime_stats.get("state_update_calls", 0.0)),
        "loss_autograd_graph_build_ms_per_batch": _loss_avg_ms("autograd_graph_build_s"),
        "loss_autograd_graph_build_calls": int(loss_runtime_stats.get("autograd_graph_build_calls", 0.0)),
        "loss_prepare_inputs_total_s": float(loss_runtime_stats.get("prepare_inputs_s", 0.0)),
        "loss_normalize_weights_total_s": float(loss_runtime_stats.get("normalize_weights_s", 0.0)),
        "loss_build_orders_total_s": float(loss_runtime_stats.get("build_orders_s", 0.0)),
        "loss_backtest_total_s": float(loss_runtime_stats.get("backtest_s", 0.0)),
        "loss_returns_postprocess_total_s": float(loss_runtime_stats.get("returns_postprocess_s", 0.0)),
        "loss_log_utility_total_s": float(loss_runtime_stats.get("log_utility_s", 0.0)),
        "loss_nan_to_num_total_s": float(loss_runtime_stats.get("nan_to_num_s", 0.0)),
        "loss_mask_apply_total_s": float(loss_runtime_stats.get("mask_apply_s", 0.0)),
        "loss_reduce_total_s": float(loss_runtime_stats.get("reduce_s", 0.0)),
        "loss_clone_total_s": float(loss_runtime_stats.get("clone_s", 0.0)),
        "loss_state_update_total_s": float(loss_runtime_stats.get("state_update_s", 0.0)),
        "loss_autograd_graph_build_total_s": float(loss_runtime_stats.get("autograd_graph_build_s", 0.0)),
        "fold_checkpoint_save_s": float(fold_checkpoint_save_s),
        "group_checkpoint_save_s": float(group_checkpoint_save_s),
        "checkpoint_save_s": checkpoint_total_s,
        "scheduler_s": float(scheduler_s) + float(train_timing.scheduler_s),
        "progress_update_s": float(progress_update_s),
        "curve_record_s": float(curve_record_s),
        "scalar_sync_s": float(scalar_sync_s),
        "cuda_sync_s": float(cuda_sync_s),
        "gc_s": float(gc_s),
        "epoch_wall_s": epoch_total_s,
        "epoch_unattributed_s": unattributed_s,
        "epoch_parallel_eval_overlap_s": max(0.0, float(parallel_eval_overlap_s)),
        "epoch_total_s": epoch_total_s,
        "epoch_step_train_loss_total_time_s": float(train_timing.loss_s),
        "epoch_step_train_loss_percent": _epoch_percent(train_timing.loss_s),
        "epoch_step_train_loss_calls": int(train_timing.batches),
        "epoch_step_train_loss_ms_per_call": _timing_ms_per_call(train_timing.loss_s, train_timing.batches),
        "epoch_step_val_backtest_total_time_s": float(val_timing.backtest_s),
        "epoch_step_val_backtest_percent": _epoch_percent(val_timing.backtest_s),
        "epoch_step_val_backtest_calls": int(val_timing.batches),
        "epoch_step_val_backtest_ms_per_call": _timing_ms_per_call(val_timing.backtest_s, val_timing.batches),
        "epoch_step_test_curve_backtest_total_time_s": float(test_curve_timing.backtest_s),
        "epoch_step_test_curve_backtest_percent": _epoch_percent(test_curve_timing.backtest_s),
        "epoch_step_test_curve_backtest_calls": int(test_curve_timing.batches),
        "epoch_step_test_curve_backtest_ms_per_call": _timing_ms_per_call(test_curve_timing.backtest_s, test_curve_timing.batches),
        "epoch_step_test_curve_transfer_total_time_s": float(test_curve_timing.transfer_s),
        "epoch_step_test_curve_transfer_percent": _epoch_percent(test_curve_timing.transfer_s),
        "epoch_step_test_curve_transfer_calls": int(test_curve_timing.batches),
        "epoch_step_test_curve_transfer_ms_per_call": _timing_ms_per_call(test_curve_timing.transfer_s, test_curve_timing.batches),
        "epoch_step_test_curve_batch_prepare_total_time_s": float(test_curve_timing.batch_prepare_s),
        "epoch_step_test_curve_batch_prepare_percent": _epoch_percent(test_curve_timing.batch_prepare_s),
        "epoch_step_test_curve_batch_prepare_calls": int(test_curve_timing.batches),
        "epoch_step_test_curve_batch_prepare_ms_per_call": _timing_ms_per_call(test_curve_timing.batch_prepare_s, test_curve_timing.batches),
        "epoch_step_test_curve_h2d_transfer_total_time_s": float(test_curve_timing.h2d_transfer_s),
        "epoch_step_test_curve_h2d_transfer_percent": _epoch_percent(test_curve_timing.h2d_transfer_s),
        "epoch_step_test_curve_h2d_transfer_calls": int(test_curve_timing.batches),
        "epoch_step_test_curve_h2d_transfer_ms_per_call": _timing_ms_per_call(test_curve_timing.h2d_transfer_s, test_curve_timing.batches),
        "epoch_step_val_transfer_total_time_s": float(val_timing.transfer_s),
        "epoch_step_val_transfer_percent": _epoch_percent(val_timing.transfer_s),
        "epoch_step_val_transfer_calls": int(val_timing.batches),
        "epoch_step_val_transfer_ms_per_call": _timing_ms_per_call(val_timing.transfer_s, val_timing.batches),
        "epoch_step_val_batch_prepare_total_time_s": float(val_timing.batch_prepare_s),
        "epoch_step_val_batch_prepare_percent": _epoch_percent(val_timing.batch_prepare_s),
        "epoch_step_val_batch_prepare_calls": int(val_timing.batches),
        "epoch_step_val_batch_prepare_ms_per_call": _timing_ms_per_call(val_timing.batch_prepare_s, val_timing.batches),
        "epoch_step_val_h2d_transfer_total_time_s": float(val_timing.h2d_transfer_s),
        "epoch_step_val_h2d_transfer_percent": _epoch_percent(val_timing.h2d_transfer_s),
        "epoch_step_val_h2d_transfer_calls": int(val_timing.batches),
        "epoch_step_val_h2d_transfer_ms_per_call": _timing_ms_per_call(val_timing.h2d_transfer_s, val_timing.batches),
    }
