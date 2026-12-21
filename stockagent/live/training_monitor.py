"""Read the enrolled Vast queue and project only the fields used by the dashboard."""

from __future__ import annotations

import ast
from datetime import UTC, datetime
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import stat
import sys


SNAPSHOT_PATH = Path("/var/lib/stockagent-training-monitor/status.json")
SNAPSHOT_CONTRACT = "stockagent_training_monitor_v1"
REFRESH_SECONDS = 60
MAX_FEED_AGE_SECONDS = 150
MAX_FILE_BYTES = 128 * 1024
CLOCKS = ("0845", "0900")
ADAPTIVE_STUDY = Path("artifacts/markets/tw_adaptive_information_fold14_20261214_v1")
ADAPTIVE_PRIORITY = Path("artifacts/operations/futures-adaptive-information-20261214/priority.json")
ADAPTIVE_DIGEST = "7dbd4c7b6d806a94080a83b12c93abb2f23e65b2a918e76e81d22876757b9d4a"
ADAPTIVE_ORDER = ["0845/adaptive", "0900/adaptive", "cash0900/adaptive"]
ADAPTIVE_CASH_DETAIL = "0900-adaptive_cash"
RATE_STUDY = Path("artifacts/markets/tw_decision_rate_20261214_v1")
RATE_PRIORITY = Path("artifacts/operations/tw-decision-rate-20261214-v1/priority.json")
RATE_DIGEST = "e1fc097b15148c93ae063c61e2188b99bb26ff7f6f349e101e70cafc1291aab9"
RATE_ORDER = [
    "cash0900/adaptive4", "0845/adaptive4", "0900/adaptive4",
    "cash0900/direct", "cash0900/uniform4", "cash0900/small",
    "cash0900/medium", "cash0900/adaptive6", "0845/direct", "0900/direct",
    "0845/small", "0900/small",
]
ENVELOPE_STUDY = Path("artifacts/markets/tw_decision_envelope_20261214_v1")
ENVELOPE_PRIORITY = Path("artifacts/operations/tw-decision-envelope-20261214-v1/priority.json")
ENVELOPE_DIGEST = "4092d9794d745bc555dcff5a327a06b249cf3f98bf6e59b46b8479b83ddf2caf"
ENVELOPE_ORDER = [
    "cash0900/wide_open", "0845/wide_open", "0900/wide_open", "cash0900/wide_native",
    "cash0900/wide_manual", "cash0900/wide_variable", "cash0900/wide_full",
    "cash0900/wide_256day", "cash0900/wide_32day", "cash0900/wide_64",
    "cash0900/wide_256", "cash0900/wide_32", "0845/wide_variable", "0900/wide_variable",
]
JEPA_STUDY = Path("artifacts/markets/tw_jepa_20261216_v1")
JEPA_PRIORITY = Path("artifacts/operations/tw-jepa-20261216-v1/priority.json")
JEPA_DIGEST = "464844b004e65e42de0eda436a813b7c21350be8476a1c460f66956b463535ca"
JEPA_LABELS = {
    "jepa_relative": "JEPA · 個股相對變化與市場狀態",
    "jepa_level": "JEPA · 個股與市場狀態",
    "jepa_utility": "JEPA 對照 · 僅費後效用",
}
JEPA_ORDER = [f"{clock}/{case}" for case in JEPA_LABELS for clock in ("cash0900","0900","0845")]
CONTROL_STUDY = Path("artifacts/markets/tw_state_control_20261216_v1")
CONTROL_PRIORITY = Path("artifacts/operations/tw-state-control-20261216-v1/priority.json")
CONTROL_DIGEST = "9b7e7d06b09a0d710c16ee60798e169627a0e60bf3c48e89c24e15fede99d0f3"
CONTROL_ORDER = [f"{clock}/state_control" for clock in ("cash0900", "0845", "0900")]
RISK_STUDY = Path("artifacts/markets/tw_prior_risk_20261217_v2")
RISK_PRIORITY = Path("artifacts/operations/tw-prior-risk-20261217-v2/priority.json")
RISK_DIGEST = "9020a54376f1fda0fcc30d2ab694d633ff3cdb17a9bc192489251f3037e11d29"
RISK_LABELS = {
    "state_risk": "保證金換算風險預算",
    "state_trend": "風險預算 · 順勢配置",
    "state_reversal": "風險預算 · 反轉配置",
}
RISK_ORDER = [f"{clock}/{mode}" for mode in RISK_LABELS for clock in ("0845", "0900")]
COMPOSE_STUDY = Path("artifacts/markets/tw_rsi_composition_20261221_v2")
COMPOSE_PRIORITY = Path("artifacts/operations/rsi-composition-20261221-v2/priority.json")
COMPOSE_DIGEST = "6b6cd62177fb4a30404803129344284f6358d350e330b9b51da4b1031e3f5334"
COMPOSE_ORDER = [f"{clock}/state_compose" for clock in ("cash0900", "0845", "0900")]
RATE_CASH = {k: "0900-rate_cash_" + k.split("/")[1]
             for k in RATE_ORDER + ENVELOPE_ORDER + JEPA_ORDER + CONTROL_ORDER + COMPOSE_ORDER if k.startswith("cash0900/")}
ENVELOPE_LABELS = {
    "wide_open": "完整歷史，多尺度 128 維 · BF16 SDPA",
    "wide_native": "完整歷史，多尺度 128 維 · FP32",
    "wide_manual": "完整歷史，多尺度 128 維 · BF16 手動注意力",
    "wide_variable": "完整歷史，多尺度 128 維 · 自選精度",
    "wide_full": "累積至今，128 維",
    "wide_256day": "最近 256 天，128 維",
    "wide_32day": "最近 32 天，128 維",
    "wide_64": "累積至今，64 維",
    "wide_256": "累積至今，256 維",
    "wide_32": "累積至今，32 維",
}
RATE_LABELS = {
    "direct": "完整精度，32 位元",
    "uniform4": "固定精度，4 位元",
    "adaptive4": "依決策分配精度，三分之一細化",
    "adaptive6": "依決策分配精度，三分之二細化",
    "small": "低秩投影 8，三分之一細化",
    "medium": "低秩投影 24，三分之一細化",
}
FULL = Path("artifacts/markets/tw_futures_network_commission_full_history_20261123_v1")
ARCHITECTURE = Path("artifacts/markets/tw_futures_network_commission_fold14_model_comparison_20261123_v1")
FACTORIAL = Path("artifacts/markets/tw_futures_unit_mgda_projection_l1_fold14_20261124_v1")
LEARNING_DIAGNOSTICS = Path("artifacts/markets/tw_futures_fold14_learning_diagnostics_20261127_v2")
MGDA_GEOMETRY = Path("artifacts/markets/tw_futures_fold14_gradient_geometry_20261129_v1")
MARKET_INDEPENDENCE = Path("artifacts/markets/tw_futures_fold14_market_independence_20261130_v1")
REGIME_STUDY = Path("artifacts/markets/tw_futures_fold14_regime_20261201_v1")
INVENTORY_STUDY = Path("artifacts/markets/tw_futures_fold14_inventory_alpha_20261202_v1")
BUDGET_STUDY = Path("artifacts/markets/tw_futures_fold14_learned_budget_20261202_v1")
TRANSFER_STUDY = Path("artifacts/markets/tw_futures_fold14_transfer_20261203_v1")
OPEN_CLOSE_STUDY = Path("artifacts/markets/tw_futures_fold14_observed_gap_20261203_v1")
HIERARCHY_STUDY = Path("artifacts/markets/tw_futures_fold14_feature_hierarchy_20261203_v1")
HIERARCHY_GAIN_STUDY = Path("artifacts/markets/tw_futures_fold14_hierarchy_gain_20261203_v1")
ISSUER_PATH_STUDY = Path("artifacts/markets/tw_futures_fold14_learning_path_20261205_v1")
ISSUER_BLEND_STUDY = Path("artifacts/markets/tw_futures_fold14_routing_audit_20261206_v1")
SESSION_OPPORTUNITY_STUDY = Path("artifacts/markets/tw_futures_fold14_issuer_horizon_20261207_v1")
ONE_LOT_STUDY = Path("artifacts/markets/tw_futures_fold14_one_lot_value_20261208_v1")
MARGIN_PRICE_STUDY = Path("artifacts/markets/tw_futures_fold14_advantage_book_20261208_v1")
CLOCK_FORWARD_STUDY = Path("artifacts/markets/tw_futures_clock_forward_20261208_v1")
CLOCK_LAB_STUDY = Path("artifacts/markets/tw_futures_clock_laboratory_20261209_v1")
CLOCK_LEVERAGE_STUDY = Path("artifacts/markets/tw_futures_clock_leverage_20261209_v1")
WALK_FORWARD_APPEND_STUDY = Path("artifacts/markets/tw_futures_downside_20261209_v1")
CAUSAL_FRONTIER_STUDY = Path("artifacts/markets/tw_futures_causal_frontier_20261210_v1")
OPPORTUNITY_BOOK_STUDY = Path("artifacts/markets/tw_futures_opportunity_books_20261211_v1")
OPPORTUNITY_BOOK_REQUEST = "ee62e87d256d9b132745d99987f555047d71928c82eff63c9297ccfad63058eb"
CONSENSUS_COLLATERAL_STUDY = Path("artifacts/markets/tw_futures_consensus_collateral_20261211_v1")
CONSENSUS_COLLATERAL_REQUEST = "78920393bd892d428da7e9af2811eb0f5187eda8dd86550086f5a622962787ba"
CONSENSUS_COLLATERAL_ORDER = ["dual/consensus_collateral"]
ASYMMETRIC_STUDY = Path("artifacts/markets/tw_futures_asymmetric_payoff_20261212_v1")
ASYMMETRIC_REQUEST = "96834cb0a10d58471fad5a5ddd745a30a8ce7e3f132009ccae05e68adff7dd8f"
ASYMMETRIC_LABELS = {
    "short_priority": "先保留空方，再配置多方",
    "risk_parity_sides": "按風險配對多空",
    "wrong_way_memory": "逆風虧損記憶",
    "revision_spread": "雙時鐘預測修正價差",
    "absolute_replication": "絕對報酬複製",
    "signed_covariance": "雙向共變異配置",
    "two_regime_mgda": "漲跌雙目標 Unit MGDA 網路",
    "separate_direction": "方向與選股分離",
    "asymmetric_sizing": "獲利與保護分帳",
    "second_clock_hedge": "第二時鐘補償第一時鐘",
}
ASYMMETRIC_ORDER = ["dual/" + k for k in ASYMMETRIC_LABELS]
FUNDED_STUDIES = {"opportunity_books", "consensus_collateral", "asymmetric_payoff"}
CONSENSUS_DIRECTIONAL_AMENDMENT = "9260d1a66fcfd5979b0f1c9acc390185b234d3f338d804c53f4e4ff469b23fec"
CAUSAL_FRONTIER_REQUEST = "f0e673877000feef380694704fe44426a8e6ef95cdb3d30d5df28f1fd28d829f"
CAUSAL_FRONTIER_AMENDMENT = "8d72e333539a64f22ef45c1a8384d990bf06cf5bfa82fafc7f50c9c5e82ac9e1"
FOLD14_RECOVERY = Path("artifacts/markets/tw_futures_fold14_strategy_recovery_20261128_v1")
RECOVERY_CASES = (
    "0845/tradable_l1_cosine", "0900/tradable_l1_cosine", "0845/temporal_attention_pool",
    "0845/latent_factors_only", "0845/market_tokens_only",
)
OLDER_STUDY = Path("artifacts/operations/futures-equity-universe-20261023-v3/progress.json")
QUEUE_STAGES = {
    "waiting_full_history", "waiting_full_history_recovery", "upstream_verified",
    "trainer_running", "case_finished", "completed", "case_failures", "paused",
    "earlier_report_recovery", "earlier_report_recovery_finished",
    "waiting_for_entmax_screen", "benchmarking_mgda", "waiting_for_geometry",
}
LEGACY_STAGES = {
    "waiting_for_canonical_source_preparation", "waiting_for_previous_canonical_queue",
    "waiting_for_exclusive_gpu_lease", "training", "completed", "failed",
}
PHASES = {"setup", "training", "validation", "testing", "reporting", "complete", "failed"}
LEARNING_CASE_LABELS = {
    "implicit_entmax_vjp": "Entmax 解析反向",
    "clip_norm_2": "梯度裁剪上限 2",
    "no_account_feedback": "移除帳戶狀態回饋",
}
CAPITAL_OPTIMIZER_CASE_LABELS = {
    "muon_cap100m": "1 億元 × Muon 同版對照",
    "muon_cap10m": "1,000 萬元 × Muon",
    "sgd_cap100m": "1 億元 × SGD",
    "sgd_cap10m": "1,000 萬元 × SGD",
}
FOLLOW_UP_CASE_LABELS = {**LEARNING_CASE_LABELS, **CAPITAL_OPTIMIZER_CASE_LABELS}
GEOMETRY_CASE_LABELS = {
    "geometry_log": "修正 Entmax 的費後 Log Utility",
    "geometry_parameter": "參數空間 Unit MGDA，同時計算 Log 梯度",
    "geometry_return": "報酬空間 Unit MGDA",
    "geometry_parameter_lr_high": "參數空間 Unit MGDA，學習率 0.1",
}
GEOMETRY_ORDER = [f'{clock}/{name}' for clock in CLOCKS for name in ('geometry_log','geometry_parameter','geometry_return')]
GEOMETRY_ORDER += [f'{clock}/geometry_parameter_lr_high' for clock in CLOCKS]
MARKET_CASE_LABELS = {
    "market_log_cap25": "費後成長，淨名目曝險 25%",
    "market_growth_free": "低市場相關成長，自由多空",
    "market_growth_cap25": "低市場相關成長，淨名目曝險 25%",
    "market_carry_free": "低相關與 5／63 日下行風險，自由多空",
    "market_carry_cap25": "低相關與 5／63 日下行風險，淨名目曝險 25%",
    "market_carry_margin_units": "保證金單位評分、低相關跨期成長",
}
MARKET_ORDER = [f"{clock}/{case}" for case in MARKET_CASE_LABELS for clock in CLOCKS]
REGIME_CASE_LABELS = {
    "regime_control": "跨期成長對照",
    "regime_residual": "跨期成長與因果殘差訊號",
    "regime_balanced": "兼顧大盤漲跌日的成長",
    "regime_balanced_residual": "兼顧大盤漲跌日的成長與因果殘差",
}
REGIME_ORDER = [f"{clock}/{case}" for case in REGIME_CASE_LABELS for clock in CLOCKS]
INVENTORY_CASE_LABELS = {
    "inventory_absolute_log": "原始分數 L1，費後成長",
    "inventory_relative_log": "橫截面相對分數 L1，費後成長",
    "inventory_absolute_mgda": "原始分數 L1，參數空間 Unit MGDA",
    "inventory_relative_mgda": "橫截面相對分數 L1，參數空間 Unit MGDA",
}
INVENTORY_ORDER = [f"{clock}/{case}" for case in INVENTORY_CASE_LABELS for clock in CLOCKS]
BUDGET_CASE_LABELS = {
    "budget_fixed_quarter": "固定四分之一保證金，參數空間 Unit MGDA",
    "budget_learned_quarter": "神經網路學習保證金預算，參數空間 Unit MGDA",
}
BUDGET_ORDER = [f"{clock}/{case}" for case in BUDGET_CASE_LABELS for clock in CLOCKS]
TRANSFER_CASE_LABELS = {
    "issuer_own": "現股標的分數，參數空間 Unit MGDA",
    "issuer_rotated": "現股標的錯位對照，參數空間 Unit MGDA",
    "issuer_free": "現股標的分數，保留市場方向",
    "issuer_log": "現股標的分數，費後 Log Utility",
}
TRANSFER_ORDER = [f"{clock}/{case}" for case in TRANSFER_CASE_LABELS for clock in CLOCKS]
OPEN_CLOSE_LABELS = {"paired_open_gap": "期貨已知開盤相對前一交易日成交收盤",
                     "paired_open_presence": "開盤與前收均可見，只給可用標記"}
OPEN_CLOSE_ORDER = ["0845/paired_open_gap","0900/paired_open_gap","0900/paired_open_presence"]
HIERARCHY_LABELS = {
    "hier_flat": "四層特徵，無同群聚合",
    "hier_peers": "四層特徵，市場與產業同群",
    "hier_official_only": "產業同群僅採已公告分類",
    "hier_no_calendar": "同群特徵，移除已知未來日曆",
    "hier_permuted": "同群特徵，市場內錯置產業對照",
}
HIERARCHY_ORDER = [f"{clock}/{name}" for name in HIERARCHY_LABELS for clock in CLOCKS]
HIERARCHY_GAIN_LABELS = {"hier_peers_gain002": "產業同群，小幅非零初始化"}
HIERARCHY_GAIN_ORDER = [f"{clock}/hier_peers_gain002" for clock in CLOCKS]
ISSUER_PATH_LABELS = {
    "path_split_exact": "原分攤，每回合計算梯度幾何",
    "path_split_period4": "原分攤，每四回合更新梯度幾何",
    "path_front_exact": "同標的優先契約，每回合計算梯度幾何",
    "path_front_period4": "同標的優先契約，每四回合更新梯度幾何",
}
ISSUER_PATH_ORDER = [f"{clock}/{case}" for case in ISSUER_PATH_LABELS for clock in CLOCKS]
ISSUER_BLEND_LABELS = {
    "gain002_resume": "產業同群原策略續訓，固定群內加總順序",
    "blend_split": "現股訊號均分，固定策略重播對照",
    "blend_half": "現股訊號半數集中到優先契約",
    "blend_learned": "由模型學習現股訊號集中比例",
}
ISSUER_BLEND_ORDER = [
    f"{clock}/{case}" for case in ISSUER_BLEND_LABELS for clock in CLOCKS
]
SESSION_OPPORTUNITY_LABELS = {"session_opportunity": "盤中與隔夜相對機會，自由多空"}
SESSION_OPPORTUNITY_ORDER = [f"{clock}/session_opportunity" for clock in CLOCKS]
ONE_LOT_LABELS = {"one_lot_value": "可成交單口價值，買／賣／現金"}
ONE_LOT_ORDER = [f"{clock}/one_lot_value" for clock in CLOCKS]
MARGIN_PRICE_LABELS = {"margin_price": "單一保證金價格，自由多空"}
MARGIN_PRICE_ORDER = [f"{clock}/margin_price" for clock in CLOCKS]
CLOCK_FORWARD_LABELS = {"clock_transfer": "封存權重，9 月 24 日後外推驗證",
                        "clock_prospective": "封存權重，登記後 60 個交易日驗證"}
CLOCK_FORWARD_ORDER = [f"dual/{key}" for key in CLOCK_FORWARD_LABELS]
CLOCK_LAB_LABELS = {
    "orthogonal_clock": "正交晚盤需求",
    "matched_sides": "配對保證金",
    "session_agreement": "跨時段共識",
    "session_contrast": "跨時段相對價差",
    "clock_band": "雙時鐘持倉區間",
    "settled_wealth": "已結算權益配置",
    "learned_readout": "可學習的時段組合",
}
CLOCK_LAB_ORDER = [f"dual/{key}" for key in CLOCK_LAB_LABELS]
CLOCK_LEVERAGE_ORDER = ["dual/double_funded"]
WALK_FORWARD_APPEND_LABELS = {
    "calendar_append_log_growth": "完整交易日追加・費後成長",
    "calendar_append_stress_growth": "完整交易日追加・下跌短缺與回撤",
}
WALK_FORWARD_APPEND_ORDER = [f"{clock}/{case}" for case in WALK_FORWARD_APPEND_LABELS for clock in CLOCKS]
WALK_FORWARD_APPEND_FOLDS = tuple(range(1, 15))
CAUSAL_FRONTIER_LABELS = {
    "anchor_4x": "四倍基準", "surplus_band": "盈餘緩衝區",
    "persistent_contrast": "持續相對強弱", "credible_edge": "訊號可信度門檻",
    "inventory_asymmetry": "不對稱持倉", "agreement_budget": "雙時鐘共識預算",
    "opposing_clock_cash": "雙時鐘分歧時持有現金", "lead_score_increment": "領先訊號增量",
}
CAUSAL_FRONTIER_ORDER = [f"dual/{case}" for case in CAUSAL_FRONTIER_LABELS]
OPPORTUNITY_BOOK_LABELS = {
    "residual_growth":"剔除市場成分的成長配置","stress_conviction":"兩種市場狀態下的多空",
    "path_collateral":"按持倉路徑保留保證金","term_exchange":"同商品跨月多空",
    "year_consensus":"跨年一致才加槓桿","funded_path_net":"雙因子路徑風險網路",
}
OPPORTUNITY_BOOK_ORDER = ["dual/"+case for case in OPPORTUNITY_BOOK_LABELS]
BASE_CASE_LABELS = {
    "residual_signal": "因果殘差訊號",
    "market_tokens_only": "僅市場代幣",
    "latent_factors_only": "僅潛在因子",
    "temporal_attention_pool": "時間注意力池化",
    "unit_mgda_projection_l1": "參數空間 Unit MGDA × Projection L1",
    "log_utility_entmax": "費後 Log Utility × Entmax",
    "log_utility_projection_l1": "費後 Log Utility × Projection L1",
    "unit_mgda_entmax": "參數空間 Unit MGDA × Entmax",
    "tradable_beta_neutral": "前日容量篩選與台指 Beta 中性",
    "tradable_long_short": "前日容量篩選的自由多空",
    "tradable_long_short_cosine": "自由多空 Entmax ＋餘弦學習率",
    "tradable_l1_cosine": "自由多空 Projection L1 ＋餘弦學習率",
}
CASE_LABELS = {
    **BASE_CASE_LABELS,
    **FOLLOW_UP_CASE_LABELS,
    **GEOMETRY_CASE_LABELS,
    **MARKET_CASE_LABELS,
    **REGIME_CASE_LABELS,
    **INVENTORY_CASE_LABELS,
    **BUDGET_CASE_LABELS,
    **TRANSFER_CASE_LABELS,
    **OPEN_CLOSE_LABELS,
    **HIERARCHY_LABELS,
    **HIERARCHY_GAIN_LABELS,
    **ISSUER_PATH_LABELS,
    **ISSUER_BLEND_LABELS,
    **SESSION_OPPORTUNITY_LABELS,
    **ONE_LOT_LABELS,
    **MARGIN_PRICE_LABELS,
    **CLOCK_FORWARD_LABELS,
    **CLOCK_LAB_LABELS,
    **WALK_FORWARD_APPEND_LABELS,
    **CAUSAL_FRONTIER_LABELS,
    **OPPORTUNITY_BOOK_LABELS,
    "consensus_collateral": "跨年一致加碼 × 持倉路徑保證金",
    **ASYMMETRIC_LABELS,
    "adaptive": "自適應資訊表示，自由多空",
    **RATE_LABELS,
    **ENVELOPE_LABELS,
    **JEPA_LABELS,
    "state_control": "市場狀態與可微分配置 · 持倉控制",
    "state_compose": "自組策略 · 共同方向、個別偏離與交互作用",
    **RISK_LABELS,
    "double_funded": "雙時鐘八倍保證金請求，帳內封頂",
}
DIRECTION_CASES = {"tradable_beta_neutral", "tradable_long_short"}
COSINE_CASES = {"tradable_long_short_cosine", "tradable_l1_cosine"}
CAP_GENERATION = "cap1000-v1"
GROUP_PATTERN = re.compile(r"train_(?:20\d{2})(?:-20\d{2}){0,20}")
EXPERIMENT_KEY = re.compile(r"e-[0-9a-f]{32}")


def training_experiment_key(location, started_at):
    """Identify one run across its live and archived artifact generations."""
    started = _timestamp(started_at)
    if not started or not isinstance(location, (str, PurePosixPath)):
        return None
    path = PurePosixPath(location)
    parts = path.parts
    if parts and parts[0] == "artifacts":
        parts = parts[1:]
    if len(parts) < 2 or parts[0] not in {"markets", "ablations"} or ".." in parts:
        return None
    identity = json.dumps(["stockagent_training_run_v1", "/".join(parts), started], separators=(",", ":"))
    return "e-" + hashlib.sha256(identity.encode()).hexdigest()[:32]


def live_key_for_path(path):
    """Resolve a known study's detail route from its logical artifact root."""
    name = PurePosixPath(path)
    for folder, cases in ((RATE_STUDY,RATE_ORDER), (ENVELOPE_STUDY,ENVELOPE_ORDER),
                          (JEPA_STUDY,JEPA_ORDER), (CONTROL_STUDY,CONTROL_ORDER),
                          (RISK_STUDY,RISK_ORDER), (COMPOSE_STUDY,COMPOSE_ORDER)):
        rate = PurePosixPath(*folder.parts[1:])
        if name.is_relative_to(rate):
            key = str(name.relative_to(rate))
            return RATE_CASH.get(key, key.replace("/", "-")) if key in cases else None
    adaptive = PurePosixPath(*ADAPTIVE_STUDY.parts[1:])
    if name.is_relative_to(adaptive):
        key = str(name.relative_to(adaptive))
        if key == "cash0900/adaptive":
            return ADAPTIVE_CASH_DETAIL
        return key.replace("/", "-") if key in ADAPTIVE_ORDER else None
    append_root = PurePosixPath(*WALK_FORWARD_APPEND_STUDY.parts[1:])
    if name.is_relative_to(append_root):
        parts = name.relative_to(append_root).parts
        if parts[-1:] == ("fit-through-20260924-v1",):
            parts = parts[:-1]
        key = "/".join(parts)
        return key.replace("/", "-") if key in WALK_FORWARD_APPEND_ORDER else None
    for study_root, labels in ((MGDA_GEOMETRY, GEOMETRY_CASE_LABELS), (MARKET_INDEPENDENCE, MARKET_CASE_LABELS),
                               (REGIME_STUDY, REGIME_CASE_LABELS), (INVENTORY_STUDY, INVENTORY_CASE_LABELS),
                               (BUDGET_STUDY, BUDGET_CASE_LABELS), (TRANSFER_STUDY, TRANSFER_CASE_LABELS),
                               (OPEN_CLOSE_STUDY, OPEN_CLOSE_LABELS), (HIERARCHY_STUDY, HIERARCHY_LABELS),
                               (HIERARCHY_GAIN_STUDY, HIERARCHY_GAIN_LABELS), (ISSUER_PATH_STUDY, ISSUER_PATH_LABELS),
                               (ISSUER_BLEND_STUDY, ISSUER_BLEND_LABELS),
                               (SESSION_OPPORTUNITY_STUDY, SESSION_OPPORTUNITY_LABELS), (ONE_LOT_STUDY, ONE_LOT_LABELS),
                               (MARGIN_PRICE_STUDY, MARGIN_PRICE_LABELS)):
        root = PurePosixPath(*study_root.parts[1:])
        if name.is_relative_to(root):
            parts = name.relative_to(root).parts
            if study_root == OPEN_CLOSE_STUDY and "/".join(parts) not in OPEN_CLOSE_ORDER:
                return None
            return '-'.join(parts) if len(parts) == 2 and parts[0] in CLOCKS and parts[1] in labels else None
    recovery_root = PurePosixPath(*FOLD14_RECOVERY.parts[1:])
    if name.is_relative_to(recovery_root):
        key = str(name.relative_to(recovery_root))
        return "recovery-" + key.replace("/", "-") if key in RECOVERY_CASES else None
    for root in (FULL, ARCHITECTURE, FACTORIAL, LEARNING_DIAGNOSTICS):
        try:
            parts = name.relative_to(PurePosixPath(*root.parts[1:])).parts
        except ValueError:
            continue
        if root == FULL and len(parts) == 1 and parts[0] in CLOCKS:
            return "control-" + parts[0]
        if root == ARCHITECTURE and len(parts) == 3 and parts[0] == CAP_GENERATION:
            parts = parts[1:]
        labels = FOLLOW_UP_CASE_LABELS if root == LEARNING_DIAGNOSTICS else BASE_CASE_LABELS
        if len(parts) == 2 and parts[0] in CLOCKS and parts[1] in labels:
            return "-".join(parts)
    return None


def _mapping(value):
    return value if isinstance(value, dict) else {}


def _timestamp(value):
    if not isinstance(value, str) or len(value) > 64:
        return None
    try:
        stamp = datetime.fromisoformat(value)
        return stamp.astimezone(UTC).isoformat() if stamp.tzinfo is not None else None
    except (ValueError, OverflowError):
        return None


def _integer(value):
    return value if type(value) is int and 0 <= value <= 1_000_000 else None


def _number(value):
    return value if type(value) in (int, float) and abs(value) < 1e12 and math.isfinite(value) else None


def dataset_version(manifest):
    summary = _mapping(manifest.get("data_summary"))
    fingerprint = manifest.get("dataset_fingerprint")
    dates = [summary.get(key) for key in ("first_date", "last_date")]
    start, end = (value[:10] if isinstance(value, str) and re.match(r"\d{4}-\d{2}-\d{2}", value) else None
                  for value in dates)
    return {"fingerprint": fingerprint if isinstance(fingerprint, str) and re.fullmatch(r"[0-9a-f]{64}", fingerprint) else None,
            "from": start, "to": end, **{key: _integer(summary.get(key)) for key in ("dates", "symbols", "features")}}


def project_epoch_rows(lines, *, max_epochs, require_schema):
    """Retain the recorded values and the evaluation scope of each test curve."""
    epochs = {}
    test_scopes = set()
    for line in lines:
        if not line.endswith(b"\n"):
            break
        row = _document(line)
        epoch = row.get("epoch")
        if (type(epoch) is not int or not 1 <= epoch <= max_epochs
                or (require_schema and row.get("schema_version") != 1)):
            continue
        values = tuple(_number(row.get(key)) for key in ("train_loss", "val_mean", "test_mean"))
        if values[2] is not None:
            scope = row.get("test_mean_scope")
            if isinstance(scope, str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,90}", scope):
                test_scopes.add((scope, _integer(row.get("test_mean_fold_id"))))
        epochs[epoch] = values
    if not epochs:
        return None, []
    ordered = sorted(epochs)
    return [ordered, *[[epochs[epoch][index] for epoch in ordered] for index in range(3)]], [
        {"scope": scope, "fold": fold} for scope, fold in sorted(test_scopes, key=lambda value: (value[0], value[1] or 0))]


def _file_token(path):
    try:
        metadata = path.stat(follow_symlinks=False)
    except OSError:
        return None
    if not stat.S_ISREG(metadata.st_mode) or not metadata.st_size:
        return None
    return (metadata.st_dev, metadata.st_ino, metadata.st_size, metadata.st_mtime_ns, metadata.st_ctime_ns)


def read_epoch_curve(path, *, max_epochs, identity=None):
    if path is None:
        return None, []
    identity = identity or _file_token(path)
    if identity is None or identity[2] > 512 * 1024**2:
        return None, []
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(descriptor, "rb") as handle:
            info = os.fstat(handle.fileno())
            if (not stat.S_ISREG(info.st_mode) or (info.st_dev, info.st_ino) != identity[:2]
                    or info.st_size < identity[2]):
                return None, []

            def lines():
                while handle.tell() < identity[2]:
                    line = handle.readline(min(MAX_FILE_BYTES + 1, identity[2] - handle.tell()))
                    if not line:
                        break
                    yield line

            return project_epoch_rows(lines(), max_epochs=max_epochs, require_schema=True)
    except OSError:
        return None, []


def _read_file(path, *, tail=False, limit=MAX_FILE_BYTES):
    """Read a bounded regular file, including while its writer replaces it."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(descriptor, "rb") as handle:
            info = os.fstat(handle.fileno())
            if not stat.S_ISREG(info.st_mode):
                return b""
            if tail:
                handle.seek(max(0, info.st_size - limit))
            content = handle.read(limit + 1)
    except OSError:
        return b""
    return content if len(content) <= limit else b""


def _document(content):
    try:
        return _mapping(json.loads(content)) if content else {}
    except (ValueError, UnicodeError, RecursionError):
        return {}


def _read_json(path, *, limit=MAX_FILE_BYTES):
    return _document(_read_file(path, limit=limit))


def _epoch_tail(path):
    # A concurrent append without its newline is not a completed epoch row.
    end = _read_file(path, tail=True).rpartition(b"\n")[0]
    return _document(end.rpartition(b"\n")[2])


def _with_final_replay_progress(path, progress):
    if progress.get("phase") != "training" or progress.get("state") != "running":
        return progress
    log = path / "trainer.log"
    updated = _timestamp(progress.get("updated_at"))
    token = _file_token(log)
    if not updated or not token or token[3] / 1e9 <= datetime.fromisoformat(updated).timestamp():
        return progress
    # The final evaluator logs a chunk before processing it. Sparse panel
    # materialization can emit several block records within that same chunk.
    tail = _read_file(log, tail=True, limit=64*1024)
    if not tail.endswith(b"\n"):
        return progress
    last = ""
    for line in reversed(tail.splitlines()):
        if not re.fullmatch(rb"\[sparse-source\] dates=\d+:\d+ nnz=\d+ origin=\w+ logical_cells=\d+ resident_bytes=\d+ payload_bytes=\d+ contract=\w+", line):
            last = line.decode("ascii", "replace")
            break
    match = re.fullmatch(r"\[Train \[([0-9, ]+)\] fold (\d+) final-test\]: (?:model|backtest) chunk (\d+)/(\d+) rows=\[\d+,\d+\)", last)
    if not match or _file_token(log) != token:
        return progress
    group = "train_" + "-".join(re.findall(r"\d{4}", match[1]))
    fold, chunk, total = map(int, match.groups()[1:])
    if (group != _mapping(progress.get("group")).get("name") or fold != _mapping(progress.get("fold")).get("id")
            or not 1 <= chunk <= total):
        return progress
    return {**progress, "phase":"testing", "updated_at":datetime.fromtimestamp(token[3]/1e9,UTC).isoformat(),
            "work":{"completed":chunk-1, "total":total, "unit":"batch"}}


def _read_run(path):
    progress = _with_final_replay_progress(path, _read_json(path / "progress.json"))
    group = _mapping(progress.get("group")).get("name")
    curve = _epoch_tail(path / group / "epoch_curve.jsonl") if isinstance(group, str) and GROUP_PATTERN.fullmatch(group) else {}
    return {"progress": progress, "curve": curve}


def _queue_order(repo, queue):
    # Before jobs are materialized, the SHA-bound runner and request own the
    # schedule. Its literal architecture registry is read without executing it.
    request = _read_json(repo / ARCHITECTURE / "request-continuous-tx-and-unit-mgda.json")
    source = _read_file(repo / ARCHITECTURE / "queue_with_unit_mgda.py")
    if not source or hashlib.sha256(source).hexdigest() != request.get("runner_sha256"):
        return []
    try:
        models, = [
            ast.literal_eval(node.value) for node in ast.parse(source).body
            if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == "MODELS"
                                                    for target in node.targets)
        ]
    except (SyntaxError, ValueError, TypeError, RecursionError):
        return []
    architecture = [f"{clock}/{case}" for clock in CLOCKS for case in _mapping(models)]
    cases = _mapping(request.get("unit_mgda_factorial")).get("cases")
    if not isinstance(cases, list) or not all(isinstance(case, dict) for case in cases):
        return []
    factorial = [f"{case.get('clock')}/{case.get('case')}" for case in cases]
    schedule = {key: "architecture" for key in architecture}
    schedule.update((key, "unit_mgda") for key in factorial)
    expected = {f"{clock}/{case}" for clock in CLOCKS for case in BASE_CASE_LABELS}
    direction = {f"{clock}/{case}" for clock in CLOCKS for case in DIRECTION_CASES}
    cosine = {f"{clock}/{case}" for clock in CLOCKS for case in COSINE_CASES}
    expected_legacy = expected - direction - cosine
    if (len(schedule) != len(architecture) + len(factorial)
            or set(schedule) not in (expected, expected - cosine, expected_legacy)
            or len(schedule) != queue.get("planned_cases")):
        return []
    priority = request.get("case_priority", [])
    if (not isinstance(priority, list) or not all(isinstance(key, str) for key in priority)
            or len(set(priority)) != len(priority) or not set(priority) <= schedule.keys()):
        return []
    order = list(dict.fromkeys((*priority, *schedule)))
    jobs = _mapping(queue.get("jobs"))
    if jobs and list(jobs) != order:
        return []
    return [[key, schedule[key]] for key in order]


def _append_learning_diagnostics(repo, queue, order):
    count = _integer(queue.get("learning_diagnostics_cases"))
    if not order or not count:
        return queue, order
    tail = [f"{clock}/{case}" for clock in CLOCKS for case in LEARNING_CASE_LABELS]
    if count > len(tail):
        tail.extend(f"{clock}/{case}" for clock in CLOCKS for case in CAPITAL_OPTIMIZER_CASE_LABELS)
    learning = _read_json(repo / LEARNING_DIAGNOSTICS / "queue-progress.json")
    effective = [key for key, _ in order] + tail
    learning_jobs = _mapping(learning.get("jobs"))
    # Both files are published by the same queue transition. An observer can
    # catch the writer between atomic replaces, so require the same generation.
    root_stamp, tail_stamp = (_timestamp(value.get("updated_at")) for value in (queue, learning))
    same_transition = root_stamp == tail_stamp and queue.get("state") == learning.get("state")
    # The former runner published terminal errors to the main file only.
    # Preserve its last tail states when both documents still bind that case.
    legacy_terminal_error = (queue.get("state") == "case_failures" and bool(_mapping(queue.get("queue_error")))
                             and root_stamp and tail_stamp and tail_stamp < root_stamp)
    if (count != len(tail)
            or queue.get("effective_planned_cases") != len(effective)
            or queue.get("effective_case_order") != effective
            or learning.get("effective_case_order") != effective
            or learning.get("case_order") != tail
            or list(learning_jobs) != tail
            or any(_mapping(job).get("study") != "learning_diagnostics" for job in learning_jobs.values())
            or not root_stamp or not (same_transition or legacy_terminal_error)
            or any(learning.get(key) != queue.get(key) for key in ("current", "tx_report_plan_sha256"))):
        raise ValueError("learning diagnostics queue did not match the current publication")
    return ({**queue, "jobs": {**_mapping(queue.get("jobs")), **learning_jobs}},
            order + [[key, "learning_diagnostics"] for key in tail])


def scheduled_artifact_root(key, study, queue):
    if study == "rsi_composition" and key in COMPOSE_ORDER:
        return COMPOSE_STUDY / key
    if study == "prior_risk" and key in RISK_ORDER:
        return RISK_STUDY / key
    if study == "state_control" and key in CONTROL_ORDER:
        return CONTROL_STUDY / key
    if study == "market_jepa" and key in JEPA_ORDER:
        return JEPA_STUDY / key
    if study == "decision_envelope" and key in ENVELOPE_ORDER:
        return ENVELOPE_STUDY / key
    if study == "decision_rate" and key in RATE_ORDER:
        return RATE_STUDY / key
    if study == "adaptive" and key in ADAPTIVE_ORDER:
        return ADAPTIVE_STUDY / key
    if study == "observed_open_gap":
        return OPEN_CLOSE_STUDY / key
    if study == "feature_hierarchy":
        return HIERARCHY_STUDY / key
    if study == "hierarchy_init":
        return HIERARCHY_GAIN_STUDY / key
    if study == "issuer_route_geometry":
        return ISSUER_PATH_STUDY / key
    if study == "issuer_blend":
        return ISSUER_BLEND_STUDY / key
    if study == "session_opportunity":
        return SESSION_OPPORTUNITY_STUDY / key
    if study == "one_lot_value":
        return ONE_LOT_STUDY / key
    if study == "margin_price":
        return MARGIN_PRICE_STUDY / key
    if study == "clock_forward":
        return CLOCK_FORWARD_STUDY / key
    if study == "clock_laboratory":
        return CLOCK_LAB_STUDY / key
    if study == "clock_leverage":
        return CLOCK_LEVERAGE_STUDY / key
    if study == "walk_forward_append":
        if _mapping(_mapping(queue.get("jobs")).get(key)).get("closed_fit") is True:
            return WALK_FORWARD_APPEND_STUDY / key / "fit-through-20260924-v1"
        return WALK_FORWARD_APPEND_STUDY / key
    if study == "causal_frontier":
        return CAUSAL_FRONTIER_STUDY / key
    if study == "opportunity_books":
        return OPPORTUNITY_BOOK_STUDY / key
    if study == "consensus_collateral":
        return CONSENSUS_COLLATERAL_STUDY / key
    if study == "asymmetric_payoff":
        return ASYMMETRIC_STUDY / key
    if study == "issuer_transfer":
        return TRANSFER_STUDY / key
    if study == "gross_budget":
        return BUDGET_STUDY / key
    if study == "inventory_alpha":
        return INVENTORY_STUDY / key
    if study == "regime_growth":
        return REGIME_STUDY / key
    if study == "market_independence":
        return MARKET_INDEPENDENCE / key
    if study == "mgda_geometry":
        return MGDA_GEOMETRY / key
    if study == "unit_mgda":
        return FACTORIAL / key
    if study == "learning_diagnostics":
        return LEARNING_DIAGNOSTICS / key
    job = _mapping(_mapping(_mapping(queue).get("jobs")).get(key))
    if job.get("run_generation") == CAP_GENERATION:
        return ARCHITECTURE / CAP_GENERATION / key
    return ARCHITECTURE / key


def _collect_fold14_recovery(repo):
    queue = _read_json(repo / FOLD14_RECOVERY / "queue-progress.json")
    jobs = _mapping(queue.get("jobs"))
    if (queue.get("contract") != "stockagent_futures_fold14_recovery_v1" or queue.get("fold") != 14
            or queue.get("case_order") != list(RECOVERY_CASES) or set(jobs) != set(RECOVERY_CASES)
            or not _timestamp(queue.get("updated_at"))):
        return {}
    result = {}
    for key in RECOVERY_CASES:
        location = FOLD14_RECOVERY / key
        job = _mapping(jobs[key])
        state = job.get("state")
        if job.get("artifacts") != str(repo / location) or state not in {"queued", "running", "complete", "failed"}:
            return {}
        raw = _read_run(repo / location) if state != "queued" else {}
        if state == "running" and _mapping(raw.get("progress")).get("state") == "complete":
            raw = {}
        if state == "queued" and queue.get("queue_error"):
            state = "failed"
        result[key] = {"state": state, "raw": raw}
    return result


def _append_mgda_geometry(repo, queue, order):
    return _append_dated_study(repo, queue, order, root=repo / MGDA_GEOMETRY, keys=GEOMETRY_ORDER,
                               contract="stockagent_futures_fold14_gradient_geometry_tail_v1", study="mgda_geometry")


def _append_dated_study(repo, queue, order, *, root, keys, contract, study):
    if not order or len(order) != queue.get('effective_planned_cases'):
        return queue, order
    tail = _read_json(root / 'queue-progress.json')
    if not tail or tail.get('predecessor_count') != len(order):
        return queue, order
    if study == "market_independence" and tail.get("request_sha256") == "6cbabaefbdec63ea78b1a9ade093ab9a3c881a958266fb8a5b0883c2f807b26c":
        keys = [key for key in keys if not key.endswith("/market_carry_margin_units")]
    # The immutable request authenticates the case order independently of the mutable progress file.
    body = _read_file(root / 'request.json')
    if not body or hashlib.sha256(body).hexdigest() != tail.get('request_sha256'):
        return queue, order
    request = _document(body)
    jobs = _mapping(tail.get('jobs'))
    parent_studies = {"market_independence": MGDA_GEOMETRY, "regime_growth": MARKET_INDEPENDENCE,
                      "inventory_alpha": REGIME_STUDY, "gross_budget": INVENTORY_STUDY,
                      "issuer_transfer": BUDGET_STUDY, "observed_open_gap": TRANSFER_STUDY,
                      "feature_hierarchy": OPEN_CLOSE_STUDY, "hierarchy_init": HIERARCHY_STUDY,
                      "issuer_route_geometry": HIERARCHY_GAIN_STUDY, "issuer_blend": ISSUER_PATH_STUDY,
                      "session_opportunity": ISSUER_BLEND_STUDY, "one_lot_value": SESSION_OPPORTUNITY_STUDY,
                      "margin_price": ONE_LOT_STUDY, "clock_forward": MARGIN_PRICE_STUDY,
                      "clock_laboratory": CLOCK_FORWARD_STUDY, "clock_leverage": CLOCK_LAB_STUDY,
                      "walk_forward_append": CLOCK_LEVERAGE_STUDY}
    if study in parent_studies:
        parent = _read_file(repo / parent_studies[study] / "request.json")
        if not parent or hashlib.sha256(parent).hexdigest() != tail.get('predecessor_request_sha256'):
            return queue, order
    valid_folds = (tail.get('folds') == request.get('folds') == list(WALK_FORWARD_APPEND_FOLDS)
                   if study == "walk_forward_append" else tail.get('fold') == 14)
    if (request.get('contract') != contract
            or request.get('contract') != tail.get('contract') or request.get('case_order') != keys
            or not re.fullmatch(r'[0-9a-f]{64}', str(tail.get('predecessor_request_sha256') or ''))
            or _mapping(request.get('parent')).get('sha256') != tail.get('predecessor_request_sha256')
            or not valid_folds or tail.get('case_order') != keys or list(jobs) != keys
            or not _timestamp(tail.get('updated_at')) or any(
                not isinstance(job, dict) or job.get('artifacts') != str(root / key) or job.get('study') != study
                or job.get('state') not in {'queued','running','complete','failed'} for key, job in jobs.items())):
        return queue, order
    if study == "walk_forward_append" and any(job.get("execution_phase") in {
            "closed_fit","awaiting_full_test","fit_failed"} for job in jobs.values()):
        plan_path = root / "fit-admission-20261211.json"
        plan_raw = _read_file(plan_path)
        plan = _document(plan_raw) if plan_raw else {}
        identity = {"path":str(plan_path), "sha256":hashlib.sha256(plan_raw).hexdigest()}
        if (plan.get("contract") == "full_calendar_closed_fit_v1"
                and plan.get("request") == {"path":str(root / "request.json"),"sha256":tail["request_sha256"]}):
            jobs = {key:{**job, "closed_fit":job.get("fit_plan")==identity and
                          job.get("execution_phase") in {"closed_fit","awaiting_full_test","fit_failed"} and
                          _mapping(_mapping(plan.get("cases")).get(key)).get("folds")==list(range(1,14))}
                    for key,job in jobs.items()}
    previous = _mapping(queue.get('jobs'))
    combined = {**queue, 'jobs':{**previous, **jobs}, 'effective_planned_cases':len(order) + len(keys)}
    if queue.get('state') in {'completed','case_failures'} and all(
            job.get('state') in {'complete','failed'} for job in previous.values()):
        combined.update(state=tail.get('state'), current=tail.get('current'), updated_at=tail.get('updated_at'))
    return combined, order + [[key, study] for key in keys]


def _append_causal_frontier(repo, queue, order):
    """Observe the enrolled post-freeze study without modifying trainer state."""
    if len(order) != 137 or queue.get("effective_planned_cases") != 137:
        return queue, order
    root = repo / CAUSAL_FRONTIER_STUDY
    raw = _read_file(root / "request.json")
    parent_path = repo / WALK_FORWARD_APPEND_STUDY / "request.json"
    parent = _read_file(parent_path)
    tail = _read_json(root / "queue-progress.json")
    if not raw or not parent or hashlib.sha256(raw).hexdigest() != CAUSAL_FRONTIER_REQUEST:
        return queue, order
    request = _document(raw)
    digest = hashlib.sha256(parent).hexdigest()
    target_days = request.get("sessions")
    amended = tail.get("amendment_sha256")
    if amended is not None:
        change_raw = _read_file(root / "60-session-amendment.json")
        change = _document(change_raw)
        if (amended != CAUSAL_FRONTIER_AMENDMENT or hashlib.sha256(change_raw).hexdigest() != amended
                or change.get("contract") != "tw_futures_causal_frontier_observation_window_v2"
                or change.get("original_request") != {"path":str(root/"request.json"),"sha256":CAUSAL_FRONTIER_REQUEST}
                or change.get("last_excluded_taipei_date") != request.get("last_excluded_taipei_date")
                or change.get("case_order") != CAUSAL_FRONTIER_ORDER or change.get("sessions") != 60):
            return queue, order
        target_days = change["sessions"]
    state = tail.get("state")
    expected_state = {
        "waiting_for_predecessors": ("queued", "predecessors"),
        "ready_for_verified_input": ("queued", "input_preparation"),
        "waiting_for_verified_input": ("queued", "input_preparation"),
        "completed": ("complete", "verified"),
        "completed_without_stock_comparison": ("complete", "verified"),
    }.get(state if isinstance(state, str) else "")
    jobs = _mapping(tail.get("jobs"))
    if (request.get("contract") != tail.get("contract") or tail.get("contract") != "tw_futures_causal_frontier_v1"
            or tail.get("request_sha256") != CAUSAL_FRONTIER_REQUEST or not expected_state
            or not _timestamp(tail.get("updated_at")) or tail.get("current") is not None
            or request.get("parent") != {"path": str(parent_path), "sha256": digest}
            or tail.get("predecessor_request_sha256") != digest
            or request.get("predecessor_count") != 137 or tail.get("predecessor_count") != 137
            or request.get("case_order") != CAUSAL_FRONTIER_ORDER or tail.get("case_order") != CAUSAL_FRONTIER_ORDER
            or list(jobs) != CAUSAL_FRONTIER_ORDER or set(jobs) & set(_mapping(queue.get("jobs")))
            or request.get("sessions") != 55 or request.get("last_excluded_taipei_date") != "2026-12-10"
            or _mapping(request.get("acceptance")).get("scope") != "research_only"):
        return queue, order
    expected_job, stage = expected_state
    verified = expected_job == "complete"
    public = {}
    for key, value in jobs.items():
        job = _mapping(value)
        target, observed, scored = [_integer(job.get(k)) for k in ("target_days", "observed_days", "scored_days")]
        if (job.get("state") != expected_job or job.get("study") != "causal_frontier"
                or job.get("artifacts") != str(root / key) or target != target_days
                or observed is None or not 0 <= observed <= target or scored != (target if verified else 0)
                or (verified and observed != target) or (not verified and amended is None and observed != 0)
                or (verified and job.get("research_stage") != "verified_fee_net_replay")):
            return queue, order
        public[key] = {"state": expected_job, "study": "causal_frontier", "research_stage": stage,
                       "target_days": target, "observed_days": observed, "scored_days": scored,
                       "stock_comparison": ("matched" if state == "completed" else "missing") if verified else None}
    return ({**queue, "jobs": {**_mapping(queue.get("jobs")), **public},
            "effective_planned_cases": len(order) + len(public)},
            order + [[key, "causal_frontier"] for key in CAUSAL_FRONTIER_ORDER])


def _append_opportunity_books(repo, queue, order):
    return _append_funded_books(repo,queue,order,study="opportunity_books",folder=OPPORTUNITY_BOOK_STUDY,
        digest=OPPORTUNITY_BOOK_REQUEST,keys=OPPORTUNITY_BOOK_ORDER,preceding=145,
        last=[CAUSAL_FRONTIER_ORDER[-1],"causal_frontier"],parent=CAUSAL_FRONTIER_STUDY,parent_sha=CAUSAL_FRONTIER_REQUEST)


def _append_funded_books(repo, queue, order, *, study, folder, digest, keys, preceding, last, parent, parent_sha):
    if len(order)!=preceding or order[-1]!=last:
        return queue,order
    root=repo/folder
    raw=_read_file(root/"request.json"); r=_document(raw); tail=_read_json(root/"queue-progress.json")
    states={"waiting_for_predecessors":"predecessors","waiting_for_market_sessions":"awaiting_market_sessions",
        "waiting_for_finance":"input_preparation","scoring":"scoring","retrying":"input_preparation",
        "completed":"verified","completed_without_stock_comparison":"verified"}
    phase=states.get(tail.get("state"))
    if (hashlib.sha256(raw).hexdigest()!=digest or tail.get("request_sha256")!=digest
            or r.get("parent")!={"path":str(repo/parent/"request.json"),"sha256":parent_sha}
            or r.get("case_order")!=keys or tail.get("case_order")!=keys
            or list(_mapping(tail.get("jobs")))!=keys or not phase):
        return queue,order
    history={}
    directional={}
    if study == "asymmetric_payoff":
        research = root / "research"
        direction_request, direction_parent = digest, parent_sha
        amendment = _mapping(r.get("protocol")).get("sha256")
        amendment_ok = hashlib.sha256(_read_file(research/"protocol.json")).hexdigest() == amendment
    else:
        research=repo/CONSENSUS_COLLATERAL_STUDY/"research"
        direction_request, direction_parent = CONSENSUS_COLLATERAL_REQUEST, OPPORTUNITY_BOOK_REQUEST
        amendment = CONSENSUS_DIRECTIONAL_AMENDMENT
        amendment_ok=hashlib.sha256(_read_file(research/"directional-amendment.json")).hexdigest()==amendment
    if amendment_ok:
        for period,count in (("2025",243),("2026",177),("prospective",60)):
            evidence=_read_json(research/period/"directional.json")
            if (evidence.get("amendment_sha256")==amendment and evidence.get("fold")==14
                    and evidence.get("period")==period and evidence.get("days")==count
                    and _mapping(evidence.get("request")).get("sha256")==direction_request
                    and _mapping(evidence.get("parent")).get("sha256")==direction_parent):
                if study == "asymmetric_payoff":
                    summary = _read_json(research/period/"results.json")
                    body = _read_file(research/period/"directional.json")
                    if (_mapping(summary.get("directional")).get("sha256") != hashlib.sha256(body).hexdigest()
                            or not evidence.get("daily") or summary.get("daily") != evidence["daily"]):
                        continue
                directional[period]=evidence
    for year,count in (("2025",243),("2026",177)):
        result=_read_json(root/"research"/year/"results.json")
        if (result.get("scope")=="historical development" and result.get("period")==year and result.get("days")==count
                and result.get("fit")==r.get("fit") and _mapping(result.get("request")).get("sha256")==digest):
            history[year]=_mapping(result.get("cases"))
    jobs={}
    for k,j in tail["jobs"].items():
        done=phase=="verified";expected="complete" if done else "running" if phase=="scoring" else "queued"
        n=_integer(j.get("observed_days"))
        if (j.get("state")!=expected or j.get("fold")!=14 or j.get("artifacts")!=str(root/k)
                or j.get("target_days")!=60 or n is None or not 0<=n<=60
                or j.get("scored_days")!=(60 if done else 0) or ((done or phase=="scoring") and n!=60)):
            return queue,order
        if done:
            body=_read_file(root/k/"completion.json"); proof=_document(body)
            if (_mapping(j.get("receipt")).get("sha256")!=hashlib.sha256(body).hexdigest()
                    or proof.get("case")!=k.partition("/")[2] or proof.get("scored_days")!=60
                    or _mapping(proof.get("request")).get("sha256")!=digest):
                return queue,order
        jobs[k]={**j,"research_stage":phase,"stock_comparison":("matched" if tail["state"]=="completed" else "missing") if done else None}
        jobs[k]["registration_time"] = r.get("registered_at")
        jobs[k]["report_run"] = training_experiment_key(folder/k, r.get("registered_at"))
        jobs[k]["report_request_sha256"] = digest
        fields=("cumulative_return","sharpe","sortino","max_drawdown","tx_correlation")
        values={}
        case_name=k.partition("/")[2]
        signed={}
        for period,evidence in directional.items():
            measures=_mapping(_mapping(evidence.get("cases")).get(case_name))
            sides=[_mapping(measures.get(side)) for side in ("up","down")]
            counts=[_integer(side.get("days")) for side in sides]
            flat=_integer(evidence.get("flat_tx_days"))
            if (flat is None or any(n is None or n<3 for n in counts) or sum(counts)+flat!=evidence["days"]
                    or any(_number(side.get("rho")) is None or abs(side["rho"])>1 for side in sides)):
                continue
            signed[period]={"tx_up_correlation":sides[0]["rho"],"tx_down_correlation":sides[1]["rho"],
                            "tx_up_days":counts[0],"tx_down_days":counts[1]}
        for year,cases in history.items():
            case=_mapping(cases.get(case_name)); rates=_mapping(case.get("metrics"))
            if case.get("default") is False and all(_number(rates.get(field)) is not None for field in fields):
                values[year]={**{field:_number(rates[field]) for field in fields},**signed.get(year,{})}
        if values:
            jobs[k]["historical_metrics"]=values
        if done and "prospective" in signed:
            jobs[k]["prospective_directional"]=signed["prospective"]
    return ({**queue,"jobs":{**_mapping(queue.get("jobs")),**jobs},"effective_planned_cases":preceding+len(keys)},
            order+[[k,study] for k in keys])


def _adaptive_priority(repo, queue, order):
    # Preserve historical experiment numbers. Priority affects the active
    # owner, never the sealed forward-validation predecessor chain.
    if len(order) != 162 or list(order[-1]) != [ASYMMETRIC_ORDER[-1], "asymmetric_payoff"]:
        return queue, order
    raw = _read_file(repo / ADAPTIVE_PRIORITY)
    if not raw or hashlib.sha256(raw).hexdigest() != ADAPTIVE_DIGEST:
        return queue, order
    q = _read_json(repo / ADAPTIVE_STUDY / "queue-progress.json")
    jobs = _mapping(q.get("jobs"))
    if (q.get("request_sha256") != ADAPTIVE_DIGEST or q.get("case_order") != ADAPTIVE_ORDER
            or set(jobs) != set(ADAPTIVE_ORDER)):
        return queue, order
    current = q.get("current")
    merged = dict(_mapping(queue.get("jobs")))
    for i, key in enumerate(ADAPTIVE_ORDER, 163):
        job = _mapping(jobs[key])
        if job.get("position") != i or job.get("fold") != (10 if i == 165 else 14):
            return queue, order
        state = {"trainer_running":"running", "complete":"complete", "blocked":"failed",
                 "queued":"queued"}.get(job.get("state"))
        if state is None:
            return queue, order
        merged[key] = {"state":state, "epoch_cap":1000}
    view = {**queue, "jobs":merged, "effective_planned_cases":165}
    if current in ADAPTIVE_ORDER and q.get("state") in ("blocked", "trainer_running"):
        view.update(current=current, updated_at=q.get("updated_at"),
                    state="trainer_running" if q["state"]=="trainer_running" else "case_failures")
    old = "0900/calendar_append_log_growth"
    if old in merged and q.get("state") in ("preparing", "trainer_running", "blocked", "complete"):
        old_progress = _read_json(repo / scheduled_artifact_root(old, "walk_forward_append", queue) / "progress.json")
        if (old_progress.get("state") == "failed"
                and _mapping(old_progress.get("failure")).get("message") == "143"
                and _mapping(old_progress.get("fold")).get("id") == 9):
            merged[old] = {**merged[old], "state":"paused"}
            if view.get("current") == old:
                view["state"] = "paused"
    return view, order + [[key, "adaptive"] for key in ADAPTIVE_ORDER]


def _issuer_path_speed(repo):
    root = repo / ISSUER_PATH_STUDY
    source = _read_file(root / "request.json")
    if not source:
        return None
    digest = hashlib.sha256(source).hexdigest()
    request = _document(source)
    order = request.get("speed_order")
    allowed = {f"{e}-{a}-{i}" for e in ("1130","1204") for a in ("exact","period4") for i in (1,2)}
    progress = _read_json(root / "research/speed-progress.json")
    amendment = _read_file(root / "research/execution-amendment.json")
    if (not isinstance(order,list) or len(order)!=len(allowed) or not all(isinstance(k,str) for k in order)
            or set(order)!=allowed or progress.get("trial") not in allowed or not amendment
            or _mapping(progress.get("request")).get("sha256")!=digest
            or _mapping(progress.get("amendment")).get("sha256")!=hashlib.sha256(amendment).hexdigest()):
        return None
    speed = repo / "artifacts/operations/futures-learning-path-20261205/speed"
    ok = failed = 0
    for name in order:
        receipt = _read_json(speed / name / "accepted.json")
        if (_mapping(receipt.get("request")).get("sha256")==digest
                and isinstance(receipt.get("validation"), list) and len(receipt["validation"])==4
                and _mapping(receipt.get("timing")).get("sha256")):
            ok+=1
        elif _mapping(_read_json(speed/name/"failure.json").get("request")).get("sha256")==digest:
            failed+=1
    chosen = _read_json(root/"research/speed-selection.json")
    current = progress["trial"]
    phase = _read_json(speed/current/"fold/progress.json")
    return dict(trial=current, accepted=ok, failed=failed, planned=len(allowed), epoch=_integer(_mapping(phase.get("epoch")).get("current")),
                selected=_mapping(chosen.get("request")).get("sha256")==digest, updated_at=_timestamp(progress.get("updated_at")))


def _public_issuer_speed(value):
    row = _mapping(value)
    n, accepted, failed = (_integer(row.get(k)) for k in ("planned", "accepted", "failed"))
    if (n!=8 or accepted is None or failed is None or accepted+failed>n or min(accepted,failed)<0
            or type(row.get("selected")) is not bool or not isinstance(row.get("trial"),str)
            or not re.fullmatch(r"(?:1130|1204)-(?:exact|period4)-[12]",row["trial"])):
        return None
    epoch=_integer(row.get("epoch"))
    return dict(trial=row["trial"],planned=n,accepted=accepted,failed=failed,selected=row["selected"],
                epoch=epoch if epoch in (1,2,3,4) else None,updated_at=_timestamp(row.get("updated_at")))


def _decision_rate_queue(repo, queue, order, *, envelope=False, jepa=False, control=False, risk=False, compose=False):
    preceding = ()
    if compose:
        # Stable experiment numbers. Priority execution may precede the held risk study.
        count, last, study = 209, [RISK_ORDER[-1], "prior_risk"], "rsi_composition"
        folder, priority, digest, cases = COMPOSE_STUDY, COMPOSE_PRIORITY, COMPOSE_DIGEST, COMPOSE_ORDER
        preceding = CONTROL_ORDER
        if list(order[-len(RISK_ORDER):]) != [[k,"prior_risk"] for k in RISK_ORDER]:
            return queue, order
    elif risk:
        count, last, study = 203, [CONTROL_ORDER[-1], "state_control"], "prior_risk"
        folder, priority, digest, cases = RISK_STUDY, RISK_PRIORITY, RISK_DIGEST, RISK_ORDER
        preceding = CONTROL_ORDER
        if list(order[-len(preceding):]) != [[k,"state_control"] for k in preceding]:
            return queue, order
    elif control:
        count, last, study = 200, [JEPA_ORDER[-1],"market_jepa"], "state_control"
        folder, priority, digest, cases = CONTROL_STUDY, CONTROL_PRIORITY, CONTROL_DIGEST, CONTROL_ORDER
        preceding = JEPA_ORDER
        if list(order[-len(preceding):]) != [[k,"market_jepa"] for k in preceding]:
            return queue, order
    elif jepa:
        count, last, study = 191, [ENVELOPE_ORDER[-1],"decision_envelope"], "market_jepa"
        folder, priority, digest, cases = JEPA_STUDY, JEPA_PRIORITY, JEPA_DIGEST, JEPA_ORDER
        preceding = ENVELOPE_ORDER
    elif envelope:
        preceding = RATE_ORDER
        count, last, study = 177, [RATE_ORDER[-1],"decision_rate"], "decision_envelope"
        folder, priority, digest, cases = ENVELOPE_STUDY, ENVELOPE_PRIORITY, ENVELOPE_DIGEST, ENVELOPE_ORDER
    else:
        count, last, study = 165, [ADAPTIVE_ORDER[-1],"adaptive"], "decision_rate"
        folder, priority, digest, cases = RATE_STUDY, RATE_PRIORITY, RATE_DIGEST, RATE_ORDER
    if (len(order) != count or list(order[-1]) != last
            or hashlib.sha256(_read_file(repo / priority) or b"").hexdigest() != digest):
        return queue, order
    q = _read_json(repo / folder / "queue-progress.json")
    jobs = _mapping(q.get("jobs"))
    merged = dict(_mapping(queue.get("jobs")))
    if (q.get("request_sha256") != digest or q.get("case_order") != cases
            or set(jobs) != set(cases) or merged.keys() & jobs.keys()):
        return queue, order
    if (control or risk or compose) and q.get("state") == "queued" and (
            q.get("current") is not None or any(_mapping(jobs[k]).get("state")!="queued" for k in cases)):
        return queue, order
    if (jepa or risk or compose or q.get("state") != "queued") and any(
            _mapping(merged.get(k)).get("state")!="complete" for k in preceding):
        return queue, order
    running = []
    for number, key in enumerate(cases, count + 1):
        j = _mapping(jobs[key])
        state = {"trainer_running": "running", "complete": "complete", "blocked": "failed",
                 "queued": "queued"}.get(j.get("state"))
        if not state or j.get("position") != number or j.get("fold") != (10 if key in RATE_CASH else 14):
            return queue, order
        if state == "running":
            running.append(key)
        merged[key] = {"state": state, "epoch_cap": 1000}
    current = q.get("current")
    if running != ([current] if q.get("state") == "trainer_running" else []):
        return queue, order
    if risk or compose:
        states = [jobs[k]["state"] for k in cases]
        cursor = next((i for i,s in enumerate(states) if s != "complete"), len(cases))
        state = q.get("state")
        if (state not in {"queued", "trainer_running", "blocked", "complete", "case_finished"}
                or any(s != "queued" for s in states[cursor+1:])
                or (state in {"case_finished", "complete"} and current is not None)
                or (state == "case_finished" and (cursor==0 or (cursor<len(cases) and states[cursor]!="queued")))
                or (state == "complete" and cursor != len(cases))
                or (state in {"trainer_running","blocked"} and
                    (cursor == len(cases) or current != cases[cursor] or states[cursor] != state))):
            return queue, order
    view = {**queue, "jobs": merged, "effective_planned_cases": count + len(cases)}
    if current in cases and q.get("state") in ("trainer_running", "blocked"):
        view.update(current=current, updated_at=q.get("updated_at"),
                    state="trainer_running" if running else "case_failures")
    return view, order + [[key, study] for key in cases]


def _apply_research_pause(repo, queue):
    """An operator hold belongs to a specific queue and termination, never to a later restart."""
    marker = _read_file(repo / "artifacts/operations/rsi-aqrs-20261221/pause.json")
    if not marker or hashlib.sha256(marker).hexdigest() != "a78449c24e7722fcc3feaf76a7ce7437a28812aeab6044ef171d66f86b4001c1":
        return queue
    hold = _document(marker)
    key = hold["case"]
    job = _mapping(queue.get("jobs", {}).get(key))
    if not job.get("closed_fit") or job.get("state") != "running":
        return queue
    recorded = _read_file(repo / WALK_FORWARD_APPEND_STUDY / "queue-progress.json")
    if not recorded or hashlib.sha256(recorded).hexdigest() != hold["queue_sha"]:
        return queue
    prog = _read_json(repo / scheduled_artifact_root(key, "walk_forward_append", queue) / "progress.json")
    if (prog.get("updated_at") != hold["run_update"] or prog.get("state") != "failed"
            or _mapping(prog.get("failure")).get("message") != "143"
            or _mapping(prog.get("fold")).get("id") != hold["fold"]):
        return queue
    result = {**queue, "jobs": {**queue["jobs"], key: {**job, "state":"paused"}}}
    if result.get("current") == key:
        result.update(state="paused")
    return result


def collect_raw(repo):
    """Executed over one fixed SSH command. No checkpoints or logs are opened."""
    queue = _read_json(repo / ARCHITECTURE / "queue-progress.json")
    queue, order = _append_learning_diagnostics(repo, queue, _queue_order(repo, queue))
    queue, order = _append_mgda_geometry(repo, queue, order)
    queue, order = _append_dated_study(repo, queue, order, root=repo / MARKET_INDEPENDENCE, keys=MARKET_ORDER,
                                      contract="stockagent_futures_fold14_market_independence_v1", study="market_independence")
    queue, order = _append_dated_study(repo, queue, order, root=repo / REGIME_STUDY, keys=REGIME_ORDER,
                                      contract="stockagent_futures_fold14_regime_v1", study="regime_growth")
    queue, order = _append_dated_study(repo, queue, order, root=repo / INVENTORY_STUDY, keys=INVENTORY_ORDER,
                                      contract="stockagent_futures_fold14_inventory_alpha_v1", study="inventory_alpha")
    queue, order = _append_dated_study(repo, queue, order, root=repo / BUDGET_STUDY, keys=BUDGET_ORDER,
                                      contract="stockagent_futures_fold14_learned_budget_v1", study="gross_budget")
    queue, order = _append_dated_study(repo, queue, order, root=repo / TRANSFER_STUDY, keys=TRANSFER_ORDER,
                                      contract="stockagent_futures_fold14_issuer_transfer_v1", study="issuer_transfer")
    queue, order = _append_dated_study(repo, queue, order, root=repo / OPEN_CLOSE_STUDY, keys=OPEN_CLOSE_ORDER,
                                      contract="stockagent_futures_fold14_observed_gap_v1", study="observed_open_gap")
    queue, order = _append_dated_study(repo, queue, order, root=repo / HIERARCHY_STUDY, keys=HIERARCHY_ORDER,
                                      contract="stockagent_futures_fold14_feature_hierarchy_v1", study="feature_hierarchy")
    queue, order = _append_dated_study(repo, queue, order, root=repo / HIERARCHY_GAIN_STUDY, keys=HIERARCHY_GAIN_ORDER,
                                      contract="stockagent_futures_fold14_hierarchy_gain_v1", study="hierarchy_init")
    queue, order = _append_dated_study(repo, queue, order, root=repo / ISSUER_PATH_STUDY, keys=ISSUER_PATH_ORDER,
                                      contract="stockagent_issuer_routing_periodic_mgda_v1", study="issuer_route_geometry")
    queue, order = _append_dated_study(repo, queue, order, root=repo / ISSUER_BLEND_STUDY, keys=ISSUER_BLEND_ORDER,
                                      contract="stockagent_fold14_issuer_blend_v1", study="issuer_blend")
    queue, order = _append_dated_study(repo, queue, order, root=repo / SESSION_OPPORTUNITY_STUDY,
                                      keys=SESSION_OPPORTUNITY_ORDER,
                                      contract="stockagent_fold14_session_opportunity_v1", study="session_opportunity")
    queue, order = _append_dated_study(repo, queue, order, root=repo / ONE_LOT_STUDY, keys=ONE_LOT_ORDER,
                                      contract="stockagent_fold14_native_one_lot_value_v1", study="one_lot_value")
    queue, order = _append_dated_study(repo, queue, order, root=repo / MARGIN_PRICE_STUDY, keys=MARGIN_PRICE_ORDER,
                                      contract="stockagent_fold14_margin_price_v1", study="margin_price")
    queue, order = _append_dated_study(repo, queue, order, root=repo / CLOCK_FORWARD_STUDY,
                                      keys=CLOCK_FORWARD_ORDER, contract="stockagent_frozen_clock_forward_v1", study="clock_forward")
    queue, order = _append_dated_study(repo, queue, order, root=repo / CLOCK_LAB_STUDY,
                                      keys=CLOCK_LAB_ORDER, contract="tw_futures_clock_laboratory_v1", study="clock_laboratory")
    queue, order = _append_dated_study(repo, queue, order, root=repo / CLOCK_LEVERAGE_STUDY,
                                      keys=CLOCK_LEVERAGE_ORDER, contract="tw_futures_clock_leverage_v1", study="clock_leverage")
    queue, order = _append_dated_study(repo, queue, order, root=repo / WALK_FORWARD_APPEND_STUDY,
                                      keys=WALK_FORWARD_APPEND_ORDER,
                                      contract="stockagent_full_calendar_append_v1", study="walk_forward_append")
    queue, order = _append_causal_frontier(repo, queue, order)
    queue, order = _append_opportunity_books(repo, queue, order)
    queue, order = _append_funded_books(repo,queue,order,study="consensus_collateral",folder=CONSENSUS_COLLATERAL_STUDY,
        digest=CONSENSUS_COLLATERAL_REQUEST,keys=CONSENSUS_COLLATERAL_ORDER,preceding=151,
        last=[OPPORTUNITY_BOOK_ORDER[-1],"opportunity_books"],parent=OPPORTUNITY_BOOK_STUDY,parent_sha=OPPORTUNITY_BOOK_REQUEST)
    queue, order = _append_funded_books(repo,queue,order,study="asymmetric_payoff",folder=ASYMMETRIC_STUDY,
        digest=ASYMMETRIC_REQUEST,keys=ASYMMETRIC_ORDER,preceding=152,
        last=[CONSENSUS_COLLATERAL_ORDER[-1],"consensus_collateral"],parent=CONSENSUS_COLLATERAL_STUDY,
        parent_sha=CONSENSUS_COLLATERAL_REQUEST)
    queue, order = _adaptive_priority(repo, queue, order)
    queue, order = _decision_rate_queue(repo, queue, order)
    queue, order = _decision_rate_queue(repo, queue, order, envelope=True)
    queue, order = _decision_rate_queue(repo, queue, order, jepa=True)
    queue, order = _decision_rate_queue(repo, queue, order, control=True)
    queue, order = _decision_rate_queue(repo, queue, order, risk=True)
    queue = _apply_research_pause(repo, queue)
    queue, order = _decision_rate_queue(repo, queue, order, compose=True)
    return {
        "controls": {clock: _read_run(repo / FULL / clock) for clock in CLOCKS},
        "issuer_path_speed": _issuer_path_speed(repo),
        "queue": queue,
        "order": order,
        "runs": {key: _read_run(repo / scheduled_artifact_root(key, study, queue))
                 for key, study in order},
        "recovery": _collect_fold14_recovery(repo),
        "older": _read_json(repo / OLDER_STUDY),
    }


def _valid_fold_list(value, selected):
    return (isinstance(value, list) and all(type(item) is int and item in selected for item in value)
            and value == sorted(set(value)))


def _project_run(raw, *, selected, status="unavailable"):
    progress = _mapping(_mapping(raw).get("progress"))
    fold = _mapping(progress.get("fold"))
    done = fold.get("completed_ids")
    epoch = _mapping(progress.get("epoch"))
    current_epoch = _integer(epoch.get("current"))
    max_epoch = _integer(epoch.get("total"))
    phase = progress.get("phase")
    timestamp = _timestamp(progress.get("updated_at"))
    current_fold = fold.get("id")
    valid = (progress.get("schema_version") == 1 and timestamp is not None
             and fold.get("selected_ids") == list(selected) and _valid_fold_list(done, selected)
             and (current_fold is None or type(current_fold) is int and current_fold in selected)
             and isinstance(phase, str) and phase in PHASES)
    if valid and status not in {"complete", "failed", "paused"}:
        reported = progress.get("state")
        if reported in ("running", "failed") and status != "queued":
            status = reported
        elif reported == "complete" and done == list(selected):
            status = "complete"
    completed = len(selected) if status == "complete" else len(done) if valid else 0 if status == "queued" else None
    curve = _mapping(_mapping(raw).get("curve")) if valid else {}
    last_epoch = _integer(curve.get("epoch"))
    if (last_epoch is None or max_epoch and last_epoch > max_epoch
            or current_epoch is not None and last_epoch > current_epoch):
        last_epoch, curve = None, {}
    work = _mapping(progress.get("work")) if valid else {}
    work_done, work_total = (_integer(work.get(field)) for field in ("completed", "total"))
    work_unit = work.get("unit")
    if (not work_total or work_done is None or work_done > work_total
            or work_unit not in ("window", "batch", "session", "day", "row", "epoch")):
        work_done = work_total = work_unit = None
    failure = _mapping(progress.get("failure"))
    report_failed = (valid and status == "failed" and progress.get("state") == "failed"
                     and failure.get("type") == "RuntimeError" and isinstance(failure.get("message"), str)
                     and failure["message"].startswith("Distributed phase 'final_fold_artifacts' failed"))
    return {
        "state": status,
        "failure_phase": "final_fold_artifacts" if report_failed else None,
        "phase": phase if valid and status != "queued" else "setup" if status == "running" else None,
        "updated_at": timestamp if valid else None,
        "fold": current_fold if valid else selected[0] if len(selected) == 1 else None,
        "completed_folds": completed, "total_folds": len(selected),
        "epoch": current_epoch if valid else None,
        "epoch_cap": max_epoch if valid else None,
        "validation_epoch": last_epoch,
        "no_improve": _integer(curve.get("no_improve")), "patience": 100,
        "best_val_loss": _number(curve.get("best_val_loss")),
        "work_done": work_done, "work_total": work_total, "work_unit": work_unit,
    }


def project_snapshot(raw):
    """Reconstruct the display schema from allowlisted constants and scalars."""
    raw = _mapping(raw)
    queue = _mapping(raw.get("queue"))
    queue_stage = queue.get("state")
    if not isinstance(queue_stage, str) or queue_stage not in QUEUE_STAGES:
        queue_stage = None
    upstream = _mapping(queue.get("upstream"))
    runs = _mapping(raw.get("runs"))
    controls = []
    for clock in CLOCKS:
        status = "queued" if _mapping(upstream.get(clock)).get("state") == "pending" else "unavailable"
        controls.append({
            "clock": f"{clock[:2]}:{clock[2:]}",
            **_project_run(_mapping(raw.get("controls")).get(clock), selected=range(1, 15), status=status),
        })

    jobs = _mapping(queue.get("jobs"))
    current = queue.get("current")
    pause = _mapping(queue.get("pause"))
    order = raw.get("order")
    order = order if isinstance(order, list) else []
    entries = []
    seen = set()
    for entry in order:
        if not isinstance(entry, list) or len(entry) != 2 or not all(isinstance(item, str) for item in entry):
            continue
        key, study = entry
        clock, _, case = key.partition("/")
        forward = ((study == "clock_forward" and key in CLOCK_FORWARD_ORDER)
                   or (study == "clock_laboratory" and key in CLOCK_LAB_ORDER)
                   or (study == "clock_leverage" and key in CLOCK_LEVERAGE_ORDER)
                   or (study == "causal_frontier" and key in CAUSAL_FRONTIER_ORDER)
                   or (study == "opportunity_books" and key in OPPORTUNITY_BOOK_ORDER)
                   or (study == "consensus_collateral" and key in CONSENSUS_COLLATERAL_ORDER)
                   or (study == "asymmetric_payoff" and key in ASYMMETRIC_ORDER))
        adaptive = study == "adaptive" and key in ADAPTIVE_ORDER
        rate = study == "decision_rate" and key in RATE_ORDER
        if (study == "decision_rate" or case in RATE_LABELS) and not rate:
            continue
        wide = study == "decision_envelope" and key in ENVELOPE_ORDER
        if (study == "decision_envelope" or case in ENVELOPE_LABELS) and not wide:
            continue
        jepa = study == "market_jepa" and key in JEPA_ORDER
        if (study == "market_jepa" or case in JEPA_LABELS) and not jepa:
            continue
        control = study == "state_control" and key in CONTROL_ORDER
        if (study == "state_control" or case == "state_control") and not control:
            continue
        risk = study == "prior_risk" and key in RISK_ORDER
        if (study == "prior_risk" or case in RISK_LABELS) and not risk:
            continue
        compose = study == "rsi_composition" and key in COMPOSE_ORDER
        if (study == "rsi_composition" or case == "state_compose") and not compose:
            continue
        rate = rate or wide or jepa or control or risk or compose
        if (study == "adaptive" or case == "adaptive") and not adaptive:
            continue
        if ((clock not in CLOCKS and not forward and not adaptive and not rate) or case not in CASE_LABELS or key in seen
                or study not in {"architecture", "unit_mgda", "learning_diagnostics", "mgda_geometry", "decision_rate", "decision_envelope", "market_jepa", "state_control", "prior_risk", "rsi_composition",
                                 "market_independence", "regime_growth", "inventory_alpha", "gross_budget", "issuer_transfer", "observed_open_gap", "feature_hierarchy", "hierarchy_init", "issuer_route_geometry", "issuer_blend", "session_opportunity", "one_lot_value", "margin_price", "clock_forward", "clock_laboratory", "clock_leverage", "walk_forward_append", "causal_frontier", "adaptive", *FUNDED_STUDIES}):
            continue
        seen.add(key)
        job = _mapping(jobs.get(key))
        job_state = job.get("state")
        status = job_state if job_state in ("complete", "failed", "queued") else "queued"
        if study in FUNDED_STUDIES and job_state=="running" and job.get("research_stage")=="scoring":
            status="running"
        fitting = study == "walk_forward_append" and job.get("closed_fit") is True
        if fitting and job_state == "paused":
            status = "paused"
        if (current == key and queue_stage == "trainer_running") or (fitting and job_state=="running"):
            status = "running"
        if current == key and queue_stage == "paused" and job_state == "paused":
            status = "paused"
        raw_run = _mapping(runs.get(key))
        selected = WALK_FORWARD_APPEND_FOLDS if study == "walk_forward_append" else (14,)
        if (adaptive or rate) and clock == "cash0900":
            selected = (10,)
        view = _project_run(raw_run, selected=range(1,14) if fitting else selected, status=status)
        if fitting:
            view.update(fit_completed_folds=view["completed_folds"], completed_folds=0, total_folds=14,
                        fit_folds=13, state=status, full_test_pending=True)
            if status == "paused":
                view.update(phase=None, failure_phase=None, epoch=view.get("validation_epoch"))
        replay_epoch = _integer(job.get("report_recovery_from_epoch"))
        if (replay_epoch and status in {"running","queued"} and job_state in {"running","queued"}
                and _mapping(job.get("original_report_failure")).get("type")=="RuntimeError"):
            # At process startup the prior run may still own progress.json.
            view.update(state=status,phase="report_recovery",epoch=replay_epoch,failure_phase=None)
        if status == "paused" and pause.get("case") == key and pause.get("fold") == 14 and selected == (14,):
            view.update(phase=None, fold=14, completed_folds=0, total_folds=1,
                        updated_at=_timestamp(pause.get("stopped_at")), epoch=_integer(pause.get("epoch")))
        prior = _mapping(job.get("last_validation"))
        prior_epoch = _integer(prior.get("validation_epoch"))
        if (status == "complete" and job.get("artifact_state") == "previous_observer_only"
                and not raw_run.get("progress") and prior.get("case_key") == key
                and prior.get("fold") == 14 and prior_epoch is not None):
            view.update(phase="complete", fold=14, updated_at=_timestamp(prior.get("updated_at")),
                        validation_epoch=prior_epoch, no_improve=_integer(prior.get("no_improve")),
                        best_val_loss=_number(prior.get("best_val_loss")))
        if view["epoch_cap"] is None:
            view["epoch_cap"] = _integer(job.get("epoch_cap"))
        if forward:
            gate = job.get("research_stage")
            view["forward_validation"] = {
                "stage": gate if gate in {"predecessors","input_preparation","awaiting_market_sessions","scoring","verified","failed"} else "predecessors",
                "observed_days": _integer(job.get("observed_days")),
                "scored_days": _integer(job.get("scored_days")),
                "target_days": _integer(job.get("target_days")),
            }
            if study in FUNDED_STUDIES or study == "causal_frontier":
                comparison = job.get("stock_comparison")
                view["forward_validation"]["stock_comparison"] = comparison if comparison in {"matched", "missing"} else None
            if study in FUNDED_STUDIES:
                view["forward_validation"]["source_fold"]=14
                if isinstance(job.get("report_run"),str) and EXPERIMENT_KEY.fullmatch(job["report_run"]):
                    view["forward_validation"]["report_run"]=job["report_run"]
                view["forward_validation"]["historical_metrics"]=_mapping(job.get("historical_metrics"))
                if job.get("prospective_directional"):
                    view["forward_validation"]["prospective_directional"]=_mapping(job["prospective_directional"])
            view.update(epoch_cap=None,epoch=None,no_improve=None,fold=None,total_folds=None)
        entries.append({
            "case_key": key, "name": ("現股當沖 · " if clock=="cash0900" else "") + CASE_LABELS[case], "study": study,
            **({"detail_run": RATE_CASH.get(key, ADAPTIVE_CASH_DETAIL)} if clock == "cash0900" else {}),
            "clock": "08:45＋09:00" if forward else "09:00" if clock=="cash0900" else f"{clock[:2]}:{clock[2:]}", "position": len(entries) + 1,
            **view,
        })

    older = _mapping(raw.get("older"))
    older_stage = older.get("stage")
    secondary = None
    if isinstance(older_stage, str) and older_stage in LEGACY_STAGES:
        secondary = {"stage": older_stage, "updated_at": _timestamp(older.get("updated_at_utc"))}
    if not queue_stage and all(row["state"] == "unavailable" for row in controls) and secondary is None:
        raise ValueError("no enrolled progress source was readable")
    planned = _integer(queue.get("effective_planned_cases", queue.get("planned_cases")))
    recovery = [{"case_key": key, "name": CASE_LABELS[key.split("/")[1]],
                 "run": "recovery-" + key.replace("/", "-"), "clock": key[:2] + ":" + key[2:4],
                 **_project_run(item["raw"], selected=(14,), status=item["state"])}
                for key, item in _mapping(raw.get("recovery")).items() if key in RECOVERY_CASES]
    return {
        "controls": controls, "queue": entries,
        "issuer_path_speed": _public_issuer_speed(raw.get("issuer_path_speed")),
        "queue_stage": queue_stage, "queue_updated_at": _timestamp(queue.get("updated_at")),
        "queue_planned": planned, "queue_order_verified": bool(planned and len(entries) == planned),
        "recovery": recovery,
        "secondary": secondary,
    }


def read_training_monitor_snapshot(path=None, *, now=None):
    """Read the local observer's last observation, including staleness."""
    document = _read_json(SNAPSHOT_PATH if path is None else path)
    view = _mapping(document.get("view"))
    if document.get("contract") != SNAPSHOT_CONTRACT:
        document, view = {}, {}
    return {"contract": SNAPSHOT_CONTRACT, **snapshot_freshness(document, now=now), "view": view or None}


def snapshot_freshness(document, *, now=None):
    observed = _timestamp(document.get("observed_at"))
    checked = _timestamp(document.get("checked_at"))
    now = now if now is not None else datetime.now(UTC)
    if not observed:
        state = "waiting" if not checked else "unavailable"
    elif document.get("source_state") != "ok":
        state = "unreachable"
    elif (now - datetime.fromisoformat(observed)).total_seconds() > MAX_FEED_AGE_SECONDS:
        state = "stale"
    else:
        state = "fresh"
    return {"feed_state": state, "observed_at": observed, "checked_at": checked, "refresh_seconds": REFRESH_SECONDS}


if __name__ == "__main__":
    print(json.dumps(collect_raw(Path(sys.argv[1])), separators=(",", ":")))
