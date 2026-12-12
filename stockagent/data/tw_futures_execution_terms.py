"""Compile dated product rules into the canonical futures margin account tape.

This module owns preparation, not a second ledger.  Missing rule inputs remain
missing and produce a contract-day worklist.  Only a complete tape can be
published by :mod:`tw_futures_margin_release`.
"""
from __future__ import annotations

from datetime import date
import numpy as np
import polars as pl

from stockagent.data.tw_futures_margin_preparation import (
    bind_dated_corporate_terms, index_futures_cash_terminal_values,
)
from stockagent.data.tw_price_rules import tick_size_numpy
from stockagent.research.taifex_transaction_tax import futures_transaction_tax_rate


EXECUTION_TERMS_COMPILER_VERSION = 25
FINAL_CASH_ACCOUNTING_CONTRACT = "official_final_day_end_v1"
KEYS = ["date", "physical_contract"]
QUOTE_KEYS = ["date", "product", "contract"]
POSITION_INPUT_FIELDS = ["position_unit", "position_limit", "monthly_position_limit", "position_root_product",
    "position_numeric_inputs_resolved", "known_at", "effective_date", "effective_phase"]
POSITION_INPUT_EXTENSIONS = {"independent_contract_limit": pl.Float64, "unit": pl.String}
MARGIN_INPUT_FIELDS = [prefix+c for prefix in ("opening_", "settlement_") for c in
    ("binding_status", "margin_interval_id", "margin_kind", "initial", "maintenance", "known_at")]
SPEC_FIELDS = {
    "product": pl.String, "effective_date": pl.Date, "valid_until_exclusive": pl.Date,
    "known_at": pl.String, "source_content_sha256s": pl.List(pl.String),
    "contract_multiplier": pl.Float64, "opening_time": pl.String,
    "settlement_time": pl.String, "expiry_time": pl.String,
    "tick_kind": pl.String, "tick_size": pl.Float64,
    "limit_up_ratio": pl.Float64, "limit_down_ratio": pl.Float64,
    "margin_value_kind": pl.String, "tax_value_kind": pl.String,
    "tax_fixed_value_twd": pl.Float64, "tax_class": pl.String,
    "settlement_method": pl.String, "position_grandfather_existing": pl.Boolean,
    "second_position_grandfather_existing": pl.Boolean,
}
# Existing specification releases explicitly describe percentage limits and
# unchanged quantities. New contracts may state an absolute quote-point band
# or split every outstanding month without changing the product code.
SPEC_EXTENSIONS = {
    "limit_kind": (pl.String, "ratio"),
    "limit_up_points": (pl.Float64, None),
    "limit_down_points": (pl.Float64, None),
    "carry_split_numerator": (pl.Int64, 1),
    "carry_split_denominator": (pl.Int64, 1),
    "limit_stage_up_ratios": (pl.List(pl.Float64), None),
    "limit_stage_down_ratios": (pl.List(pl.Float64), None),
    # Foreign indices can stop trading before their official final settlement
    # day. This is an explicit daily-account posting cutoff, never an observed
    # price-publication timestamp or permission to spend the cash intraday.
    "final_cash_accounting_policy": (pl.String, "expiry_event_time"),
    "final_cash_accounting_time": (pl.String, None),
    # An explicitly reviewed earlier cash-day law can precede the 2015
    # foreign-index launch. The implicit legacy boundary is never backdated.
    "final_cash_rule_effective_date": (pl.Date, None),
    "fixed_staged_ladder_contract": (pl.String, None),
}


def final_cash_accounting_contract(rules: pl.DataFrame) -> str | None:
    field = "final_cash_accounting_policy"
    if field not in rules.columns:
        return None
    values = set(rules[field].drop_nulls())
    if values - {FINAL_CASH_ACCOUNTING_CONTRACT}:
        raise ValueError("unsupported final cash accounting policy")
    return FINAL_CASH_ACCOUNTING_CONTRACT if values else None


def validate_final_cash_accounting_rules(rules: pl.DataFrame, manifest: dict) -> None:
    fields = {"final_cash_accounting_policy", "final_cash_reported_date_role"}
    present = fields & set(rules.columns)
    if present and (present != fields or any(rules.schema[c] != pl.String for c in fields)):
        raise ValueError("incomplete final cash accounting provenance")
    if present and rules.filter(pl.col("final_cash_accounting_policy").is_null()
            != pl.col("final_cash_reported_date_role").is_null()).height:
        raise ValueError("cash-day provenance without its accounting contract")
    contract = final_cash_accounting_contract(rules)
    declared = manifest.get("final_cash_accounting_contract")
    if declared != contract:
        raise ValueError("final cash accounting contract differs from its rows")
    if contract is None:
        return
    posted = rules.filter(pl.col("final_cash_accounting_policy").is_not_null())
    if (manifest.get("research_only") is not True
            or "final_cash_reported_date_role" not in rules.columns
            or posted.filter((pl.col("terminal_event") != "cash_settlement")
                | (pl.col("final_cash_reported_date_role") != "final_settlement_day")
                | pl.col("final_cash_reported_date_role").is_null()
                | (pl.col("settlement_time") != "17:00:00")).height):
        raise ValueError("daily cash posting requires the official final day and declared cutoff")


def _positive(name):
    return (pl.col(name).is_not_null() & pl.col(name).is_finite() & (pl.col(name) > 0)).fill_null(False)


def _clock(day, clock):
    return (pl.col(day).cast(pl.String) + "T" + pl.col(clock) + "+08:00")


def _utc(value):
    return value.str.to_datetime(time_zone="UTC", strict=False)


def inventory_entry_reachability(frame: pl.DataFrame, rules: pl.DataFrame) -> pl.DataFrame:
    """Bound possible inventory from causal entry capacity and declared carry edges.

    This is an upper bound, independent of model actions. Never retire a possible
    position because open interest is zero or a later observation is missing.
    Unknown entry capacity/origins remain reachable. Only account rows enter the
    graph; the account starts empty and source warmup rows cannot place orders.
    """
    if rules.select(KEYS).is_duplicated().any() or frame.select(KEYS).is_duplicated().any():
        raise ValueError("duplicate physical day in inventory reachability")
    required={"executable", "volume"}
    proof_fields={"carry_from_date", "carry_from_physical_contract", "inventory_origin_unresolved"}
    if not required<=set(frame.columns) or not proof_fields<=set(rules.columns):
        return rules.select(KEYS).with_columns(pl.lit(True).alias("inventory_entry_reachable"))
    data=rules.select(*KEYS,*sorted(proof_fields)).join(
        frame.select(*KEYS,"executable","volume"),on=KEYS,how="left",validate="1:1")
    if rules.join(frame.select(KEYS),on=KEYS,how="anti").height:
        raise ValueError("inventory reachability lacks a source physical day")
    incoming=data.filter(pl.col("carry_from_physical_contract")!="")
    if incoming.filter(pl.col("carry_from_date").is_null()
                       |(pl.col("carry_from_date")>=pl.col("date"))).height:
        raise ValueError("inventory reachability requires strictly earlier carry dates")
    data=data.with_columns(
        (pl.col("inventory_origin_unresolved").fill_null(True)
         |pl.col("executable").fill_null(True)&(
             pl.col("volume").is_null()|~pl.col("volume").is_finite()|(pl.col("volume")>0)))
        .alias("_entry_seed"))
    # A physical identity's causal prefix is determined by its earliest seed.
    # Every carry edge points to a strictly later date, so sorting the sparse
    # cross-identity edges gives a topological order. Propagate those earliest
    # dates once rather than repeatedly joining/sorting the full daily panel.
    seeds=data.group_by("physical_contract").agg(
        pl.col("date").filter(pl.col("_entry_seed")).min().alias("_first_reachable"))
    earliest=dict(seeds.iter_rows())
    cross=incoming.filter(pl.col("carry_from_physical_contract")!=pl.col("physical_contract"))
    missing_same=incoming.filter(pl.col("carry_from_physical_contract")==pl.col("physical_contract")).join(
        data.select(pl.col("date").alias("carry_from_date"),
                    pl.col("physical_contract").alias("carry_from_physical_contract")),
        on=["carry_from_date","carry_from_physical_contract"],how="anti")
    cross=pl.concat([cross,missing_same],how="vertical")
    sources=data.select(pl.col("date").alias("carry_from_date"),
        pl.col("physical_contract").alias("carry_from_physical_contract"),
        pl.lit(True).alias("_source_present"))
    events=cross.select(*KEYS,"carry_from_date","carry_from_physical_contract").join(
        sources,on=["carry_from_date","carry_from_physical_contract"],
        how="left",validate="m:1").sort(KEYS)
    for day,destination,prior,origin,present in events.iter_rows():
        beginning=earliest.get(origin)
        if present is None or (beginning is not None and beginning<=prior):
            current=earliest[destination]
            if current is None or day<current:
                earliest[destination]=day
    starts=pl.DataFrame({"physical_contract":list(earliest),
        "_first_reachable":list(earliest.values())},
        schema={"physical_contract":data.schema["physical_contract"],
                "_first_reachable":data.schema["date"]})
    return data.select(KEYS).join(starts,on="physical_contract",how="left",validate="m:1").select(
        *KEYS,(pl.col("date")>=pl.col("_first_reachable")).fill_null(False)
        .alias("inventory_entry_reachable")).sort(KEYS)


def bind_product_specifications(days: pl.DataFrame, specifications: pl.DataFrame) -> pl.DataFrame:
    """One dated specification per product-day, without current-master fallback."""
    missing = set(SPEC_FIELDS) - set(specifications.columns)
    if missing:
        raise ValueError(f"missing dated product specification fields: {sorted(missing)}")
    for column in ("carry_split_numerator", "carry_split_denominator"):
        if column in specifications.columns and specifications.filter(
                pl.col(column).is_null() | (pl.col(column).cast(pl.Float64)
                    != pl.col(column).cast(pl.Int64).cast(pl.Float64))).height:
            raise ValueError("product quantity splits require explicit integer ratios")
    specs = specifications.select(
        *[pl.col(c).cast(t) for c, t in SPEC_FIELDS.items()],
        *[(pl.col(c).cast(t) if c in specifications.columns else pl.lit(default, dtype=t)).alias(c)
          for c, (t, default) in SPEC_EXTENSIONS.items()])
    if specs.select("product", "effective_date").is_duplicated().any():
        raise ValueError("duplicate product specification boundary")
    required = (set(SPEC_FIELDS) - {"valid_until_exclusive", "tick_size", "tax_fixed_value_twd",
                                   "limit_up_ratio", "limit_down_ratio"}) | {
                                       "limit_kind", "carry_split_numerator", "carry_split_denominator"}
    if specs.select(pl.any_horizontal(pl.col(c).is_null() for c in required).any()).item():
        raise ValueError("incomplete product specification")
    if specs.filter(~pl.col("known_at").str.contains(r"(Z|[+-]\d{2}:\d{2})$")
                    | (_utc(pl.col("known_at")).is_null())
                    | (pl.col("source_content_sha256s").list.len() == 0)).height:
        raise ValueError("specifications require dated source evidence")
    for field in ("opening_time", "settlement_time", "expiry_time"):
        if specs.filter(~pl.col(field).str.contains(r"^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d$" )).height:
            raise ValueError("invalid dated product clock")
    cash_policy = pl.col("final_cash_accounting_policy")
    if specs.filter(cash_policy.is_null()
            | ~cash_policy.is_in(["expiry_event_time", FINAL_CASH_ACCOUNTING_CONTRACT])
            | ((cash_policy == "expiry_event_time") & pl.col("final_cash_accounting_time").is_not_null())
            | ((cash_policy == FINAL_CASH_ACCOUNTING_CONTRACT) & (
                (pl.col("settlement_method") != "cash_settlement")
                | (pl.col("effective_date") < pl.coalesce(
                    pl.col('final_cash_rule_effective_date'),pl.date(2015, 12, 21)))
                | (pl.col("final_cash_accounting_time") != "17:00:00")
                | pl.col("final_cash_accounting_time").is_null()
                | (pl.col("opening_time") > pl.col("final_cash_accounting_time"))))).height:
        raise ValueError("invalid final cash accounting policy or cutoff")
    from stockagent.data.tw_futures_price_limits import staged_specification_validity
    staged_valid = staged_specification_validity(specs)
    if specs.filter(pl.col('fixed_staged_ladder_contract').is_not_null() & (
            (pl.col('fixed_staged_ladder_contract') != 'reviewed_fixed_ladder_v3')
            | (pl.col('limit_kind') != 'staged_ratio') | (pl.col('tick_kind') != 'fixed'))).height:
        raise ValueError('reviewed fixed ladder requires its explicit specification contract')
    if specs.filter((pl.col('limit_kind') == 'staged_ratio') & (
            ~staged_valid
            | pl.col('limit_up_ratio').is_not_null() | pl.col('limit_down_ratio').is_not_null()
            | pl.col('limit_up_points').is_not_null() | pl.col('limit_down_points').is_not_null())).height:
        raise ValueError('unsupported staged source specification')
    if specs.filter((pl.col('limit_kind') != 'staged_ratio') & (
            pl.col('limit_stage_up_ratios').is_not_null() | pl.col('limit_stage_down_ratios').is_not_null())).height:
        raise ValueError('staged ladder requires its named limit kind')
    if specs.filter(~_positive("contract_multiplier")
            | ~pl.col("tick_kind").is_in(["fixed", "stock_future", "etf_future"])
            | ((pl.col("tick_kind") == "fixed") & ~_positive("tick_size"))
            | ~pl.col("limit_kind").is_in(["ratio", "points", "staged_ratio"])
            | ((pl.col("limit_kind") == "ratio") & (~_positive("limit_down_ratio")
                | (pl.col("limit_down_ratio") >= 1) | ~_positive("limit_up_ratio")
                | (pl.col("limit_up_ratio") <= 1)))
            | ((pl.col("limit_kind") == "points") & (~_positive("limit_up_points")
                | ~_positive("limit_down_points") | pl.col("limit_up_ratio").is_not_null()
                | pl.col("limit_down_ratio").is_not_null()))
            | ((pl.col("limit_kind") == "ratio") & (pl.col("limit_up_points").is_not_null()
                | pl.col("limit_down_points").is_not_null()))
            | (pl.col("carry_split_numerator") <= 0) | (pl.col("carry_split_denominator") <= 0)
            | ~pl.col("margin_value_kind").is_in(["quoted_value", "full_value", "face_value"])
            | ~pl.col("tax_value_kind").is_in(["quoted_value", "full_value", "face_value"])
            | ((pl.col("tax_value_kind").eq("face_value") | pl.col("margin_value_kind").eq("face_value"))
               & ~_positive("tax_fixed_value_twd"))
            | ~pl.col("settlement_method").is_in(["cash_settlement", "physical_delivery"])).height:
        raise ValueError("unsupported or invalid dated product specification")
    specs = specs.sort("product", "effective_date").with_columns(
        pl.col("effective_date").shift(-1).over("product").alias("_next"))
    if specs.filter((pl.col("valid_until_exclusive") <= pl.col("effective_date"))
            | (pl.col("_next").is_not_null() & (pl.col("valid_until_exclusive").is_null()
              | (pl.col("valid_until_exclusive") > pl.col("_next"))))).height:
        raise ValueError("overlapping product specification intervals")
    result = days.select("date", "product").unique().sort("date").join_asof(
        specs.drop("_next").sort("effective_date"), left_on="date", right_on="effective_date",
        by="product", strategy="backward", check_sortedness=False)
    valid = (pl.col("effective_date").is_not_null()
        & (pl.col("valid_until_exclusive").is_null() | (pl.col("date") < pl.col("valid_until_exclusive"))))
    public = _utc(pl.col("known_at")) <= _utc(_clock("date", "opening_time"))
    valid = (valid & public).fill_null(False)
    # Ended and unannounced specifications never supply numerical fallback values.
    return result.select("date", "product", valid.alias("specification_bound"),
        *[pl.when(valid).then(pl.col(c)).otherwise(None).alias("spec_" + c)
          for c in [*SPEC_FIELDS, *SPEC_EXTENSIONS] if c != "product"])


def position_constraint_columns() -> list[pl.Expr]:
    """Canonical mapping from bound position inputs to the two account axes."""
    return [pl.col("pos_position_unit").alias("position_unit"),
        pl.col("pos_position_limit").alias("position_limit"),
        pl.col("pos_position_root_product").alias("position_group"),
        pl.when(pl.col("pos_independent_contract_limit").is_not_null())
          .then(pl.lit("POSITION_SINGLE:")+pl.col("product"))
          .when(pl.col("pos_monthly_position_limit").is_not_null())
          .then(pl.col("pos_position_root_product")+":"+pl.col("contract"))
          .otherwise(pl.col("pos_position_root_product")).alias("second_position_group"),
        pl.when(pl.col("pos_independent_contract_limit").is_not_null()).then(1.)
          .otherwise(pl.col("pos_position_unit")).alias("second_position_unit"),
        pl.coalesce("pos_independent_contract_limit","pos_monthly_position_limit","pos_position_limit")
          .alias("second_position_limit")]


def position_constraint_errors() -> tuple[pl.Expr, pl.Expr]:
    """Shared dated group/second-axis consistency gates, without valuation."""
    group_fields=["date","pos_position_root_product"]
    conflict=pl.any_horizontal([
        pl.when(pl.col("pos_position_numeric_inputs_resolved")).then(pl.col(c))
          .otherwise(None).drop_nulls().n_unique().over(group_fields)>1
        for c in ("pos_position_limit","pos_unit")])
    conflict=conflict | (pl.when(pl.col("pos_position_numeric_inputs_resolved"))
        .then(pl.col("second_position_limit")).otherwise(None).drop_nulls().n_unique()
        .over(["date","second_position_group"])>1)
    extra=pl.col("pos_independent_contract_limit").is_not_null()
    unsupported=extra & (~_positive("pos_independent_contract_limit")
        | pl.col("pos_monthly_position_limit").is_not_null())
    return conflict,unsupported


def bind_required_corporate_events(f: pl.DataFrame, corporate_terms: pl.DataFrame,
        corporate_events: pl.DataFrame | None) -> pl.DataFrame:
    """Bind required boundaries to the source-proved physical generation.

    The ordinary dated binder supplies ``corp_terms_binding_status`` and
    ``event_effective_date``. This helper changes only the missing-event mask.
    """
    if corporate_events is not None:
        required = {'product', 'contract_months', 'effective_date'}
        if required - set(corporate_events.columns):
            raise ValueError('corporate event requirements lack physical month/date scope')
        expected = (corporate_events.select('product',
            pl.col('contract_months').alias('contract'),
            pl.col('effective_date').cast(pl.Date).alias('_expected_corporate_date'))
            .explode('contract').drop_nulls().unique().sort('_expected_corporate_date'))
        if 'event_family' in corporate_terms.columns:
            reform=corporate_terms.filter((pl.col('event_family')=='cash_dividend_regime_20110503')
                & (pl.col('effective_date').cast(pl.Date)==date(2011,5,3))).select(
                'product','contract',pl.col('effective_date').cast(pl.Date).alias('_expected_corporate_date'))
            expected=pl.concat([expected,reform]).unique().sort('_expected_corporate_date')
        f = f.sort('date').join_asof(expected, left_on='date', right_on='_expected_corporate_date',
            by=['product', 'contract'], strategy='backward', check_sortedness=False)
    else:
        f = f.with_columns(pl.lit(None, dtype=pl.Date).alias('_expected_corporate_date'))
    expected_active = (pl.col('_expected_corporate_date') <= pl.col('date')).fill_null(False)
    if (corporate_events is not None and 'from_product' in corporate_events.columns
            and {'corporate_generation','first_observed_date'} <= set(f.columns)):
        outgoing=(corporate_events.filter(pl.col('from_product').is_not_null()
            & (pl.col('from_product')!=pl.col('product'))).select(
                pl.col('from_product').alias('product'),pl.col('contract_months').alias('contract'),
                pl.col('effective_date').cast(pl.Date).alias('_outgoing_corporate_date'))
            .explode('contract').drop_nulls().unique().sort('_outgoing_corporate_date'))
        f=f.sort('date').join_asof(outgoing,left_on='date',right_on='_outgoing_corporate_date',
            by=['product','contract'],strategy='backward',check_sortedness=False)
        reissued=((pl.col('corporate_generation')>0)
            & (pl.col('first_observed_date')>=pl.col('_outgoing_corporate_date'))
            & (pl.col('date')>=pl.col('first_observed_date'))
            & (pl.col('_expected_corporate_date')<pl.col('_outgoing_corporate_date'))).fill_null(False)
        expected_active=expected_active & ~reissued
    return f.with_columns((expected_active & (
        (pl.col('corp_terms_binding_status') != 'bound_prior_publication')
        | (pl.col('event_effective_date').cast(pl.Date) != pl.col('_expected_corporate_date')))
        .fill_null(True)).alias('_unresolved_corporate_event'))


def rebind_corporate_requirement_flags(frame: pl.DataFrame, flags: pl.DataFrame,
        corporate_terms: pl.DataFrame, corporate_events: pl.DataFrame) -> pl.DataFrame:
    """Recheck the boundary mask without recomputing unchanged financial values.

    The preparation owner separately verifies the exact original checkpoint,
    source/code delta and arithmetic identity before reusing this result.
    """
    if frame.select(KEYS).is_duplicated().any() or flags.select(KEYS).is_duplicated().any():
        raise ValueError('corporate recheck requires unique original physical account days')
    query=frame.select(*KEYS,'product','contract',*[c for c in
        ('corporate_generation','first_observed_date') if c in frame.columns])
    if (query.height!=flags.height or query.select(KEYS).join(flags.select(KEYS),on=KEYS,how='anti').height):
        raise ValueError('corporate recheck must retain the complete original account axis')
    bound=bind_dated_corporate_terms(query.select(QUOTE_KEYS),corporate_terms)
    query=query.join(bound.select(*QUOTE_KEYS,'corporate_term_id',
        pl.col('terms_binding_status').alias('corp_terms_binding_status')),
        on=QUOTE_KEYS,how='left',validate='1:1').join(
            corporate_terms.with_row_index('corporate_term_id').select('corporate_term_id',
                pl.col('effective_date').alias('event_effective_date')),
            on='corporate_term_id',how='left',validate='m:1')
    rebound=bind_required_corporate_events(query,corporate_terms,corporate_events).select(*KEYS,
        pl.col('_unresolved_corporate_event').alias('missing_corporate_event_terms'))
    names=flags.columns
    result=flags.drop('missing_corporate_event_terms').join(rebound,on=KEYS,how='left',
        validate='1:1',maintain_order='left')
    reasons=[c for c,t in result.schema.items() if t==pl.Boolean and c not in ('has_blocker','is_warmup')]
    return result.with_columns(pl.any_horizontal(pl.col(c).fill_null(True) for c in reasons)
        .alias('has_blocker')).select(names)


def resolve_margin_at_session_clock(frame: pl.DataFrame, prefix: str, clock: str) -> pl.DataFrame:
    """Bind a same-day interval only once its knowledge and legal phase have arrived."""
    effect = (pl.col(prefix + "rule_effective_date") + "T"
        + pl.when(pl.col(prefix + "rule_effective_phase") == 0).then(pl.col("opening_time"))
          .otherwise(pl.col("spec_settlement_time")) + "+08:00")
    resolved = ((pl.col(prefix + "binding_status") == "same_day_clock_review")
        & (_utc(pl.col(prefix + "rule_known_at")) <= _utc(_clock("date", clock)))
        & (_utc(effect) <= _utc(_clock("date", clock)))).fill_null(False)
    return frame.with_columns(
        *[pl.when(resolved).then(pl.col(prefix + "rule_" + c)).otherwise(pl.col(prefix + c)).alias(prefix + c)
          for c in ("initial", "maintenance", "margin_kind", "known_at")],
        pl.when(resolved).then(pl.lit("bound_same_day_clock"))
            .otherwise(pl.col(prefix + "binding_status")).alias(prefix + "binding_status"))


def compile_execution_terms(frame: pl.DataFrame, margins: pl.DataFrame,
        positions: pl.DataFrame, corporate_terms: pl.DataFrame,
        margin_intervals: pl.DataFrame, specifications: pl.DataFrame,
        terminal_values: pl.DataFrame, *,
        position_research_policy: dict | None = None,
        corporate_events: pl.DataFrame | None = None,
        initial_references: pl.DataFrame | None = None) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Vectorized all-product compiler; return rules and explicit row blockers.

    Specification intervals establish historical units, clocks and price/tax
    policy.  Existing preparation binders supply margin/position/corporate
    facts.  Their candidate flags are not treated as admission receipts.
    """
    if frame.select(KEYS).is_duplicated().any():
        raise ValueError("duplicate physical account day")
    cash_rows = frame.filter(pl.col('cash_settlement').fill_null(False))
    if cash_rows.height and ('asset_class' not in frame.columns
            or cash_rows['asset_class'].null_count()):
        raise ValueError('cash settlement requires the sourced product asset class')
    if ('settlement_currency' in frame.columns
            and frame.filter(pl.col('settlement_currency').is_null()
                | (pl.col('settlement_currency') != 'TWD')).height):
        raise ValueError('the execution terms compiler requires TWD settlement')
    frame = frame.drop("contract_multiplier", strict=False)
    # Provenance is validated once on the small source tables and retained in
    # their SHA-bound manifests. Expanding lists of source hashes into every
    # contract-day costs GBs without contributing to the arithmetic.
    specs = bind_product_specifications(frame, specifications).drop(
        "spec_source_content_sha256s", "spec_valid_until_exclusive")
    f = frame.join(specs, on=["date", "product"], how="left", validate="m:1")
    final_day_posting = (pl.col("cash_settlement")
        & (pl.col("spec_final_cash_accounting_policy") == FINAL_CASH_ACCOUNTING_CONTRACT)).fill_null(False)
    physical_final = ((pl.col("date") == pl.col("official_expiry"))
        & (pl.col("spec_settlement_method") == "physical_delivery")).fill_null(False)
    has_final_day_posting = f.select(final_day_posting.any()).item()
    if has_final_day_posting:
        if "reported_date_role" not in f.columns:
            raise ValueError("final-day cash accounting requires the reported official date role")
        if f.filter(final_day_posting & ((pl.col("reported_date_role") != "final_settlement_day")
                | pl.col("reported_date_role").is_null()
                | (pl.col("date") != pl.col("official_expiry")))).height:
            raise ValueError("cash posting cutoff cannot relabel a last trading day as the final day")
        f = f.with_columns(
            pl.when(final_day_posting).then(pl.lit(FINAL_CASH_ACCOUNTING_CONTRACT))
                .otherwise(None).alias("final_cash_accounting_policy"),
            pl.when(final_day_posting).then(pl.col("reported_date_role"))
                .otherwise(None).alias("final_cash_reported_date_role"))
    for source, keys in ((margins, ["date", "product"]), (positions, QUOTE_KEYS), (terminal_values, QUOTE_KEYS)):
        if source.select(keys).is_duplicated().any():
            raise ValueError("duplicate execution-term input")
    positions=positions.with_columns(*[pl.lit(None,dtype=t).alias(c)
        for c,t in POSITION_INPUT_EXTENSIONS.items() if c not in positions.columns])
    f = f.join(positions.select(*QUOTE_KEYS,
        *[pl.col(c).alias("pos_" + c) for c in [*POSITION_INPUT_FIELDS,*POSITION_INPUT_EXTENSIONS]]),
        on=QUOTE_KEYS, how="left", validate="1:1")
    f = f.join(margins.select("date", "product", *MARGIN_INPUT_FIELDS),
        on=["date", "product"], how="left", validate="m:1")
    levels = margin_intervals.with_row_index("_interval")
    for prefix in ("opening_", "settlement_"):
        f = f.join(levels.select(pl.col("_interval").alias(prefix + "margin_interval_id"),
            *[pl.col(c).alias(prefix + "rule_" + c) for c in
              ("effective_date", "effective_phase", "known_at",
               "margin_kind", "initial", "maintenance")]),
            on=prefix + "margin_interval_id", how="left", validate="m:1")
    terms = bind_dated_corporate_terms(f.select(QUOTE_KEYS), corporate_terms)
    term_fields = [c for c in terms.columns if c not in QUOTE_KEYS + ["source_content_sha256s"]]
    f = f.join(terms.select(*QUOTE_KEYS, *[pl.col(c).alias("corp_" + c) for c in term_fields]),
               on=QUOTE_KEYS, how="left", validate="1:1")
    events = corporate_terms.with_row_index("corp_corporate_term_id")
    extras = ["from_product", "effective_date", "effective_at", "equity_cash_credit_twd",
              "has_equity_credit_fields", "carry_quantity_numerator", "carry_quantity_denominator"]
    f = f.join(events.select("corp_corporate_term_id", *[pl.col(c).alias("event_" + c) for c in extras]),
               on="corp_corporate_term_id", how="left", validate="m:1")
    # Candidate events establish a required financial boundary even when their
    # amounts could not be resolved into a term interval. A standard code is
    # not permission to ignore that boundary and credit zero cash. A narrow
    # key/date projection avoids copying source text into the account tape.
    f=bind_required_corporate_events(f,corporate_terms,corporate_events)
    f = f.join(terminal_values.select(*QUOTE_KEYS, "terminal_value_input_twd"),
               on=QUOTE_KEYS, how="left", validate="1:1")
    corporate = pl.col("corp_terms_binding_status").eq("bound_prior_publication").fill_null(False)
    adjusted = pl.col("product").str.contains(r"\d$")
    # Standard codes can also undergo cash credits or same-code quantity splits.
    f = f.with_columns(
        pl.when(corporate).then(pl.col("corp_contract_multiplier"))
          .when(~adjusted).then(pl.col("spec_contract_multiplier")).alias("contract_multiplier"),
        # Subscription rights enter the final deliverable, never the daily
        # futures value, even after their cash amount has become fixed. The
        # quoted futures price already prices that future entitlement.
        pl.when(corporate).then(pl.col("corp_deliverable_cash_twd"))
          .when(~adjusted).then(0.).alias("_deliverable_cash"),
        pl.col("spec_opening_time").alias("opening_time"),
        pl.when(final_day_posting).then(pl.col("spec_final_cash_accounting_time"))
          .when(pl.col("cash_settlement") | physical_final).then(pl.col("spec_expiry_time"))
          .otherwise(pl.col("spec_settlement_time")).alias("settlement_time"),
        (corporate & (pl.col("event_effective_date").cast(pl.Date) <= pl.col("date"))
          & (pl.col("event_effective_date").cast(pl.Date) > pl.col("previous_market_date")))
          .fill_null(False).alias("_corporate_event_today"),
        ((pl.col("spec_carry_split_numerator") != pl.col("spec_carry_split_denominator"))
          & (pl.col("spec_effective_date") <= pl.col("date"))
          & (pl.col("spec_effective_date") > pl.col("previous_market_date"))
          & pl.col("previous_symbol_date").is_not_null()).fill_null(False).alias("_split_today"),
    )
    # The same published capacity can be represented in root contracts and
    # adjusted shares. Compare physical capacities, never raw unlike units.
    # This converts an exactly equivalent obligation; it does not choose a
    # smaller cap or apply a missing historical grade.
    share=(pl.col("pos_unit").is_in(["shares","beneficial_units"])
        & pl.col("pos_position_numeric_inputs_resolved")).fill_null(False)
    axes=["date","pos_position_root_product"]
    f=f.with_columns(
        pl.when(share).then(pl.col("pos_position_limit")).otherwise(None).max().over(axes).alias("_share_cap"),
        pl.when(share).then(pl.col("pos_unit")).otherwise(None).max().over(axes).alias("_share_measure"))
    factor=pl.col("contract_multiplier")/pl.col("pos_position_unit")
    equivalent=((pl.col("pos_unit")=="contracts") & pl.col("pos_position_numeric_inputs_resolved")
        & _positive("pos_position_unit") & _positive("contract_multiplier")
        & ((pl.col("pos_position_limit")*factor)==pl.col("_share_cap"))).fill_null(False)
    f=f.with_columns(
        pl.when(equivalent).then(pl.col("contract_multiplier")).otherwise(pl.col("pos_position_unit"))
          .alias("pos_position_unit"),
        pl.when(equivalent).then(pl.col("_share_cap")).otherwise(pl.col("pos_position_limit"))
          .alias("pos_position_limit"),
        pl.when(equivalent).then(pl.col("pos_monthly_position_limit")*factor)
          .otherwise(pl.col("pos_monthly_position_limit")).alias("pos_monthly_position_limit"),
        pl.when(equivalent).then(pl.col("_share_measure")).otherwise(pl.col("pos_unit")).alias("pos_unit"))
    if f.filter(pl.col("_corporate_event_today") & pl.col("_split_today")).height:
        raise ValueError("overlapping corporate and product-wide quantity transitions")
    f = f.with_columns((pl.col("_corporate_event_today") | pl.col("_split_today")).alias("_event_today"))
    # The numeric day's closing snapshot belongs to the regular margin phase.
    # Cash expiry or a required pre-delivery close can occur earlier. Its clock
    # does not move the later
    # legal margin boundary forward: before regular close, the admitted opening
    # phase remains in force under this two-phase source contract. Keep that
    # interval identity and its knowledge clock, including any unresolved gap.
    early_terminal = ((pl.col("cash_settlement") | physical_final) & pl.col("specification_bound")
        & pl.col("spec_settlement_method").is_in(["cash_settlement", "physical_delivery"])
        & (pl.col("date") == pl.col("official_expiry"))
        & (pl.col("settlement_time") < pl.col("spec_settlement_time"))).fill_null(False)
    opening_margin_fields = [c for c in MARGIN_INPUT_FIELDS if c.startswith("opening_")]
    opening_margin_fields += [c for c in f.columns if c.startswith("opening_rule_")]
    f = f.with_columns(*[
        pl.when(early_terminal).then(pl.col(c))
          .otherwise(pl.col(c.replace("opening_", "settlement_", 1)))
          .alias(c.replace("opening_", "settlement_", 1)) for c in opening_margin_fields])
    # The numeric binder deliberately leaves same-day announcements undecided.
    # Now that the actual product clock is known, resolve only that case; an
    # ended interval or a later announcement cannot revive an earlier level.
    for prefix, clock in (("opening_", "opening_time"), ("settlement_", "settlement_time")):
        f = resolve_margin_at_session_clock(f, prefix, clock)
    f = f.with_columns(
        pl.when(pl.col("_corporate_event_today")).then(pl.col("event_from_product"))
          .otherwise(pl.col("product")).alias("_origin_product"),
        pl.when(pl.col("_corporate_event_today")).then(pl.col("event_equity_cash_credit_twd").fill_null(0.))
          .otherwise(0.).alias("carry_cash_twd"),
        pl.when(pl.col("_split_today")).then(pl.col("spec_carry_split_numerator"))
          .when(pl.col("_corporate_event_today")).then(pl.col("event_carry_quantity_numerator").fill_null(1))
          .otherwise(1).alias("carry_quantity_numerator"),
        pl.when(pl.col("_split_today")).then(pl.col("spec_carry_split_denominator"))
          .when(pl.col("_corporate_event_today")).then(pl.col("event_carry_quantity_denominator").fill_null(1))
          .otherwise(1).alias("carry_quantity_denominator"),
        (pl.col("settlement") * pl.col("contract_multiplier") + pl.col("_deliverable_cash"))
          .alias("settlement_contract_value_twd"),
    )
    prior = f.select(pl.col("date").alias("previous_market_date"),
        pl.col("product").alias("_origin_product"), "contract",
        pl.col("physical_contract").alias("_origin_identity"),
        pl.col("settlement_contract_value_twd").alias("_prior_value"),
        pl.col("settlement").alias("_prior_quote"),
        pl.col("contract_multiplier").alias("_prior_multiplier"),
        pl.col("_deliverable_cash").alias("_prior_cash"),
        pl.col("opening_time").alias("_prior_opening_time"))
    f = f.join(prior, on=["previous_market_date", "_origin_product", "contract"], how="left", validate="m:1")
    same_generation = pl.col("_origin_identity").eq(pl.col("physical_contract"))
    valid_origin = (pl.col("_corporate_event_today") | same_generation).fill_null(False)
    f = f.with_columns(
        pl.when(valid_origin).then(pl.col("_origin_identity")).alias("_source_identity"),
        pl.when(valid_origin).then((pl.col("_prior_value") - pl.col("carry_cash_twd"))
            * pl.col("carry_quantity_denominator") / pl.col("carry_quantity_numerator"))
          .alias("known_margin_contract_value_twd"),
    )
    native_initial = pl.lit(False)
    if initial_references is not None:
        from stockagent.data.tw_futures_initial_reference import bind_initial_references
        f = bind_initial_references(f, initial_references)
        native_initial = pl.col('initial_reference_applied')
    if cash_rows.height:
        # TAIFEX requires the expiry value of each TWD index contract to be
        # truncated to whole dollars.  Apply decimal arithmetic to the small
        # expiry subset, before it reaches the shared integer-contract ledger.
        index_values = index_futures_cash_terminal_values(
            f.filter(pl.col('cash_settlement')), price='settlement', multiplier='contract_multiplier')
        f = f.join(index_values, on=KEYS, how='left', validate='1:1')
        index_cash = (pl.col('cash_settlement') & (pl.col('asset_class') == 'index_future')).fill_null(False)
        index_value = pl.when((~corporate & (pl.col('_deliverable_cash') == 0)).fill_null(False)) \
            .then(pl.col('_index_terminal_value_twd'))
    else:
        f = f.with_columns(pl.lit(None, dtype=pl.Float64).alias('_index_terminal_value_twd'))
        index_cash = pl.lit(False)
        index_value = pl.col('_index_terminal_value_twd')
    f = f.with_columns(
        ((pl.col("known_margin_contract_value_twd") - pl.col("_deliverable_cash"))
         / pl.col("contract_multiplier")).alias("_reference_quote"),
        (pl.col("_source_identity").is_null() & pl.col("previous_symbol_date").is_null()
         & ~pl.col("_event_today") & ~native_initial).alias("is_warmup"),
        pl.when(pl.col("executable")).then(pl.col("open") * pl.col("contract_multiplier") + pl.col("_deliverable_cash"))
          .otherwise(pl.col("known_margin_contract_value_twd")).alias("opening_contract_value_twd"),
        pl.when(index_cash).then(index_value)
          .when(pl.col("cash_settlement")).then(pl.when(adjusted).then(pl.col("terminal_value_input_twd"))
            .otherwise(pl.col("settlement_contract_value_twd")))
          .otherwise(pl.when(pl.col("executable")).then(pl.col("close") * pl.col("contract_multiplier")
            + pl.col("_deliverable_cash")).otherwise(pl.col("settlement_contract_value_twd")))
          .alias("terminal_contract_value_twd"),
        pl.when(pl.col("cash_settlement")).then(pl.lit("cash_settlement"))
          .when((pl.col("date") == pl.col("official_expiry"))
                & (pl.col("spec_settlement_method") == "physical_delivery"))
          .then(pl.lit("market_close_required")).otherwise(pl.lit("mark_only")).alias("terminal_event"),
    )
    for phase, value in (("opening", "opening_contract_value_twd"),
                          ("settlement", "settlement_contract_value_twd"),
                          ("known", "known_margin_contract_value_twd"),
                          ("terminal", "terminal_contract_value_twd")):
        quoted = pl.col(value) - pl.col("_deliverable_cash")
        if phase == "terminal":
            # A cash-settlement deliverable can include subscription rights.
            # A quoted-value tax/margin policy must still use the quote, not
            # that full deliverable less only its other cash component.
            quoted = (pl.when(pl.col("cash_settlement")).then(pl.col("settlement"))
                .when(pl.col("executable")).then(pl.col("close"))
                .otherwise(pl.col("settlement"))) * pl.col("contract_multiplier")
        for kind in (("margin",) if phase == "settlement" else ("margin", "tax")):
            f = f.with_columns(pl.when(pl.col("spec_" + kind + "_value_kind") == "face_value")
                .then(pl.col("spec_tax_fixed_value_twd"))
                .when(pl.col("spec_" + kind + "_value_kind") == "full_value").then(pl.col(value))
                .otherwise(quoted)
                .alias(phase + "_" + kind + "_value_twd"))
    # Compute rates once per tax-class/day rather than a Python callback for each
    # contract or duplicating the canonical dated tax schedule.
    tax_days = f.select("date", "spec_tax_class").unique().filter(pl.col("spec_tax_class").is_not_null())
    rates = []
    for day, kind in tax_days.iter_rows():
        try:
            rates.append(futures_transaction_tax_rate(day, tax_class=kind))
        except ValueError:
            rates.append(None)
    tax_days = tax_days.with_columns(pl.Series("_tax_rate", rates, dtype=pl.Float64))
    f = f.join(tax_days, on=["date", "spec_tax_class"], how="left", validate="m:1").with_columns(
        *[(pl.col(p + "_tax_value_twd") * pl.col("_tax_rate") + .5).floor().alias(p + "_tax_twd")
          for p in ("opening", "terminal", "known")],
        pl.col("opening_margin_kind").alias("margin_kind"),
        pl.col("opening_initial").alias("initial"), pl.col("opening_maintenance").alias("maintenance"),
        *position_constraint_columns(),
        *[pl.col("spec_" + c).alias(c) for c in ("position_grandfather_existing", "second_position_grandfather_existing")],
    )
    if position_research_policy is not None:
        from stockagent.data.tw_futures_position_research import apply_research_position_capacity
        conflict, unsupported = position_constraint_errors()
        pos_effective = _utc(pl.col("pos_effective_date") + "T"
            + pl.when(pl.col("pos_effective_phase") == 0).then(pl.col("opening_time"))
              .otherwise(pl.col("settlement_time")) + "+08:00")
        cutoff = _utc(_clock("date", "opening_time"))
        failed = (~pl.col("pos_position_numeric_inputs_resolved") | conflict | unsupported
            | ~_positive("pos_position_unit") | ~_positive("pos_position_limit")
            | pl.col("pos_position_root_product").is_null()
            | (_utc(pl.col("pos_known_at")) > cutoff)
            | _utc(pl.col("pos_known_at")).is_null() | pos_effective.is_null()
            | (pos_effective > cutoff)).fill_null(True)
        f = apply_research_position_capacity(f, position_research_policy, failed)
        f = f.with_columns(*position_constraint_columns())
    for prefix, clock in (("opening_", "opening_time"), ("settlement_", "settlement_time")):
        f = f.with_columns((pl.col(prefix + "rule_effective_date") + "T"
            + pl.when(pl.col(prefix + "rule_effective_phase") == 0).then(pl.col("opening_time"))
              .otherwise(pl.col("spec_settlement_time")) + "+08:00").alias(prefix + "effective_at"))
    f = f.with_columns(
        pl.max_horizontal(*[_utc(pl.col(c)) for c in
            ("opening_known_at", "pos_known_at", "spec_known_at", "corp_known_at")],
            *([_utc(pl.col('initial_reference_market_asof'))] if initial_references is not None else []))
            .dt.to_string("%Y-%m-%dT%H:%M:%S%:z").alias("known_at"),
        pl.max_horizontal(_utc(pl.col("opening_effective_at")),
            _utc(pl.col("pos_effective_date") + "T" + pl.when(pl.col("pos_effective_phase")==0)
                 .then(pl.col("opening_time")).otherwise(pl.col("settlement_time")) + "+08:00"),
            _utc(pl.col("spec_effective_date").cast(pl.String) + "T" + pl.col("opening_time") + "+08:00"))
            .dt.to_string("%Y-%m-%dT%H:%M:%S%:z").alias("effective_at"),
    )
    # Price buckets at the LIMIT itself determine the last permitted tick.
    # Using the reference price's bucket is wrong at a bucket crossing.
    for output, ratio, rounding in (("upper_limit", "spec_limit_up_ratio", np.floor),
                                    ("lower_limit", "spec_limit_down_ratio", np.ceil)):
        point_field = "spec_limit_up_points" if output == "upper_limit" else "spec_limit_down_points"
        sign = 1 if output == "upper_limit" else -1
        values = f.select(pl.when(pl.col("spec_limit_kind") == "points")
            .then(pl.col("_reference_quote") + sign * pl.col(point_field))
            .otherwise(pl.col("_reference_quote") * pl.col(ratio))).to_series().to_numpy()
        ticks = f["spec_tick_size"].to_numpy().copy()
        for kind in ("stock_future", "etf_future"):
            mask = (f["spec_tick_kind"] == kind).fill_null(False).to_numpy()
            if mask.any():
                ticks[mask] = tick_size_numpy(values[mask], f["date"].to_numpy()[mask], security_types=kind)
        with np.errstate(invalid="ignore", divide="ignore"):
            result = rounding(values / ticks + (1e-8 if output == "upper_limit" else -1e-8)) * ticks
        f = f.with_columns(pl.Series(output, result).fill_nan(None))
    from stockagent.data.tw_futures_price_limits import (
        compile_staged_price_limit_fields, STAGED_LIMIT_FIELDS)
    staged_fields = compile_staged_price_limit_fields(f)
    staged_prices = not staged_fields.is_empty()
    if staged_prices:
        f = f.join(staged_fields, on=KEYS, how='left', validate='1:1')
    for name in ("initial", "maintenance"):
        f = f.with_columns((pl.when(pl.col("settlement_margin_kind") == "notional_rate")
            .then(pl.col("settlement_" + name) * pl.col("settlement_margin_value_twd"))
            .otherwise(pl.col("settlement_" + name)) + .5).floor().alias("_end_" + name))
    prior_account = f.select(pl.col("date").alias("previous_market_date"),
        pl.col("physical_contract").alias("_source_identity"),
        pl.col("is_warmup").alias("_source_warmup"),
        pl.col("_end_initial").alias("carry_previous_initial_twd"),
        pl.col("_end_maintenance").alias("carry_previous_maintenance_twd"))
    f = f.join(prior_account, on=["previous_market_date", "_source_identity"], how="left", validate="m:1")
    incoming = pl.col("_source_identity").is_not_null() & ~pl.col("_source_warmup").fill_null(True)
    f = f.with_columns(
        pl.when(incoming).then(pl.col("_source_identity")).otherwise(pl.lit("")).alias("carry_from_physical_contract"),
        pl.when(incoming).then(pl.col("previous_market_date")).alias("carry_from_date"),
        pl.when(native_initial).then(None).otherwise(pl.col("_prior_value")).alias("carry_previous_value_twd"),
        pl.when(pl.col("_split_today")).then(pl.col("spec_known_at"))
          .when(pl.col("_corporate_event_today")).then(pl.col("corp_known_at"))
          .otherwise(pl.col("previous_market_date").cast(pl.String) + "T23:59:59+08:00").alias("carry_known_at"),
        _clock("date", "opening_time").alias("carry_effective_at"),
        pl.when(incoming).then(pl.col("carry_cash_twd")).otherwise(0.).alias("carry_cash_twd"),
        pl.when(incoming).then(pl.col("carry_quantity_numerator")).otherwise(1).alias("carry_quantity_numerator"),
        pl.when(incoming).then(pl.col("carry_quantity_denominator")).otherwise(1).alias("carry_quantity_denominator"),
    )
    f=f.with_columns((~pl.col("is_warmup")&pl.col("_source_identity").is_null() & ~native_initial)
        .alias("inventory_origin_unresolved"))
    reachability=inventory_entry_reachability(f,f.filter(~pl.col("is_warmup")))
    f=f.join(reachability,on=KEYS,how="left",validate="1:1")
    owners = f.filter((pl.col("carry_from_physical_contract") != "") & ~pl.col("is_warmup")).group_by(
        "carry_from_date", "carry_from_physical_contract").agg(
            pl.len().alias("_next_owners"), pl.col("date").min().alias("_next_owner_date"))
    f = f.join(owners, left_on=KEYS, right_on=["carry_from_date", "carry_from_physical_contract"],
               how="left", validate="1:1")
    needs_owner = (~pl.col("is_warmup") & pl.col("inventory_entry_reachable").fill_null(True)
                   & (pl.col("terminal_event") == "mark_only")
                   & pl.col("next_market_date").is_not_null())
    admitted_margin = ["bound_prior_publication", "bound_same_security_rate", "bound_same_day_clock"]
    group_conflict,unsupported_extra=position_constraint_errors()
    reasons = {
        "missing_product_specification": ~pl.col("specification_bound"),
        "missing_opening_margin": ~pl.col("opening_binding_status").is_in(admitted_margin),
        "missing_settlement_margin": ~pl.col("settlement_binding_status").is_in(admitted_margin),
        "intraday_margin_kind_change": (pl.col("opening_margin_kind") != pl.col("settlement_margin_kind")).fill_null(False),
        "missing_position_limit": ~pl.col("pos_position_numeric_inputs_resolved") | group_conflict | unsupported_extra,
        "missing_contract_units": ~_positive("contract_multiplier"),
        "missing_adjusted_terms": adjusted & ~corporate,
        "missing_corporate_event_terms": pl.col('_unresolved_corporate_event'),
        "unvalued_subscription_rights": (pl.col("cash_settlement")
            & pl.col("corp_subscription_rights_at_final_settlement").fill_null(False)
            & ~_positive("terminal_value_input_twd")),
        "missing_terminal_value": ~_positive("terminal_contract_value_twd"),
        "missing_settlement_value": ~_positive("settlement_contract_value_twd"),
        "missing_carry_origin": pl.col("_event_today") & pl.col("_source_identity").is_null(),
        "missing_prior_valuation": ~pl.col("is_warmup") & ~_positive("known_margin_contract_value_twd"),
        "missing_opening_value": ~pl.col("is_warmup") & ~_positive("opening_contract_value_twd"),
        "missing_corporate_cash": pl.col("_event_today") & pl.col("event_has_equity_credit_fields").fill_null(False)
                                  & pl.col("event_equity_cash_credit_twd").is_null(),
        "unexplained_multiplier_change": (same_generation & ~pl.col("_event_today")
            & (pl.col("contract_multiplier") != pl.col("_prior_multiplier"))).fill_null(False),
        "inconsistent_product_split": pl.col("_split_today") & (
            ((pl.col("_prior_multiplier") * pl.col("carry_quantity_denominator")
              - pl.col("contract_multiplier") * pl.col("carry_quantity_numerator")).abs() > 1e-8)
            | ~same_generation).fill_null(True),
        "unknown_tax_schedule": pl.col("_tax_rate").is_null(),
        "missing_price_limits": (
            pl.when(pl.col('spec_limit_kind') == 'staged_ratio')
              .then(~_positive('price_limit_inner_upper') | ~_positive('price_limit_inner_lower'))
              .otherwise(~_positive('upper_limit') | ~_positive('lower_limit'))
            if staged_prices else ~_positive('upper_limit') | ~_positive('lower_limit')),
        "opening_rule_clock": (_utc(pl.col("known_at")) > _utc(_clock("date", "opening_time")))
            | (_utc(pl.col("effective_at")) > _utc(_clock("date", "opening_time"))),
        "settlement_rule_clock": (_utc(pl.col("settlement_known_at")) > _utc(_clock("date", "settlement_time")))
            | (_utc(pl.col("settlement_effective_at")) > _utc(_clock("date", "settlement_time"))),
        "missing_position_clock": _utc(pl.col("pos_known_at")).is_null() | pl.col("pos_effective_date").is_null(),
        "lost_inventory_continuation": (needs_owner & ((pl.col("_next_owners").fill_null(0) != 1)
            | (pl.col("_next_owner_date") != pl.col("next_market_date")).fill_null(True))),
        "duplicated_inventory_origin": (pl.col("_next_owners") > 1).fill_null(False),
        "terminal_inventory_carried": ((pl.col("terminal_event") != "mark_only")
            & pl.col("_next_owners").is_not_null()),
    }
    blockers = f.select(*QUOTE_KEYS, "physical_contract", "is_warmup",
        *[expr.fill_null(True).alias(name) for name, expr in reasons.items()]).with_columns(
        pl.any_horizontal(pl.col(c) for c in reasons).alias("has_blocker"))
    columns = [*KEYS, "product", "contract", "contract_multiplier", "margin_kind", "initial", "maintenance",
        "settlement_initial", "settlement_maintenance", "known_at", "effective_at", "settlement_known_at",
        "settlement_effective_at", "opening_time", "settlement_time", "upper_limit", "lower_limit",
        "position_group", "position_unit", "position_limit", "second_position_group", "second_position_unit",
        "second_position_limit", "position_grandfather_existing", "second_position_grandfather_existing",
        "opening_contract_value_twd", "settlement_contract_value_twd", "terminal_contract_value_twd",
        "known_margin_contract_value_twd", "opening_margin_value_twd", "settlement_margin_value_twd",
        "known_margin_value_twd", "opening_tax_twd", "terminal_tax_twd", "known_tax_twd", "terminal_event",
        "carry_from_date", "carry_from_physical_contract", "carry_quantity_numerator", "carry_quantity_denominator",
        "carry_cash_twd", "carry_known_at", "carry_effective_at", "carry_previous_value_twd",
        "carry_previous_initial_twd", "carry_previous_maintenance_twd"]
    columns.extend(["inventory_origin_unresolved","inventory_entry_reachable"])
    if has_final_day_posting:
        columns.extend(["final_cash_accounting_policy", "final_cash_reported_date_role"])
    if staged_prices:
        columns.extend(c for c in staged_fields.columns if c not in KEYS)
    if initial_references is not None:
        from stockagent.data.tw_futures_initial_reference import DISCLOSURE_COLUMNS
        columns.extend(DISCLOSURE_COLUMNS)
    if position_research_policy is not None:
        from stockagent.data.tw_futures_position_research import POSITION_RESEARCH_COLUMNS
        columns.extend(POSITION_RESEARCH_COLUMNS)
    return f.filter(~pl.col("is_warmup")).select(columns).sort(KEYS), blockers.sort(KEYS)
