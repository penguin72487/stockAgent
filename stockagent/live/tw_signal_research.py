"""Bounded, read-only stock drilldown and Taiwan market research projections.

Model evidence, official observations and research-panel values are separate
contracts. No web request runs a model, calls a provider, or writes a ledger.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from datetime import date, datetime, time, timedelta
from functools import lru_cache
import math
from pathlib import Path
import re
from urllib.parse import parse_qs, urlsplit

from stockagent.live.market_config import load_market_configs, resolved_live_output_dir
from stockagent.live.public_daily_quotes import OfficialDailyQuoteSource, read_verified_date_projection
from stockagent.live.public_dashboards import public_paper_signal_key
from stockagent.live.public_quote_display import PROTECTED_OBSERVATIONS_KEY, TAIPEI, public_quote_display_policy
from stockagent.live.signal_artifacts import read_execution_weight_rows, signal_publication_pointer
from stockagent.live.score_attribution_store import (
    CAPTURE_CONTRACT, CONTRACT as SCORE_ATTRIBUTION_CONTRACT, attribution_root,
    read_object as read_attribution_object, reference_commit_path, revision_directory,
)
from stockagent.live.score_attribution_evidence import read_score_attribution
from stockagent.live.tw_day_trade_dashboard import build_dashboard_signal_page, dashboard_session_clock
from stockagent.live.tw_day_trade_daily_references import REFERENCE_HEADS, validate_reference
from stockagent.live.tw_day_trade_service_sync import captured_paper_read_guard
from stockagent.live.tw_day_trade_published_signals import (
    _artifact_path, _object, _signature, build_published_signal_snapshot,
)

STOCK_RESEARCH_CONTRACT = "tw_stock_research_v1"
STOCK_HISTORY_CONTRACT = "tw_stock_official_history_v1"
MARKET_RESEARCH_CONTRACT = "tw_market_research_v1"
PANEL_RESEARCH_CONTRACT = "tw_research_panel_values_v1"
PAIR_CONTRACT = "observed_opening_overlay_weight_delta_v1"
HISTORY_DAYS = 95
_SYMBOL = re.compile(r"[0-9]{4,6}[A-Z]?")
_KEY = re.compile(r"[a-f0-9]{32}")
_DIGEST = re.compile(r"[a-f0-9]{64}")
_MODES = re.compile(r"[A-Za-z0-9_-]{1,100}")
_VIEWS = ("opening", "close", "preopen", "futures_preopen", "ledger")
_OPENING_BASIS = {
    "session_open", "last_real_trade_provisional_source_unknown", "last_real_trade_carried_no_first_print",
    "last_trade_reference_unavailable", "unresolved_source", "counterfactual_official_daily_open_no_intraday_clock",
}
_RULES = {"awaiting_first_trade_print", "opening_price_unavailable", "not_tradable", "buy_blocked", "sell_blocked"}
_MAX_ARTIFACT = 16 * 1024**2
_PHASE_FIELDS = {"opening": None, "close": "completed_reference", "preopen": "preopen_reference",
                 "futures_preopen": "futures_preopen_reference"}
_FX_RESOURCE = "銀行間市場新台幣對美元收盤匯率(日)"


def _query(raw: str, keys: set[str]) -> dict[str, str]:
    if len(raw) > 768:
        raise ValueError("research query too long")
    fields = parse_qs(raw, keep_blank_values=True, max_num_fields=len(keys))
    if set(fields) - keys or any(len(values) != 1 or not values[0] for values in fields.values()):
        raise ValueError("unsupported or repeated research filter")
    return {name: values[0] for name, values in fields.items()}


def _day(value: str) -> str:
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise ValueError("expected a calendar date")
    return date.fromisoformat(value).isoformat()


def _session(query: Mapping, now: datetime, display_session: str | None) -> str | None:
    requested = query.get("date")
    if requested is None:
        return display_session
    day = _day(requested)
    if not "1990-01-01" <= day <= now.astimezone(TAIPEI).date().isoformat():
        raise ValueError("research date is out of scope")
    return day


def normalize_symbol(value) -> str:
    symbol = value.removesuffix(".TW").removesuffix(".TWO") if isinstance(value, str) else ""
    return symbol if _SYMBOL.fullmatch(symbol) else ""


def _stock_query(raw: str, extra: set[str]) -> dict[str, str]:
    query = _query(raw, {"symbol", "date"} | extra)
    symbol = normalize_symbol(query.get("symbol"))
    if not symbol:
        raise ValueError("invalid Taiwan security code")
    query["symbol"] = symbol
    if "date" in query:
        _day(query["date"])
    return query


def stock_research_query(raw: str) -> dict[str, str]:
    query = _stock_query(raw, {"view", "mode", "signal"})
    if query.get("view", "opening") not in _VIEWS:
        raise ValueError("unknown decision view")
    if "mode" in query and not _MODES.fullmatch(query["mode"]):
        raise ValueError("invalid mode")
    if "signal" in query and (not _KEY.fullmatch(query["signal"]) or "mode" not in query or "date" not in query):
        raise ValueError("an exact decision link requires mode, date and correlation key")
    return query


def stock_history_query(raw: str) -> dict[str, str]:
    return _stock_query(raw, set())


def stock_versions_query(raw: str) -> dict[str, str]:
    q = _stock_query(raw, {"mode", "view", "before"})
    if ("date" not in q or not _MODES.fullmatch(q.get("mode", "")) or q.get("view", "opening") not in _PHASE_FIELDS
            or "before" in q and not _KEY.fullmatch(q["before"])):
        raise ValueError("invalid publication version selection")
    return q


def build_stock_versions(*, repo: Path, query: dict, now: datetime):
    from .tw_signal_versions import version_rows
    mode, phase = query["mode"], query.get("view", "opening")
    day = _session(query, now, None)
    cfg = load_market_configs(repo / "services/discord_bot/markets").get(mode)
    if not cfg or not cfg.enabled or not cfg.day_trade_simulation_enabled:
        raise ValueError("unregistered signal mode")
    rows = sorted((r for r in version_rows(attribution_root(repo),mode,day,phase)
                   if (stamp := _clock(r.get("published_at"))) is not None and stamp <= now),
                  key=lambda r: (_clock(r["published_at"]), r["key"]), reverse=True)
    start = 0 if "before" not in query else next((i+1 for i,r in enumerate(rows) if r["key"]==query["before"]),None)
    page = rows[start:start+32] if start is not None else []
    return {"contract":"tw_stock_signal_versions_v1", "symbol":query["symbol"], "session_date":day,
            "mode":mode, "view":phase, "read_only":True, "total":len(rows), "status":
            "selection_changed" if start is None else "observed" if rows else "no_indexed_publication",
            "retention":"latest_only" if phase=="close" else "per_revision",
            "rows":[{k:r[k] for k in ("key","revision","published_at")} for r in page],
            "next":page[-1]["key"] if page and start+len(page)<len(rows) else None}


def stock_official_query(raw: str) -> dict[str, str]:
    q = _stock_query(raw, {"start", "history"})
    _history_selection(q)
    return q


def _history_selection(query):
    if "history" in query and query["history"] != "all":
        raise ValueError("unknown history selection")
    if "start" in query and (_day(query["start"]) > query.get("date", "9999-12-31")):
        raise ValueError("reversed date range")


def stock_attribution_query(raw: str) -> dict[str, str]:
    query = stock_research_query(raw)
    if not query.get("signal"):
        raise ValueError("score attribution requires a selected signal revision")
    return query


def _number(value):
    try:
        return value if type(value) in (int, float) and math.isfinite(value) else None
    except OverflowError:
        return None


def _value(value):
    if isinstance(value, str):
        try:
            value = float(value.replace(",", "").strip())
        except ValueError:
            return None
    return _number(value)


def _clock(value) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.astimezone(TAIPEI) if parsed.utcoffset() is not None else None
    except (AttributeError, TypeError, ValueError):
        return None


def _authorized_disclosure(summary):
    explanation = summary.get("model_explanation")
    policy = summary.get("source_publication_contract")
    return (isinstance(explanation, dict) and explanation.get("feature_proxy_publication_allowed") is True
            and not (isinstance(policy, dict) and policy.get("feature_proxy_publication_allowed") is not True))


@lru_cache(maxsize=48)
def _weights(path: Path, signature: tuple, market: str, identity: str):
    if signature[2] > _MAX_ARTIFACT:
        raise ValueError("oversized signal weights")
    rows = read_execution_weight_rows(path, market=market, signal_id=identity)
    if _signature(path) != signature:
        raise ValueError("decision changed during read")
    return {row["symbol"]: row for row in rows}


@lru_cache(maxsize=40)
def _recorded_open_basis(path: Path, generation: tuple):
    """Older execution heads omit non-price provenance, but their rich
    artifact retained it. Do not open a source quote or read a price column.
    """
    from stockagent.data import parquet_io as pq

    columns = ["symbol", "target_weight", "model_input_price_basis", "model_input_price_source_date"]
    if generation[2] > _MAX_ARTIFACT or not set(columns) <= set(pq.read_schema(path).names):
        return {}
    table = pq.read_table(path, columns=columns)
    if table.num_rows > 20_000 or _signature(path) != generation:
        return {}
    rows = {}
    for row in table.to_pylist():
        if row["symbol"] in rows:
            return {}
        rows[row["symbol"]] = row
    return rows


def _measure_pair(current, previous, weight, before):
    """A measured one-change comparison, not SHAP or additive causality."""
    left, right = (item.get("opening_feature_pair_input") for item in (previous, current))
    if not all(isinstance(item, dict) and item.get("schema_version") == 1
               and type(item.get("column")) is int and item["column"] >= 0
               and all(_DIGEST.fullmatch(str(item.get(name, ""))) for name in ("fixed_inputs", "overlay"))
               for item in (left, right)):
        return None
    if (left["column"] != right["column"] or left["fixed_inputs"] != right["fixed_inputs"]
            or left["overlay"] == right["overlay"] or _number(weight) is None or _number(before) is None):
        return None
    delta = _number(weight - before)
    if delta is None:
        return None
    return {"contract": PAIR_CONTRACT, "feature": "opening_gap", "before_model_weight": before,
            "after_model_weight": weight, "delta_weight": delta,
            "scope": "full_universe_last_row_opening_gap_only"}


def _parent_effect(root: Path, current_path: Path, summary: dict, raw: dict, *, market: str, day: str, now: datetime):
    revision = summary.get("opening_signal_revision")
    if not isinstance(revision, dict) or type(revision.get("index")) is not int or revision["index"] < 1:
        return None
    parent = revision.get("parent_signal_id")
    if not isinstance(parent, str) or parent in {".", ".."} or Path(parent).name != parent or "\\" in parent:
        return None
    path = current_path.parent.parent / parent
    if not path.is_dir():
        path = root / day / parent
    parent_summary = _artifact_path(root, root, str(path / "summary.json"), "summary.json")
    if parent_summary.parent.name != parent:
        return None
    before_generation = _signature(parent_summary)
    prior = _object(parent_summary, _MAX_ARTIFACT)
    prior_revision = prior.get("opening_signal_revision")
    p_at, published = _clock(prior.get("artifact_published_at")), _clock(summary.get("artifact_published_at"))
    if (prior.get("signal_id") != parent or prior.get("market") != market
            or str(prior.get("asof_date", ""))[:10] != day or p_at is None or p_at.date().isoformat() != day
            or published is None or not p_at <= published <= now
            or prior.get("execution_mode") != "tw_day_trade" or signal_publication_pointer(prior) != "latest_signal.json"
            or not isinstance(prior_revision, dict) or prior_revision.get("index") != revision["index"] - 1
            or not revision.get("root_signal_id") or prior_revision.get("root_signal_id") != revision["root_signal_id"]
            or any(not summary.get(k) or prior.get(k) != summary[k] for k in ("checkpoint_fingerprint", "config_fingerprint"))):
        return None
    weight_path = _artifact_path(root, root, str(path / "execution_weights.json"), "execution_weights.json")
    if weight_path.parent != parent_summary.parent:
        return None
    before = _weights(weight_path, _signature(weight_path), market, parent).get(raw["symbol"], {})
    if before_generation != _signature(parent_summary):
        return None
    effect = _measure_pair(summary, prior, raw.get("model_weight"), before.get("model_weight"))
    return {**effect, "previous_revision": revision["index"] - 1, "revision": revision["index"]} if effect else None


def _open_artifact(repo: Path, root: Path, summary_path: Path, evidence: Mapping, *, owner: bool,
                   now: datetime, attribution_detail: bool = False):
    """Join only the already-admitted paper row/head by exact identity."""
    path = _artifact_path(repo, root, str(summary_path), "summary.json")
    rolling = evidence["view"]=="close" and "rolling_close" in path.relative_to(root).parts
    def still_admitted():
        if not rolling:
            return True
        from .tw_signal_versions import read_version
        try:
            r=read_version(attribution_root(repo),evidence["market"],evidence["weight_date"],"close",evidence["key"])
            return Path(r["summary_path"])==path
        except (OSError, TypeError, ValueError, KeyError):
            return False
    if not still_admitted():
        return None
    sig = _signature(path)
    summary = _object(path, _MAX_ARTIFACT)
    identity, market = summary.get("signal_id"), evidence["market"]
    day = str(summary.get("asof_date") or "")[:10]
    art_clock = _clock(summary.get("artifact_published_at"))
    if (identity != path.parent.name or summary.get("market") != market
            or summary.get("execution_mode") != "tw_day_trade" or day != evidence["identity_date"]
            or art_clock is None or art_clock > now
            or public_paper_signal_key({"market": market, "session_date": day, "signal_id": identity}) != evidence["key"]):
        return None
    weights_path = _artifact_path(repo, root, str(path.with_name("execution_weights.json")), "execution_weights.json")
    if weights_path.parent != path.parent:
        return None
    raw = _weights(weights_path, _signature(weights_path), market, identity).get(evidence["raw_symbol"])
    if raw is None or raw["target_weight"] != evidence["target_weight"] or _signature(path) != sig:
        return None
    allowed = owner or _authorized_disclosure(summary)
    effect = None
    if allowed and evidence["view"] == "opening":
        try:
            effect = _parent_effect(root, path, summary, raw, market=market, day=day, now=now)
        except (OSError, ValueError, TypeError, KeyError):
            pass
    basis = raw.get("model_input_price_basis")
    input_date = raw.get("model_input_price_source_date")
    if basis is None:
        try:
            companion = _artifact_path(repo, root, str(path.with_name("target_weights.parquet")), "target_weights.parquet")
            saved = (_recorded_open_basis(companion, _signature(companion)).get(raw["symbol"])
                     if companion.parent == path.parent else None)
            if saved and saved.get("target_weight") == raw["target_weight"]:
                basis = saved.get("model_input_price_basis")
                input_date = saved.get("model_input_price_source_date")
        except (OSError, KeyError, TypeError, ValueError):
            pass
    try:
        input_date = _day(str(input_date))
        if input_date > day:
            input_date = None
    except ValueError:
        input_date = None
    score = _number(raw.get("score"))
    # An aggregate/mode proxy grant does not license disclosing exact
    # single-stock score sensitivities for restricted opening inputs.
    publish_attribution = owner
    attribution = (read_score_attribution(attribution_root(repo), market=market, day=day,
        key=evidence["key"], symbol=raw["symbol"], score=score, allowed=publish_attribution,
        detail=attribution_detail, phase=evidence["view"]) if score is not None else {"status": "unsupported_score_head"})
    if publish_attribution and attribution.get("status") in {"partial", "group_ready"}:
        from .tw_research_native_path import native_path
        attribution=native_path(attribution,attribution_root(repo),market=market,day=day,key=evidence["key"],
                                symbol=raw["symbol"],phase=evidence["view"],score=score)
    if attribution["status"] == "missing_original" and publish_attribution and evidence.get("origin") == "published":
        enqueue = (summary.get("live_latency") or {}).get("score_capture_enqueue") or {}
        if enqueue.get("admitted") is False:
            attribution = {"status": "capture_not_admitted"}
        else:
            accepted = _clock(evidence.get("reference_published_at")) or art_clock
            deadline = accepted + timedelta(minutes=3)
            if time(8, 20) <= accepted.time() < time(9, 10):
                deadline = max(deadline, accepted.replace(hour=9, minute=15, second=0, microsecond=0))
            if now <= deadline:
                attribution = {"status": "awaiting_capture_commit"}
    if (publish_attribution and evidence["view"]=="opening" and evidence.get("origin")=="published"
            and attribution["status"] in {"missing_original","capture_not_admitted","capture_capacity_deferred",
                                           "waiting_original_files","awaiting_capture_commit"}):
        from .score_input_backfill import owner_projection

        reconstructed = owner_projection(attribution_root(repo),session=day,market=market,key=evidence["key"],
                                        signal_id=identity)
        if reconstructed is not None:
            attribution = {**attribution,"reconstruction":reconstructed}
    if not still_admitted() or _signature(path)!=sig:
        return None
    return {"model_weight": _number(raw.get("model_weight")), "score": score, "score_attribution": attribution,
            "raw_score": _number(raw.get("raw_score")),
            **{flag: raw.get(flag) if type(raw.get(flag)) is bool else None for flag in ("can_buy", "can_sell", "tradable")},
            "observed_input_basis": basis if isinstance(basis, str) and basis in _OPENING_BASIS else None,
            "observed_input_date": input_date,
            "wait_reason": raw.get("opening_price_wait_reason") if raw.get("opening_price_wait_reason") in _RULES else None,
            "feature_state": "measured_opening_change" if effect else "pair_unverified" if allowed else "withheld",
            "feature_effects": [effect] if effect else [],
            "feature_date": str(summary.get("feature_cutoff_date") or summary.get("panel_data_date") or "")[:10] or None}


def _root(repo, config):
    path = resolved_live_output_dir(config)
    return (path if path.is_absolute() else repo / path).resolve()


def _indexed_decision(repo, config, receipt, symbol, now, owner, details):
    """Return (verified publication, optional nonzero card). Missing evidence
    is *not* a verified zero. Only the selected artifact's weights are opened."""
    root = _root(repo, config)
    market, phase, key = receipt["market"], receipt["phase"], receipt["key"]
    try:
        path = _artifact_path(repo,root,receipt["summary_path"],"summary.json")
        generation = _signature(path)
        summary = _object(path,_MAX_ARTIFACT)
        identity, d = receipt["signal_id"], receipt["day"]
        at = _clock(receipt["published_at"])
        if (at is None or at > now or summary.get("signal_id") != identity or path.parent.name != identity
                or summary.get("market") != market or summary.get("execution_mode") != "tw_day_trade"
                or str(summary.get("asof_date",""))[:10] != d or key != public_paper_signal_key(
                    {"market":market,"session_date":d,"signal_id":identity})):
            return False, None
        if phase == "opening":
            if signal_publication_pointer(summary) != "latest_signal.json" or summary.get("counterfactual_official_open_session"):
                return False, None
        elif validate_reference(receipt["reference_commit"],summary,phase=phase).session_date != receipt["session"]:
            return False, None
        wp = _artifact_path(repo,root,str(path.with_name("execution_weights.json")),"execution_weights.json")
        if wp.parent != path.parent:
            return False, None
        weights = _weights(wp,_signature(wp),market,identity)
        found = [v for k,v in weights.items() if normalize_symbol(k)==symbol and v["target_weight"]!=0.]
        if len(found)>1 or _signature(path)!=generation:
            return False, None
        if not found:
            return True, None
        row = found[0]
        evidence = dict(market=market,label=config.label,key=key,identity_date=d,weight_date=receipt["session"],
            view=phase,raw_symbol=row["symbol"],target_weight=row["target_weight"],signal_at=summary.get("signal_ready_at"),
            revision=receipt.get("revision"),origin="published",name=row.get("name",""),reference_published_at=receipt["published_at"])
        detail = _open_artifact(repo,root,path,evidence,owner=owner,now=now,attribution_detail=details)
        return (True, _card(evidence,detail)) if detail is not None else (False, None)
    except (OSError, KeyError, TypeError, ValueError):
        return False, None


def _captured_opening_revision(repo, config, *, market, day, symbol, key, owner, now, attribution_detail):
    """An earlier accepted producer head may never have produced a ledger row."""
    try:
        directory = revision_directory(attribution_root(repo), market, day, key)
        header = read_attribution_object(directory / "capture.json", 8192)
        path = header.get("published_opening_artifact")
        if (header.get("contract") != CAPTURE_CONTRACT or header.get("status") != "captured"
                or any(header.get(k) != v for k,v in {"market": market, "day": day, "key": key}.items())
                or not isinstance(path, str)):
            return None
        root = _root(repo, config)
        summary_path = _artifact_path(repo, root, path, "summary.json")
        summary = _object(summary_path, _MAX_ARTIFACT)
        identity = summary.get("signal_id")
        if signal_publication_pointer(summary) != "latest_signal.json":
            return None
        weight_path = _artifact_path(repo, root, str(summary_path.with_name("execution_weights.json")),
            "execution_weights.json")
        rows = _weights(weight_path, _signature(weight_path), market, identity)
        matches = [v for k,v in rows.items() if normalize_symbol(k) == symbol and v["target_weight"] != 0.]
        if len(matches) != 1:
            return None
        row = matches[0]
        revision = summary.get("opening_signal_revision") or {}
        evidence = {"market": market, "label": config.label, "key": key, "identity_date": day, "weight_date": day,
            "view": "opening", "raw_symbol": row["symbol"], "target_weight": row["target_weight"],
            "signal_at": summary.get("signal_ready_at"), "revision": revision.get("index"), "origin": "published",
            "name": row.get("name", "")}
        detail = _open_artifact(repo, root, summary_path, evidence, owner=owner, now=now,
            attribution_detail=attribution_detail)
        return _card(evidence, detail) if detail is not None else None
    except (OSError, TypeError, ValueError, KeyError, AttributeError):
        return None


def _archived_reference(repo, config, *, market, day, phase, symbol, key, owner, now, attribution_detail):
    """Read dated, accepted reference commits; unpublished candidates never qualify."""
    vault, root = attribution_root(repo), _root(repo, config)
    try:
        if key:
            paths = [reference_commit_path(vault, market, day, phase, key)]
        else:
            folder = reference_commit_path(vault, market, day, phase, "0" * 32).parent
            # This is a per-mode/day phase, normally one commit. A pathological
            # directory is unavailable, not permission to scan signal history.
            from itertools import islice
            paths = list(islice(folder.glob("*.json"), 17))
            if len(paths) > 16:
                return None, None
        candidates = []
        for path in paths:
            try:
                pointer = read_attribution_object(path, 64 * 1024)
                summary_path = _artifact_path(repo, root, pointer["summary_path"], "summary.json")
                weights_path = _artifact_path(repo, root, pointer["execution_weights_path"], "execution_weights.json")
                summary = _object(summary_path, _MAX_ARTIFACT)
                identity_day = str(summary.get("asof_date") or "")[:10]
                signal_id = summary.get("signal_id")
                published = _clock(pointer["reference_evidence"]["published_at"])
                if (pointer.get("schema_version") != 2 or pointer.get("market") != market
                        or pointer.get("signal_id") != signal_id or summary.get("market") != market
                        or summary_path.parent.name != signal_id or weights_path.parent != summary_path.parent
                        or pointer.get("signal_ready_at") != summary.get("signal_ready_at")
                        or pointer.get("artifact_published_at") != summary.get("artifact_published_at")
                        or published is None or published > now
                        or validate_reference(pointer, summary, phase=phase).session_date != day
                        or public_paper_signal_key({"market": market, "session_date": identity_day,
                                                   "signal_id": signal_id}) != path.stem):
                    continue
                candidates.append((published, path.stem, identity_day, signal_id, summary_path, weights_path, summary))
            except (OSError, ValueError, KeyError, TypeError):
                continue
        if not candidates:
            return None, None
        published, key, identity_day, signal_id, summary_path, weights_path, summary = max(candidates, key=lambda x: x[:2])
        rows = _weights(weights_path, _signature(weights_path), market, signal_id)
        matches = [v for k, v in rows.items() if normalize_symbol(k) == symbol and v["target_weight"] != 0.]
        if len(matches) != 1:
            return None, identity_day if not matches else None
        row = matches[0]
        evidence = {"market": market, "label": config.label, "key": key, "identity_date": identity_day,
                    "weight_date": day, "view": phase, "raw_symbol": row["symbol"],
                    "target_weight": row["target_weight"], "signal_at": summary["signal_ready_at"],
                    "revision": None, "origin": "published", "name": row.get("name", ""),
                    "reference_published_at": published.isoformat()}
        detail = _open_artifact(repo, root, summary_path, evidence, owner=owner, now=now,
                                attribution_detail=attribution_detail)
        return _card(evidence, detail or {"score_attribution":{"status":"source_changed"}}), identity_day
    except (OSError, ValueError, KeyError, TypeError):
        return None, None


def _stock_decisions(repo: Path, state_dir: Path, *, symbol: str, day: str, view: str,
                     selected_mode: str | None, selected_key: str | None, now: datetime, owner: bool,
                     attribution_detail: bool = False):
    effective_view = view
    if view == "opening" and day != dashboard_session_clock(now).get("display_session_date"):
        effective_view = "ledger"
    snapshot = ({} if effective_view == "ledger" else build_published_signal_snapshot(
        repo_root=repo, observed_at=now, stock_symbol=symbol, include_references=view != "opening"))
    phase = _PHASE_FIELDS.get(view)
    publication = snapshot.get(phase, {}) if phase else snapshot
    modes = {row["market"]: row for row in publication.get("modes", [])}
    configs = load_market_configs(repo / "services/discord_bot/markets")
    exact_only = bool(attribution_detail and selected_mode and selected_key)
    if exact_only:
        configs = {selected_mode: configs[selected_mode]} if selected_mode in configs else {}
    # A previous head is not evidence for today's absence of a target. Do
    # not let missing producer clocks fall back to the web request clock.
    published = {}
    for market, mode in modes.items():
        ready = _clock(mode.get("signal_ready_at"))
        if mode.get("status") != "published" or not ready or ready > now:
            continue
        actual = ready.date().isoformat()
        dates = {mode.get("reference_session_date") or mode.get("price_data_date")} if view == "close" else {mode.get("reference_session_date") or actual}
        if day in dates:
            published[market] = actual
    results: dict[str, dict] = {}
    if effective_view != "ledger":
        for row in publication.get("rows", []):
            market = row["market"]
            if market not in configs or market not in published:
                continue
            mode, published_day = modes[market], published[market]
            evidence = {"market": market, "label": mode["label"], "key": row["public_signal_key"],
                        "identity_date": published_day, "weight_date": day, "view": view,
                        "raw_symbol": row["symbol"], "target_weight": row["target_weight"],
                        "signal_at": mode["signal_ready_at"], "revision": mode.get("revision_index"),
                        "name": row.get("name", ""), "origin": "published",
                        "reference_published_at": mode.get("reference_published_at")}
            root = _root(repo, configs[market])
            pointer_name = REFERENCE_HEADS.get(view, "latest_signal.json")
            try:
                pointer = _object(root / pointer_name, 64 * 1024)
                detail = _open_artifact(repo, root, Path(pointer["summary_path"]), evidence, owner=owner, now=now,
                    attribution_detail=attribution_detail and market == selected_mode and evidence["key"] == selected_key)
            except (OSError, TypeError, ValueError, KeyError):
                detail = None
            results[market] = _card(evidence, detail or {"score_attribution":{"status":"source_changed"}})

    verified_index = set()
    pinned_zero = False
    if view in _PHASE_FIELDS:
        from .tw_signal_versions import read_version, version_rows, close_head
        vault = attribution_root(repo)
        for market,cfg in configs.items():
            if not cfg.enabled or not cfg.day_trade_simulation_enabled:
                continue
            exact = selected_key if market==selected_mode else None
            if (exact and results.get(market,{}).get("key")==exact) or (not exact and market in published):
                continue
            try:
                receipt = read_version(vault,market,day,view,exact) if exact else max(
                    (r for r in version_rows(vault,market,day,view) if (ts:=_clock(r["published_at"])) is not None and ts<=now),
                    key=lambda r:(_clock(r["published_at"]),r["key"]),default=None)
                if receipt is None:
                    continue
                ok, card = _indexed_decision(repo,cfg,receipt,symbol,now,owner,bool(exact and attribution_detail))
                if ok:
                    verified_index.add(market)
                    published[market] = receipt["day"]
                    if card is not None:
                        results[market] = card
                    else:
                        results.pop(market,None)
                        pinned_zero |= bool(exact)
            except (OSError, ValueError, TypeError, KeyError):
                continue
    if view in REFERENCE_HEADS:
        for market, config in configs.items():
            if not config.enabled or not config.day_trade_simulation_enabled:
                continue
            exact = selected_key if selected_mode == market else None
            if market in verified_index or view=="close" and close_head(attribution_root(repo),market).is_file():
                continue
            if exact and results.get(market, {}).get("key") == exact or not exact and market in published:
                continue
            card, identity_day = _archived_reference(repo, config, market=market, day=day, phase=view,
                symbol=symbol, key=exact, owner=owner, now=now, attribution_detail=bool(exact and attribution_detail))
            if identity_day:
                published.setdefault(market, identity_day)
            if card is not None:
                results[market] = card

    # The ledger is requested only for a historical decision/explicit row; the
    # current published targets never wait for the ledger in the opening path.
    needs_exact = selected_key and selected_mode and not pinned_zero and results.get(selected_mode, {}).get("key") != selected_key
    if needs_exact and view == "opening" and selected_mode in configs:
        row = _captured_opening_revision(repo, configs[selected_mode], market=selected_mode, day=day,
            symbol=symbol, key=selected_key, owner=owner, now=now, attribution_detail=attribution_detail)
        if row is not None:
            results[selected_mode] = row
            needs_exact = False
    ledger_state = "not_requested"
    if (effective_view == "ledger" and not exact_only) or (needs_exact and view == "opening"):
        try:
            with captured_paper_read_guard(state_dir, journal_names=("signals.jsonl",)):
                page = build_dashboard_signal_page(state_dir=state_dir, session_date=day, symbol=symbol,
                    mode=selected_mode if needs_exact else "", hide_zero_targets=True,
                    revision_scope="all" if needs_exact else "latest", limit=1000)
            ledger_state = "partial" if page.get("has_more") else "read"
            for row in page.get("signals", page.get("rows", [])):
                market = row.get("market")
                if (market in verified_index or normalize_symbol(row.get("symbol")) != symbol or row.get("session_date") != day
                        or market not in configs or not _number(row.get("target_weight"))):
                    continue
                key = public_paper_signal_key(row)
                if key is None or (selected_key and market == selected_mode and key != selected_key):
                    continue
                if market in results:
                    # The archived publication's correspondence proof wins over
                    # newer ledger rows, and over a duplicate projection of it.
                    if selected_key and market == selected_mode:
                        if results[market].get("key") == selected_key:
                            continue
                    # Without a selected revision, choose the latest clock, not weight.
                    elif effective_view != "ledger" or ((_clock(results[market].get("signal_at")) or now)
                            >= (_clock(row.get("signal_at")) or now)):
                        continue
                replay = any(row.get(k) is True for k in ("simulation_replay", "counterfactual_signal_regeneration", "historical_open_fallback_fill"))
                evidence = {"market": market, "label": configs[market].label, "key": key,
                            "identity_date": day, "weight_date": day, "view": "replay" if replay else "opening",
                            "raw_symbol": row["symbol"], "target_weight": row["target_weight"],
                            "signal_at": row.get("signal_at"), "revision": None, "name": row.get("name", ""),
                            "origin": "replay" if replay else "ledger"}
                detail = {"model_weight": None, "score": _number(row.get("score")), "raw_score": _number(row.get("raw_score"))}
                try:
                    source = row.get("signal_source_path")
                    root = _root(repo, configs[market])
                    if source:
                        detail = _open_artifact(repo, root, Path(source), evidence, owner=owner, now=now,
                            attribution_detail=attribution_detail and market == selected_mode
                            and evidence["key"] == selected_key) or detail
                except (OSError, ValueError, TypeError, KeyError):
                    pass
                results[market] = _card(evidence, detail)
        except (OSError, ValueError, TypeError, KeyError):
            ledger_state = "unavailable"

    # A newer head is useful context, but is never a substitute for the clicked row.
    matched = not selected_key or results.get(selected_mode, {}).get("key") == selected_key
    cards = sorted(results.values(), key=lambda row: (row["market"] != selected_mode, row["label"], row["market"]))
    evidence_state = ("linked_revision_no_target" if pinned_zero else "linked_revision_unavailable" if not matched else "observed" if cards else
                      "unverified" if ledger_state in {"partial", "unavailable"} or not published
                      else "no_nonzero_target_in_verified_publications")
    coverage = [{"market": m, "label": cfg.label, "state": "target" if m in results else
                 "no_target" if m in published else "unverified"}
                for m, cfg in configs.items() if cfg.enabled and cfg.day_trade_simulation_enabled]
    return cards, evidence_state, sum(row["market"] in published for row in coverage), len(coverage), coverage


def _card(evidence: Mapping, detail: dict | None):
    label = evidence["label"]
    signal_at = evidence.get("signal_at")
    return {**{k: evidence[k] for k in ("market", "key", "target_weight", "view", "origin", "revision")},
            "name": str(evidence.get("name") or "")[:128], "label": str(label)[:160],
            "signal_at": signal_at if _clock(signal_at) is not None else None,
            "feature_state": "decision_only", "feature_effects": [],
            "score_attribution": {"status": "missing_original"}, **(detail or {})}


def stock_history(source: OfficialDailyQuoteSource, *, day: str, symbol: str, now: datetime,
                  start: str | None = None, full: bool = False):
    end = date.fromisoformat(day)
    policy = public_quote_display_policy()
    def generation():
        return tuple(_optional_signature(path) for member in source.paths
                     for path in (member, member.with_name(member.name + ".source.json")))

    before = generation()
    if full or start:
        items = source._load_sessions(set(), symbols={symbol}, working=True, observed_range=(start or "0001-01-01",day))
    else:
        items = source._load_sessions({(end-timedelta(days=i)).isoformat() for i in range(HISTORY_DAYS)},
                                      symbols={symbol},working=True)
    result = []
    for session, rows in sorted(items.items()):
        fact = rows.get(symbol)
        if not fact:
            continue
        observations = {key: source._observation(fact, key, key) for key in ("open", "high", "low", "close")
                        if fact.get(key) is not None}
        record = {"symbol": symbol, "session_date": session, PROTECTED_OBSERVATIONS_KEY: observations}
        permitted = {key: proof for key in observations if (proof := policy.observation(record, key, fact[key], now=now))}
        if not permitted:
            continue
        stamp = next(iter(permitted.values()))[1]
        result.append({"date": session, "venue": fact["venue"], "source": stamp["source"],
                       "license": stamp["license_reference"], "observed_at": stamp["observed_at"],
                       "name": fact.get("official_name"),
                       **{key: permitted[key][0] if key in permitted else None for key in ("open", "high", "low", "close")},
                       **{key: fact.get(key) for key in ("volume_shares", "turnover", "trade_count")}})
    if generation() != before:
        return {"status": "source_changed", "rows": []}
    return {"status": "verified" if result else "not_observed", "rows": result}


def _optional_signature(path: Path):
    try:
        return _signature(path)
    except FileNotFoundError:
        return None


def build_stock_research(*, repo: Path, state_dir: Path, query: dict, owner: bool, now: datetime | None = None):
    now = now or datetime.now(TAIPEI)
    day = _session(query, now, dashboard_session_clock(now).get("display_session_date"))
    symbol, view = query["symbol"], query.get("view", "opening")
    models, state, published, configured, coverage = ([], "unverified", 0, 0, [])
    if day:
        models, state, published, configured, coverage = _stock_decisions(repo, state_dir, symbol=symbol, day=day,
            view=view, selected_mode=query.get("mode"), selected_key=query.get("signal"), now=now, owner=owner)
    return {"contract": STOCK_RESEARCH_CONTRACT, "read_only": True, "symbol": symbol,
            "name": next((row["name"] for row in models if row["name"]), ""), "session_date": day, "view": view,
            "observed_at": now.isoformat(), "models": models, "decision_state": state,
            "published_modes": published, "configured_modes": configured, "mode_coverage": coverage,
            "selected_key": query.get("signal"),
            "research_values_available": owner}


def build_stock_official_history(*, quotes: OfficialDailyQuoteSource, query: dict, now: datetime | None = None):
    now = now or datetime.now(TAIPEI)
    day = _session(query, now, dashboard_session_clock(now).get("display_session_date"))
    symbol = query["symbol"]
    facts = stock_history(quotes, day=day, symbol=symbol, now=now, start=query.get("start"),
                          full=query.get("history")=="all") if day else {
        "status": "unverified_calendar", "rows": []}
    name = next((row["name"] for row in reversed(facts["rows"]) if row["name"]), "")
    return {"contract": STOCK_HISTORY_CONTRACT, "read_only": True, "symbol": symbol,
            "name": name, "session_date": day, **facts}


def build_stock_score_attribution(*, repo: Path, state_dir: Path, query: dict, owner: bool,
                                  now: datetime | None = None):
    now = now or datetime.now(TAIPEI)
    day = _session(query, now, None)
    symbol, mode, key = query["symbol"], query["mode"], query["signal"]
    view = query.get("view", "opening")
    evidence = {"status": "restricted"}
    if owner:
        from .tw_signal_versions import read_version

        evidence = None
        if day:
            try:
                cfg = load_market_configs(repo / "services/discord_bot/markets")[mode]
                if cfg.enabled and cfg.day_trade_simulation_enabled:
                    receipt = read_version(attribution_root(repo), mode, day, view, key)
                    ok, card = _indexed_decision(repo, cfg, receipt, symbol, now, owner, True)
                    if ok:
                        evidence = card["score_attribution"] if card else {"status": "no_target"}
            except (OSError, KeyError, ValueError, TypeError):
                pass  # Legacy opening/canonical ledger still has its existing verified fallback.
        if evidence is None:
            cards, state, *_ = _stock_decisions(repo, state_dir, symbol=symbol, day=day, view=view,
                selected_mode=mode, selected_key=key, now=now, owner=owner, attribution_detail=True)
            evidence = next((card["score_attribution"] for card in cards if card["market"] == mode and card["key"] == key),
                {"status": {"linked_revision_no_target": "no_target",
                            "linked_revision_unavailable": "publication_unverified"}.get(state, "missing_original")})
    return {"contract": SCORE_ATTRIBUTION_CONTRACT, "read_only": True, "symbol": symbol, "market": mode,
            "key": key, "session_date": day, "view": view, **evidence,
            **({"feature_labels": {f: label for f in evidence["features"]
                                   if (label := _describe_feature(f)[0]) != f}}
               if "features" in evidence else {})}


def market_research_query(raw: str) -> dict[str, str]:
    query = _query(raw, {"date","history"})
    if "date" in query:
        _day(query["date"])
    _history_selection(query)
    return query


def build_official_research_facts(*, repo: Path, query: dict, now: datetime, market: bool):
    """Independent read model: native facts never block signal or quote requests."""
    day = _session(query, now, dashboard_session_clock(now).get("display_session_date"))
    raw = repo / "data_tw_public"
    if market:
        from stockagent.live.tw_research_macro import build_macro_observations
        return {"contract": "tw_official_macro_v1", "read_only": True, "session_date": day,
                "observations": build_macro_observations(raw, day=day, now=now,
                    **({"full_history":True} if query.get("history")=="all" else {})) if day else []}
    from stockagent.live.tw_research_profile import build_security_profile
    symbol = query["symbol"]
    facts = build_security_profile(raw, symbol=symbol, day=day, now=now) if day else {
        "symbol": symbol, "status": "unverified_calendar", "fields": [], "sources": [], "missing": []}
    return {"contract": "tw_official_security_profile_v1", "read_only": True, "session_date": day, **facts}


_MACRO_SERIES = (
    ("taiex", "加權指數", "點", "臺灣證券交易所", "https://data.gov.tw/dataset/11755",
     "twse_taiex_ohlc", "closing_index", "TWSE", "twse.com.tw"),
    ("usdtwd", "1 美元兌新臺幣", "元／美元", "中央銀行", "https://data.gov.tw/dataset/7232",
     "cbc_usdtwd_closing_rate", "NTD/USD", "data.gov.tw", "cbc.gov.tw"),
)


def _public_macro_series(root: Path, *, day: str, now: datetime, spec: tuple,
                         start_date: str | None = None, end_date: str | None = None):
    key, label, unit, issuer, license_ref, dataset, column, source, domain = spec
    history=end_date is not None
    range_end=end_date or day
    start = date.fromisoformat(start_date) if start_date else date.min if history else date.fromisoformat(day) - timedelta(days=HISTORY_DAYS - 1)
    path = root / f"{dataset}.parquet"
    result = {"id": key, "title": label, "unit": unit, "source": issuer, "license": license_ref,
              "status": "not_observed", "rows": []}
    try:
        from stockagent.data.partitioned_parquet import ParquetSource

        keys = ["date", column, "_dataset", "_source", "_url", "_downloaded_at_utc"]
        if key == "usdtwd":
            # The CBC downloader's `date` partitions complete CSV captures;
            # `日期` is the actual observation. Never chart download dates.
            keys += ["日期", "_data_gov_id", "_resource"]
            upper = date.fromisoformat(day)
            # The capture day is independent of the requested exchange-rate
            # day. A modern complete CSV can supply a much earlier native date.
            lower = date.min if history else upper - timedelta(days=14)
        else:
            lower, upper = start, date.fromisoformat(range_end)
        with ParquetSource(path) as snapshot:
            table = read_verified_date_projection(snapshot, columns=keys, start=lower.isoformat(), end=upper.isoformat())
        rows, conflicts = {}, set()
        for row in table.to_pylist():
            observed, value = _clock(row.get("_downloaded_at_utc")), _value(row.get(column))
            day_key = str(row["date"])
            if key == "usdtwd":
                native = str(row.get("日期") or "")
                if not re.fullmatch(r"\d{8}", native):
                    continue
                day_key = f"{native[:4]}-{native[4:6]}-{native[6:]}"
            try:
                session = _day(day_key)
            except ValueError:
                continue
            if not start.isoformat() <= session <= range_end:
                continue
            url = urlsplit(str(row.get("_url") or ""))
            market_close = time(13, 30) if key == "taiex" else time(16)
            earliest = datetime.combine(date.fromisoformat(session), market_close, TAIPEI)
            if (value is None or value <= 0 or observed is None or not earliest <= observed <= now
                    or observed.date().isoformat() > day
                    or row.get("_source") != source or row.get("_dataset") != dataset
                    or url.scheme != "https" or not (url.hostname == domain or (url.hostname or "").endswith("." + domain))
                    or key == "usdtwd" and (str(row.get("_data_gov_id")) != "7232" or row.get("_resource") != _FX_RESOURCE)):
                continue
            last = rows.get(session)
            if last and observed == last[0] and value != last[1]:
                conflicts.add(session)
            elif last is None or observed > last[0]:
                rows[session] = observed, value
                conflicts.discard(session)
        result["rows"] = [{"date": day_key, "value": value, "observed_at": at.isoformat()}
                          for day_key, (at, value) in sorted(rows.items()) if day_key not in conflicts]
        result["status"] = "verified" if result["rows"] else "not_observed"
    except (OSError, KeyError, TypeError, ValueError):
        result["status"] = "unavailable"
    return result


def build_market_price_history(raw_root: Path, *, asof: str, start: str | None, end: str, now: datetime):
    return [
        _public_macro_series(raw_root, day=asof, now=now, spec=spec,start_date=start,end_date=end)
        for spec in _MACRO_SERIES
    ]


def _consensus(snapshot: dict):
    groups: dict[str, dict] = defaultdict(lambda: {"long": 0, "short": 0, "name": ""})
    mode_stats: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    modes = {row["market"]: row["label"] for row in snapshot.get("modes", []) if row.get("status") == "published"}
    directions, conflicting = {}, set()
    for row in snapshot.get("rows", []):
        symbol = normalize_symbol(row.get("symbol"))
        market, side = row["market"], row.get("side")
        if not symbol or market not in modes or side not in ("long", "short"):
            continue
        key = market, symbol
        previous = directions.setdefault(key, (side, row.get("name")))
        if previous[0] != side:
            conflicting.add(key)
    for (market, symbol), (side, name) in directions.items():
        if (market, symbol) in conflicting:
            continue
        groups[symbol][side] += 1
        groups[symbol]["name"] = groups[symbol]["name"] or str(name or "")[:128]
        mode_stats[market][side == "short"] += 1
    counts = {"long_only": 0, "short_only": 0, "mixed": 0}
    for row in groups.values():
        counts["mixed" if row["long"] and row["short"] else "long_only" if row["long"] else "short_only"] += 1
    ranked = sorted(groups.items(), key=lambda pair: (-(pair[1]["long"]+pair[1]["short"]), pair[0]))
    configured = {row["market"] for row in snapshot.get("modes", [])}
    return {"published_modes": len(modes), "configured_modes": len(configured),
            "unverified_modes": len(configured - modes.keys()),
            "targeted_symbols": len(groups), "distribution": counts,
            "excluded_ambiguous_targets": len(conflicting),
            "modes": [{"market": market, "label": label, "long": mode_stats[market][0], "short": mode_stats[market][1]}
                      for market, label in modes.items()],
            "symbols": [{"symbol": symbol, **row} for symbol, row in ranked]}


def build_market_research(*, repo: Path, query: dict, owner: bool, now: datetime | None = None):
    now = now or datetime.now(TAIPEI)
    latest = dashboard_session_clock(now).get("display_session_date")
    day = _session(query, now, latest)
    series = [_public_macro_series(repo / "data_tw_public", day=day, now=now, spec=spec)
              for spec in _MACRO_SERIES] if day else []
    consensus = (_consensus(build_published_signal_snapshot(repo_root=repo, observed_at=now, include_references=False))
                 if day and day == latest else None)
    return {"contract": MARKET_RESEARCH_CONTRACT, "read_only": True, "session_date": day,
            "observed_at": now.isoformat(), "series": series, "consensus": consensus,
            "research_values_available": owner}


# Inventory comes from the canonical enabled feature names, not a chart's top-N.
_STOCK_GROUPS = {"profile": "基本資料", "prices": "價量與技術", "financials": "財務與估值",
                 "ownership": "籌碼與持股", "credit": "融資券與借券", "events": "股務與事件",
                 "rules": "交易資格與限制", "other": "其他個股欄位"}
_MACRO_GROUPS = {"indices": "市場與產業", "fx_rates": "匯率、利率與貨幣", "economy": "景氣與貿易",
                 "derivatives": "期權與部位", "other": "其他共用欄位"}
_DEFINITIONS = {
    "twpub_monthly_revenue_yoy": ("單月營收年增率", "ratio"), "twpub_monthly_revenue_mom": ("單月營收月增率", "ratio"),
    "twpub_financial_eps": ("每股盈餘", "元/股"), "twpub_financial_gross_margin": ("毛利率", "ratio"),
    "twpub_financial_operating_margin": ("營業利益率", "ratio"), "twpub_financial_net_margin": ("淨利率", "ratio"),
    "twpub_pe_raw": ("本益比", "倍"), "twpub_pb_raw": ("股價淨值比", "倍"),
    "twpub_dividend_yield_pct_raw": ("殖利率", "%"), "twpub_dividend_cash_per_share": ("每股現金股利", "元/股"),
    "twpub_foreign_net_buy_shares_raw": ("外資淨買賣股數", "股"),
    "twpub_institutional_net_buy_shares_raw": ("法人淨買賣股數", "股"),
    "twpub_margin_balance_lots_raw": ("融資餘額", "張"), "twpub_short_balance_lots_raw": ("融券餘額", "張"),
    "twpub_tdcc_large_holder_ratio": ("大戶持股比率", "ratio"), "twpub_tdcc_retail_holder_ratio": ("散戶持股比率", "ratio"),
    "twpub_twse_taiex_raw": ("加權指數", "點"), "twpub_usdtwd_raw": ("1 美元兌新臺幣", "元／美元"),
    "twpub_dgbas_cpi_yoy_pct_raw": ("消費者物價年增率", "%"), "twpub_dgbas_gdp_yoy_pct_raw": ("經濟成長率", "%"),
    "twpub_dgbas_unemployment_pct_raw": ("失業率", "%"), "twpub_cbc_overnight_rate": ("金融業隔夜拆款利率", "來源尺度"),
}

# Display vocabulary only: preserve source identifiers/scale, never infer
# a conversion from a column name. Unknown model axes remain verbatim.
_MEASURES = {
    "company_age_years":"公司年齡", "company_listed_age_years":"掛牌年數", "company_industry_code":"產業代碼",
    "company_is_foreign":"外國公司標記", "company_issued_shares":"已發行股數", "company_paidin_capital":"實收資本額",
    "company_par_value":"每股面額", "company_private_shares":"私募股數", "company_has_preferred_stock":"特別股標記",
    "monthly_revenue":"單月營收","cumulative_revenue":"累計營收","financial_revenue":"財報營收",
    "financial_net_income":"稅後淨利","financial_assets":"資產總額","financial_book_value_per_share":"每股淨值",
    "financial_debt_ratio":"負債比率","financial_current_ratio":"流動比率","financial_equity_ratio":"權益比率",
    "official_close":"官方收盤價","official_trades":"成交筆數","official_trading_volume":"成交股數",
    "official_trading_value":"成交金額","official_intraday_range":"日內價格區間","official_turnover_ratio":"週轉率",
    "official_close_to_high":"收盤相對最高價","official_close_to_low":"收盤相對最低價",
    "twse_taiex":"加權指數","usdtwd":"美元兌新臺幣","dgbas_cpi":"消費者物價指數","dgbas_gdp":"國內生產毛額",
    "dgbas_unemployment_rate":"失業率","cbc_m1b":"貨幣總計數 M1B","cbc_m2":"貨幣總計數 M2",
    "cbc_fx_reserves":"外匯存底","cbc_fx_reserves_usd_billion":"外匯存底（十億美元）",
    "cbc_overnight_rate":"金融業隔夜拆款利率","mof_export":"出口額","mof_import":"進口額","mof_trade_balance":"貿易差額",
    "mof_tax_total":"賦稅收入","mof_business_tax":"營業稅","mof_securities_tax":"證券交易稅","mof_futures_tax":"期貨交易稅",
    "pe":"本益比","pb":"股價淨值比","dividend_yield":"殖利率","dividend_per_share":"每股股利",
    "dividend_stock_per_share":"每股股票股利","dividend_total_cash":"現金股利總額","dividend_total_stock":"股票股利總額",
    "insider_holdings":"內部人持股","insider_pledge_ratio":"內部人設質比率","insider_transfer_shares":"內部人轉讓股數",
    "tdcc_holder_count":"集保持有人數","material_event_count":"重大訊息數","material_fact_lag_days":"重大訊息揭露時差",
    "attention_count":"注意股次數","attention_close":"注意股收盤價","attention_pe":"注意股本益比","disposal_count":"處置次數",
    "borrow_available":"可借券量","sbl_balance":"借券餘額","short_sale_available":"可券賣量",
    "day_trade_eligible":"當沖資格","day_trade_short_open":"先賣後買資格","official_traded":"官方有成交標記",
    "attention_flag":"注意股標記","disposal_flag":"處置股標記","short_open_ban":"禁止開空標記",
    "trading_halt":"暫停交易標記","delisted":"終止交易標記","force_short_cover":"強制回補標記",
}
_TRANSFORMS = (("_yoy_pct_raw","年增率・原始百分比"),("_logret_1d","單日對數報酬"),
               ("_yoy","年變動"),("_mom","月變動"),("_chg","變化"),("_raw","原始值"),
               ("_asinh","反雙曲正弦轉換"),("_log","對數尺度"),("_pct","百分比"))


def _describe_feature(field: str) -> tuple[str, str]:
    if field in _DEFINITIONS:
        return _DEFINITIONS[field]
    name = field.lstrip("_").removeprefix("twpub_")
    prefix, suffix = name, ""
    for ending, description in _TRANSFORMS:
        if name.endswith(ending):
            prefix, suffix = name.removesuffix(ending), "・" + description
            break
    stem = _MEASURES.get(prefix)
    if stem is None:
        for channel, title in (("margin_", "融資"), ("short_", "融券"), ("dealer_net_buy_", "自營商淨買賣"),
                               ("investment_trust_net_buy_", "投信淨買賣"), ("foreign_net_buy_","外資淨買賣"),
                               ("institutional_net_buy_","法人淨買賣")):
            if prefix.startswith(channel):
                rest = {"balance":"餘額","balance_lots":"餘額張數","flow":"流量","shares":"股數",
                        "sell_lots":"賣出張數","buy_lots":"買進張數","buy_flow":"買進流量",
                        "sell_flow":"賣出流量"}.get(prefix.removeprefix(channel))
                if rest is not None:
                    stem = title + rest
                    break
    return (stem + suffix if stem else field), "來源尺度"


def _group(field: str, *, market: bool, rule_columns: set[str]) -> str:
    name = field.removeprefix("twpub_")
    if market:
        if name.startswith(("twse_", "tpex_", "market_")):
            return "indices"
        if name.startswith(("cbc_", "usdtwd_")):
            return "fx_rates"
        if name.startswith(("dgbas_", "mof_")):
            return "economy"
        if name.startswith(("taifex_", "tx_", "txo_")):
            return "derivatives"
        return "other"
    if field in rule_columns:
        return "rules"
    if name.startswith(("company_",)):
        return "profile"
    if name.startswith(("monthly_", "cumulative_revenue_", "financial_", "pe_", "pb_", "dividend_yield")):
        return "financials"
    if name.startswith(("margin_", "short_", "sbl_", "borrow_")):
        return "credit"
    if name.startswith(("official_", "technical_")):
        return "prices"
    if name.startswith(("foreign_", "investment_", "dealer_", "institutional_", "tdcc_", "insider_")):
        return "ownership"
    if name.startswith(("dividend_", "exdiv_", "material_", "attention_", "disposal_")):
        return "events"
    return "other"


def panel_research_query(raw: str) -> dict[str, str]:
    query = _query(raw, {"scope", "symbol", "date", "group", "feature", "start", "history"})
    _history_selection(query)
    if ("history" in query or "start" in query) and "feature" not in query:
        raise ValueError("full-history lookup needs one selected field")
    scope = query.get("scope")
    group = query.get("group")
    if scope not in ("stock", "market") or group and group not in (_STOCK_GROUPS if scope == "stock" else _MACRO_GROUPS):
        raise ValueError("invalid panel scope")
    if scope == "stock":
        query["symbol"] = normalize_symbol(query.get("symbol"))
        if not query["symbol"]:
            raise ValueError("invalid Taiwan security code")
    elif "symbol" in query:
        raise ValueError("shared features do not accept a symbol")
    if "date" in query:
        _day(query["date"])
    if "feature" in query and (not group or not re.fullmatch(r"[A-Za-z0-9_]{1,140}", query["feature"])):
        raise ValueError("invalid feature selector")
    return query


@lru_cache(maxsize=4)
def _feature_axis(manifest: Path, generation: tuple, schema_names: tuple):
    from stockagent.data.tw_public_features import MARKET_FEATURE_COLUMNS

    desc = _object(manifest, _MAX_ARTIFACT)
    fields = desc.get("feature_columns"), desc.get("rule_columns")
    if (desc.get("market_symbol") != "__MARKET__" or any(not isinstance(axis, list) for axis in fields)
            or sum(map(len, fields)) > 4096 or _signature(manifest) != generation):
        raise ValueError("unknown research feature axis")
    names = set(schema_names)
    axes = [field for field in dict.fromkeys(fields[0] + fields[1]) if isinstance(field, str) and field in names]
    return tuple(axes), frozenset(MARKET_FEATURE_COLUMNS), frozenset(fields[1])


def build_panel_research(*, repo: Path, query: dict, now: datetime | None = None):
    """Owner-only (enforced by the gateway), column- and entity-scoped lookup."""
    from stockagent.data.partitioned_parquet import ParquetSource

    now = now or datetime.now(TAIPEI)
    day = _session(query, now, dashboard_session_clock(now).get("display_session_date"))
    market = query["scope"] == "market"
    symbol = "__MARKET__" if market else query["symbol"]
    group_labels = _MACRO_GROUPS if market else _STOCK_GROUPS
    path = repo / "data_tw_public/features/tw_public_stock_daily.parquet"
    manifest = path.with_suffix(".summary.json")
    result = {"contract": PANEL_RESEARCH_CONTRACT, "read_only": True, "scope": query["scope"],
              "symbol": None if market else symbol, "session_date": day, "groups": [],
              "group": query.get("group"), "features": [], "series": None, "status": "unavailable"}
    if not day:
        return result
    try:
        generation = _signature(manifest)
        with ParquetSource(path) as snapshot:
            schema, market_fields, rules = _feature_axis(manifest, generation, tuple(snapshot.schema.names))
            groups = {key: [] for key in group_labels}
            for field in schema:
                if (field in market_fields) == market:
                    groups[_group(field, market=market, rule_columns=rules)].append(field)
            result["groups"] = [{"id": key, "title": title, "count": len(groups[key])}
                                for key, title in group_labels.items() if groups[key]]
            if "group" not in query:
                # Metadata only. Searching every group must not load every
                # value or the execution engine's input on a web request.
                result["catalogue"] = [{"id": f, "group": key, "title": _describe_feature(f)[0]}
                                       for key, fields in groups.items() for f in fields]
            chosen = groups[query["group"]] if "group" in query else []
            series = query.get("feature")
            if series and series not in chosen:
                raise ValueError("feature does not belong to this scope and group")
            extensive = "start" in query or query.get("history") == "all"
            if extensive and series:
                # Full-period detail reads one field, never the whole group.
                chosen = [series]
            start = (query.get("start") or ("0001-01-01" if extensive else
                (date.fromisoformat(day) - timedelta(days=366 if market else HISTORY_DAYS - 1)).isoformat()))
            table = (read_verified_date_projection(snapshot, columns=["date", *chosen], start=start,
                        end=day, symbol_column="symbol", symbols={symbol}, prefiltered_symbol=extensive) if chosen else None)
        if _signature(manifest) != generation:
            result["status"] = "source_changed"
            return result
        if table is None:
            result["status"] = "catalogue"
            return result
        dates = [str(item) for item in table["date"].to_pylist()]
        if len(set(dates)) != len(dates):
            result["status"] = "ambiguous"
            return result
        order = sorted(range(len(dates)), key=dates.__getitem__)
        result["status"] = "observed" if dates else "not_observed"
        for field in chosen:
            values = table[field].to_pylist()
            series_data = [(dates[i], _number(values[i]) if type(values[i]) is not bool else int(values[i])) for i in order]
            known = [(d, v) for d, v in series_data if v is not None]
            title, unit = _describe_feature(field)
            result["features"].append({"id": field, "title": title, "unit": unit,
                "effective_date": known[-1][0] if known else None, "value": known[-1][1] if known else None,
                "observation_count": len(known)})
            if series == field:
                result["series"] = {"id": field, "title": title, "unit": unit,
                    "rows": [{"date": d, "value": v} for d,v in series_data]}
        return result
    except (OSError, KeyError, TypeError, ValueError):
        result["status"] = "unavailable"
        return result
