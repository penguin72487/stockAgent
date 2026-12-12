import json
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pytest

from stockagent.live import tw_signal_research as research
from stockagent.live.dashboard_access import permitted_path, project_html
from stockagent.live.public_dashboards import public_paper_signal_key


DAY = "2026-11-24"
NOW = datetime.fromisoformat(f"{DAY}T18:00:00+08:00")
MARKET = "strategy_a"


@pytest.mark.parametrize("query", ["symbol=../../etc/passwd", "symbol=2330&symbol=2317", "symbol=2330&date=20261124",
    "symbol=2330&view=admin", "symbol=TFX", "symbol=2330&mode=../a", "symbol=2330&signal=" + "a" * 32,
    "symbol=2330&scope=all", "symbol=2330&owner=1", "symbol=2330&date=2026-02-29"])
def test_stock_query_has_a_closed_scope(query):
    with pytest.raises(ValueError):
        research.stock_research_query(query)


def test_opaque_link_keeps_leading_zero_and_cannot_address_local_paths():
    q = research.stock_research_query(f"symbol=0050.TW&date={DAY}&view=ledger&mode={MARKET}&signal={'3' * 32}")
    assert q == {"symbol": "0050", "date": DAY, "view": "ledger", "mode": MARKET, "signal": "3" * 32}
    assert research.normalize_symbol("00929.TWO") == "00929"
    assert research.normalize_symbol("2330_DL") == ""
    assert research._session({}, NOW, None) is None
    with pytest.raises(ValueError):
        research._session({"date": "2026-11-25"}, NOW, DAY)
    assert research.stock_history_query(f"symbol=0050&date={DAY}") == {"symbol": "0050", "date": DAY}
    with pytest.raises(ValueError):
        research.stock_history_query(f"symbol=0050&date={DAY}&view=opening")


def test_public_private_features_and_staged_asset_do_not_mix():
    endpoint = "/tw-day-trade/api/research-features"
    assert permitted_path(endpoint, audience="owner")
    assert not permitted_path(endpoint, audience="member")
    assert not permitted_path(endpoint, audience="public")
    assert not permitted_path("/tw-day-trade/stock/", audience="public")
    assert not permitted_path("/tw-day-trade/market/", audience="member")
    assert b"stockagent-stock-research" not in project_html(b"<html><head></head></html>")
    assert b'stockagent-stock-research" content="v1"' in project_html(b"<html><head></head></html>", stock_research=True, audience="owner")
    assert b'stockagent-stock-research' not in project_html(b"<html><head></head></html>", stock_research=True, audience="member")


@pytest.mark.parametrize("phase,clock", [("preopen", "08:31:00"), ("futures_preopen", "08:45:10"), ("close", "16:00:00")])
def test_historical_reference_uses_only_its_committed_phase_and_revision(tmp_path, monkeypatch, phase, clock):
    from stockagent.live import score_attribution_store as store
    from stockagent.live.tw_day_trade_daily_references import ReferenceGeneration, REFERENCE_HEADS, publish_reference
    from stockagent.live.tw_day_trade_futures_preview import CONTRACT as FUTURES

    sid = "phase-" + phase
    ready = datetime.fromisoformat(f"{DAY}T{clock}+08:00")
    published = ready + timedelta(seconds=1)
    price_day = DAY if phase == "close" else "2026-11-23"
    generation = ReferenceGeneration(phase, DAY, price_day, "c" * 64, ready.isoformat(),
                                     "d" * 64 if phase == "futures_preopen" else None)
    root = tmp_path / "signals"
    artifact = root / DAY / sid
    artifact.mkdir(parents=True)
    summary = {"market": MARKET, "signal_id": sid, "asof_date": ready.isoformat(),
               "signal_started_at": ready.isoformat(), "signal_ready_at": ready.isoformat(),
               "artifact_published_at": ready.isoformat(), "execution_mode": "tw_day_trade",
               "execution_preview_only": True, "day_trade_model_observation": "session_open",
               "price_source": "panel_close", "price_data_date": price_day,
               "signal_price_contract": {"opening_execution_eligible": False}}
    if phase == "futures_preopen":
        summary["futures_preview"] = {"contract": FUTURES, "input_generation": "d" * 64,
                                       "used_count": 1, "observed_count": 1, "subscription_count": 1}
    store.write_private_json(artifact / "summary.json", summary)
    store.write_private_json(artifact / "execution_weights.json", {"schema_version": 1, "market": MARKET,
        "signal_id": sid, "rows": [{"symbol": "2330", "target_weight": .2, "score": .1875},
                                    {"symbol": "2317", "target_weight": 0., "score": .1875}]})
    key = public_paper_signal_key({"market": MARKET, "session_date": DAY, "signal_id": sid})
    monkeypatch.setattr(research, "_root", lambda *_: root)
    config = SimpleNamespace(label="ref", enabled=True, day_trade_simulation_enabled=True)
    monkeypatch.setattr(research, "load_market_configs", lambda *_: {MARKET: config})
    monkeypatch.setattr(research, "build_published_signal_snapshot", lambda **_: {})
    query = {"symbol": "2330", "date": DAY, "mode": MARKET, "signal": key, "view": phase}
    def read(overrides=None, owner=True):
        return research.build_stock_research(repo=tmp_path, state_dir=tmp_path,
            query={**query, **(overrides or {})}, owner=owner, now=published + timedelta(hours=2))

    assert read()["decision_state"] == "linked_revision_unavailable"
    assert publish_reference(root, market=MARKET, generation=generation,
                             summary_path=artifact / "summary.json", observed_at=published)
    pointer = store.read_object(root / REFERENCE_HEADS[phase], 65536)
    vault = store.attribution_root(tmp_path)
    store.write_private_json(store.reference_commit_path(vault, MARKET, DAY, phase, key), pointer)
    header = store.revision_directory(vault, MARKET, DAY, key) / "capture.json"
    capture = {"contract": store.CAPTURE_CONTRACT, "market": MARKET, "day": DAY, "key": key,
               "status": "captured", "phase": phase}
    store.write_private_json(header, capture)
    got = read()
    assert got["published_modes"] == 1 and got["models"][0]["key"] == key
    assert got["models"][0]["score_attribution"]["status"] == "pending"
    assert read(owner=False)["models"][0]["score_attribution"] == {"status": "restricted"}
    missing = read({"signal": "0" * 32})
    assert missing["decision_state"] == "linked_revision_unavailable" and not missing["models"]
    assert read({"symbol": "2317", "signal": None})["decision_state"] == "no_nonzero_target_in_verified_publications"
    store.write_private_json(header, {**capture, "phase": "opening"})
    assert read()["models"][0]["score_attribution"]["status"] == "source_changed"


def _decision(root, sid, index, parent, model_weight, overlay, *, fixed="a", restricted=False):
    directory = root / DAY / sid
    directory.mkdir(parents=True)
    kind = {"opening_execution_eligible": True, "model_observation": "session_open"}
    weights = {"schema_version": 1, "market": MARKET, "signal_id": sid, "rows": [
        {"symbol": "2330", "target_weight": -0.25, "model_weight": model_weight,
         "score": -1.4, "raw_score": -1.2, "model_input_price_basis": "session_open", "model_input_price": 98765,
         "private_paths": ["/not/for/http"], "can_buy": True, "can_sell": True, "tradable": True}]}
    summary = {"signal_id": sid, "market": MARKET, "asof_date": DAY, "execution_mode": "tw_day_trade",
        "artifact_published_at": f"{DAY}T09:00:0{index + 1}+08:00", "checkpoint_fingerprint": "checkpoint-proof",
        "config_fingerprint": "config-proof", "price_source": "tw", "day_trade_model_observation": "session_open",
        "live_session_open_feature_applied": True, "signal_price_contract": kind,
        "opening_signal_revision": {"index": index, "parent_signal_id": parent, "root_signal_id": "original"},
        "opening_feature_pair_input": {"schema_version": 1, "column": 10, "fixed_inputs": fixed * 64, "overlay": overlay * 64},
        "model_explanation": {"feature_proxy_publication_allowed": not restricted}}
    for name, obj in (("summary.json", summary), ("execution_weights.json", weights)):
        (directory / name).write_text(json.dumps(obj))
    return directory / "summary.json"


def _evidence(sid, view="opening"):
    trace = public_paper_signal_key({"market": MARKET, "session_date": DAY, "signal_id": sid})
    return {"market": MARKET, "identity_date": DAY, "key": trace, "raw_symbol": "2330",
            "target_weight": -0.25, "view": view}


def test_only_exact_same_inputs_except_for_opening_column_produce_a_measured_effect(tmp_path):
    _decision(tmp_path, "original", 0, None, -0.1, "b")
    current = _decision(tmp_path, "rev1", 1, "original", -0.28, "c")
    evidence = _evidence("rev1")
    got = research._open_artifact(tmp_path, tmp_path, current, evidence, owner=False, now=NOW)
    assert got["observed_input_basis"] == "session_open"
    assert got["feature_state"] == "measured_opening_change"
    assert got["feature_effects"][0]["delta_weight"] == pytest.approx(-0.18)
    assert got["feature_effects"][0]["scope"] == "full_universe_last_row_opening_gap_only"
    assert not any(secret in json.dumps(got) for secret in ("98765", "/not/for/http", "checkpoint-proof"))
    assert research._open_artifact(tmp_path, tmp_path, current, _evidence("different"), owner=True, now=NOW) is None
    out = research._open_artifact(tmp_path, tmp_path, current, _evidence("rev1", "replay"), owner=True, now=NOW)
    assert out["feature_effects"] == []


def test_unmatched_basis_or_private_inputs_do_not_claim_attribution(tmp_path):
    _decision(tmp_path, "original", 0, None, -0.1, "b")
    current = _decision(tmp_path, "diff", 1, "original", -0.3, "c", fixed="d")
    no_match = research._open_artifact(tmp_path, tmp_path, current, _evidence("diff"), owner=True, now=NOW)
    assert no_match["feature_state"] == "pair_unverified"
    restricted = _decision(tmp_path, "private", 1, "original", -0.3, "c", restricted=True)
    assert research._open_artifact(tmp_path, tmp_path, restricted, _evidence("private"), owner=False, now=NOW)["feature_state"] == "withheld"
    assert research._open_artifact(tmp_path, tmp_path, restricted, _evidence("private"), owner=True, now=NOW)["feature_effects"]


@pytest.mark.parametrize("captured", [False, True])
def test_historical_link_preserves_exact_publication_over_later_rows(tmp_path, monkeypatch, captured):
    from contextlib import nullcontext
    from types import SimpleNamespace

    day = "2026-11-23"
    picked = {"market":MARKET,"session_date":day,"symbol":"2330","signal_id":"older",
        "target_weight":-.125,"signal_at":day+"T09:00:01+08:00","score":-.2}
    newer = {**picked,"signal_id":"newer","signal_at":day+"T09:03:01+08:00","score":-7.}
    key = public_paper_signal_key(picked)
    config = SimpleNamespace(enabled=True,day_trade_simulation_enabled=True,label="mode")
    monkeypatch.setattr(research,"load_market_configs", lambda _: {MARKET:config})
    monkeypatch.setattr(research,"_root",lambda *_:tmp_path)
    monkeypatch.setattr(research,"_captured_opening_revision", lambda *args,**kw:
        {"key":key,"market":MARKET,"label":"mode","signal_at":picked["signal_at"],"score":-.2,
         "origin":"published"} if captured else None)
    monkeypatch.setattr(research,"captured_paper_read_guard",lambda *a,**kw: nullcontext())
    monkeypatch.setattr(research,"build_dashboard_signal_page", lambda **kw:{"signals":[newer,picked]})
    cards, status, *_ = research._stock_decisions(tmp_path,tmp_path,symbol="2330",day=day,
        view="opening",selected_mode=MARKET,selected_key=key,now=NOW,owner=True)
    assert status == "observed" and len(cards) == 1
    assert cards[0]["key"] == key and cards[0]["score"] == -.2
    assert cards[0]["origin"] == ("published" if captured else "ledger")


def test_older_price_basis_projects_only_allowed_compact_fields(tmp_path):
    import pyarrow as pa
    from pyarrow import parquet as pq

    summary = _decision(tmp_path, "older", 0, None, -0.1, "b")
    weights = summary.with_name("execution_weights.json")
    obj = json.loads(weights.read_text())
    del obj["rows"][0]["model_input_price_basis"]
    weights.write_text(json.dumps(obj))
    sidecar = {"symbol": "2330", "target_weight": -0.25, "model_input_price_basis": "session_open",
               "model_input_price_source_date": DAY, "private_bid": 98765.5}
    pq.write_table(pa.Table.from_pylist([sidecar]), summary.with_name("target_weights.parquet"))
    result = research._open_artifact(tmp_path, tmp_path, summary, _evidence("older"), owner=False, now=NOW)
    assert result["observed_input_basis"] == "session_open" and result["observed_input_date"] == DAY
    assert "98765" not in json.dumps(result)


def test_consensus_counts_each_stock_once_and_each_mode_once():
    result = research._consensus({"modes": [{"market": m, "label": m, "status": "published"} for m in ("a", "b")],
        "rows": [{"market": m, "symbol": s, "side": side} for m,s,side in (
            ("a", "0050", "long"), ("a", "0050.TW", "long"), ("b", "0050", "short"),
            ("a", "2330", "short"), ("a", "2330.TW", "long"), ("b", "2317", "short"),
            ("missing", "6666", "long"))]})
    assert result["targeted_symbols"] == 2 and result["excluded_ambiguous_targets"] == 1
    assert result["distribution"] == {"long_only": 0, "short_only": 1, "mixed": 1}
    assert result["symbols"][0]["symbol"] == "0050" and result["symbols"][0]["long"] == 1


def test_forex_uses_native_observation_date_despite_repeated_recent_downloads(tmp_path):
    import pyarrow as pa
    from pyarrow import parquet as pq

    def row(day, native, value, *, tag=research._FX_RESOURCE):
        return {"date": day, "日期": native, "NTD/USD": value, "_resource": tag, "_data_gov_id": "7232",
            "_dataset": "cbc_usdtwd_closing_rate", "_source": "data.gov.tw", "_url": "https://www.cbc.gov.tw/input",
            "_downloaded_at_utc": f"{day}T17:00:00+08:00"}
    table = pa.Table.from_pylist([row("2026-11-23", "20261120", "31.2"), row(DAY, "20261120", "31.2"),
        row(DAY, "20261123", "31.8"), row(DAY, "20261124", "99", tag="monthly")])
    pq.write_table(table, tmp_path / "cbc_usdtwd_closing_rate.parquet")
    series = research._public_macro_series(tmp_path, day=DAY, now=NOW, spec=research._MACRO_SERIES[1])
    assert [(r["date"], r["value"]) for r in series["rows"]] == [("2026-11-20", 31.2), ("2026-11-23", 31.8)]
    # Selecting an earlier date must not adopt a subsequently downloaded
    # series, even though the observation keys in that CSV are earlier.
    past = research._public_macro_series(tmp_path, day="2026-11-22", now=NOW, spec=research._MACRO_SERIES[1])
    assert past["rows"] == []


def test_date_projection_prunes_scans_but_keeps_unread_member_integrity(tmp_path, monkeypatch):
    import pyarrow as pa
    from stockagent.data.partitioned_parquet import ParquetSource, write_partitioned_table
    from stockagent.data_sync import cache_capacity

    controls = tmp_path / "capacity-controls"
    controls.mkdir()
    monkeypatch.setattr(cache_capacity, "CONTROL_ROOT", controls)
    monkeypatch.setattr(cache_capacity, "_admit_backing_volume", lambda *_: {})

    path = tmp_path / "observations.parquet"
    days = [date(2026, 1, 2), date.fromisoformat(DAY), date.fromisoformat(DAY)]
    table = pa.table({"date": pa.array(days, type=pa.date32()), "symbol": ["2330", "0050", "2330"],
                      "value": [1, 2, 3]})
    write_partitioned_table(table, path.with_suffix(".parquet.manifest.json"), period="month",
                            date_column="date", source_identity={"source": "fixture"})
    with ParquetSource(path) as snapshot:
        only = research.read_verified_date_projection(snapshot, start=DAY, end=DAY, columns=["value"],
                                                        symbol_column="symbol", symbols={"2330"})
        assert only.to_pylist() == [{"value": 3}]
        older = snapshot.members[0]
    # Even an out-of-window member is still part of the canonical proof.
    older.chmod(0o644)
    with pytest.raises(ValueError, match="member content proof"):
        with ParquetSource(path):
            pass


def test_research_features_do_not_mix_stock_market_or_coerce_null(tmp_path):
    import pyarrow as pa
    from pyarrow import parquet as pq

    root = tmp_path / "data_tw_public/features"
    root.mkdir(parents=True)
    path = root / "tw_public_stock_daily.parquet"
    eps, fx = "twpub_financial_eps", "twpub_usdtwd_raw"
    pq.write_table(pa.Table.from_pylist([{"date": date.fromisoformat(d), "symbol": s, eps: e, fx: f} for d,s,e,f in (
        ("2026-11-22", "0050", 0., 2222.), (DAY, "0050", None, 3333.), (DAY, "__MARKET__", 999., 32.),
        (DAY, "2330", 4., None), ("2026-11-25", "0050", 123., None))]), path)
    path.with_suffix(".summary.json").write_text(json.dumps({"feature_columns": [eps, fx], "rule_columns": [], "market_symbol": "__MARKET__"}))
    query = {"scope": "stock", "date": DAY, "symbol": "0050", "group": "financials", "feature": eps}
    values = research.build_panel_research(repo=tmp_path, query=query, now=NOW)
    assert values["features"][0]["value"] == 0.
    assert [r["value"] for r in values["series"]["rows"]] == [0., None]
    assert [entry["id"] for entry in values["features"]] == [eps]
    common = research.build_panel_research(repo=tmp_path, query={"scope": "market", "date": DAY, "group": "fx_rates"}, now=NOW)
    assert [entry["value"] for entry in common["features"]] == [32.]
    directory = research.build_panel_research(repo=tmp_path, query={"scope":"stock","date":DAY,"symbol":"0050"}, now=NOW)
    assert directory["catalogue"] == [{"id":eps,"group":"financials","title":"每股盈餘"}]
    assert not directory["features"] and directory["series"] is None


def test_mode_coverage_does_not_call_yesterdays_head_no_target(tmp_path, monkeypatch):
    from types import SimpleNamespace
    names = ("current","old","pending","no-clock","disabled")
    configs = {m:SimpleNamespace(enabled=m!="disabled",day_trade_simulation_enabled=True,label=m) for m in names}
    monkeypatch.setattr(research,"load_market_configs",lambda _: configs)
    monkeypatch.setattr(research,"dashboard_session_clock",lambda _: {"display_session_date":DAY})
    def published(m, stamp):
        return {"market":m,"status":"published","signal_ready_at":stamp}
    monkeypatch.setattr(research,"build_published_signal_snapshot",lambda **kw: {
        "modes":[published("current",NOW.isoformat()),published("old","2026-11-23T09:00:00+08:00"),
                 published("no-clock",None),published("disabled",NOW.isoformat())],"rows":[]})
    page=research.build_stock_research(repo=tmp_path,state_dir=tmp_path,query={"symbol":"2330"},owner=False,now=NOW)
    assert page["configured_modes"]==4 and page["published_modes"]==1
    assert {r["market"]:r["state"] for r in page["mode_coverage"]}=={
        "current":"no_target","old":"unverified","pending":"unverified","no-clock":"unverified"}


def test_public_fact_read_models_keep_scope(tmp_path, monkeypatch):
    from stockagent.live import tw_research_profile, tw_research_macro
    monkeypatch.setattr(research, "dashboard_session_clock",lambda _:{"display_session_date":None})
    monkeypatch.setattr(tw_research_profile,"build_security_profile",lambda *a,**kw: pytest.fail("unknown session"))
    empty=research.build_official_research_facts(repo=tmp_path,query={"symbol":"0050"},market=False,now=NOW)
    assert not empty["fields"] and empty["symbol"]=="0050" and empty["session_date"] is None
    monkeypatch.setattr(tw_research_macro,"build_macro_observations",lambda root,*,day,now:[{"day":day}])
    facts=research.build_official_research_facts(repo=tmp_path,query={"date":DAY},market=True,now=NOW)
    assert facts=={"contract":"tw_official_macro_v1","read_only":True,"session_date":DAY,"observations":[{"day":DAY}]}
    with pytest.raises(ValueError):
        research.market_research_query("symbol=0050")
    with pytest.raises(ValueError):
        research.stock_history_query("symbol=0050&role=owner")


def test_feature_titles_preserve_unknown_ids_and_transforms():
    assert research._describe_feature("twpub_company_paidin_capital_log")==("實收資本額・對數尺度","來源尺度")
    assert research._describe_feature("private_axis_raw")[0]=="private_axis_raw"
