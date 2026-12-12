from datetime import datetime, timedelta
import json

import pytest

from scripts.observe_tw_day_trade_signal_phases import (
    EXPECTED, TAIPEI, WINDOWS, browser_request_against_publication, evaluate_capture, evaluate_rollover_capture, latency_target_readback,
    public_http_503_observation, public_http_availability, record_http_status,
)
from scripts.tw_signal_phase_evidence import (
    INPUT_DISPATCH_CONTRACT, ReferenceSourceWitness, native_discord_warmup_evidence,
    opening_log_anchor, opening_log_window, opening_revision_summary_path,
    opening_stage, reference_stage,
)


def test_rollover_keeps_prior_close_separate_from_an_opening_publication():
    day, prior = "2026-12-04", "2026-12-03"
    start = datetime.fromisoformat(day+"T08:00:00+08:00")
    observed = start + timedelta(milliseconds=850)
    models = [{"market":market, "public_signal_key":f"{index:032x}", "status":"published",
               "reference_only":True, "opening_execution_eligible":False, "execution_preview_only":True,
               "target_count":0, "price_data_date":prior, "signal_ready_at":prior+"T13:42:00+08:00",
               "reference_published_at":prior+"T13:42:01+08:00"}
              for index, market in enumerate(sorted(EXPECTED))]
    view = {"painted_at":observed.isoformat(), "follow":True, "rollover_label":"跟隨最新交易日（08:00 切換）",
            "start":day, "end":day, "phase":"close", "label":f"盤後收盤參考 · {prior} · 8/8 模式已發布",
            "rendered":True, "roster":sorted(EXPECTED), "modes":models,
            "rendered_modes":{market:{"text":f"已發布 · {prior} 收盤價 · 13:42:00 · 0 筆",
                                      "paper_registration":"not_applicable"} for market in EXPECTED}}
    switched, first, missing = evaluate_rollover_capture(view, prior=prior, start=start, observed=observed)
    assert switched and len(first)==8 and not missing
    assert all(not m["new_signal_at_rollover"] and m["rollover_to_visible_ms"]==850 for m in first.values())
    assert not evaluate_rollover_capture(view | {"follow":False}, prior=prior, start=start, observed=observed)[0]
    assert not evaluate_rollover_capture(view | {"start":prior}, prior=prior, start=start, observed=observed)[0]
    assert not evaluate_rollover_capture(view | {"phase":"opening"}, prior=prior, start=start, observed=observed)[1]
    models[0]["price_data_date"] = day
    switched, first, missing = evaluate_rollover_capture(view, prior=prior, start=start, observed=observed)
    assert switched and len(first)==7 and set(missing)=={models[0]["market"]}


def test_gateway_failures_and_recovery_are_independent_from_503():
    origin = "https://example.org/tw-day-trade/"
    observed = {}
    assert public_http_availability(observed)["no_5xx_verified"] is False
    for route,code in (("published-signals",502),("notifications",504),("notifications",504),
                       ("updates",500),("published-signals",200),("notifications",200)):
        record_http_status(observed,page_url=origin,response_url=origin+"api/"+route,status=code)
    actual=public_http_availability(observed)
    assert actual["http_5xx_count"] == 4 and actual["no_503_verified"] and not actual["no_5xx_verified"]
    assert actual["http_5xx_by_endpoint"]["notifications"] == {"504":2}
    window=observed["public_http_error_windows"]["notifications"]["504"]
    assert window["first_observed_at"] <= window["last_observed_at"]


def test_public_error_samples_only_loopback_liveness_not_prices_or_readiness(monkeypatch):
    from scripts import observe_tw_day_trade_signal_phases as observer
    class Offline:
        def __init__(self,host,port,timeout):
            assert (host,port)==("127.0.0.1",8770) and timeout<1
        def request(self,method,path):
            assert (method,path)==("GET","/healthz")
            raise ConnectionRefusedError()
        def close(self):pass
    monkeypatch.setattr(observer,"HTTPConnection",Offline)
    actual=observer._public_origin_sample("notifications",502)
    assert actual["local_transport_error"]=="ConnectionRefusedError"
    assert "local_http_status" not in actual and actual["scope"].endswith("not_data_or_execution")


def test_phase_observer_counts_real_core_503_even_when_later_request_recovers():
    proof = {}
    page = "https://example.org/tw-day-trade/"
    statuses = [
        (page, 503), (page, 200), (page + "api/published-signals", 503),
        (page + "api/published-signals?session=2026-11-30", 200),
        (page + "api/updates", 200), (page + "api/history", 503),
        ("https://other.example.org/tw-day-trade/api/notifications", 503),
    ]
    for url, code in statuses:
        record_http_status(proof, page_url=page, response_url=url, status=code)
    assert public_http_503_observation(proof) == {
        "observed_responses": 5, "http_503_count": 2, "preview_200_observed": True,
        "no_503_verified": False,
    }
    assert public_http_503_observation({})["preview_200_observed"] is False
    successful = {}
    record_http_status(successful, page_url=page, response_url=page+"api/published-signals", status=200)
    assert public_http_503_observation(successful)["no_503_verified"] is True


def test_native_warmup_requires_current_process_complete_roster_and_residency(tmp_path):
    _, start, _ = capture_for("opening")
    path = tmp_path / "artifacts/discord_bot/service_status.json"
    path.parent.mkdir(parents=True)
    now = start + timedelta(seconds=1)
    warm = {"status": "ready", "run_id": "fresh", "market_count": len(EXPECTED), "ready_count": len(EXPECTED),
        "model_cache_resident_ready": True, "started_at": (start - timedelta(minutes=4)).isoformat(),
        "completed_at": (start - timedelta(minutes=1)).isoformat(),
        "markets": [{"market": market, "status": "ready", "checkpoint_fingerprint": "expected"}
                    for market in sorted(EXPECTED)]}
    status = {"updated_at": start.isoformat(), "run_started_at": (start - timedelta(hours=1)).isoformat(),
        "run_id": "fresh", "discord_connected": True, "simulation_only": True, "production_order_possible": False,
        "startup_inference_warmup": warm}
    def witness():
        path.write_text(json.dumps(status))
        return native_discord_warmup_evidence(tmp_path, EXPECTED, now=now)
    assert witness()["status"] == "accepted_all_current_resident_modes"
    warm["model_cache_resident_ready"] = False
    assert witness()["status"] == "warmup_not_accepted"
    warm["status"] = "pending"
    assert witness()["status"] == "pending"
    warm["run_id"] = "retired"
    assert witness()["status"] == "warmup_not_current_paper_owner"


def test_latency_target_distinguishes_scheduled_wait_clock_gaps_and_slow_paint():
    first, second, third, fourth, *no_evidence = sorted(EXPECTED)
    timings = {
        first: {"state": "measured", "data_ready_to_visible_ms": 60001.5,
                "intentional_wait_for_phase_ms": 59800, "published_to_visible_ms": 199},
        second: {"state": "measured", "data_ready_to_visible_ms": 1400,
                 "published_to_visible_ms": 1001},
        third: {"state": "quote_snapshot_only_no_input_dispatch", "data_ready_to_visible_ms": 9,
                "published_to_visible_ms": 900},
        fourth: {"state": "measured", "data_ready_to_visible_ms": 200,
                 "first_visible_matches_native_first": False, "published_to_visible_ms": 4},
    }
    report = latency_target_readback(timings, sample_only=False)
    assert report["target_ms"] == 1000 and not report["diagnostic_only"]
    assert timings[first]["phase_admitted_to_visible_ms"] == 201.5
    assert report["data_ready_to_visible_ms"]["over_target"] == [first, second]
    assert report["phase_admitted_to_visible_ms"]["within_target"] == [first]
    assert report["published_to_visible_ms"]["within_target"] == [first, third]
    assert report["data_ready_to_visible_ms"]["unverified"] == [third, fourth, *no_evidence]
    assert report["published_to_visible_ms"]["over_target"] == [second]


def capture_for(phase):
    day = "2026-11-18"
    start = datetime.combine(datetime.fromisoformat(day).date(), WINDOWS[phase][0], TAIPEI)
    offset = timedelta(seconds=8 if phase=="futures_preopen" else 0)
    painted = start + offset + timedelta(seconds=3)
    reference = phase != "opening"
    price_day = "2026-11-17" if phase in ("preopen","futures_preopen") else day
    source_at = start + offset + timedelta(seconds=1)
    if phase == "preopen":
        source_at = start - timedelta(minutes=1)
    modes = [{"market": market, "status": "published", "target_count": 0,
              "public_signal_key": f"{index:032x}", "price_data_date": price_day,
              "execution_preview_only": True, "completed_session_calculation": reference,
              "publication_channel": "reference" if reference else "opening",
              "reference_phase": phase if reference else None,
              "reference_session_date": day, "stale": False,
              "reference_only": reference, "opening_execution_eligible": not reference,
              "source_accepted_at": source_at.isoformat(),
              "futures_input_count": 6 if phase=="futures_preopen" else None,
              "signal_ready_at": (start + offset + timedelta(seconds=1)).isoformat(),
              "artifact_published_at": (start + offset + timedelta(seconds=2)).isoformat(),
              "reference_published_at": (start + offset + timedelta(seconds=2.5)).isoformat()}
             for index, market in enumerate(sorted(EXPECTED))]
    return {"roster": sorted(EXPECTED), "simulated": True, "visible": True, "session_date": day,
            "schedule": {"expected_close_date": day, "expected_preopen_session": day,
                         "previous_price_date": "2026-11-17"},
            "painted_at": painted.isoformat(), "target_count": 0,
            "count_text": f"{day} · " + (f"{len(EXPECTED)}/{len(EXPECTED)} 模式 · 0 筆" if reference else "0 / 0 筆"),
            "rendered_head": [], "expected_head": [], "opening_status_visible": sorted(EXPECTED),
            "modes": modes, **({"preview_phase":phase,"futures_status_visible":sorted(EXPECTED),
              "count_text":"08:45 個股期貨參考 · 2026-11-18 · 8/8 模式已發布 · 0 筆"} if phase=="futures_preopen" else {})
            }, start, painted + timedelta(milliseconds=20)


@pytest.mark.parametrize("phase", WINDOWS)
def test_accepts_all_eight_even_if_model_has_no_nonzero_target(phase):
    assert len(EXPECTED) == 8 and "tw_day_trade_unit_mgda_projection_l1" in EXPECTED
    capture, start, observed = capture_for(phase)
    verified, missing, state = evaluate_capture(capture, phase=phase, start=start, observed=observed)
    assert set(verified) == EXPECTED and not missing and state == "browser_captured"
    assert {proof["clock_to_browser_ms"] for proof in verified.values()} == {11000.0 if phase=="futures_preopen" else 3000.0}


@pytest.mark.parametrize(("phase", "label"), [
    ("close", "盤後收盤參考"), ("preopen", "08:30 盤前參考"), ("futures_preopen","08:45 個股期貨參考"), ("opening", "開盤／盤中訊號"),
])
def test_primary_panel_must_show_the_observed_phase_not_a_fallback(phase, label):
    capture, start, observed = capture_for(phase)
    capture.update(preview_phase=phase, count_text=f"{label} · 2026-11-18 · 8/8 模式已發布 · 0 筆")
    verified, missing, state = evaluate_capture(capture, phase=phase, start=start, observed=observed)
    assert set(verified) == EXPECTED and not missing and state == "browser_captured"
    capture["preview_phase"] = "close" if phase != "close" else "opening"
    verified, _, state = evaluate_capture(capture, phase=phase, start=start, observed=observed)
    assert not verified and state == "primary_preview_not_in_phase"


def test_physical_preview_cannot_borrow_previous_preview_count_or_future_cut():
    phase="futures_preopen"; capture,start,observed=capture_for(phase)
    mode=capture["modes"][0]; market=mode["market"]
    for count in (0, True, 1025):
        mode["futures_input_count"]=count
        rows,blocked,_=evaluate_capture(capture,phase=phase,start=start,observed=observed)
        assert market not in rows and blocked[market]=="physical_futures_reference_not_rendered"
    mode["futures_input_count"]=6
    capture["futures_status_visible"].remove(market)
    assert market not in evaluate_capture(capture,phase=phase,start=start,observed=observed)[0]
    capture["futures_status_visible"].append(market)
    mode["source_accepted_at"]=start.isoformat()
    assert market not in evaluate_capture(capture,phase=phase,start=start,observed=observed)[0]
    mode["source_accepted_at"]=(start+timedelta(seconds=8)).isoformat()
    valid=evaluate_capture(capture,phase=phase,start=start,observed=observed)[0][market]
    spans=reference_stage(valid,phase=phase,phase_start=start,close_panels={})
    assert spans["admission_to_publication_ms"]==2500.0 and spans["data_ready_to_visible_ms"]==3000.0


def test_mixed_opening_preview_certifies_only_published_modes_not_unbooked_calculations():
    capture,start,observed=capture_for("opening")
    for mode in capture["modes"][2:]:
        mode["status"]="waiting"
    text="開盤／盤中訊號 · 2026-11-18 · 2/8 模式已發布 · 0 筆；另 6 模式已算出目標，執行待對帳"
    capture.update(preview_phase="opening",calculated_count=6,count_text=text)
    rows,missing,state=evaluate_capture(capture,phase="opening",start=start,observed=observed)
    assert state=="browser_captured" and len(rows)==2 and len(missing)==6
    capture["calculated_count"]=5
    assert evaluate_capture(capture,phase="opening",start=start,observed=observed)[2]=="phase_summary_not_rendered"


@pytest.mark.parametrize(("phase", "updates", "reason"), [
    ("close", {"reference_phase": None}, "not_current_certified_reference"),
    ("close", {"stale": True}, "stale"),
    ("preopen", {"price_data_date": "2026-11-16"}, "wrong_price_session_or_not_preview"),
    ("preopen", {"source_accepted_at": "2026-11-17T18:00:00+08:00"}, "invalid_clock_or_outside_phase"),
    ("preopen", {"signal_ready_at": "2026-11-18T08:29:59+08:00"}, "invalid_clock_or_outside_phase"),
    ("opening", {"publication_channel": "reference"}, "opening_version_not_rendered"),
    ("opening", {"artifact_published_at": "2026-11-18T09:00:04+08:00"}, "invalid_clock_or_outside_phase"),
])
def test_phase_and_clock_rejection_is_per_mode(phase, updates, reason):
    capture, start, observed = capture_for(phase)
    target = capture["modes"][0]
    target.update(updates)
    if target.get("stale"):
        capture["count_text"] = capture["count_text"].replace(
            f"{len(EXPECTED)}/{len(EXPECTED)}", f"{len(EXPECTED) - 1}/{len(EXPECTED)}")
    verified, missing, state = evaluate_capture(capture, phase=phase, start=start, observed=observed)
    assert len(verified) == len(EXPECTED) - 1 and missing == {target["market"]: reason} and state == "browser_captured"


@pytest.mark.parametrize(("mutation", "reason"), [
    ({"roster": sorted(EXPECTED)[1:]}, "unexpected_public_roster"),
    ({"session_date": "2026-11-17"}, "other_session_or_observation_clock"),
    ({"visible": False}, "browser_render_or_contract_not_confirmed"),
    ({"rendered_head": ["other version"]}, "browser_render_or_contract_not_confirmed"),
    ({"count_text": "讀取中"}, "phase_summary_not_rendered"),
    ({"simulated": False}, "browser_render_or_contract_not_confirmed"),
])
def test_http_or_snapshot_alone_does_not_prove_rendered_phase(mutation, reason):
    capture, start, observed = capture_for("opening")
    capture.update(mutation)
    verified, missing, state = evaluate_capture(capture, phase="opening", start=start, observed=observed)
    assert not verified and set(missing) == EXPECTED and state == reason


def test_preopen_publish_at_final_arm_time_does_not_pass():
    capture, start, _ = capture_for("preopen")
    observed = start.replace(minute=45, second=1)
    capture["painted_at"] = observed.isoformat()
    capture["modes"][0]["reference_published_at"] = "2026-11-18T08:45:00+08:00"
    verified, missing, state = evaluate_capture(capture, phase="preopen", start=start, observed=observed)
    assert len(verified) == len(EXPECTED) - 1 and len(missing) == 1 and state == "browser_captured"


def _append_rows(log, *rows):
    with log.open("ab") as stream:
        for row in rows:
            stream.write(json.dumps(row).encode() + b"\n")


def _opening_native(start, market, signal_id, after_ms):
    at = lambda ms: (start + timedelta(milliseconds=ms)).isoformat()
    return {"source": "discord_scheduled_signal", "schedule_key": f"{start.date()}:{market}",
        "status": "ready", "simulation_only": True, "session_date": start.date().isoformat(), "market": market,
        "gate_at": start.isoformat(), "signal_id": signal_id, "input_dispatch_clock_contract": INPUT_DISPATCH_CONTRACT,
        "input_result_ready_at": at(after_ms + 100), "signal_ready_at": at(after_ms + 400),
        "artifact_published_at": at(after_ms + 500), "recorded_at": at(after_ms + 501),
        "price_receipt_timing": {"quality": "observed_reused_snapshot", "coverage_receipt_at": at(after_ms + 200)}}


def test_opening_joins_only_new_journal_bytes_by_exact_visible_mode_and_version(tmp_path):
    from stockagent.live.public_dashboards import public_paper_signal_key

    market = sorted(EXPECTED)[0]
    _, start, observed = capture_for("opening")
    log = tmp_path / "opening.jsonl"
    _append_rows(log, _opening_native(start, market, "not-in-observation", 0))
    anchor = opening_log_anchor(log)
    first_row = _opening_native(start, market, "first", 50)
    visible_row = _opening_native(start, market, "same-version-as-browser", 250)
    key = public_paper_signal_key(visible_row)
    web = {"key": key, "signal_ready_at": visible_row["signal_ready_at"],
           "published_at": (start + timedelta(milliseconds=700)).isoformat(),
           "browser_painted_at": (start + timedelta(milliseconds=850)).isoformat()}
    wrong_ready = {**visible_row, "signal_ready_at": first_row["signal_ready_at"]}
    _append_rows(log, first_row, wrong_ready, visible_row)
    first, matches, _, evidence = opening_log_window(log, anchor, start=start,
        observed=observed, markets=EXPECTED, visible={market: web})
    assert first[market]["row"]["signal_id"] == "first"
    assert matches[market]["row"] == visible_row
    assert evidence["bytes_read"] == log.stat().st_size - anchor["offset"]
    assert evidence["status"] == "read"
    timing = opening_stage(start, web, matches[market])
    assert timing["state"] == "measured"
    assert timing["input_ready_basis"] == "native_input_dispatch_and_same_version_price_coverage"
    assert timing["data_ready_to_published_ms"] == 300
    assert timing["published_to_visible_ms"] == 100
    assert timing["data_ready_to_visible_ms"] == 400
    assert timing["dto_clock_to_native_publish_ms"] == 50


def test_opening_never_substitutes_ready_clock_or_hides_lead_over_durability():
    _, start, _ = capture_for("opening")
    market = sorted(EXPECTED)[0]
    row = _opening_native(start, market, "signal", 0)
    at = lambda ms: (start + timedelta(milliseconds=ms)).isoformat()
    web = {"signal_ready_at": at(400), "published_at": at(430), "browser_painted_at": at(490)}
    missing = opening_stage(start, web, None)
    assert missing["state"] == "native_input_receipt_unavailable"
    assert missing["data_ready_to_published_ms"] is None
    assert missing["published_to_visible_ms"] == 60
    exact = opening_stage(start, web, {"row": row})
    assert exact["state"] == "browser_preceded_durability_observation"
    assert exact["published_to_visible_ms"] is None and exact["browser_lead_over_durability_ms"] == 10
    del row["input_dispatch_clock_contract"]
    web["browser_painted_at"] = at(550)
    assert opening_stage(start, web, {"row": row})["state"] == "coverage_only_no_input_dispatch"


def test_revision_uses_bound_summary_clocks_but_does_not_claim_dispatch():
    _, start, _ = capture_for("opening")
    at = lambda ms: (start + timedelta(milliseconds=ms)).isoformat()
    web = {"signal_ready_at": at(400), "published_at": at(430), "browser_painted_at": at(650)}
    attempt = {"row": {"event": "opening_signal_revision", "artifact_published_at": at(430)}}
    summary = {"price_response_received_at": at(300), "execution_pointer_written_at": at(450)}
    result = opening_stage(start, web, attempt, summary=summary)
    assert result["state"] == "quote_snapshot_only_no_input_dispatch"
    assert result["data_ready_to_published_ms"] == 150
    assert result["published_to_visible_ms"] == 200
    assert result["data_ready_to_visible_ms"] == 350


def test_revision_summary_path_requires_exact_session_and_native_layout():
    market, asof = "tw_day_trade_multi_basis", "2026-11-18T09:00:02.123456+08:00"
    signal_id = f"{market}-{asof}-090002-abcdef"
    path = opening_revision_summary_path(market, signal_id, "2026-11-18")
    assert path.parts == (asof, signal_id, "summary.json")
    assert opening_revision_summary_path(market, signal_id, "2026-11-17") is None
    assert opening_revision_summary_path(market, f"{market}-../{asof}-090002-abcdef", "2026-11-18") is None


def test_paint_stages_distinguish_preview_fetch_from_frames():
    capture, start, observed = capture_for("opening")
    at = lambda ms: (start + timedelta(milliseconds=ms)).isoformat()
    capture.update(dom_updated_at=at(2900), preview_fetch={"requested_at": at(2200), "response_end_at": at(2500)})
    rows, _, _ = evaluate_capture(capture, phase="opening", start=start, observed=observed)
    result = next(iter(rows.values()))
    assert result["render_frame_ms"] == 100 and result["publication_to_dom_update_ms"] == 900
    assert result["browser_preview_fetch"]["publication_to_request_ms"] == 200
    assert result["browser_preview_fetch"]["request_to_response_end_ms"] == 300
    capture["preview_fetch"]["requested_at"] = at(1950)
    rows, _, _ = evaluate_capture(capture, phase="opening", start=start, observed=observed)
    assert "browser_preview_fetch" not in next(iter(rows.values()))


def test_paint_attributes_exact_render_request_and_does_not_treat_inflight_as_negative_latency():
    capture, start, observed = capture_for("opening")
    at = lambda ms: (start + timedelta(milliseconds=ms)).isoformat()
    capture["dom_updated_at"] = at(2900)
    capture["preview_refresh"] = {"status": 200, "requested_at": at(2300),
        "headers_at": at(2550), "decoded_at": at(2650),
        "trigger": {"transport": "poll", "revision": "a" * 64, "received_at": at(2220)}}
    rows, _, _ = evaluate_capture(capture, phase="opening", start=start, observed=observed)
    after = next(iter(rows.values()))["browser_rendering_request"]
    assert after["trigger"] == "poll" and after["notification_to_request_ms"] == 80
    assert after["publication_to_notification_ms"] == 220
    assert after["request_to_headers_ms"] == 250 and after["headers_to_decoded_ms"] == 100
    rebased = browser_request_against_publication(after, {
        "publication_clock_basis": "exact_revision_pointer_write_clock", "published_at": at(2400)})
    assert rebased["request_inflight_at_publication"] is True
    assert rebased["publication_to_request_ms"] is None
    assert rebased["publication_to_notification_ms"] is None
    assert rebased["request_to_headers_ms"] == 250
    assert browser_request_against_publication(after, {
        "publication_clock_basis": "exact_revision_pointer_write_clock", "published_at": at(2700),
    })["response_decoded_before_durable_ack"] is True
    capture["preview_refresh"]["requested_at"] = at(1800)
    rows, _, _ = evaluate_capture(capture, phase="opening", start=start, observed=observed)
    inflight = next(iter(rows.values()))["browser_rendering_request"]
    assert inflight["request_inflight_at_publication"] is True
    assert inflight["publication_to_request_ms"] is None
    assert "trigger" not in inflight


@pytest.mark.parametrize("fault", ["rotation", "cutoff", "torn"])
def test_opening_bounded_window_failures_are_not_silent(tmp_path, monkeypatch, fault):
    from scripts import tw_signal_phase_evidence as evidence

    path = tmp_path / "requests.jsonl"
    path.write_bytes(b"{}\n")
    anchor = opening_log_anchor(path)
    if fault == "rotation":
        path.rename(tmp_path / "prior.jsonl")
        path.write_bytes(b"{}\n{}\n")
        expected = "journal_generation_changed"
    elif fault == "cutoff":
        monkeypatch.setattr(evidence, "MAX_OPENING_WINDOW_BYTES", 5)
        _append_rows(path, {}, {})
        expected = "bounded_window_exceeded"
    else:
        with path.open("ab") as out:
            out.write(b'{"partial":1}')
        expected = "partial_terminal_record"
    _, start, observed = capture_for("opening")
    first, matched, _, read = opening_log_window(path, anchor, start=start,
        observed=observed, markets=EXPECTED, visible={})
    assert not first and not matched and read["status"] == expected and not read["malformed_rows"]


def test_close_records_panel_acceptance_separately_from_earlier_official_receipt(tmp_path):
    capture, start, observed = capture_for("close")
    market = capture["modes"][0]["market"]
    gate = tmp_path / "artifacts/data_refresh/tw_public/completed_session/latest.json"
    gate.parent.mkdir(parents=True)
    source = (start + timedelta(seconds=1)).isoformat()
    data = start + timedelta(seconds=1.25)
    payload = {"expected_date": capture["session_date"], "status": "ok", "after": {"current": True},
               "price_anchor": "official_session_close", "source_publication_completed_at_taipei": source,
               "completed_at_taipei": data.isoformat()}
    observation = ReferenceSourceWitness(tmp_path, capture["session_date"], "close")
    gate.write_text(json.dumps(payload))
    observation.observe(start + timedelta(seconds=1.1))
    assert not observation.close_panels  # file advanced between clock and read, observe again
    observation.observe(start + timedelta(seconds=1.4))
    gate.write_text(json.dumps({**payload, "completed_at_taipei": observed.isoformat()}))
    observation.observe(observed)
    assert observation.close_panels[source] == data
    capture["modes"][0]["signal_ready_at"] = (start + timedelta(seconds=1.5)).isoformat()
    rows, _, _ = evaluate_capture(capture, phase="close", start=start, observed=observed)
    result = reference_stage(rows[market], phase="close", phase_start=start, close_panels=observation.close_panels)
    assert result["data_ready_at"] == data.isoformat()
    assert result["official_source_to_panel_ready_ms"] == 250
    assert result["data_ready_to_published_ms"] == 1250 and result["published_to_visible_ms"] == 500
    unknown = reference_stage(rows[market], phase="close", phase_start=start, close_panels={})
    assert unknown["state"] == "close_panel_ready_clock_unverified" and unknown["data_ready_to_visible_ms"] is None


def test_preopen_reports_intentional_wait_for_0830_separately():
    capture, start, observed = capture_for("preopen")
    rows, _, _ = evaluate_capture(capture, phase="preopen", start=start, observed=observed)
    timing = reference_stage(next(iter(rows.values())), phase="preopen", phase_start=start, close_panels={})
    assert timing["intentional_wait_for_phase_ms"] == 60_000
    assert timing["admission_to_publication_ms"] == 2_500
    assert timing["data_ready_to_published_ms"] == 62_500
