from datetime import datetime, timedelta

import numpy as np
import pytest

from scripts import audit_explainability_health as health
from scripts import screen_explainability_features as screening
from scripts.run_tw_score_attribution import _scheduled_lane


def test_transient_http_failure_is_preserved_but_denials_and_invalid_data_are_never_retried():
    from types import SimpleNamespace
    from scripts.score_observer_http import get_object, ReadbackFailure
    def run(responses, attempts):
        now=[0.]
        def get(*_,**kw):
            assert kw["max_redirects"]==0
            http, mime, body=responses.pop(0)
            return SimpleNamespace(status=http,headers={"content-type":mime},json=lambda:body,dispose=lambda:None)
        return get_object(SimpleNamespace(get=get),"http://localhost/",attempts,clock=lambda:now[0],
                          pause=lambda delta:now.__setitem__(0,now[0]+delta))
    evidence=[]
    good=(200,"application/json; charset=utf-8",{"ok":True})
    assert run([(502,"text/html",None),(503,"text/plain",None),good],evidence)=={"ok":True}
    assert [a["http"] for a in evidence]==[502,503,200]
    for bad,reason in [((403,"text/html",None),"http_403"),((302,"text/html",None),"http_302"),
                       ((200,"text/html",None),"unexpected_content_type"),((200,"application/json",[]),"invalid_json_shape")]:
        evidence=[]
        with pytest.raises(ReadbackFailure,match=reason):run([bad,good],evidence)
        assert len(evidence)==1


def test_paginated_fence_rejects_same_count_wrong_key_and_repeated_cursor(monkeypatch):
    a,b,c=(i*32 for i in "abc"); q={"symbol":"2330","mode":"tw_x","date":"2026-11-30","view":"opening"}
    plan={"published":2,"key":a,"published_keys_sha256":health._key_digest([a,b])}
    def read(second):
        docs=iter([([a],a),([second],None)])
        def get(*_):
            rows,nxt=next(docs)
            return dict(contract="tw_stock_signal_versions_v1",session_date=q["date"],symbol=q["symbol"],
                mode=q["mode"],view="opening",read_only=True,retention="per_revision",total=2,
                status="observed",rows=[{"key":k} for k in rows],next=nxt)
        monkeypatch.setattr(health,"get_object",get)
        return health._read_version_pages(None,"http://localhost",q,plan,[])
    assert read(b)["keys_reconciled"]==2
    assert read(c)["status"]=="snapshot_not_reconciled"
    with pytest.raises(ValueError,match="duplicate"):read(a)
    checks={"x":{"status":"sample_pass"}}
    assert health.required_failures(checks,["x"],["x"])=={"x":"sample_pass"}
    assert health.required_failures(checks,[],["x"])=={}


def test_missing_modes_never_pass_based_on_all_published_versions_captured():
    now = datetime.fromisoformat("2026-12-01T00:01:00+08:00")
    report = {"contract": health.opening.CONTRACT, "session_date": "2026-11-30",
              "observed_at": now.isoformat(),
              "quality": dict(malformed_native_rows=0, conflicting_identities=0, future_rows=0),
              "modes": {
                  "published": {"published_versions": 1, "versions": [
                      dict(key="a"*32, capture_status="captured", score_replay="exact_original_score")]},
                  "absent": {"published_versions": 0, "versions": []},
              }}
    capture, score = health.opening_checks(report, "2026-11-30", report["modes"], now=now)
    assert capture["status"] == score["status"] == "incomplete"
    assert capture["captured"] == capture["published"] == 1 and score["exact"] == 1
    assert capture["missing_publication_modes"] == ["absent"]
    report["modes"]["published"]["versions"][0]["capture_status"] = "missing_original"
    with pytest.raises(ValueError, match="score claim without capture"):
        health.opening_checks(report, "2026-11-30", report["modes"], now=now)


def test_opening_check_rejects_pre_gate_observation():
    now = datetime.fromisoformat("2026-12-01T08:59:59+08:00")
    report = {"contract": health.opening.CONTRACT, "session_date": "2026-12-01",
              "observed_at": now.isoformat(), "quality": {}, "modes": {}}
    with pytest.raises(ValueError, match="opening receipt scope differs"):
        health.opening_checks(report, "2026-12-01", [], now=now)


def test_historical_check_joins_publications_even_when_no_rebuild_exists(tmp_path, monkeypatch):
    from stockagent.live import tw_signal_versions as versions
    from stockagent.live import score_input_backfill as backfill

    session = "2026-11-27"
    now = datetime.fromisoformat("2026-12-01T08:55:00+08:00")
    row = {"key": "a"*32, "signal_id": "original-id", "published_at": session + "T09:00:01+08:00"}
    monkeypatch.setattr(versions, "version_rows",
                        lambda _, market, *_args: [row] if market == "tw_original" else [])
    roster = ("tw_original", "tw_missing")
    out = health.reconstruction_check(tmp_path, [session], roster, now=now)
    assert out["counts"] == {"missing_reconstruction": 1}
    assert out["no_publication_scopes"] == [f"{session}/tw_missing"]
    p = backfill.manifest_path(tmp_path, session, "tw_original")
    sha, size = backfill.archive_member(p.parent, np.zeros((1, 1), dtype=np.float32),
                                       np.ones((1, 1), dtype=bool))
    rebuilt_at = "2026-11-30T13:00:00+08:00"
    receipt = dict(contract=backfill.CONTRACT, seal_version=1, session=session, market="tw_original",
                   member_sha256=sha, member_bytes=size, reconstructed_at=rebuilt_at,
                   original_input_proven=False, job={"symbols": ["2330"], "code_sha256": "f" * 64},
                   revisions={row["key"]: row | {"eligible_count": 1}})
    receipt["seal"] = backfill.seal(receipt)
    health.write_private_json(p, receipt)
    health.write_private_json(p.parent/"score_comparisons"/(row["key"]+".json"),
        dict(status="matched_published_scores", key=row["key"], eligible_count=1,
             verified_at=now.isoformat(), original_input_proven=False, input_manifest=receipt["seal"],
             maximum_score_error=0., original_scores_sha256="a"*64, reconstructed_scores_sha256="a"*64,
             evaluated_code_sha256="f"*64))
    out = health.reconstruction_check(tmp_path, [session], roster, now=now)
    assert out["counts"] == {"matched_published_scores": 1}
    assert out["status"] == "incomplete"
    assert out["scopes"][f"{session}/tw_original"]["reconstructed_at"] == rebuilt_at
    # A self-consistent reconstruction manifest must still be compared to
    # the original publication clock, not just its own reconstructed clock.
    receipt["revisions"][row["key"]]["published_at"] = session + "T09:01:01+08:00"
    receipt["seal"] = backfill.seal({k:v for k,v in receipt.items() if k != "seal"})
    health.write_private_json(p, receipt)
    out = health.reconstruction_check(tmp_path, [session], roster, now=now)
    assert out["counts"] == {"invalid_provenance": 1}


def test_opening_mode_gate_never_substitutes_native_or_wrong_version():
    key = "b" * 32
    modes = {f"m{i}": dict(state="observed", published=5, exact_original_versions=5,
                           targets=2, verified_full_ig_ranks=2,
                           key=key, sample_symbol="2330", sample_published_score=-0.25)
             for i in range(8)}
    samples = [dict(target={"mode": m, "signal": key, "symbol": "2330"}, score=-0.25,
                    reports_original_score_verified=True, rank={"all_features": 10},
                    ig={"grid_agreement": True}) for m in modes]
    browser = {"targets": samples, "opening_indexes": {
        mode: {"status": "exact_version_on_private_index"} for mode in modes}}
    assert health.opening_mode_result(modes, browser)["status"] == "pass"
    assert health.opening_mode_result(modes, {"targets": samples})["status"] == "incomplete"
    modes["m0"]["verified_full_ig_ranks"] = 1
    incomplete = health.opening_mode_result(modes, browser)
    assert incomplete["status"] == "incomplete"
    assert incomplete["modes"]["m0"]["browser_full_ig_heatmap"]
    samples[1]["native"] = samples[1].pop("rank")
    samples[2]["target"]["signal"] = "c" * 32
    samples[3]["score"] = -0.1
    incomplete = health.opening_mode_result(modes, browser)
    assert all(not incomplete["modes"][f"m{i}"]["browser_full_ig_heatmap"] for i in (1, 2, 3))


def test_opening_mode_plan_preserves_index_and_native_commit_clocks(tmp_path, monkeypatch):
    from stockagent.live import tw_signal_versions as versions, score_attribution_store as store

    session, mode, key = "2026-12-01", "tw_day_trade_test", "a"*32
    summary, signal_id = tmp_path/"summary.json", "exact-signal"
    published_at, index_at = session + "T09:00:01.025+08:00", session + "T01:00:01+00:00"
    weights = summary.with_name("execution_weights.json")
    store.write_private_json(weights, {"schema_version": 1, "market": mode, "signal_id": signal_id, "rows": [
        {"symbol": "2330", "score": -0.25, "tradable": True, "target_weight": -0.14},
        {"symbol": "2317", "score": 0.5, "tradable": True, "target_weight": 0.},
    ]})
    monkeypatch.setattr(versions, "read_version", lambda *args: {
        "signal_id": signal_id, "published_at": index_at, "summary_path": str(summary)})
    job = dict(execution_weights_path=str(weights), execution_weights_sha256=store.digest_file(weights),
               symbols=["2330", "2317"], mask=[True, True])
    monkeypatch.setattr(health.opening, "capture_status",
                        lambda *args: ("captured", "exact_original_score", job))
    report = {"session_date": session, "modes": {mode: {"versions": [
        {"key": key, "signal_id": signal_id, "published_at": published_at, "score_replay": "exact_original_score"}
    ]}}}
    modes, samples = health.opening_mode_plan(tmp_path, report)
    assert modes[mode]["index_to_durable_ms"] == 25
    assert modes[mode]["eligible"] == 2 and modes[mode]["targets"] == 1
    assert samples == [{"symbol": "2330", "mode": mode, "date": session, "view": "opening", "signal": key}]
    job["execution_weights_sha256"] = "b"*64
    modes, samples = health.opening_mode_plan(tmp_path, report)
    assert modes[mode]["state"] == "publication_or_rank_evidence_invalid"
    assert not samples


def test_private_opening_index_checks_absence_without_an_invented_version():
    from types import SimpleNamespace
    from urllib.parse import parse_qs, urlsplit

    session = "2026-12-01"
    keys = {"present": "a"*32, "absent": None}
    visited = []

    def get(url, **kwargs):
        parsed = urlsplit(url)
        args = {k: v[0] for k,v in parse_qs(parsed.query).items()}
        assert args["date"] == session and args["view"] == "opening" and "signal" not in args
        if parsed.path.endswith("stock-signal-versions"):
            key = keys[args["mode"]]
            data = dict(contract="tw_stock_signal_versions_v1", session_date=session,
                        retention="per_revision", read_only=True, total=int(bool(key)),
                        symbol="2330", mode=args["mode"], view="opening",
                        status="observed" if key else "no_indexed_publication",
                        rows=[{"key": key}] if key else [],next=None)
        else:
            data = dict(session_date=session, view="opening", mode_coverage=[
                {"market":"present","label":"一","state":"no_target"},{"market":"absent","label":"二","state":"unverified"}])
        return SimpleNamespace(status=200,headers={"content-type":"application/json"},json=lambda:data,dispose=lambda:None)

    class Node(str):
        def locator(self, s): return Node(s)
        def filter(self, **_): return self
    page = SimpleNamespace(request=SimpleNamespace(get=get), locator=Node,get_by_text=lambda text,**_:Node(text),
                           goto=lambda address, **kw: visited.append(address))
    expect = lambda selector: SimpleNamespace(to_contain_text=lambda text, **kw: visited.append((selector, text)),
        to_have_count=lambda n:None,to_have_text=lambda text:visited.append((selector,text)))
    observed = health.opening_index_browser(page, "https://example.invalid", session,
        {"present":{"published":1,"key":keys["present"],"published_keys_sha256":health._key_digest([keys["present"]])},
         "absent":{"published":0}},expect=expect)
    assert observed["present"]["status"]=="exact_version_on_private_index" and observed["present"]["keys_reconciled"]==1
    assert observed["absent"]["shows_missing_publication"] is True
    assert visited[-1] == ("strong", "無此階段發布證據")


def test_scope_keys_and_independent_background_quanta():
    assert health.target_spec("2330:tw_day_trade:2026-11-30:opening:"+"a"*32)["symbol"] == "2330"
    with pytest.raises(ValueError):
        health.target_spec("2330:../../x:2026-11-30:opening:"+"a"*32)
    now = datetime.fromisoformat("2026-11-30T23:55:00+08:00")
    window = [_scheduled_lane(now + timedelta(minutes=5*i)) for i in range(5)]
    assert set(window) == {"rank_close", "rank_retained", "opening", "reconstruction", "close_exact"}
    assert window.count("rank_close") == window.count("close_exact") == 1


def test_reference_browser_proof_is_phase_key_and_mode_specific():
    spec = health.target_spec("2330:tw_test:2026-12-01:preopen:"+"a"*32)
    row = {"capture":"captured", "score":"exact_original_score", "targets":1, "score_digest_reconciled":True}
    def audit(receipt, sample, errors=()):
        return health.reference_mode_result({"tw_test":dict(receipt)}, [spec],
                                            {"targets":[sample], "page_errors":list(errors)})
    browser = {"target":spec, "reports_original_score_verified":True, "score_already_reproduced":True}
    assert audit(row,browser)["verified"] == 1
    assert audit(row,browser,["broken page"])["status"] == "incomplete"
    assert not audit(row,{**browser,"target":{**spec,"view":"opening"}})["verified"]
    assert not audit(row,{**browser,"target":{**spec,"signal":"b"*32}})["verified"]
    assert not audit({**row,"score":"awaiting_background"},browser)["verified"]
    assert not audit({**row,"score_digest_reconciled":False},browser)["verified"]
    assert not audit(row,{"target":spec,"attribution":"pending"})["verified"]
    assert not audit(row,{"target":spec,"missing_semantics":"no_target"})["verified"]
    assert audit({**row,"targets":0},{"target":spec,"missing_semantics":"no_target"})["verified"] == 1


def test_private_audit_compares_full_precision_published_vector_and_original_axes(tmp_path, monkeypatch):
    from stockagent.live import score_verification as verification
    from stockagent.live.score_reference_inputs import score_digest
    path = tmp_path/"execution_weights.json"
    pub = dict(phase="opening", day="2026-12-01", session="2026-12-01", key="a"*32, market="tw_x", signal_id="actual")
    job = {**pub, "session_date":pub["session"], "execution_weights_path":str(path),
           "symbols":["2330","0050"], "mask":[True,False], "execution_weights_sha256":"s"}
    rows = [dict(symbol="2330",score=0.1201,tradable=True),dict(symbol="0050",score=None,tradable=False)]
    proof = dict(status="verified",score_sha256=score_digest([0.1201,None],[True,False]))
    monkeypatch.setattr(verification,"read_score_proof",lambda *_:proof)
    check=lambda rows, sha="s": health._published_vector_matches(tmp_path,job,pub,path,rows,sha)
    assert check(rows)
    assert not check([{**rows[0],"score":0.1202},rows[1]])  # same number at two display decimals
    assert not check(rows[::-1]) and not check(rows,"another generation")
    assert not check([{**rows[0],"tradable":1},rows[1]])


def test_offline_release_must_be_the_two_reviewed_files_of_its_actual_predecessor(tmp_path):
    import json
    from scripts.qualify_tw_score_worker import MEMBERS, adoption_window, validate_overlay

    base, release = tmp_path/"baseline", tmp_path/"candidate"
    files = dict.fromkeys((*MEMBERS, "unrelated"), "old")
    def put(path, body): path.write_text(json.dumps(body))
    put(base, {"code":{"files":files, "source_sha256":"base"}})
    candidate = {"code":{"files":{**files, MEMBERS[0]:"new"}}, "source_overlay":{
        "contract":"verified_base_explicit_source_overlay_v1", "base_receipt":str(base),
        "base_source_sha256":"base", "included_sources":list(MEMBERS), "unselected_workspace_changes_promoted":False}}
    put(release, candidate)
    validate_overlay(base, release)
    candidate["code"]["files"]["unrelated"] = "new"
    put(release,candidate)
    with pytest.raises(ValueError): validate_overlay(base, release)
    for clock, permitted in (("07:28",True),("07:29",False),("14:29",False),("14:30",True)):
        assert adoption_window(datetime.fromisoformat("2026-12-01T"+clock+":00+08:00")) is permitted


@pytest.mark.parametrize("invalid", [float("nan"), float("inf"), -1.0])
def test_screening_does_not_turn_invalid_importance_into_exact_zero(invalid):
    with pytest.raises(ValueError):
        screening._importance_frame(np.array([invalid, 1.]), ["a", "b"], "value")
    assert screening._importance_frame(np.array([0., 1.]), ["a", "b"], "value")["share"].to_list() == [1., 0.]


def test_reuse_needs_exact_dates_model_and_complete_feature_values(tmp_path):
    import json

    dates = np.array(["2026-01-05", "2026-01-06"], dtype="datetime64[D]")
    checkpoint = tmp_path / "checkpoint_best.pt"
    checkpoint.write_bytes(b"selected model")
    folder = tmp_path / "fold_01_test"
    folder.mkdir()
    known_input = "0" * 64
    summary = {"rows": 2, "ig_steps": 8, "metadata": {
        "split": "test", "first_test_year_only": True, "fold_id": 1, "sample_rows": 2, "split_rows": 2,
        "sampled_date_coverage": 1., "ordered_explained_dates_sha256": screening.explain._explained_dates_digest(dates),
        "checkpoint_sha256": screening.explain._read_checkpoint_sha256(checkpoint),
        "panel_generation_sha256": known_input, "amp_dtype": "bf16",
    }}
    summary_path = folder / "summary.json"
    summary_path.write_text(json.dumps(summary))
    params = dict(dates=dates, feature_names=["a", "b"], checkpoint=checkpoint, explainability_root=tmp_path,
                  ig_steps=8, amp_dtype="bf16", panel_generation=known_input)
    for _, name, value in screening._METHODS:
        data = screening._importance_frame(np.array([0., 2.]), ["a", "b"], value)
        data.write_csv(folder / name)
    assert screening._valid_reuse_fold(1, **params)
    assert not screening._valid_reuse_fold(1, **(params | {"dates": dates + np.timedelta64(1, "D")}))
    assert not screening._valid_reuse_fold(1, **(params | {"panel_generation": "unexpected"}))
    summary["metadata"]["sample_rows"] = 1
    summary_path.write_text(json.dumps(summary))
    assert not screening._valid_reuse_fold(1, **params)
    summary["metadata"]["sample_rows"] = 2
    summary_path.write_text(json.dumps(summary))
    (folder / screening._METHODS[0][1]).write_text("feature,grad_x_input_abs,share\n")
    assert not screening._valid_reuse_fold(1, **params)
