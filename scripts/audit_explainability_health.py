#!/usr/bin/env python3
"""Read-only acceptance for score lineage, private visuals and offline research."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime, timedelta
from heapq import nsmallest
import hashlib
import json
from pathlib import Path
import re
from time import perf_counter
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

from scripts import audit_tw_score_attribution_opening as opening
from scripts import audit_tw_score_attribution_phases as phases
from scripts.score_observer_http import ReadbackFailure, get_object
from stockagent.live.score_attribution_store import attribution_root, read_object, write_private_json

REPO = Path(__file__).resolve().parents[1]
TAIPEI = ZoneInfo("Asia/Taipei")
CONTRACT = "stockagent_explainability_health_v1"
ORIGINAL_EXACT_STATES = frozenset({
    "exact_original_score", "exact_group_available", "exact_waiting_historical_baseline",
})
INVENTORY = {
    "phase_publication": "盤後收盤參考、08:30 盤前、08:45 期貨參考、09:00 正式發布分開核對",
    "close_retention": "當前收盤參考唯一，舊版本不可被當作最新版",
    "opening_capture": "正式開盤每版及發布後輸入收據，不以四個模式代表八個",
    "opening_mode_readback": "逐模式以最新正式開盤版核對所有目標排名，以及本人入口實際熱圖",
    "reference_scores_readback": "分開驗盤前、期貨盤前或收盤原版全向量，以及私人頁同版標的；不等於熱圖已完成",
    "score_reproduction": "完整合格標的未四捨五入分數；須獨立重現收據",
    "published_vector_readback": "逐版以發布成員、合資格軸及實際 Float32 分數重算摘要，與獨立驗分收據比對",
    "historical_backfill": "缺件補建時鐘、確切版本及比分；不當原版",
    "version_missing": "已發布但未選入、缺發布、缺原始輸入分開",
    "group_replacement": "同一原模型與基準，分組替換的分數抵銷",
    "group_shap": "逐股分組 SHAP 瀑布；全排列或抽樣並標路徑",
    "integrated_gradients": "有符號積分梯度與原門檻，不能把加總稱為逐項收斂",
    "feature_ranking": "完整排名、正負貢獻、搜尋不改原名次、逐日熱圖",
    "native_path": "原模型雙向逐項替換（非 IG、非完整 SHAP）",
    "privacy": "個股／總體頁與個股原版、資料 API 拒未授權，禁止快取",
    "stock_context": "個股基本資料、實值、走勢及來源",
    "market_context": "總體、原始資料、圖表、手機／平板／桌面自適應",
    "offline_portfolio": "首測年實際持倉及投組歸因、Grad×Input、IG、擾動",
    "offline_diagnostics": "J-lens、代理 SHAP、表徵／跨 fold 統整（須適用且有證據）",
    "offline_screening": "完整 fold × 方法的逐欄 exact-zero 篩選",
    "cross_asset": "跨資產衝擊、注意力、傳導、圖分析",
}


def result(status, **evidence):
    return {"status": status, **evidence}


def opening_checks(report, session, roster, *, now):
    observed = phases.stamp(report.get("observed_at"))
    if (report.get("contract") != opening.CONTRACT or report.get("session_date") != session
            or set(report["modes"]) != set(roster) or observed is None or observed > now
            or observed < datetime.fromisoformat(session + "T09:00:00+08:00")):
        raise ValueError("opening receipt scope differs")
    quality = report["quality"]
    if any(quality.get(k) != 0 for k in ("malformed_native_rows", "conflicting_identities", "future_rows")):
        raise ValueError("opening journal is not clean")
    coverage, total, captured, exact = {}, 0, 0, 0
    rollup = Counter()
    for market, row in sorted(report["modes"].items()):
        records = row["versions"]
        if row["published_versions"] != len(records) or len({r["key"] for r in records}) != len(records):
            raise ValueError("opening version cardinality differs")
        scores = Counter(x["score_replay"] for x in records)
        n = sum(x["capture_status"] == "captured" for x in records)
        verified = sum(count for name, count in scores.items() if name in ORIGINAL_EXACT_STATES)
        if any(r["score_replay"] in ORIGINAL_EXACT_STATES and r["capture_status"] != "captured" for r in records):
            raise ValueError("score claim without capture")
        total, captured, exact = total + len(records), captured + n, exact + verified
        rollup.update(scores)
        coverage[market] = {"published": len(records), "captured": n, "exact": verified,
            "reference_only": len(row.get("reference_only_attempts", []))}
    missing = [m for m, r in coverage.items() if not r["published"]]
    complete = total > 0 and not missing
    detail = {"modes": coverage, "missing_publication_modes": missing, "observed_at": observed.isoformat(),
        "published": total, "captured": captured, "exact": exact}
    return (result("pass" if complete and captured == total else "incomplete", **detail),
            result("pass" if complete and exact == total else "incomplete", **detail, replay_states=dict(rollup)))


def reconstruction_check(vault, sessions, roster, *, now):
    from stockagent.live.score_attribution_store import digest_file, generation, revision_directory
    from stockagent.live.score_input_backfill import manifest_path, read_manifest, read_replay_proof
    from stockagent.live.tw_signal_versions import version_rows

    per_scope, dispositions, empty = {}, Counter(), []
    for session in sorted(set(sessions)):
        for market in sorted(roster):
            scope = f"{session}/{market}"
            path = manifest_path(vault, session, market)
            publications = {row["key"]: row for row in version_rows(vault, market, session, "opening")}
            rebuild, rebuilt_at, invalid = {}, None, False
            try:
                rebuild = read_manifest(path)
                rebuilt_at = phases.stamp(rebuild["reconstructed_at"])
                member = path.with_name(rebuild["member_sha256"] + ".npz")
                before = generation(member)
                if (rebuild["original_input_proven"] is not False or rebuilt_at is None or rebuilt_at > now
                        or member.resolve() != member or before[2] != rebuild["member_bytes"]
                        or digest_file(member) != rebuild["member_sha256"] or generation(member) != before):
                    raise ValueError("reconstructed member or clock cannot be verified")
            except FileNotFoundError:
                invalid = bool(rebuild) or path.exists()
            except (OSError, ValueError, KeyError, TypeError):
                invalid = True
            revisions = rebuild.get("revisions", {})
            counters, captures, diagnoses = Counter(), Counter(), Counter()
            errors, eligible_mismatch = [], []
            for key, publication in publications.items():
                directory = revision_directory(vault, market, session, key)
                try:
                    capture, score, _ = opening.capture_status(directory, market, session, key, publication["signal_id"])
                    header = read_object(directory / "capture.json", 8192) if capture != "missing_original" else {}
                except (OSError, ValueError, KeyError, TypeError):
                    capture, score, header = "receipt_read_failed", "unverified", {}
                reason = header.get("failure_reason") or capture
                captures[reason] += 1
                row = revisions.get(key)
                published_at = phases.stamp(publication["published_at"])
                if capture == "captured":
                    state = "exact_original_score" if score in ORIGINAL_EXACT_STATES else "original_score_not_reproduced"
                elif invalid:
                    state = "invalid_reconstruction"
                elif row is None:
                    state = "missing_reconstruction"
                elif (not isinstance(row, dict) or row.get("signal_id") != publication["signal_id"]
                      or published_at is None or phases.stamp(row.get("published_at")) != published_at
                      or not published_at < rebuilt_at):
                    state = "invalid_provenance"
                else:
                    proof = read_replay_proof(path.parent, rebuild, key)
                    if proof and (phases.stamp(proof["verified_at"]) <= now
                                  and proof["eligible_count"] == row.get("eligible_count")):
                        state = proof["status"]
                        if state == "differs_from_published_scores":
                            diagnoses[proof.get("historical_input_difference") or "unclassified"] += 1
                            if proof["maximum_score_error"] is not None:
                                errors.append(proof["maximum_score_error"])
                            eligible_mismatch.append(proof["unequal_finite_scores"] + proof["nonfinite_eligible_scores"])
                    else:
                        state = "invalid_score_proof" if proof else "awaiting_replay"
                counters[state] += 1
            if not publications:
                empty.append(scope)
            dispositions.update(counters)
            per_scope[scope] = {"published": len(publications), "counts": dict(counters),
                "capture_evidence": dict(captures), "reconstructed_at": rebuilt_at.isoformat() if rebuilt_at else None,
                "mismatch_diagnostics": dict(diagnoses), "orphan_reconstructions": len(revisions.keys() - publications.keys()),
                "maximum_score_error_range": [min(errors), max(errors)] if errors else None,
                "unequal_score_count_range": [min(eligible_mismatch), max(eligible_mismatch)] if eligible_mismatch else None}
    # The published index defines the expected universe, not the output of
    # the backfill process. An unpublished mode is not a successfully
    # reproduced mode, and a comparison with a difference is not a pass.
    success = bool(dispositions) and not empty and not any(v["orphan_reconstructions"] for v in per_scope.values()) and (
        dispositions.keys() <= {"exact_original_score", "matched_published_scores"})
    return result("pass" if success else "incomplete", scopes=per_scope, no_publication_scopes=empty,
                  rebuild_does_not_equal_original=True, counts=dict(dispositions))


_VIEWS = {"opening", "preopen", "futures_preopen", "close"}


def target_spec(text):
    symbol, market, session, view, key = text.split(":")
    date.fromisoformat(session)
    if view not in _VIEWS:
        raise ValueError("invalid attribution phase")
    from stockagent.live.score_attribution_store import revision_directory
    revision_directory(Path(), market, session, key)
    if not symbol.isascii() or not symbol.isalnum() or len(symbol) > 16:
        raise ValueError("invalid stock symbol")
    return {"symbol": symbol, "mode": market, "date": session, "view": view, "signal": key}


def _key_digest(keys):
    return hashlib.sha256("\n".join(sorted(keys)).encode("ascii")).hexdigest()


def _read_version_pages(client, base, query, mode, attempts):
    """Verify the actual public-index population, not just a plausible head on page one."""
    market, session = query["mode"], query["date"]
    wanted = {"contract":"tw_stock_signal_versions_v1","session_date":session,"symbol":query["symbol"],
              "mode":market,"view":"opening","read_only":True,"retention":"per_revision"}
    seen, before, pages = set(), None, 0
    while True:
        data = get_object(client, base+"/tw-day-trade/api/stock-signal-versions?"+urlencode(
            query if before is None else {**query,"before":before}), attempts)
        total, rows = data.get("total"), data.get("rows")
        if (any(data.get(k)!=v for k,v in wanted.items()) or type(total) is not int or total < 0
                or not isinstance(rows,list) or len(rows)>32):
            raise ValueError("invalid private publication inventory")
        pages += 1
        if mode["published"] != total:
            return {"status":"snapshot_not_reconciled","private_total":total,"pages":pages}
        keys = [r["key"] for r in rows]
        if (any(not isinstance(k,str) or not re.fullmatch(r"[0-9a-f]{32}",k) for k in keys)
                or len(set(keys))!=len(keys) or seen.intersection(keys)):
            raise ValueError("unstable or duplicate private version index")
        seen.update(keys)
        nxt = data["next"]
        if nxt is None:
            break
        if (not keys or nxt!=keys[-1] or len(seen)>=total or data.get("status")!="observed"):
            raise ValueError("invalid private version continuation")
        before = nxt
    status = "snapshot_not_reconciled"
    if not total and not seen and data.get("status")=="no_indexed_publication":
        status="no_formal_publication_on_private_index"
    elif (total>0 and len(seen)==total and data.get("status")=="observed" and mode.get("key") in seen
          and _key_digest(seen)==mode.get("published_keys_sha256")):
        status="exact_version_on_private_index"
    return {"status":status, "private_total":total, "pages":pages, "keys_reconciled":len(seen) if status!="snapshot_not_reconciled" else None}


def opening_index_browser(page, base, session, modes, *, expect):
    """A private page with no publication is not the same as no target."""
    checks = {}
    for market, mode in modes.items():
        attempts = []
        try:
            checks[market] = _read_version_pages(page.request, base,
                {"symbol":"2330","date":session,"mode":market,"view":"opening"},mode,attempts)
        except Exception as exc:
            checks[market] = {"status":"private_index_read_failed","error":getattr(exc,"reason",type(exc).__name__)}
        checks[market]["http_attempts"] = attempts
    empty = [m for m, row in checks.items() if row["status"] == "no_formal_publication_on_private_index"]
    if empty:
        try:
            query = urlencode({"symbol": "2330", "date": session, "view": "opening"})
            attempts = []
            overview = get_object(page.request, base + "/tw-day-trade/api/stock-research?" + query, attempts)
            if overview["session_date"] != session or overview["view"] != "opening":
                raise ValueError("private opening overview identity mismatch")
            coverage = {m["market"]: m for m in overview["mode_coverage"]}
            page.goto(base + "/tw-day-trade/stock/?" + query, wait_until="domcontentloaded", timeout=16000)
            labels = page.locator("#mode-coverage")
            expect(labels).to_contain_text("無此階段發布證據", timeout=12000)
            for market in empty:
                c=coverage.get(market,{})
                checks[market]["coverage_state"] = c.get("state")
                if c.get("state")=="unverified" and c.get("label"):
                    item=labels.locator("li").filter(has=page.get_by_text(c["label"],exact=True))
                    expect(item).to_have_count(1)
                    expect(item.locator("strong")).to_have_text("無此階段發布證據")
                    checks[market]["shows_missing_publication"] = True
        except Exception as exc:
            for market in empty:
                checks[market]["coverage_error"] = type(exc).__name__
    return checks


def stock_version_browser(base, targets, *, opening_session=None, modes=None):
    """Exercise actual rendered proofs and verify their exact API identities."""
    from playwright.sync_api import expect, sync_playwright
    from urllib.parse import urlsplit

    u = urlsplit(base)
    if not (u.hostname in {"127.0.0.1", "::1", "localhost"}
            or u.scheme == "https" and u.netloc == "penguin72487.ddnsgeek.com"):
        raise ValueError("owner browser scope must be the known private edge or loopback")

    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1366, "height": 900}, locale="zh-TW", timezone_id="Asia/Taipei")
        problems = []
        page.on("pageerror", lambda exc: problems.append(type(exc).__name__))
        if u.hostname == "penguin72487.ddnsgeek.com":
            identity = get_object(page.request,base + "/_vpn/identity",[])
            if identity.get("role") != "owner":
                raise ValueError("owner browser lane not verified")
        indexes = opening_index_browser(page, base, opening_session, modes, expect=expect) if modes else {}
        results = []
        for spec in targets:
            row = {"target": spec, "http_attempts":[]}
            started = perf_counter()
            try:
                query = urlencode(spec)
                data = get_object(page.request,base+"/tw-day-trade/api/stock-score-attribution?"+query,row["http_attempts"])
                expected = {"contract": "tw_score_attribution_v1", "session_date": spec["date"],
                    "symbol": spec["symbol"], "market": spec["mode"], "key": spec["signal"], "view": spec["view"]}
                if data.get("read_only") is not True or any(data.get(k) != v for k, v in expected.items()):
                    raise ValueError("exact attribution API identity mismatch")
                status = row["attribution"] = data["status"]
                row["api_ms"] = round((perf_counter() - started) * 1000, 3)
                if data.get("original_score_verified") is True or status in {"ready", "partial", "group_ready"}:
                    row["reports_original_score_verified"] = True
                if status in {"ready", "partial", "group_ready"}:
                    row["score"] = data["score"]
                page.goto(base + "/tw-day-trade/stock/?" + query, wait_until="domcontentloaded", timeout=20000)
                header = page.locator("#decision-status")
                expect(header).not_to_contain_text("正在", timeout=20000)
                if status in {"no_target", "publication_unverified"}:
                    label = "沒有" if status == "no_target" else "找不到"
                    expect(header).to_contain_text(label, timeout=8000)
                    row["missing_semantics"] = status
                elif status in {"ready", "partial", "group_ready"}:
                    box = page.locator(".research-card[data-pinned='true'] .at-study")
                    box.wait_for(timeout=15000)
                    box.scroll_into_view_if_needed(timeout=15000)
                    box.locator(".at-study-body").scroll_into_view_if_needed(timeout=12000)
                    for method in ("replace", "shap"):
                        control = box.locator(f'[data-method="{method}"]')
                        control.scroll_into_view_if_needed(timeout=12000)
                        expect(control).to_have_js_property("open", True)
                        control.locator(".at-figure svg rect").first.wait_for(state="attached", timeout=12000)
                        groups=data["groups"]
                        effects=data["methods"]["replacement" if method=="replace" else "group_shap"]["effects"]
                        values=sorted(effects,key=lambda v:-abs(v))
                        if method=="shap": values=[data["reference_score"],*values,data["score"]]
                        if len(effects)!=len(groups):raise ValueError("different group axis")
                        marks=control.locator(".at-figure .at-row svg rect").evaluate_all(
                            "els=>els.map(el=>el.getAttribute('class'))")
                        if marks!=["at-positive" if v>0 else "at-negative" if v<0 else "at-neutral" for v in values]:
                            raise ValueError("rendered attribution bars differ from the signed group data")
                        row[method] = True
                    methods = data["methods"]
                    ig = methods["integrated_gradients"]
                    ranked = "rank" if ig["status"] == "verified" else "native"
                    if ranked == "rank":
                        panel = box.locator('[data-method="ig"]')
                        panel.scroll_into_view_if_needed(timeout=12000)
                        panel.locator(".at-figure svg rect").first.wait_for(state="attached", timeout=12000)
                        expect(panel).to_contain_text("不保證每一項貢獻或排名已收斂")
                    if ranked == "rank" or methods.get("native_path", {}).get("status") == "verified":
                        chart = box.locator(f'[data-method="{ranked}"]')
                        chart.scroll_into_view_if_needed(timeout=12000)
                        expect(chart).to_have_js_property("open", True)
                        cell = chart.locator(".at-heat svg path").first
                        cell.wait_for(state="visible", timeout=12000)
                        cell.scroll_into_view_if_needed(timeout=12000)
                        expect(cell).to_be_in_viewport()
                        expect(chart).to_contain_text(f"全部 {len(data['features'])} 項")
                        rank_row = chart.locator("[data-rank]").first
                        expect(rank_row).to_have_attribute("data-rank", "1")
                        effects = methods["native_path" if ranked == "native" else "integrated_gradients"]["feature_effects"]
                        top = nsmallest(2, range(len(effects)), key=lambda i: (-abs(effects[i]), i))
                        search = chart.get_by_label("查找特徵")
                        search.fill(data["features"][top[-1]])
                        expect(chart.locator(f'[data-rank="{len(top)}"]')).to_have_count(1)
                        date_slider = chart.get_by_label("檢視回看日")
                        expect(date_slider).to_have_attribute("max", str(len(data["window_dates"]) - 1))
                        date_slider.press("Home")
                        expect(date_slider).to_have_attribute("aria-valuetext", re.compile("^" + data["window_dates"][0]))
                        date_slider.press("End")
                        expect(date_slider).to_have_attribute("aria-valuetext", re.compile("^" + data["window_dates"][-1]))
                        row[ranked] = {"all_features": len(data["features"]), "sessions": len(data["window_dates"])}
                    row["ig"] = {"numerical_status": ig["status"], "nodes": ig.get("nodes"),
                                 "grid_agreement": data.get("rank_precision", {}).get("state") == "grid_agreement",
                                 "ranking_convergence_not_guaranteed": True}
                elif status == "waiting_baseline":
                    if data.get("original_score_verified") is not True:
                        raise ValueError("baseline status not supported by a score proof")
                    pinned = page.locator(".research-card[data-pinned='true']")
                    expect(pinned).to_contain_text("已重現原版分數", timeout=12000)
                    expect(pinned).to_contain_text("較早基準", timeout=12000)
                    row["score_already_reproduced"] = True
                    row["missing_semantics"] = status
                elif status == "pending" and data.get("original_score_verified") is True:
                    expect(page.locator(".research-card[data-pinned='true']")).to_contain_text("原版全體合資格標的分數已重現", timeout=12000)
                    row["score_already_reproduced"] = True
                elif status == "missing_original":
                    expect(page.locator(".research-card[data-pinned='true']")).to_contain_text("原版輸入", timeout=12000)
                    row["missing_semantics"] = status
            except Exception as exc:
                row["failure"] = getattr(exc,"reason",type(exc).__name__)
            row["browser_readback_ms"] = round((perf_counter() - started) * 1000, 3)
            results.append(row)
        browser.close()
    return results, problems, indexes


def _published_vector_matches(vault, job, published, path, weights, sha):
    from stockagent.live.score_reference_inputs import score_digest
    from stockagent.live.score_verification import read_score_proof
    proof = read_score_proof(vault, job)
    mask = [w["tradable"] for w in weights]
    return bool(proof and proof["status"] == "verified" and job["phase"] == published["phase"]
        and job["session_date"] == published["session"] and job["day"] == published["day"]
        and job["key"] == published["key"] and job["market"] == published["market"]
        and job["signal_id"] == published["signal_id"] and Path(job["execution_weights_path"]) == path
        and job["symbols"] == [w["symbol"] for w in weights] and all(type(b) is bool for b in mask)
        and mask == job["mask"] and sha == job["execution_weights_sha256"]
        and score_digest([w.get("score") for w in weights], mask) == proof["score_sha256"])


def published_vector_check(vault, report):
    from stockagent.live.score_attribution_store import digest_file, generation, revision_directory
    from stockagent.live.signal_artifacts import read_execution_weight_rows
    from stockagent.live.tw_signal_versions import read_version
    session = report["session_date"]
    rows, unmatched = {}, []
    for mode, item in sorted(report["modes"].items()):
        counts = rows[mode] = {"published":len(item["versions"]), "matched":0}
        for v in item["versions"]:
            key, signal = v["key"], v["signal_id"]
            try:
                pub = read_version(vault, mode, session, "opening", key)
                directory = revision_directory(vault, mode, session, key)
                _, state, job = opening.capture_status(directory, mode, session, key, signal)
                if (state not in ORIGINAL_EXACT_STATES or not job or pub["signal_id"] != signal
                        or pub["day"] != session or pub["session"] != session or pub["phase"] != "opening"):
                    raise ValueError("missing exact original evidence")
                path = Path(pub["summary_path"]).with_name("execution_weights.json")
                before = generation(path)
                if path.resolve(strict=True) != path or before[2] > 16 * 1024**2:
                    raise ValueError("invalid weights member")
                weights = read_execution_weight_rows(path, market=mode, signal_id=signal)
                if not _published_vector_matches(vault, job, pub, path, weights, digest_file(path)) or generation(path) != before:
                    raise ValueError("original vector differs")
                counts["matched"] += 1
            except (KeyError, TypeError, ValueError, OSError) as exc:
                unmatched.append({"market":mode, "key":key, "error":str(exc)[:120]})
    absent = [mode for mode, item in rows.items() if not item["published"]]
    return result("pass" if rows and not absent and not unmatched else "incomplete",
                  published=sum(x["published"] for x in rows.values()), matched=sum(x["matched"] for x in rows.values()),
                  missing_publications=absent, modes=rows, unmatched=unmatched)


def reference_mode_plan(vault, session, phase, rows):
    """Choose a real eligible target from each *exact* reference, independently of its study queue."""
    from stockagent.live.score_attribution_store import INPUT_LIMIT, digest_file, generation, revision_directory
    from stockagent.live.signal_artifacts import read_execution_weight_rows
    from stockagent.live.tw_signal_versions import close_head, read_version, rolling_input_root

    if phase not in {"preopen", "futures_preopen", "close"}:
        raise ValueError("unsupported reference phase")
    plan, targets = {}, []
    for mode, receipt in sorted(rows.items()):
        row = plan[mode] = {k: receipt[k] for k in ("publication", "published_at", "capture", "score", "key") if k in receipt}
        if row["publication"] != "published":
            continue
        try:
            key = receipt["key"]
            published = read_version(vault, mode, session, phase, key)
            if phases.stamp(published["published_at"]) != phases.stamp(receipt["published_at"]):
                raise ValueError("phase head changed")
            path = Path(published["summary_path"]).with_name("execution_weights.json")
            before = generation(path)
            if path.resolve(strict=True) != path or before[2] > 16 * 1024**2:
                raise ValueError("invalid weights member")
            weights = read_execution_weight_rows(path, market=mode, signal_id=published["signal_id"])
            if any(type(w.get("tradable")) is not bool for w in weights):
                raise ValueError("missing reference eligibility")
            eligible = [w for w in weights if w["tradable"]]
            if not eligible:
                row.update(disposition="no_eligible_scores")
                continue
            pick = min(eligible, key=lambda w: (-abs(w["target_weight"]), w["symbol"]))
            row.update(eligible=len(eligible), targets=sum(w["target_weight"] != 0 for w in eligible),
                       sample=pick["symbol"], sample_published_score=pick.get("score"), weights_sha256=digest_file(path))
            if receipt.get("score") in ORIGINAL_EXACT_STATES:
                day = published["day"]
                scope = rolling_input_root(vault, mode, day, key) if phase == "close" and close_head(vault, mode).exists() else vault
                job = read_object(revision_directory(scope, mode, day, key)/"input.json", INPUT_LIMIT)
                if not _published_vector_matches(vault, job, published, path, weights, row["weights_sha256"]):
                    raise ValueError("published eligible vector differs from the original-score proof")
                row["score_digest_reconciled"] = True
            if generation(path) != before:
                raise ValueError("published weights changed")
            targets.append(target_spec(f"{pick['symbol']}:{mode}:{session}:{phase}:{key}"))
        except (OSError, KeyError, TypeError, ValueError) as exc:
            row.update(disposition="invalid_reference", error=type(exc).__name__)
    return plan, targets


def reference_mode_result(plan, targets, browser):
    selected = {s["mode"]: s for s in targets}
    rendered = {r["target"]["mode"]: r for r in browser.get("targets", [])
                if r["target"] in targets}
    for mode, row in plan.items():
        sample = rendered.get(mode, {})
        row["browser"] = sample
        row["verified"] = bool(row.get("score") in ORIGINAL_EXACT_STATES and row.get("capture") == "captured"
            and row.get("score_digest_reconciled") is True and not row.get("disposition")
            and mode in selected and not sample.get("failure") and sample.get("target") == selected[mode]
            and (row.get("targets") == 0 and sample.get("missing_semantics") == "no_target"
                 or row.get("targets", 0) > 0 and sample.get("reports_original_score_verified") and
                 (sample.get("score_already_reproduced") or sample.get("shap") and sample.get("replace")
                  and sample.get("score") is not None and sample["score"] == row.get("sample_published_score"))))
    errors = browser.get("page_errors")
    ok = bool(plan) and errors == [] and all(row["verified"] for row in plan.values())
    return result("pass" if ok else "incomplete", modes=plan, verified=sum(r["verified"] for r in plan.values()),
                  source_vectors_verified=sum(r.get("score_digest_reconciled") is True for r in plan.values()),
                  recovered_after_transient_http=sum(any(a.get("http") in {502,503,504} or a.get("result")=="connection_error"
                       for a in r["browser"].get("http_attempts",[])) and r["verified"] for r in plan.values()),
                  configured=len(plan), browser_errors=errors, scope="full original eligible vector; one real browser stock per mode")


def opening_mode_plan(vault, report):
    """Read each mode's latest fenced formal version, never a reference head.

    The target denominator comes from the entire original execution-weight
    artifact, not the stock results which happened to finish. The browser is
    sampled separately, using this same exact version and a real target.
    """
    from stockagent.live.signal_artifacts import read_execution_weight_rows
    from stockagent.live.score_attribution_evidence import read_score_attribution
    from stockagent.live.score_attribution_store import (
        digest_file, generation, report_name, revision_directory,
    )
    from stockagent.live.tw_signal_versions import read_version

    session = report["session_date"]
    results, samples = {}, []
    for market, mode in sorted(report["modes"].items()):
        versions = mode["versions"]
        row = results[market] = {"published": len(versions), "published_keys_sha256": _key_digest(v["key"] for v in versions),
            "exact_original_versions": sum(v["score_replay"] in ORIGINAL_EXACT_STATES for v in versions),
            "state": "no_formal_opening_publication"}
        if not versions:
            continue
        latest = max(versions, key=lambda item: (phases.stamp(item["published_at"]), item["key"]))
        key = latest["key"]
        row.update(key=key, published_at=latest["published_at"], score_replay=latest["score_replay"])
        try:
            publication = read_version(vault, market, session, "opening", key)
            signal = latest["signal_id"]
            indexed_at, durable_at = phases.stamp(publication["published_at"]), phases.stamp(latest["published_at"])
            # Canonical version uses the writer's in-lease clock; native
            # latency samples after the pointer has reached durable storage.
            if (publication["signal_id"] != signal or indexed_at is None or durable_at is None
                    or not datetime.fromisoformat(session + "T09:00:00+08:00") <= indexed_at <= durable_at):
                raise ValueError("native and indexed publication differ")
            row["indexed_at"] = indexed_at.isoformat()
            row["index_to_durable_ms"] = round((durable_at - indexed_at).total_seconds() * 1000, 3)
            path = Path(publication["summary_path"]).with_name("execution_weights.json")
            before = generation(path)
            if path.resolve() != path or before[2] > 16 * 1024**2:
                raise ValueError("invalid published weights member")
            directory = revision_directory(vault, market, session, key)
            _, replay, job = opening.capture_status(directory, market, session, key, signal)
            weights = read_execution_weight_rows(path, market=market, signal_id=signal)
            if any(type(w.get("tradable")) is not bool for w in weights):
                raise ValueError("incomplete original eligibility")
            if job is not None and (Path(job["execution_weights_path"]) != path
                    or digest_file(path) != job["execution_weights_sha256"]
                    or job["symbols"] != [w["symbol"] for w in weights]
                    or job["mask"] != [w["tradable"] for w in weights]):
                raise ValueError("published weights do not match sealed score input")
            if generation(path) != before:
                raise ValueError("published weights changed during read")
            targets = [w for w in weights if w["tradable"] and w["target_weight"] != 0.]
            verified, dispositions = [], Counter()
            if replay in ORIGINAL_EXACT_STATES:
                for target in targets:
                    symbol = target["symbol"]
                    status_file = (directory / report_name(symbol)).with_suffix(".status.json")
                    if not status_file.is_file():
                        dispositions["not_ranked"] += 1
                        continue
                    evidence = read_score_attribution(vault, market=market, day=session, key=key, symbol=symbol,
                                                      score=target["score"], allowed=True, detail=True, phase="opening")
                    status = evidence["status"]
                    if status == "ready" and evidence.get("rank_precision", {}).get("state") == "grid_agreement":
                        if evidence["features"] != job["features"] or evidence["window_dates"] != job["window_dates"]:
                            dispositions["ordered_rank_axes_changed"] += 1
                        else:
                            verified.append(target)
                            dispositions["verified_full_ig_rank"] += 1
                    else:
                        dispositions["legacy_ig_estimate" if status == "ready" else status] += 1
            else:
                dispositions["original_score_not_reproduced"] = len(targets)
            row.update(state="observed", eligible=sum(w["tradable"] for w in weights), targets=len(targets),
                       verified_full_ig_ranks=len(verified), rank_states=dict(dispositions),
                       reference_scope="latest_fenced_formal_opening_revision_only")
            if targets:
                sample = min(verified or targets, key=lambda w: (-abs(w["target_weight"]), w["symbol"]))
                spec = target_spec(f"{sample['symbol']}:{market}:{session}:opening:{key}")
                samples.append(spec)
                row.update(sample_symbol=sample["symbol"], sample_published_score=sample.get("score"),
                           sample_requires_grid=bool(verified))
        except (OSError, ValueError, KeyError, TypeError) as exc:
            row.update(state="publication_or_rank_evidence_invalid", error=type(exc).__name__)
    return results, samples


def opening_mode_result(modes, browser):
    samples = {row["target"]["mode"]: row for row in browser.get("targets", [])}
    for market, row in modes.items():
        sample = samples.get(market)
        row["browser"] = sample
        row["private_index"] = browser.get("opening_indexes", {}).get(market)
        row["browser_full_ig_heatmap"] = bool(sample and not sample.get("failure")
            and sample["target"]["signal"] == row.get("key") and sample["target"]["symbol"] == row.get("sample_symbol")
            and sample.get("reports_original_score_verified") and sample.get("score") == row.get("sample_published_score")
            and sample.get("rank") and sample.get("ig", {}).get("grid_agreement"))
    browser_errors = bool(browser.get("page_errors") or browser.get("status") == "fail"
                          or any(row.get("failure") for row in samples.values()))
    complete = len(modes) == 8 and not browser_errors and all(
        row["state"] == "observed" and row["published"] > 0 and row["exact_original_versions"] == row["published"]
        and row["targets"] > 0 and row["verified_full_ig_ranks"] == row["targets"] and row["browser_full_ig_heatmap"]
        and (row["private_index"] or {}).get("status") == "exact_version_on_private_index"
        for row in modes.values())
    return result("pass" if complete else "incomplete", modes=modes, browser_errors=browser_errors,
                  browser_scope="at_most_one_real_stock_per_mode; no fixture/no native substitution")


def _run_check(action):
    try:
        return action()
    except Exception as exc:
        # Reports are private, but do not persist headers, bodies or tokens
        # from exception messages; retain the failed capability and type.
        return result("fail", error=type(exc).__name__)


def close_retention_check(vault, roster):
    from stockagent.live.tw_signal_versions import is_current_close

    rows = {}
    for market in roster:
        try:
            row = read_object(vault / "close_latest" / (market + ".json"), 8192)
            if (row.get("market") != market or not is_current_close(vault, market, row["day"], row["key"])
                    or row["key"] == "0" * 32 or is_current_close(vault, market, row["day"], "0" * 32)):
                raise ValueError("rolling close identity is not exclusive")
            rows[market] = {"day": row["day"], "state": "current_pointer_verified"}
        except (OSError, ValueError, TypeError, KeyError):
            rows[market] = {"state": "close_pointer_not_verified"}
    return result("pass" if rows and all(v["state"] == "current_pointer_verified" for v in rows.values())
                  else "incomplete", modes=rows)


def offline_checks(root: Path, fold_ids):
    from scripts.explainability_offline_checks import offline_checks as inspect_folds
    return inspect_folds(root, fold_ids)


def collect(args, *, now):
    checks = {key: result("unverified", reason="explicit readback evidence not supplied") for key in INVENTORY}
    session = args.session_date.isoformat()
    vault = attribution_root(REPO)
    joined = None
    report = None
    if args.opening_fence:
        fence = read_object(args.opening_fence, 64 * 1024**2)
        if fence["session_date"] != session:
            raise ValueError("opening fence is for another session")
        if now < datetime.fromisoformat(session + "T09:00:00+08:00"):
            raise ValueError("opening observation requires the exchange gate to have passed")
        report = opening.observe(REPO, fence, now)
    elif args.opening_report:
        report = read_object(args.opening_report, 64 * 1024**2)
    joined = phases.collect(REPO, args.session_date, now=now, opening=report)
    if report is not None:
        evidence = _run_check(lambda: dict(zip(("opening_capture", "score_reproduction"),
            opening_checks(report, session, joined["phase_heads"]["preopen"]["modes"], now=now), strict=True)))
        for key in ("opening_capture", "score_reproduction"):
            checks[key] = evidence.get(key, evidence)
        if getattr(args, "verify_published_vectors", False) and checks["opening_capture"]["status"] != "fail":
            checks["published_vector_readback"] = _run_check(lambda: published_vector_check(vault, report))
    phase_rows = joined["phase_heads"]
    expected_modes = phase_rows["preopen"]["modes"]
    done = {"preopen": (8, 30), "futures_preopen": (8, 45), "close": (13, 30)}
    due = [name for name, (hour, minute) in done.items()
           if name in phase_rows and now >= datetime.combine(args.session_date, datetime.min.time(), TAIPEI)
           + timedelta(hours=hour, minutes=minute)]
    phases_pass = due and expected_modes and all(
        phase_rows[name]["publication"].get("published", 0) == len(expected_modes) for name in due)
    checks["phase_publication"] = result("pass" if phases_pass else "incomplete",
        due_phases=due, formal_reference_heads=phase_rows, futures_open_prices=joined.get("futures_source"),
        opening=joined["opening"]["status"])
    checks["close_retention"] = close_retention_check(vault, expected_modes)
    if args.historical:
        checks["historical_backfill"] = _run_check(lambda: reconstruction_check(vault, args.historical, expected_modes, now=now))
    if args.offline_root and args.fold:
        offline = _run_check(lambda: offline_checks(args.offline_root, sorted(set(args.fold))))
        for key in ("offline_portfolio", "offline_diagnostics", "offline_screening", "cross_asset"):
            checks[key] = offline.get(key, offline)
    if args.public_base or args.owner_base and args.browser_context:
        from scripts.verify_tw_research_explorer import check

        if args.public_base:
            checks["privacy"] = _run_check(lambda: result("pass", browser=check(
                args.public_base, session, owner=False, shots=None)))
        if args.owner_base and args.browser_context:
            context = _run_check(lambda: result("pass", browser=check(args.owner_base, session, owner=True, shots=None)))
            checks["stock_context"] = checks["market_context"] = context
    mode_plan, mode_targets = {}, []
    if args.opening_mode_readback:
        if checks["opening_capture"]["status"] == "fail" or report is None:
            checks["opening_mode_readback"] = result("fail", reason="no clean fenced publication inventory")
        else:
            mode_plan, mode_targets = opening_mode_plan(vault, report)
    ref_phase = getattr(args, "reference_mode_readback", None)
    refs, ref_targets = reference_mode_plan(vault, session, ref_phase, phase_rows[ref_phase]["modes"]) if ref_phase else ({}, [])
    targets = (args.target or []) + mode_targets + ref_targets
    browser = {}
    if args.owner_base and (targets or mode_plan):
        browser = _run_check(lambda: dict(zip(("targets", "page_errors", "opening_indexes"),
            stock_version_browser(args.owner_base, targets, opening_session=session, modes=mode_plan), strict=True)))
        rows = browser.get("targets", [])
        has_error = browser.get("status") == "fail" or bool(browser["page_errors"]) or any("failure" in row for row in rows)
        for key, predicate in {
            "version_missing": lambda x: x.get("missing_semantics"),
            "group_replacement": lambda x: x.get("replace"),
            "group_shap": lambda x: x.get("shap"),
            "integrated_gradients": lambda x: x.get("ig", {}).get("numerical_status") == "verified"
                and x["ig"]["grid_agreement"],
            "feature_ranking": lambda x: x.get("native") or x.get("rank") and x["ig"]["grid_agreement"],
            "native_path": lambda x: x.get("native"),
        }.items():
            matched = sum(bool(predicate(x)) for x in rows)
            checks[key] = result("fail" if has_error else "sample_pass" if matched else "incomplete",
                                matched_samples=matched, browser=browser)
    if mode_plan:
        observed = [row for row in browser.get("targets", []) if row["target"] in mode_targets]
        checks["opening_mode_readback"] = opening_mode_result(mode_plan, {**browser, "targets": observed})
    if ref_phase:
        checks["reference_scores_readback"] = reference_mode_result(refs, ref_targets, browser)
    return {"contract": CONTRACT, "session_date": session, "observed_at": now.isoformat(),
            "read_only_trade_state": True, "inventory": INVENTORY, "checks": checks,
            "summary": dict(Counter(row["status"] for row in checks.values()))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", action="store_true", help="list capabilities; not an acceptance verdict")
    parser.add_argument("--session-date", type=date.fromisoformat)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--opening-fence", type=Path, help="re-observe the original pre-open fence now")
    source.add_argument("--opening-report", type=Path, help="audit a saved opening receipt at its historical clock")
    parser.add_argument("--historical", type=lambda value: date.fromisoformat(value).isoformat(), action="append")
    parser.add_argument("--owner-base", type=lambda value: value.rstrip("/"))
    parser.add_argument("--public-base", type=lambda value: value.rstrip("/"))
    parser.add_argument("--browser-context", action="store_true", help="exercise stock/macro on five viewport widths")
    parser.add_argument("--opening-mode-readback", action="store_true",
                        help="verify every mode's latest formal version and a real owner-browser sample per mode")
    parser.add_argument("--reference-mode-readback", choices=("preopen", "futures_preopen", "close"),
                        help="verify original scores and the exact rendered private reference separately from openings")
    parser.add_argument("--verify-published-vectors", action="store_true", help="read and match every actual published score vector")
    parser.add_argument("--target", type=target_spec, action="append", help="SYMBOL:MODE:SESSION:VIEW:OPAQUE_KEY")
    parser.add_argument("--offline-root", type=Path, help="check existing artifacts, no model runs")
    parser.add_argument("--fold", type=int, action="append", help="expected fold ID for selected offline root")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--require", choices=INVENTORY, action="append",
                        help="exit 1 unless every required capability passes (default: all)")
    parser.add_argument("--require-sample", choices=INVENTORY, action="append",
                        help="explicitly accept a demonstrated sample only for the named capability; never promotes strict checks")
    args = parser.parse_args()
    if args.inventory:
        print(json.dumps(INVENTORY, ensure_ascii=False, indent=2))
        return 0
    if not args.session_date or not args.output or args.output.exists():
        parser.error("provide a session date and a new output path")
    if bool(args.offline_root) != bool(args.fold) or args.target and not args.owner_base:
        parser.error("--offline-root requires --fold; --target requires --owner-base")
    if args.opening_mode_readback and not (args.owner_base and (args.opening_fence or args.opening_report)):
        parser.error("--opening-mode-readback requires --owner-base and the opening fence or report")
    if args.reference_mode_readback and not args.owner_base:
        parser.error("--reference-mode-readback requires the actual owner URL")
    if args.verify_published_vectors and not (args.opening_fence or args.opening_report):
        parser.error("--verify-published-vectors requires the opening fence or report")
    report = collect(args, now=datetime.now(TAIPEI))
    strict = args.require or ([] if args.require_sample else list(INVENTORY))
    failures = required_failures(report["checks"], strict, args.require_sample or [])
    report["acceptance"]={"strict":strict,"sample_allowed":args.require_sample or [],"not_passed":failures}
    write_private_json(args.output, report)
    print(json.dumps({"summary": report["summary"], "not_passed": failures, "output": str(args.output)}, ensure_ascii=False))
    return int(bool(failures))


def required_failures(checks, strict, samples):
    return {k:checks[k]["status"] for k in dict.fromkeys([*strict,*samples])
            if checks[k]["status"] not in ({"pass"} if k in strict else {"pass","sample_pass"})}


if __name__ == "__main__":
    raise SystemExit(main())
