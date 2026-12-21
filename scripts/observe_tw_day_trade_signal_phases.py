#!/usr/bin/env python3
"""Retain a real public-browser observation of each TW signal phase.

Read-only: the page uses its own preview endpoint and notifications. In this
scoped browser, unrelated history/ledger API requests are not sent. The
independent native opening/whole-page auditors still own those contracts.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, time, timedelta
from http.client import HTTPConnection, HTTPException
import json
import math
from pathlib import Path
import re
import time as elapsed
from urllib.parse import urlsplit

from downloader.artifact_io import atomic_write_json
from scripts.probe_browser_runtime import browser_profile_launch_options
from scripts.tw_public_observed_release import PUBLIC_TW_URL as PUBLIC_URL
from stockagent.live.tw_day_trade_futures_preview import (
    FUTURES_OPEN, MAX_REFERENCE_SYMBOLS, OBSERVATION_END, PREVIEW_COMMIT_END, opening_coverage_summary,
)
from scripts.tw_signal_phase_evidence import (
    OPENING_LOG, TAIPEI, ReferenceSourceWitness, milliseconds, native_discord_warmup_evidence, native_reference_heads,
    opening_log_anchor, opening_log_window, opening_revision_summaries, opening_stage, reference_stage, through_clock,
    PUBLIC_DISPLAY_GOAL_MS,
)


ROOT = Path(__file__).resolve().parents[1]
# A missing/removed mode cannot make this acceptance turn green by shrinking
# the roster. Change this independently when the formal deployment changes.
EXPECTED = frozenset({
    "tw_day_trade_100m", "tw_day_trade_factorized_scale_separated_cash",
    "tw_day_trade_multi_basis", "tw_day_trade_multi_basis_22",
    "tw_day_trade_unit_mgda", "tw_day_trade_unit_mgda_2m_20261103",
    "tw_day_trade_unit_mgda_projection_l1", "tw_day_trade_v8_annual_log_cash",
})
WINDOWS = {
    # Real publication can wait for the official close receipt. Count proof
    # through the same Taipei calendar day and retain the actual delay.
    "close": (time(13, 30), time(23, 59, 0), time(23, 59, 0)),
    "preopen": (time(8, 30), time(8, 45), time(8, 46)),
    "futures_preopen": (FUTURES_OPEN, PREVIEW_COMMIT_END, time(8, 54)),
    "opening": (time(9), time(9, 1), time(9, 16)),
}
# The guardian consumes WINDOWS for model-publication readiness. Rollover
# is a separately recorded presentation check, not a historical signal SLA.
OBSERVATION_WINDOWS = {"rollover": (time(8), time(8, 1, 10), time(8, 2)), **WINDOWS}
PREVIEW_API = {"published-signals", "updates", "notifications"}


def record_http_status(proof, *, page_url, response_url, status):
    """Track what the armed tab actually reached; skip intentionally blocked routes."""
    page, response = urlsplit(page_url), urlsplit(response_url)
    base = page.path.rstrip("/")
    if (response.scheme, response.netloc) != (page.scheme, page.netloc):
        return
    endpoint = response.path.removeprefix(base + "/api/")
    if response.path.rstrip("/") == base:
        endpoint = "document"
    elif endpoint == response.path or endpoint not in PREVIEW_API | {"status"}:
        return
    statuses = proof.setdefault("public_http_status_counts", {}).setdefault(endpoint, {})
    key = str(status)
    statuses[key] = statuses.get(key, 0) + 1
    if 500 <= int(status) < 600:
        now = datetime.now(TAIPEI).isoformat()
        fault = proof.setdefault("public_http_error_windows", {}).setdefault(endpoint, {}).setdefault(
            key, {"first_observed_at":now})
        fault["last_observed_at"] = now
    return endpoint


def _public_origin_sample(endpoint, upstream_status):
    """A causal hint during a WAN 5xx: local listener availability, never proof of a valid signal."""
    sample = {"observed_at":datetime.now(TAIPEI).isoformat(), "public_endpoint":endpoint,
              "public_status":upstream_status, "scope":"loopback_health_only_not_data_or_execution"}
    start = elapsed.monotonic()
    connection = HTTPConnection("127.0.0.1",8770,timeout=0.75)
    try:
        connection.request("GET","/healthz")
        response = connection.getresponse()
        sample["local_http_status"] = response.status
    except (HTTPException,OSError) as error:
        sample["local_transport_error"] = type(error).__name__
    finally:
        connection.close()
    sample["local_ms"] = round(1000*(elapsed.monotonic()-start),2)
    return sample


def public_http_503_observation(proof):
    counts = proof.get("public_http_status_counts", {})
    observed = sum(sum(statuses.values()) for statuses in counts.values())
    count_503 = sum(statuses.get("503", 0) for statuses in counts.values())
    preview = counts.get("published-signals", {}).get("200", 0) > 0
    return {
        "observed_responses": observed, "http_503_count": count_503,
        "preview_200_observed": preview, "no_503_verified": bool(observed and preview and not count_503),
    }


def public_http_availability(proof):
    """A recovered response does not erase an earlier service/gateway failure."""
    result = public_http_503_observation(proof)  # retained reader-facing 503 metric
    failures = {name:{code:n for code,n in counts.items() if len(code)==3 and code.startswith("5") and n}
                for name,counts in proof.get("public_http_status_counts", {}).items()}
    failures = {name:counts for name,counts in failures.items() if counts}
    return {**result, "http_5xx_count":sum(sum(counts.values()) for counts in failures.values()),
            "http_5xx_by_endpoint":failures,
            "no_5xx_verified":bool(result["preview_200_observed"] and not failures)}


ROLLOVER_CAPTURE_JS = r"""async () => {
  // Two frames establish paint; reading the API alone is not browser proof.
  await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
  const $ = id => document.getElementById(id);
  const panel = $('published-signals'), count = $('published-signal-phase');
  const {data, error} = window.StockAgentPublishedSignals?.getSnapshot?.() || {};
  const rows = Array.from($('published-signal-status')?.querySelectorAll('[data-preview-market]') || []);
  return {
    painted_at: new Date().toISOString(), rendered: panel?.checkVisibility() &&
      count?.checkVisibility() && document.visibilityState === 'visible',
    follow: $('follow-latest-session')?.getAttribute('aria-pressed') === 'true',
    rollover_label: $('follow-latest-session')?.textContent,
    start: $('detail-start-date')?.value, end: $('detail-end-date')?.value,
    phase: count?.getAttribute('data-preview-phase'), label: count?.textContent,
    error, roster: data?.modes.map(m => m.market),
    modes: data?.completed_reference.modes,
    rendered_modes: Object.fromEntries(rows.map(r => [r.dataset.previewMarket,
      {text:r.querySelector('strong')?.textContent, paper_registration:r.dataset.paperRegistration}])),
  };
}"""


def evaluate_rollover_capture(view, *, prior, start, observed):
    """Report date advancement and availability of existing references separately."""
    missing = dict.fromkeys(EXPECTED, "closing_reference_not_rendered")
    try:
        captured = through_clock(view.get("painted_at"))
    except ValueError:
        return False, {}, missing
    session = start.date().isoformat()
    switched = (view.get("follow") is True and "08:00" in (view.get("rollover_label") or "")
                and start <= captured <= observed and view.get("start") == view.get("end") == session)
    roster = view.get("roster") or []
    previous_close = view.get("phase") == "close" and (view.get("label") or "").startswith(
        f"盤後收盤參考 · {prior} · ")
    if (not switched or not view.get("rendered") or view.get("error") or not previous_close
            or len(roster) != len(EXPECTED) or set(roster) != EXPECTED):
        return switched, {}, missing
    modes = view.get("modes") or []
    names = [m.get("market") for m in modes]
    if len(set(names)) != len(names) or set(names) - EXPECTED:
        return switched, {}, dict.fromkeys(EXPECTED, "invalid_reference_roster")
    samples = {}
    for mode in modes:
        market = mode["market"]
        card = view.get("rendered_modes", {}).get(market) or {}
        key, text = mode.get("public_signal_key"), card.get("text") or ""
        count = mode.get("target_count")
        if (mode.get("status") != "published" or mode.get("stale") or mode.get("price_data_date") != prior
                or mode.get("opening_execution_eligible") is not False or mode.get("reference_only") is not True
                or mode.get("execution_preview_only") is not True
                or not isinstance(key, str) or not re.fullmatch(r"[a-f0-9]{32}", key)
                or type(count) is not int or count < 0 or card.get("paper_registration") != "not_applicable"
                or not text.startswith(f"已發布 · {prior} 收盤價 · ") or not text.endswith(f" · {count} 筆")):
            continue
        try:
            ready = through_clock(mode.get("signal_ready_at"))
            released = through_clock(mode.get("reference_published_at") or mode.get("artifact_published_at"))
        except ValueError:
            continue
        if not datetime.combine(datetime.fromisoformat(prior).date(), time(13, 30), TAIPEI) <= ready <= released <= captured:
            continue
        samples[market] = {"key":key, "price_data_date":prior, "target_count":count,
            "signal_ready_at":ready.isoformat(), "published_at":released.isoformat(), "painted_at":captured.isoformat(),
            "rollover_to_visible_ms":milliseconds(captured, start), "new_signal_at_rollover":False}
        missing.pop(market)
    return switched, samples, missing


def observe_rollover_in_armed_tab(page, start, deadline, due, proof, save, have_simulation_dto):
    # Unlike the publication phases, the status request must be allowed.
    # Nothing in this observer triggers a status fetch or moves the filter.
    prior = proof["prior_verified_display_session"]
    while datetime.now(TAIPEI) < deadline:
        view = page.evaluate(ROLLOVER_CAPTURE_JS) or {}
        now = datetime.now(TAIPEI)
        paint = view.get("painted_at")
        if not proof.get("baseline_before_phase") and view.get("follow") is True and paint:
            if (through_clock(paint) < start and view.get("start") == view.get("end") == prior):
                proof["baseline_before_phase"] = {"painted_at":paint, "visible_date":prior}
                save()
        switched, published, missing = evaluate_rollover_capture(view, prior=prior, start=start, observed=now)
        proof.update(latest_rollover_filter={key:view.get(key) for key in ("painted_at","start","end","follow","rollover_label")},
                     missing=missing, latest_valid_count=len(published))
        if switched:
            proof.setdefault("rollover_visible_at", paint)
            proof["rollover_to_date_visible_ms"] = milliseconds(through_clock(proof["rollover_visible_at"]), start)
        if published and have_simulation_dto():
            proof["first_per_mode"].update({m:v for m,v in published.items() if m not in proof["first_per_mode"]})
            if not missing:
                proof["coherent_rollover_reference_readback"] = published
                proof["timing_measured_count"] = len(published)
                proof["timing_status"] = "complete"
                if proof["browser_navigations_after_load"]:
                    proof["status"] = "observed_after_unexpected_navigation"
                elif not proof["browser_loaded_before_phase"] or not proof.get("baseline_before_phase"):
                    proof["status"] = "observed_without_prephase_baseline"
                else:
                    proof["status"] = "complete" if through_clock(paint) < due else "complete_late"
                return
        page.wait_for_timeout(200)
    proof["status"] = "references_incomplete" if proof.get("rollover_visible_at") else "rollover_not_observed"
PREVIEW_LABELS = {"close": "盤後收盤參考", "preopen": "08:30 盤前參考",
                  "futures_preopen":"08:45 個股期貨參考", "opening": "開盤／盤中訊號"}


def visual_snapshot_valid(capture):
    roster = capture.get("roster") or []
    return (len(roster) == len(EXPECTED) and set(roster) == EXPECTED
            and capture.get("simulated") is True and not capture.get("error")
            and capture.get("visible") and isinstance(capture.get("rendered_head"), list)
            and capture.get("rendered_head") == capture.get("expected_head"))


def evaluate_capture(capture, *, phase, start, observed):
    """Judge immutable identities, stage clocks and actual rendered evidence."""
    published, blockers = {}, {market: "not_published_for_phase" for market in sorted(EXPECTED)}
    if not isinstance(capture, dict):
        return published, blockers, "no_browser_capture"
    session = start.date().isoformat()
    try:
        painted = through_clock(capture.get("painted_at"))
    except ValueError:
        return published, blockers, "invalid_browser_clock"
    roster = capture.get("roster") or []
    if not (len(roster) == len(EXPECTED) and set(roster) == EXPECTED):
        return published, blockers, "unexpected_public_roster"
    if capture.get("session_date") != session or painted < start or painted > observed:
        return published, blockers, "other_session_or_observation_clock"
    if not visual_snapshot_valid(capture):
        return published, blockers, "browser_render_or_contract_not_confirmed"

    modes = capture.get("modes") or []
    market_ids = [mode.get("market") for mode in modes]
    if set(market_ids) - EXPECTED or len(set(market_ids)) != len(market_ids):
        return published, blockers, "invalid_phase_roster"
    schedule = capture.get("schedule") or {}
    preopen_reference = phase in ("preopen","futures_preopen")
    price_date = schedule.get("previous_price_date") if preopen_reference else session
    if preopen_reference and (not isinstance(price_date, str) or not price_date < session
                                or schedule.get("expected_preopen_session") != session):
        return published, blockers, "previous_completed_session_unverified"
    if phase == "close" and schedule.get("expected_close_date") != session:
        return published, blockers, "expected_close_session_unverified"

    expected_count = sum(mode.get("status") == "published" and not mode.get("stale") for mode in modes)
    targets = capture.get("target_count")
    count_text = capture.get("count_text") or ""
    if "preview_phase" in capture:
        if capture["preview_phase"] != phase:
            return published, blockers, "primary_preview_not_in_phase"
        # The page can correctly show a formal opening publication alongside
        # non-executable model calculations for blocked markets. Certify only
        # the formal rows, and validate the separate rendered count exactly.
        calculated = capture.get("calculated_count",0)
        if (type(calculated) is not int or not 0<=calculated<=len(EXPECTED)-expected_count
                or (calculated and phase!="opening")):
            return published, blockers, "invalid_calculated_count"
        suffix = f"；另 {calculated} 模式已算出目標，執行待對帳" if calculated else ""
        summary_valid = count_text == (f"{PREVIEW_LABELS[phase]} · {session} · "
                                       f"{expected_count}/{len(EXPECTED)} 模式已發布 · {targets} 筆{suffix}")
    else:
        # Read older browser reports without upgrading their evidence to the primary panel.
        summary_valid = count_text.startswith(f"{session} · ") and count_text.endswith(
            f"/ {targets} 筆" if phase == "opening" else f"{expected_count}/{len(EXPECTED)} 模式 · {targets} 筆")
    if type(targets) is not int or not summary_valid:
        return published, blockers, "phase_summary_not_rendered"
    if phase == "futures_preopen" and "preview_phase" not in capture:
        return published, blockers, "primary_futures_preview_unverified"

    for mode in modes:
        market, key = mode["market"], mode.get("public_signal_key")
        n = mode.get("target_count")
        if mode.get("status") != "published" or mode.get("stale"):
            blockers[market] = "stale" if mode.get("stale") else mode.get("status", "unpublished")
            continue
        if not isinstance(key, str) or not re.fullmatch(r"[a-f0-9]{32}", key) or type(n) is not int or n < 0:
            blockers[market] = "invalid_version_or_target_count"
            continue
        if (mode.get("price_data_date") != price_date
                or mode.get("execution_preview_only") is not True):
            blockers[market] = "wrong_price_session_or_not_preview"
            continue
        try:
            ready = through_clock(mode.get("signal_ready_at"))
            artifact = through_clock(mode.get("artifact_published_at"))
            if not start <= ready <= artifact <= painted:
                raise ValueError("phase clocks")
            released = artifact
            if phase == "opening":
                if (mode.get("publication_channel") != "opening"
                        or mode.get("completed_session_calculation") is not False
                        or mode.get("reference_only") is True
                        or mode.get("opening_execution_eligible") is False
                        or market not in capture.get("opening_status_visible", [])):
                    blockers[market] = "opening_version_not_rendered"
                    continue
            else:
                if (mode.get("reference_phase") != phase or mode.get("reference_session_date") != session
                        or mode.get("publication_channel") != "reference"
                        or mode.get("completed_session_calculation") is not True
                        or mode.get("reference_only") is not True
                        or mode.get("opening_execution_eligible") is not False):
                    blockers[market] = "not_current_certified_reference"
                    continue
                source = through_clock(mode.get("source_accepted_at"))
                released = through_clock(mode.get("reference_published_at"))
                if phase == "futures_preopen" and (
                        type(mode.get("futures_input_count")) is not int
                        or not 0 < mode["futures_input_count"] <= MAX_REFERENCE_SYMBOLS
                        or source < datetime.combine(start.date(), OBSERVATION_END, TAIPEI)
                        or market not in capture.get("futures_status_visible",[])):
                    blockers[market] = "physical_futures_reference_not_rendered"
                    continue
                if not source <= ready <= artifact <= released <= painted or not (
                    source >= start if phase == "close"
                    else source.date() == start.date() and released.time() < WINDOWS[phase][1]
                ):
                    raise ValueError("reference clocks")
        except (OverflowError, ValueError):
            blockers[market] = "invalid_clock_or_outside_phase"
            continue
        blockers.pop(market)
        sample = {
            "key": key, "target_count": n, "price_date": price_date,
            "signal_ready_at": mode["signal_ready_at"], "published_at": released.isoformat(),
            "source_accepted_at": mode.get("source_accepted_at"),
            "browser_painted_at": painted.isoformat(),
            "clock_to_browser_ms": milliseconds(painted, start),
            "publication_to_browser_ms": milliseconds(painted, released),
        }
        try:
            paint_event = through_clock(capture.get("dom_updated_at"))
        except ValueError:
            pass
        else:
            if released <= paint_event <= painted:
                sample.update(dom_updated_at=paint_event.isoformat(), render_frame_ms=milliseconds(painted, paint_event),
                              publication_to_dom_update_ms=milliseconds(paint_event, released))
                fetch = capture.get("preview_fetch") or {}
                try:
                    requested = through_clock(fetch.get("requested_at"))
                    transferred = through_clock(fetch.get("response_end_at"))
                except ValueError:
                    pass
                else:
                    if released <= requested <= transferred <= paint_event:
                        sample["browser_preview_fetch"] = {**fetch,
                            "boundary": "nearest preview fetch in the same DOM update window",
                            "publication_to_request_ms": milliseconds(requested, released),
                            "request_to_response_end_ms": milliseconds(transferred, requested),
                            "response_to_dom_update_ms": milliseconds(paint_event, transferred)}
                refresh = capture.get("preview_refresh") or {}
                if isinstance(refresh, dict) and refresh.get("status") == 200:
                    try:
                        requested, headers, decoded = (through_clock(refresh.get(field)) for field in
                            ("requested_at", "headers_at", "decoded_at"))
                    except ValueError:
                        pass
                    else:
                        if requested <= headers <= decoded <= paint_event and released <= decoded:
                            sample["browser_rendering_request"] = {
                                "contract": "exact_rendered_preview_request_wall_v1",
                                "requested_at": requested.isoformat(), "headers_at": headers.isoformat(),
                                "decoded_at": decoded.isoformat(),
                                "publication_clock_basis": "public_dto_clock",
                                "request_inflight_at_publication": requested < released,
                                "publication_to_request_ms": milliseconds(requested, released) if released <= requested else None,
                                "request_to_headers_ms": milliseconds(headers, requested),
                                "headers_to_decoded_ms": milliseconds(decoded, headers),
                                "decoded_to_dom_ms": milliseconds(paint_event, decoded),
                            }
                            trigger = refresh.get("trigger")
                            if isinstance(trigger, dict):
                                try:
                                    arrived = through_clock(trigger.get("received_at"))
                                except ValueError:
                                    pass
                                else:
                                    if (trigger.get("transport") in {"sse", "poll"}
                                            and re.fullmatch(r"[a-f0-9]{64}", str(trigger.get("revision") or ""))
                                            and arrived <= requested):
                                        sample["browser_rendering_request"].update(
                                            trigger=trigger["transport"],
                                            notification_arrived_at=arrived.isoformat(),
                                            notification_to_request_ms=milliseconds(requested, arrived),
                                            publication_to_notification_ms=(
                                                milliseconds(arrived, released) if released <= arrived else None),
                                        )
                notice = capture.get("signal_notice") or {}
                try:
                    noticed = through_clock(notice.get("received_at"))
                except ValueError:
                    pass
                else:
                    if released <= noticed <= paint_event and re.fullmatch(r"[a-f0-9]{64}", str(notice.get("revision") or "")):
                        sample["browser_signal_notice"] = {**notice,
                            "boundary": "latest aggregate signal notice before this DOM update, not version identity",
                            "publication_to_notice_ms": milliseconds(noticed, released),
                            "notice_to_dom_update_ms": milliseconds(paint_event, noticed)}
        published[market] = sample
    return published, blockers, "browser_captured"


# Installed before the page starts. Capture only after the actual UI renders;
# do not fetch a second snapshot or depend on the position/equity poller.
CAPTURE_JS = r"""(phase => {
  const previewStatus = () => document.getElementById('published-signal-phase');
  const countNode = () => previewStatus() || document.getElementById('published-signal-count');
  const scopeFor = (data, name) => name === 'opening' ? data : name === 'close'
    ? data.completed_reference : name === 'preopen' ? data.preopen_reference
    : name === 'futures_preopen' && data.futures_preopen_reference ? data.futures_preopen_reference : {modes:[],rows:[]};
  const currentRows = (data, name) => {
    const scope = scopeFor(data,name);
    const keys = new Set(scope.modes.filter(m => m.status === 'published' && !m.stale && (
      name === 'opening' || ((name === 'preopen' || name === 'futures_preopen') ? m.reference_phase === name
        : m.price_data_date === data.reference_schedule?.expected_close_date))).map(m => m.market));
    return scope.rows.filter(r => keys.has(r.market));
  };
  let scheduled = false, previous = null, lastEventAt, startedNotice = false, lastNotice = null, lastRefresh = null;
  const spool = {captures:[], dropped:0};
  window.__twPhaseCaptures = spool;
  window.addEventListener('stockagent:published-signals', event => {
    if (!startedNotice && window.StockAgentTwExecutionUpdates) {
      startedNotice = true;
      window.StockAgentTwExecutionUpdates.subscribe('signals', (notice, arrival) => {
        if (notice?.signal_revision && lastNotice?.revision !== notice.signal_revision)
          lastNotice = {revision:notice.signal_revision, received_at:arrival?.received_at ?? new Date().toISOString(),
            transport:arrival?.transport ?? null};
      });
    }
    lastEventAt = new Date().toISOString();
    lastRefresh = event.detail;
    if (scheduled) return;
    scheduled = true;
    const count = countNode(), position = count?.getBoundingClientRect();
    if (position && (position.top < 0 || position.bottom > innerHeight))
      count.scrollIntoView({block:'center',behavior:'instant'});
    requestAnimationFrame(() => requestAnimationFrame(() => {
      scheduled = false;
      const {data,error} = window.StockAgentPublishedSignals.getSnapshot();
      if (!data) return;
      const scope = scopeFor(data,phase);
      const modes = scope.modes.filter(m => !['preopen','futures_preopen'].includes(phase) || m.reference_phase === phase);
      const previewPhase = previewStatus()?.getAttribute('data-preview-phase');
      const rows = currentRows(data, phase), actualRows = currentRows(data, previewPhase);
      const count = countNode(), rect = count?.getBoundingClientRect();
      const renderedStatus = Array.from(document.getElementById('published-signal-status')?.children || []).map(item => [
        item.querySelector('span')?.textContent,item.querySelector('strong')?.textContent]);
      const occupied = new Set(data.modes.filter(m=>m.status==='published'||m.stale).map(m=>m.market));
      const calculatedCount = previewPhase === 'opening' ? new Set((data.intradayResearch||[])
        .filter(m=>!occupied.has(m.market)&&Date.parse(m.computed_at)<=Date.now()).map(m=>m.market)).size : 0;
      const selector = previewPhase === 'opening' ? 'data-public-signal-key' : 'data-reference-signal-key';
      const updatedAt = Date.parse(lastEventAt);
      const request = performance.getEntriesByName(new URL('api/published-signals',location.href).href)
        .findLast(entry => entry.responseEnd > 0 && Math.floor(performance.timeOrigin + entry.responseEnd) <= updatedAt);
      const absolute = t => new Date(performance.timeOrigin+t).toISOString();
      const event = {
        painted_at:new Date().toISOString(), dom_updated_at:lastEventAt, error, session_date:data.session_date,
        preview_fetch:request && {requested_at:absolute(request.startTime),response_end_at:absolute(request.responseEnd),
          server_timing:request.serverTiming.map(({name,duration})=>({name,duration}))},
        preview_refresh:lastRefresh,
        signal_notice:lastNotice,
        roster:data.modes.map(m => m.market), schedule:data.reference_schedule, modes,
        preview_phase:previewPhase || 'uncertified', count_text:count?.innerText, target_count:rows.length,
        calculated_count:calculatedCount,
        count_viewport:rect && [rect.top,rect.bottom,innerHeight],
        visible:document.visibilityState === 'visible' && count?.checkVisibility()
          && rect?.bottom > 0 && rect?.top < innerHeight,
        opening_status_visible:modes.filter(m => renderedStatus.some(([label,status]) =>
          label === m.label && status?.startsWith('已發布 · ') && status.endsWith(` · ${m.target_count} 筆`)))
          .map(m => m.market),
        futures_status_visible:modes.filter(m => renderedStatus.some(([label,status]) =>
          label === m.label && status?.startsWith(`已發布 · 期貨首筆參考 ${m.futures_input_count} 檔 · `)
            && status.endsWith(` · ${m.target_count} 筆`))).map(m => m.market),
        rendered_head:Array.from(document.getElementById('published-signal-body')?.querySelectorAll(
          `tr[${selector}][data-preview-current="true"]`) || [], r => r.getAttribute(selector)),
        expected_head:actualRows.slice(0,100).map(r => r.public_signal_key),
      };
      const key = JSON.stringify([event.session_date,event.preview_phase,event.schedule,event.visible,event.count_text,event.error,
        event.roster,modes.map(m=>[m.market,m.status,m.stale,m.public_signal_key]),event.rendered_head]);
      if (key !== previous) {
        previous = key;
        if (spool.captures.length < 64) spool.captures.push(event);
        else spool.dropped++;
      }
    }));
  });
})"""


def inspect_page(phase, start, deadline, due, proof, save, *, url, sample, require_advance, advance_market, witness):
    from playwright.sync_api import Error as BrowserError, sync_playwright
    from scripts.tw_public_observed_release import SameDocumentRelease, TopDocumentWatch, pin_accepted_release

    proof["status"] = "observing"
    save()
    release = None
    response = page = document_watch = None
    try:
        release = SameDocumentRelease(ROOT, url, pin_accepted_release(ROOT), require_status=phase=="rollover")
    except Exception as exc:
        # An unreadable Git receipt must not discard independently observed timings.
        proof["public_release_readback"] = {"verified": False, "reasons": ["git_pin_failed:" + type(exc).__name__]}
    with sync_playwright() as pw:
        browser = pw.chromium.launch(**browser_profile_launch_options("cpu-2d"), timeout=10_000)
        # No local health query on the healthy path. A bounded diagnostic runs
        # off the browser thread so it cannot delay the first signal timestamp.
        origin_probe = ThreadPoolExecutor(max_workers=1)
        pending_origin = []
        last_origin = -float("inf")
        def collect_origins():
            completed = [task for task in pending_origin if task.done()]
            for task in completed:
                pending_origin.remove(task)
                proof.setdefault("local_origin_samples_after_5xx",[]).append(task.result())
            if completed:
                save()
        try:
            page = browser.new_page(viewport={"width": 1280, "height": 800}, service_workers="block")
            document_watch = TopDocumentWatch(page, lambda count: proof.update(browser_navigations_after_load=count))
            # Retain the real same-origin signal/notification routes; refuse
            # unneeded journal/history requests and any mutating HTTP method.
            endpoints = PREVIEW_API | {"status"} if phase=="rollover" else PREVIEW_API

            def restrict(route):
                request = route.request
                segment = urlsplit(request.url).path.split("/api/", 1)
                if request.method not in {"GET", "HEAD"} or (
                    len(segment) == 2 and segment[1] not in endpoints
                ):
                    route.abort()
                else:
                    route.continue_()

            page.context.route("**/*", restrict)
            if phase != "rollover":
                page.add_init_script(f"({CAPTURE_JS})({json.dumps(phase)})")
            wire_response = None
            wire_proof = None

            def observe_wire(response):
                nonlocal wire_response,last_origin
                if release is not None:
                    release.observe(response)
                endpoint = record_http_status(proof, page_url=url, response_url=response.url, status=response.status)
                if (endpoint and 500<=response.status<600 and not pending_origin
                        and len(proof.get("local_origin_samples_after_5xx",[]))<64
                        and elapsed.monotonic()-last_origin>=60):
                    last_origin=elapsed.monotonic()
                    pending_origin.append(origin_probe.submit(_public_origin_sample,endpoint,response.status))
                if (wire_response is None and response.status == 200
                        and response.url == url.rstrip("/") + "/api/published-signals"):
                    wire_response = response

            page.on("response", observe_wire)
            proof["navigation_started_at"] = datetime.now(TAIPEI).isoformat()
            initial_navigation_errors = []
            proof["initial_navigation_errors"] = initial_navigation_errors
            for attempt in range(3):
                wire_response = None
                if release is not None:
                    release.reset()
                try:
                    response = page.goto(url, wait_until="domcontentloaded", timeout=12_000)
                    if response is not None and response.ok:
                        break
                    initial_navigation_errors.append({"status": response.status if response else None})
                except BrowserError as exc:
                    initial_navigation_errors.append({"error_type": type(exc).__name__})
                # Recover a bad initial navigation only. Once pre-armed,
                # never reload the page to help it pass the phase.
                if attempt == 2 or datetime.now(TAIPEI) >= (deadline if sample else start):
                    raise RuntimeError("initial public page navigation unavailable before observation")
                page.wait_for_timeout(750)
            document_watch.arm_current()
            navigation_ready = datetime.now(TAIPEI)
            proof["navigation_ready_at"] = navigation_ready.isoformat()
            proof["browser_loaded_before_phase"] = navigation_ready < start
            if phase == "rollover":
                def have_simulation_dto():
                    nonlocal wire_proof
                    if wire_response is not None and wire_proof is None:
                        envelope = wire_response.json()
                        wire_proof = (envelope.get("schema_version") == 1
                                      and envelope.get("simulation_only") is True
                                      and envelope.get("production_order_possible") is False)
                    return wire_proof
                return observe_rollover_in_armed_tab(page, start, deadline, due, proof, save, have_simulation_dto)
            proof["dropped_browser_captures"] = 0
            while True:
                collect_origins()
                if witness:
                    witness.observe(datetime.now(TAIPEI))
                batch = page.evaluate("""() => {
                    const spool = window.__twPhaseCaptures;
                    if (!spool) return null;
                    return {captures:spool.captures.splice(0),dropped:spool.dropped};
                }""") or {"captures": [], "dropped": 0}
                proof["dropped_browser_captures"] = batch["dropped"]
                for capture in batch["captures"]:
                    paint_at = capture["painted_at"]
                    # The frontend merges away the envelope after validating
                    # it. Examine its original response once, without issuing
                    # a second request or copying all rows on every revision.
                    if wire_response is not None and wire_proof is None:
                        envelope = wire_response.json()
                        wire_proof = (envelope.get("schema_version") == 1
                                      and envelope.get("simulation_only") is True
                                      and envelope.get("production_order_possible") is False)
                    capture["simulated"] = wire_proof
                    observed = datetime.now(TAIPEI)
                    painted = through_clock(paint_at)
                    if painted >= deadline:
                        continue
                    if (not sample and "baseline_before_phase" not in proof and painted < start
                            and visual_snapshot_valid(capture) and not proof["browser_navigations_after_load"]):
                        proof["baseline_before_phase"] = {"painted_at": paint_at, "session_date": capture["session_date"],
                            "keys": {mode["market"]: mode.get("public_signal_key") for mode in capture["modes"]}}
                        save()
                    published, missing, state = evaluate_capture(capture, phase=phase, start=start, observed=observed)
                    baseline = (proof.get("baseline_before_phase") or {}).get("keys") or {}
                    for market in tuple(published):
                        if baseline.get(market) == published[market]["key"]:
                            del published[market]
                            missing[market] = "unchanged_prephase_version"
                    proof.update(latest_evidence=state, missing=missing, latest_valid_count=len(published),
                                 last_browser_observation_at=paint_at,
                                 render_diagnostic={"visible":capture.get("visible"), "simulated":wire_proof,
                                     "preview_phase":capture.get("preview_phase"),
                                     "count_text":capture.get("count_text"), "error":capture.get("error"),
                                     "count_viewport":capture.get("count_viewport"),
                                     "rendered_rows":len(capture.get("rendered_head", [])),
                                     "expected_rows":len(capture.get("expected_head", []))})
                    first = proof["first_per_mode"]
                    new = set(published) - first.keys()
                    first.update({market: published[market] for market in sorted(new)})
                    if require_advance:
                        advanced_first = proof.setdefault("first_advanced_visible_per_mode", {})
                        for market in published:
                            if published[market]["key"] != first[market]["key"]:
                                advanced_first.setdefault(market, published[market])
                    if not missing:
                        proof["coherent_seven_mode_readback"] = published
                        advanced = sorted(market for market in published if first[market]["key"] != published[market]["key"])
                        proof["advanced_from_first_visible_version"] = advanced
                        if require_advance and (not advanced or (advance_market and advance_market not in advanced)):
                            if new:
                                save()
                            continue
                        if proof["browser_navigations_after_load"]:
                            proof["status"] = "observed_after_unexpected_navigation"
                            return
                        if not sample and (not proof["browser_loaded_before_phase"] or not proof.get("baseline_before_phase")):
                            proof["status"] = "observed_without_prephase_baseline"
                            return
                        if not sample and proof["dropped_browser_captures"]:
                            proof["status"] = "observed_with_capture_gap"
                            return
                        proof["status"] = ("sample_complete" if sample else "complete"
                                           if painted < due else "complete_late")
                        return
                    if new:
                        if witness:
                            proof["mode_timings_partial"] = {market: reference_stage(web, phase=phase,
                                phase_start=start, close_panels=witness.close_panels) for market, web in first.items()}
                        save()
                interval = .25 if phase == "opening" else 1 if phase == "preopen" else 5
                # Playwright's wait keeps its request interception/event loop
                # running. A process sleep here can stall genuine fetches.
                remaining = (deadline - datetime.now(TAIPEI)).total_seconds()
                if remaining <= 0:
                    break
                page.wait_for_timeout(min(interval, remaining) * 1000)
            proof["status"] = ("sample_no_new_version_observed"
                if require_advance and proof.get("coherent_seven_mode_readback") else
                "sample_incomplete" if sample else "incomplete")
        finally:
            if release is not None:
                try:
                    proof["public_release_readback"] = release.finish(response, page, lambda: proof.get("browser_navigations_after_load"))
                except Exception as exc:
                    proof["public_release_readback"] = {"verified":False, "reasons":["readback_failed:" + type(exc).__name__]}
            if document_watch is not None:
                proof["document_continuity"] = document_watch.evidence()
            browser.close()
            origin_probe.shutdown(wait=True)
            collect_origins()


def latency_target_readback(timings, *, sample_only):
    """Keep missing evidence, time spent waiting for the phase, and misses distinct."""
    def valid(value):
        return type(value) in {int, float} and math.isfinite(value) and value >= 0

    report = {"target_ms": PUBLIC_DISPLAY_GOAL_MS, "diagnostic_only": bool(sample_only)}
    endpoints = ("published_to_visible_ms", "data_ready_to_visible_ms", "phase_admitted_to_visible_ms")
    for field in endpoints:
        report[field] = {"within_target": [], "over_target": [], "unverified": []}
    for market in sorted(EXPECTED):
        item = timings.get(market, {})
        end_to_end = item.get("data_ready_to_visible_ms")
        phase_wait = item.get("intentional_wait_for_phase_ms", 0)
        admitted = (round(end_to_end - phase_wait, 3)
                    if valid(end_to_end) and valid(phase_wait) and phase_wait <= end_to_end else None)
        if item:
            item["phase_admitted_to_visible_ms"] = admitted
        for field in endpoints:
            latency = admitted if field == "phase_admitted_to_visible_ms" else item.get(field)
            verified = (valid(latency) and item.get("first_visible_matches_native_first") is not False
                        and (field == "published_to_visible_ms" or item.get("state") == "measured"))
            outcome = "over_target" if verified and latency > PUBLIC_DISPLAY_GOAL_MS else (
                "within_target" if verified else "unverified")
            report[field][outcome].append(market)
    return report


def attach_mode_timings(proof, *, phase, start, observed, anchor, witness, repo=ROOT):
    """Assign evidence gaps to a layer without claiming an unobserved root cause."""
    visible = proof["first_per_mode"]
    if proof.get("sample_only") and proof.get("first_advanced_visible_per_mode"):
        visible = {**visible, **proof["first_advanced_visible_per_mode"]}
        proof["timing_subject"] = "diagnostic_sample_first_advanced_paint_per_mode_or_first_if_unchanged"
    else:
        proof["timing_subject"] = "first_visible_version_per_mode"
    missing = EXPECTED - visible.keys()
    matched, first_native, failures = {}, {}, {}
    native_window_intact = True
    if phase == "opening":
        first_native, matched, failures, window = opening_log_window(repo / OPENING_LOG, anchor,
            start=start, observed=observed, markets=EXPECTED, visible=visible)
        proof["native_opening_window"] = window
        native_window_intact = window["status"] == "read" and window["malformed_rows"] == 0
    reference_heads = {}
    summaries = opening_revision_summaries(repo, matched) if matched else {}
    if witness:
        witness.observe(observed)
        proof["source_gate_readback"] = witness.latest_same_session
        if phase == "futures_preopen":
            # Same canonical files as the inference owner. No new subscriptions or SDK session.
            proof["physical_futures_cut"] = opening_coverage_summary(repo/"artifacts/live/tw_day_trade_simulation",
                session=start.date(), observed=observed)
        if proof.get("browser_loaded_before_phase"):
            # End-of-window read only, never charge these independent checks to
            # browser paint. Match the same key/clock before attaching subspans.
            reference_heads = native_reference_heads(repo, phase, start.date().isoformat(), EXPECTED, observed)
    timings = {}
    for market in sorted(EXPECTED):
        web = visible.get(market)
        separate_native = first_native.get(market)
        native_reference = reference_heads.get(market)
        if web:
            item = (opening_stage(start, web, matched.get(market), summary=summaries.get(market)) if phase == "opening" else
                    reference_stage(web, phase=phase, phase_start=start, close_panels=witness.close_panels))
            item.update(key=web["key"], browser_painted_at=web["browser_painted_at"],
                        signal_ready_at=web["signal_ready_at"],
                        target_count=web["target_count"], phase_to_visible_ms=web["clock_to_browser_ms"],
                        dom_updated_at=web.get("dom_updated_at"), render_frame_ms=web.get("render_frame_ms"),
                        browser_preview_fetch=web.get("browser_preview_fetch"),
                        browser_rendering_request=browser_request_against_publication(
                            web.get("browser_rendering_request"), item),
                        browser_signal_notice=web.get("browser_signal_notice"))
        else:
            if separate_native or (native_reference and native_reference.get("status") == "published"):
                reason = "native_published_but_browser_did_not_observe"
            elif phase == "opening":
                reason = ("native_opening_attempt_failed" if market in failures else
                          "no_opening_publication_in_observed_journal")
            elif phase == "futures_preopen" and not (proof.get("physical_futures_cut") or {}).get("verified_open_count"):
                reason = "native_physical_futures_cut_missing_or_empty"
            else:
                reason = ("reference_not_published_after_source_gate" if any(
                    row["accepted"] for row in witness.latest_same_session.values()) else "source_gate_unverified")
            item = {"state": reason, "data_ready_to_published_ms": None,
                    "published_to_visible_ms": None, "data_ready_to_visible_ms": None,
                    "browser_blocker": (proof.get("missing") or {}).get(market)}
        if separate_native:
            item["native_first"] = {"key": separate_native["key"],
                "published_at": separate_native["row"]["artifact_published_at"]}
            item["first_visible_matches_native_first"] = web is not None and web["key"] == separate_native["key"]
        if native_reference:
            item["native_reference_head"] = native_reference
            if (web and native_reference.get("key") == web["key"]
                    and native_reference.get("published_at") == item["published_at"]):
                item["native_subspans_ms"] = native_reference["native_subspans_ms"]
                item["artifact_write_spans"] = native_reference["artifact_write_spans"]
        if market in failures:
            item["last_failed_native_attempt"] = failures[market]
        flags = []
        if item["state"] != "measured":
            flags.append(item["state"])
        if item.get("first_visible_matches_native_first") is False and web:
            flags.append("first_native_version_not_observed")
        if (item.get("published_to_visible_ms") or 0) > PUBLIC_DISPLAY_GOAL_MS:
            flags.append("public_display_over_1s")
        if phase == "opening" and (item.get("data_ready_to_visible_ms") or 0) > PUBLIC_DISPLAY_GOAL_MS:
            flags.append("opening_data_ready_to_visible_over_1s")
        item["diagnostic_flags"] = flags
        timings[market] = item
    measured = sum(item["state"] == "measured" for item in timings.values())
    target = latency_target_readback(timings, sample_only=proof.get("sample_only"))
    proof.update(mode_timings=timings, timing_measured_count=measured,
                 latency_target=target,
                 timing_status="complete" if measured == len(EXPECTED) and native_window_intact else "incomplete",
                 timing_boundary="current certified input/dispatch receipt to matched publication and foreground paint; not venue RTT or fills")


def browser_request_against_publication(trace, mode):
    if not trace:
        return None
    basis = mode.get("publication_clock_basis")
    if basis not in {"exact_revision_pointer_write_clock", "native_attempt_pointer_write_clock"}:
        return trace
    durable = through_clock(mode["published_at"])
    begin, parsed = through_clock(trace["requested_at"]), through_clock(trace["decoded_at"])
    rebased = {**trace, "publication_clock_basis": basis,
               "request_inflight_at_publication": begin < durable <= parsed,
               "response_decoded_before_durable_ack": parsed < durable,
               "publication_to_request_ms": milliseconds(begin, durable) if durable <= begin else None}
    if "notification_arrived_at" in trace:
        notice = through_clock(trace["notification_arrived_at"])
        rebased["publication_to_notification_ms"] = milliseconds(notice, durable) if durable <= notice else None
    return rebased


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=tuple(OBSERVATION_WINDOWS))
    parser.add_argument("--output", type=Path)
    parser.add_argument("--sample", action="store_true", help="Immediate diagnostic, never a scheduled pass")
    parser.add_argument("--sample-seconds", type=int, default=20)
    parser.add_argument("--require-in-page-advance", action="store_true",
                        help="With --sample, require a visible newer signal without navigating")
    parser.add_argument("--advance-market", choices=sorted(EXPECTED),
                        help="Diagnostic: wait for this mode's visible in-page advance specifically")
    args = parser.parse_args()
    if not 1 <= args.sample_seconds <= 900:
        parser.error("sample-seconds must be between 1 and 900")
    if args.require_in_page_advance and not args.sample:
        parser.error("--require-in-page-advance is only for diagnostic samples")
    if args.advance_market and not (args.sample and args.require_in_page_advance):
        parser.error("--advance-market requires a diagnostic in-page advance sample")
    if args.phase == "rollover" and args.sample:
        parser.error("rollover requires an originally armed same-tab observation before the date advances")
    now = datetime.now(TAIPEI)
    start, due, deadline = [datetime.combine(now.date(), clock, TAIPEI) for clock in OBSERVATION_WINDOWS[args.phase]]
    # Opening probe must be armed before 09:00, not replayed by a late boot.
    # A proof can be displayed late but an unattended late arm is not a pass.
    armed = now.weekday() < 5 and start - timedelta(minutes=2) <= now < start
    output = args.output or (ROOT / "artifacts/operations/tw_signal_phase_observer" /
        now.date().isoformat() / f"{args.phase}-{now.astimezone(UTC):%H%M%S%fZ}.json")
    if output.exists() or output.is_symlink():
        parser.error("observer receipt must be new")
    output.parent.mkdir(parents=True, exist_ok=True)
    proof = {"contract": "native_public_tw_signal_phase_observation_v2", "phase": args.phase,
             "observed_url": PUBLIC_URL,
             "session_date": now.date().isoformat(), "armed_at": now.isoformat(),
             "phase_start": start.isoformat(), "display_deadline": due.isoformat(),
             "observation_end": deadline.isoformat(), "simulated": True, "broker_orders": False,
             "scope": "preview endpoint, live notification and foreground DOM; no fills assertion",
             "sample_only": args.sample, "require_in_page_advance": args.require_in_page_advance,
             "advance_market": args.advance_market,
             "expected_modes": sorted(EXPECTED),
             "first_per_mode": {}, "status": "missed_arm"}

    def save():
        atomic_write_json(output, proof, durable=True)

    started = elapsed.monotonic()
    anchor = None
    witness = None
    session_allowed = args.sample
    try:
        if armed and not args.sample:
            from stockagent.live.market_status import tw_stock_day_decision

            decision = tw_stock_day_decision(now.date(), observed=now, parquet_root=ROOT / "data_tw_public/stocks")
            proof["calendar"] = {"status": decision.status, "reason": decision.reason}
            session_allowed = decision.is_session
            if not session_allowed:
                proof["status"] = "not_a_session" if decision.status == "closed" else "calendar_unverified"
        if session_allowed:
            if not args.sample and args.phase != "rollover":
                proof["warmup_at_arm"] = native_discord_warmup_evidence(
                    ROOT, EXPECTED, now=datetime.now(TAIPEI))
            if args.phase == "opening":
                anchor = opening_log_anchor(ROOT / OPENING_LOG)
                proof["native_opening_anchor"] = anchor
            elif args.phase == "rollover":
                from stockagent.live.tw_day_trade_dashboard import dashboard_session_clock

                prior = dashboard_session_clock(start - timedelta(microseconds=1))
                if (not prior["calendar_verified"] or not prior["display_session_date"]
                        or prior.get("next_rollover_at") != start.isoformat()):
                    raise ValueError("no verified prior trading day and 08:00 dashboard boundary")
                proof["prior_verified_display_session"] = prior["display_session_date"]
                proof["scope"] = "same-tab date rollover and prior close preview; not a new signal, fill or order"
            else:
                witness = ReferenceSourceWitness(ROOT, now.date().isoformat(), args.phase)
                witness.observe(datetime.now(TAIPEI))
            inspect_page(args.phase, start, now + timedelta(seconds=args.sample_seconds) if args.sample else deadline,
                         due, proof, save, url=PUBLIC_URL, sample=args.sample,
                         require_advance=args.require_in_page_advance, advance_market=args.advance_market, witness=witness)
    except Exception as exc:
        proof.update(status="failed", error=f"{type(exc).__name__}: {exc}"[:1500])
    finally:
        if session_allowed and (anchor is not None or witness is not None):
            try:
                if not args.sample:
                    proof["warmup_at_readback"] = native_discord_warmup_evidence(
                        ROOT, EXPECTED, now=datetime.now(TAIPEI))
                # A producer may record after its file becomes visible. Give
                # the append its normal completion runway only after browser
                # collection; this wait is never charged to paint latency.
                if anchor and proof["first_per_mode"] and not args.sample:
                    elapsed.sleep(0.4)
                attach_mode_timings(proof, phase=args.phase, start=start, observed=datetime.now(TAIPEI),
                                    anchor=anchor, witness=witness)
            except Exception as exc:
                proof.update(timing_status="error", timing_error=f"{type(exc).__name__}: {exc}"[:1000])
        proof.update(finished_at=datetime.now(TAIPEI).isoformat(), elapsed_seconds=round(elapsed.monotonic() - started, 3))
        proof["same_tab_update_verified"] = (proof.get("browser_navigations_after_load") == 0
            and bool(proof.get("coherent_seven_mode_readback") or proof.get("coherent_rollover_reference_readback"))
            and ((args.advance_market in proof.get("advanced_from_first_visible_version", []) if args.advance_market else
                  bool(proof.get("advanced_from_first_visible_version"))) if args.sample else
                 bool(proof.get("baseline_before_phase")) and not proof.get("dropped_browser_captures")))
        proof["public_http_observation"] = public_http_availability(proof)
        proof["availability_status"] = ("failed_http_5xx" if proof["public_http_observation"]["http_5xx_count"]
                                        else "no_http_5xx_observed" if proof["public_http_observation"]["no_5xx_verified"]
                                        else "insufficient_http_evidence")
        save()
    print(json.dumps({"status": proof["status"], "receipt": str(output),
                      "observed_modes": len(proof["first_per_mode"]),
                      "measured_modes": proof.get("timing_measured_count")}), flush=True)
    if proof["status"] == "not_a_session":
        return 0
    readable = (proof["public_http_observation"]["no_5xx_verified"]
                and (proof.get("public_release_readback") or {}).get("verified") is True)
    return 0 if readable and (proof["status"] == "sample_complete" or
        (proof["status"] == "complete" and proof.get("timing_status") == "complete")) else 1


if __name__ == "__main__":
    raise SystemExit(main())
