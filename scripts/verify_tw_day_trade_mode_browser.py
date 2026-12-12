#!/usr/bin/env python3
"""Native public-browser acceptance for an added paper mode; no broker orders."""
from __future__ import annotations

import argparse
import base64
from datetime import UTC, datetime
import hashlib
import json
from pathlib import Path
import re
import sys
import time
from urllib.parse import urlencode, urljoin, urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.probe_browser_runtime import browser_profile_launch_options
from scripts.promote_tw_day_trade_replay import _atomic_json


def _signal_url(base_url, *, market, day, revision_scope="all"):
    # urljoin discards an empty query suffix; add '?' after resolving the path.
    if revision_scope not in {"all", "latest"}:
        raise ValueError("unsupported signal revision scope")
    query = {"mode": market, "date": day, "offset": 0, "limit": 1}
    if revision_scope != "all":
        query["revision_scope"] = revision_scope
    return urljoin(base_url, "api/signals") + "?" + urlencode(query)


def _is_cloudflare_beacon(url):
    parsed = urlsplit(url)
    return (parsed.scheme == "https" and parsed.netloc == "static.cloudflareinsights.com"
            and (parsed.path == "/beacon.min.js" or parsed.path.startswith("/beacon.min.js/")))


def _expected_beacon_csp_denial(message):
    match = re.match(r"Loading the script '([^']+)' violates the following Content Security Policy directive:", message)
    return bool(match and _is_cloudflare_beacon(match[1])
                and "script-src 'self'" in message and "The action has been blocked." in message)


def _is_expected_edge_pip_probe(message, script_url, dashboard_url):
    if message != "Permissions policy violation: picture-in-picture is not allowed in this document.":
        return False
    source = urlsplit(script_url)
    return (source.scheme == "https" and source.netloc == urlsplit(dashboard_url).netloc
            and source.path == "/cdn-cgi/challenge-platform/scripts/jsd/main.js")


_REVIEWED_CF_BOOTSTRAPS = frozenset({
    # Edge-injected JSD wrappers observed on 2026-10-29; only ray/time vary.
    # Unknown wrappers and application inline scripts remain fatal errors.
    "32dd00da7156de2e1f44f48ea8972b238fbedcb16bef47954bf8dbe365d304a3",
    "072eeb8879312bc19e59eb987245943ca4dd32673ede1e9b14ebfb4bcfa4e523",
})


def _expected_challenge_csp_denial(message, inline_scripts):
    """Record an exact blocked edge wrapper, never permit inline execution.

    Bind the console's SHA to the actual DOM script bytes and then verify the
    complete reviewed wrapper, not merely a CDN substring or an error prefix.
    This is security evidence, not a claim that Cloudflare JSD executed.
    """
    if (not message.startswith("Executing inline script violates the following Content Security Policy directive ")
            or "script-src 'self'" not in message or "The action has been blocked." not in message):
        return False
    for source in inline_scripts:
        if not isinstance(source, str) or not 0 < len(source) < 8192:
            continue
        params = re.search(r"r:'([a-f0-9]{16})',t:'([A-Za-z0-9+/]{8,64}={0,2})'", source)
        if params is None:
            continue
        normalized = source.replace(params[1], "<ray>").replace(params[2], "<time>")
        if hashlib.sha256(normalized.encode()).hexdigest() not in _REVIEWED_CF_BOOTSTRAPS:
            continue
        candidates = [source]
        # The reviewed edge wrapper creates a same-origin hidden iframe and
        # assigns its bootstrap via d.innerHTML. Its inherited CSP may block
        # that INNER script, so the console hashes bytes absent from the top
        # document's script nodes. Derive only the exact JSON-string literal
        # embedded in an already-whitelisted COMPLETE wrapper; never eval JS,
        # accept an unknown wrapper, or permit inline execution.
        embedded = re.search(r'\bd\.innerHTML=("(?:[^"\\]|\\.)*")', source)
        if embedded is not None:
            try:
                value = json.loads(embedded[1])
            except (ValueError, TypeError):
                pass
            else:
                if isinstance(value, str):
                    candidates.append(value)
        for candidate in candidates:
            digest = base64.b64encode(hashlib.sha256(candidate.encode()).digest()).decode()
            if f"'sha256-{digest}'" in message:
                return True
    return False


def _verify_signal_boundary(payload, *, market, day, private_features=False, revision_scope=None):
    rows = payload.get("rows") or []
    if (payload.get("simulation_only") is not True
            or payload.get("production_order_possible") is not False
            or int(payload.get("total") or 0) <= 0 or not rows
            or any(row.get("market") != market or row.get("session_date") != day for row in rows)):
        raise ValueError("public signal boundary does not match the requested mode/session")
    if revision_scope is not None and payload.get("revision_scope") != revision_scope:
        raise ValueError("public signal boundary does not match the requested revision scope")
    research_notice_required = False
    if private_features:
        records = payload.get("feature_drivers_by_signal") or {}
        for row in rows:
            key = "|".join(str(row.get(field) or "") for field in ("session_date", "market", "symbol"))
            if row.get("signal_at"):
                key += "|" + str(row["signal_at"])
            record = records.get(key) or {}
            if record.get("feature_proxy_publication_allowed") is not False or record.get("drivers") != []:
                raise ValueError("private feature publication policy is missing or violated")
            research_notice_required |= (record.get("research_only") is True
                                         and record.get("historical_point_in_time_proven") is False)
    return {"session_date": day, "total": payload["total"], "returned": len(rows),
            "revision_scope": revision_scope,
            "private_feature_policy_verified": private_features,
            "research_notice_required": research_notice_required}


def _prepare_output_dir(path: Path) -> Path:
    """Reserve a fresh run directory without overwriting previous evidence."""
    try:
        path.mkdir(parents=True, exist_ok=False)
    except FileExistsError as exc:
        raise FileExistsError(f"browser evidence directory already exists; choose a new path: {path}") from exc
    return path / "receipt.json"


def _failed_viewport_evidence(page, output_dir: Path, name: str):
    """Read the failed UI before closing it; diagnostics never mask its error."""
    proof = {"diagnostic_errors": [], "screenshots": []}
    try:
        proof["rendered_state"] = page.evaluate("""() => ({
            mode: document.querySelector('#mode-filter')?.value,
            start_date: document.querySelector('#detail-start-date')?.value,
            end_date: document.querySelector('#detail-end-date')?.value,
            signal_rows: document.querySelectorAll('#signal-body tr[data-signal-key]').length,
            signal_count: document.querySelector('#signal-count')?.innerText,
            signal_table: document.querySelector('#signal-body')?.innerText.slice(0, 2000),
            position_table: document.querySelector('#position-body')?.innerText.slice(0, 2000),
            alert: document.querySelector('#alert')?.innerText,
            health: document.querySelector('#health')?.innerText
        })""")
    except Exception as exc:
        proof["diagnostic_errors"].append(f"rendered_state: {exc}")
    try:
        screenshot = output_dir / f"{name}_failed.png"
        page.screenshot(path=str(screenshot), timeout=10_000)
        proof["screenshots"].append(str(screenshot))
    except Exception as exc:
        proof["diagnostic_errors"].append(f"screenshot: {exc}")
    return proof


def main():
    from playwright.sync_api import sync_playwright

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="https://www.penguin72487.dpdns.org/tw-day-trade/")
    parser.add_argument("--market", required=True)
    parser.add_argument("--checkpoint-fingerprint", required=True)
    parser.add_argument("--identity-url", default="http://127.0.0.1:8766/api/status",
                        help="Trusted local runtime proof; public gateways may intentionally redact checkpoint hashes.")
    parser.add_argument("--expected-market", action="append", required=True)
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--signal-revision-scope", choices=("all", "latest"), default="all",
                        help="Explicit signal scope to verify; latest does not certify the full revision archive.")
    parser.add_argument("--expect-private-features", action="store_true")
    parser.add_argument("--year-to-date", action="store_true",
                        help="Exercise the actual year button; start/end still identify sourced signal boundaries.")
    parser.add_argument("--expect-historical-valuations", action="store_true",
                        help="Require each filled displayed signal to carry its own exact ledger valuation.")
    parser.add_argument("--browser-profile", choices=("default", "cpu-2d"), default="default")
    parser.add_argument("--output-dir", type=Path, required=True,
                        help="Fresh evidence directory; an existing path is never overwritten.")
    args = parser.parse_args()
    output = _prepare_output_dir(args.output_dir)
    receipt = {"schema_version": 1, "observed_at_utc": datetime.now(UTC).isoformat(),
               "url": args.url, "market": args.market, "status": "running",
               "signal_revision_scope": args.signal_revision_scope,
               "browser_profile": args.browser_profile,
               "gpu_webgl_verified": False,
               "broker_execution_verified": False, "viewports": []}
    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch(**browser_profile_launch_options(args.browser_profile))
            try:
                for name, width, height, ratio in (
                    ("laptop_1080", 1366, 768, 1), ("laptop_2k_scaled", 1280, 720, 2),
                    ("desktop_2k", 2560, 1440, 1), ("tablet", 820, 1180, 2),
                    ("phone", 390, 844, 3),
                ):
                    context = browser.new_context(viewport={"width": width, "height": height},
                                                  device_scale_factor=ratio)
                    viewport_started = time.perf_counter()
                    stage = "create_page"
                    page = None
                    network_events = []
                    errors, aborted, blocked_beacons, blocked_challenges = [], [], [], []
                    edge_pip_probes = []
                    def trace(kind, url, **fields):
                        if len(network_events) < 256 and "/api/" in urlsplit(url).path:
                            network_events.append({"kind": kind, "url": url,
                                "elapsed_seconds": time.perf_counter() - viewport_started, **fields})
                    def observe_console(msg):
                        if msg.type != "error":
                            return
                        script_url = msg.location.get("url", "")
                        if _is_expected_edge_pip_probe(msg.text, script_url, args.url):
                            edge_pip_probes.append({"message": msg.text, "source": script_url})
                        elif _expected_beacon_csp_denial(msg.text):
                            blocked_beacons.append(msg.text)
                        else:
                            errors.append(msg.text)
                    try:
                        page = context.new_page()
                        page.on("request", lambda req: trace("request", req.url))
                        page.on("response", lambda res: trace("response", res.url, status=res.status))
                        page.on("requestfailed", lambda req: trace("request_failed", req.url, error=req.failure))
                        page.on("pageerror", lambda exc: errors.append(str(exc)))
                        page.on("console", observe_console)
                        page.on("requestfailed", lambda req: (
                            blocked_beacons if req.failure == "csp" and _is_cloudflare_beacon(req.url)
                            else aborted if "ERR_ABORTED" in str(req.failure) else errors
                        ).append(f"{req.url}: {req.failure}"))
                        page.on("response", lambda response: errors.append(f"HTTP {response.status}: {response.url}")
                                if response.status >= 400 else None)
                        stage = "public_status"
                        status_response = context.request.get(urljoin(args.url, "api/status"), timeout=60_000)
                        if not status_response.ok:
                            raise ValueError(f"public status HTTP {status_response.status}")
                        status = status_response.json()
                        modes = {row["market"]: row for row in status.get("modes", [])}
                        if set(modes) != set(args.expected_market):
                            raise ValueError("public enabled-mode set differs")
                        stage = "native_identity"
                        identity_response = context.request.get(args.identity_url, timeout=60_000)
                        if not identity_response.ok:
                            raise ValueError("trusted runtime identity endpoint unavailable")
                        identity = identity_response.json()
                        identity_modes = {row["market"]: row for row in identity.get("modes", [])}
                        if (set(identity_modes) != set(args.expected_market)
                                or identity_modes[args.market].get("checkpoint_fingerprint") != args.checkpoint_fingerprint
                                or identity.get("ledger_integrity", {}).get("ready") is not True):
                            raise ValueError("trusted runtime checkpoint/mode/integrity identity differs")
                        disclosed = modes[args.market].get("checkpoint_fingerprint")
                        if disclosed is not None and disclosed != args.checkpoint_fingerprint:
                            raise ValueError("disclosed public checkpoint identity differs")
                        if not (status.get("simulation_only") is True and status.get("production_order_possible") is False):
                            raise ValueError("not an exclusively paper dashboard")
                        stage = "first_last_signal_boundaries"
                        boundaries = []
                        for day in dict.fromkeys((args.start_date, args.end_date)):
                            response = context.request.get(
                                _signal_url(args.url, market=args.market, day=day,
                                            revision_scope=args.signal_revision_scope), timeout=60_000)
                            if not response.ok:
                                raise ValueError(f"public signal boundary HTTP {response.status}")
                            boundaries.append(_verify_signal_boundary(response.json(), market=args.market,
                                day=day, private_features=args.expect_private_features,
                                revision_scope=args.signal_revision_scope))
                        stage = "navigation"
                        navigation = page.goto(args.url, wait_until="domcontentloaded", timeout=60_000)
                        page.locator(f'#mode-filter option[value="{args.market}"]').wait_for(state="attached", timeout=60_000)
                        if page.locator("#mode-cards article").count() != len(args.expected_market):
                            raise ValueError("rendered mode-card count differs")
                        page.locator("#mode-filter").select_option(args.market)
                        if args.year_to_date:
                            page.locator("#performance-range").click()
                            page.wait_for_function("""() => document.querySelector('#performance-range')
                                ?.getAttribute('aria-pressed') === 'true'""", timeout=60000)
                        else:
                            page.locator("#detail-start-date").fill(args.start_date)
                            page.locator("#detail-start-date").press("Tab")
                            page.locator("#detail-end-date").fill(args.end_date)
                            page.locator("#detail-end-date").press("Tab")
                        stage = "filtered_signal_rows"
                        page.locator("#signal-body tr[data-signal-key]").first.wait_for(timeout=60_000)
                        # Inspect rendered state, never synthesize a click or bypass actionability.
                        page.wait_for_function("""market => {
                            const rows = [...document.querySelectorAll('#signal-body tr[data-signal-key]')];
                            return rows.length > 0 && rows.every(r => r.dataset.signalKey.includes(market));
                        }""", arg=args.market, timeout=60_000)
                        selection = {"start_date": page.locator("#detail-start-date").input_value(),
                                     "end_date": page.locator("#detail-end-date").input_value()}
                        if args.year_to_date and selection["start_date"] != args.start_date[:4] + "-01-01":
                            raise ValueError("actual year button did not select January 1")
                        valuation_proof = None
                        if args.expect_historical_valuations:
                            query = urlencode({**selection, "mode":args.market, "status":"all", "symbol":"",
                                "hide_zero_targets":"1", "revision_scope":"latest", "offset":0, "limit":100})
                            response = context.request.get(urljoin(args.url,"api/signals")+"?"+query, timeout=90000)
                            if not response.ok:
                                raise ValueError(f"historical valuation page HTTP {response.status}")
                            filled = [row for row in response.json().get("rows",[]) if int(row.get("filled_shares") or 0)>0]
                            matched = [row for row in filled if isinstance(row.get("position"),dict)
                                and row["position"].get("contract")=="signal_ledger_valuation_v1"
                                and row["position"].get("public_signal_key")==row.get("public_signal_key")
                                and isinstance(row["position"].get("reconciled_total_net_pnl_twd"),(int,float))]
                            if not filled or len(matched)!=len(filled):
                                raise ValueError(f"filled historical signals lack exact valuation: {len(matched)}/{len(filled)}")
                            valuation_proof = {"filled_displayed_rows":len(filled),"exact_embedded_valuations":len(matched),
                                               "independent_of_position_table_pagination":True}
                        stage = "signal_feature_detail"
                        page.locator("#signal-body tr[data-signal-key]").first.click()
                        page.locator("#signal-feature-panel").wait_for(state="visible")
                        if args.expect_private_features:
                            page.wait_for_function("""() => document.querySelector('#signal-feature-empty')
                                ?.textContent.includes('此模式不公開私有原始訓練特徵')""", timeout=60_000)
                        if any(proof["research_notice_required"] for proof in boundaries):
                            page.wait_for_function("""() => document.querySelector('#signal-feature-empty')
                                ?.textContent.includes('歷史資料未證明完整 point-in-time')""", timeout=60_000)
                        stage = "chart_and_legend"
                        if args.year_to_date:
                            # A leftover daily canvas is not proof that the
                            # selected annual curve and accounting have arrived.
                            page.wait_for_function("""market => chartHistoryMatchesSelection()
                                && chartHistory.minute_series?.some(row => row.series_id === market
                                    && row.minute_indexes?.length > 270)
                                && rangeSummaryFor(market) !== null""",
                                arg=args.market, timeout=90_000)
                        year_curve = page.evaluate("""market => {
                            const row = chartHistory?.minute_series?.find(row => row.series_id === market);
                            const indexes = row?.minute_indexes || [];
                            return {selection_matches: chartHistoryMatchesSelection(),
                                start_date: chartHistory?.start_date, end_date: chartHistory?.end_date,
                                target_minute_points: indexes.length,
                                first_minute: chartHistory?.minute_axis?.[indexes[0]],
                                last_minute: chartHistory?.minute_axis?.[indexes.at(-1)],
                                selected_period_accounting: rangeSummaryFor(market)};
                        }""", args.market) if args.year_to_date else None
                        page.locator("#chart-legend button[data-series-id]").first.wait_for(timeout=60_000)
                        page.wait_for_function("""() => {
                            const host = document.querySelector('#equity-chart');
                            return host && host.querySelector('canvas') &&
                                   !document.querySelector('#chart-empty')?.checkVisibility();
                        }""", timeout=60_000)
                        button = page.locator("#chart-legend button[data-series-id]").first
                        series_id = button.get_attribute("data-series-id")
                        pressed = button.get_attribute("aria-pressed")
                        button.click()
                        button = page.locator(f'#chart-legend button[data-series-id="{series_id}"]')
                        if button.get_attribute("aria-pressed") == pressed:
                            raise ValueError("legend click did not change curve visibility")
                        button.click()
                        if button.get_attribute("aria-pressed") != pressed:
                            raise ValueError("legend restore failed")
                        stage = "layout_and_screenshots"
                        dimensions = page.evaluate("""() => ({width: innerWidth,
                            root: document.documentElement.scrollWidth, body: document.body.scrollWidth,
                            chart: document.querySelector('#equity-chart').getBoundingClientRect().toJSON()})""")
                        if max(dimensions["root"], dimensions["body"]) > dimensions["width"] + 1:
                            raise ValueError(f"page horizontal overflow: {dimensions}")
                        page.locator("#equity-chart").scroll_into_view_if_needed()
                        chart_image = args.output_dir / f"{name}_chart.png"
                        page.screenshot(path=str(chart_image))
                        page.locator("#mode-cards").scroll_into_view_if_needed()
                        cards_image = args.output_dir / f"{name}_cards.png"
                        page.screenshot(path=str(cards_image))
                        signals_image = args.output_dir / f"{name}_signals.png"
                        page.locator("#signal-body").scroll_into_view_if_needed()
                        page.screenshot(path=str(signals_image))
                        inline_scripts = page.locator("script:not([src])").evaluate_all(
                            "elements => elements.map(element => element.textContent)")
                        blocked_challenges = [message for message in errors
                            if _expected_challenge_csp_denial(message, inline_scripts)]
                        errors[:] = [message for message in errors if message not in blocked_challenges]
                        # Optional edge detection still runs under the actual
                        # response policy. Never suppress an application media
                        # failure or assume the deny header is still present.
                        if edge_pip_probes and not (navigation is not None
                            and "picture-in-picture=()" in navigation.headers.get("permissions-policy", "")
                            and page.locator("video").count() == 0):
                            errors.extend(probe["message"] for probe in edge_pip_probes)
                        if errors:
                            raise ValueError(f"browser/runtime errors: {errors[:8]}")
                        receipt["viewports"].append({"name": name, "css_width": width, "height": height,
                            "device_pixel_ratio": ratio, "dimensions": dimensions, "status": "passed",
                            "source_health": status.get("health"), "native_mode_date_signal_legend_interactions": "passed",
                            "checkpoint_identity_verified_at": args.identity_url,
                            "public_checkpoint_disclosed": disclosed is not None,
                            "public_first_last_signal_boundaries": boundaries,
                            "signal_count": page.locator("#signal-count").inner_text(),
                            "actual_date_selection": selection, "year_button_exercised":args.year_to_date,
                            "historical_signal_valuation":valuation_proof,
                            "selected_year_curve":year_curve,
                            "blocked_optional_third_party_beacons": blocked_beacons,
                            "blocked_cloudflare_challenge_bootstraps": blocked_challenges,
                            "blocked_optional_edge_pip_probes": edge_pip_probes,
                            "csp_relaxed": False,
                            "intentional_request_aborts": aborted, "screenshots": [str(chart_image), str(cards_image), str(signals_image)],
                            "elapsed_seconds": time.perf_counter() - viewport_started,
                            "network_events": network_events})
                        _atomic_json(output, receipt)
                    except Exception as exc:
                        failure = {"name": name, "css_width": width, "height": height,
                            "device_pixel_ratio": ratio, "status": "failed", "stage": stage,
                            "error_type": type(exc).__name__, "error": str(exc),
                            "elapsed_seconds": time.perf_counter() - viewport_started,
                            "network_events": network_events, "browser_errors": errors,
                            "intentional_request_aborts": aborted,
                            "blocked_optional_third_party_beacons": blocked_beacons}
                        failure["blocked_cloudflare_challenge_bootstraps"] = blocked_challenges
                        failure["edge_pip_probes_observed"] = edge_pip_probes
                        if page is not None:
                            failure.update(_failed_viewport_evidence(page, args.output_dir, name))
                        receipt["viewports"].append(failure)
                        _atomic_json(output, receipt)
                        raise
                    finally:
                        context.close()
            finally:
                browser.close()
        receipt["status"] = "passed"
        _atomic_json(output, receipt)
        print(json.dumps(receipt, ensure_ascii=False))
    except Exception as exc:
        receipt.update(status="failed", error_type=type(exc).__name__, error=str(exc))
        _atomic_json(output, receipt)
        raise


if __name__ == "__main__":
    main()
