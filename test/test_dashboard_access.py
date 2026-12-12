from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime
from http.client import HTTPConnection
from pathlib import Path
import json
import threading

import pytest

from stockagent.live.dashboard_access import access_description, permitted_path, project_html
from stockagent.live.public_dashboards import sanitize_member_dashboard_payload, sanitize_tw_positions, sanitize_tw_status
from stockagent.live import training_live, training_monitor, training_monitor_detail
from scripts import serve_public_dashboards as gateway


@contextmanager
def listener(audience, *, repo_root=None):
    root = Path(__file__).resolve().parents[1]
    server = gateway.PublicDashboardServer(
        ("127.0.0.1", 0), audience=audience,
        public_static_root=root / "services/public_dashboards",
        taifex_static_root=root / "services/taifex_dashboard",
        tw_static_root=root / "services/tw_day_trade_dashboard",
        shioaji_static_root=root / "services/shioaji_api_dashboard",
        openbb_static_root=root / "services/openbb_archive_dashboard",
        data_monitor_static_root=root / "services/data_monitor_dashboard",
        traffic_static_root=root / "services/traffic_dashboard", repo_root=repo_root or root,
        taifex_upstream="http://127.0.0.1:1", tw_upstream="http://127.0.0.1:1")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    conn = HTTPConnection("127.0.0.1", server.server_port, timeout=5)
    try:
        yield server, conn
    finally:
        conn.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


@pytest.mark.parametrize("path", ["/tej/", "/finlab/api/status", "/traffic/api/history", "/data-monitor/api/features",
                                  "/news/app.js", "/taifex/", "/shioaji", "/openbb/index.html",
                                  "/training", "/training/", "/training/app.js", "/training/api/status", "/training/api/live",
                                  "/training/experiment/?run=control-0845", "/training/experiment.js",
                                  "/training/api/experiment?run=control-0845&fold=14", "/training/history/",
                                  "/training/api/live-loss?node=penguin&job=aaaaaaaaaaaaaaaaaaaaaaaa",
                                  "/training/api/history", "/training/history.js"])
def test_public_denies_private_pages_assets_and_apis_even_with_forged_role(path):
    with listener("public") as (_, conn):
        conn.request("GET", path, headers={"X-WireGuard-Role": "owner", "X-WireGuard-Identity": "trusted-lan",
                                          "X-StockAgent-Audience": "owner", "X-Forwarded-For": "192.168.50.100"})
        r = conn.getresponse()
        assert r.status == 403
        assert json.loads(r.read()) == {"error": "access_denied"}
        assert r.getheader("Cache-Control") == "no-store"


def test_html_projection_removes_private_cards_before_delivery_and_does_not_mutate_owner():
    html = (Path(__file__).resolve().parents[1] / "services/public_dashboards/index.html").read_bytes()
    public = project_html(html, owner=False)
    owner = project_html(html, owner=True)
    assert b'content="public"' in public and b'content="owner"' in owner
    for slug in [b'tej/', b'finlab/', b'traffic/', b'data-monitor/', b'news/', b'training/']:
        assert b'href="' + slug + b'"' not in public
        assert b'href="' + slug + b'"' in owner
    assert public.count(b'class="dashboard-card ') == 2
    assert owner.count(b'class="dashboard-card ') == 12
    assert b'dashboard-core.js?v=20' in public
    assert b'access-v2' not in public


@pytest.mark.parametrize("audience", ["public", "member", "owner"])
def test_html_core_version_uses_supplied_content_identity_not_a_permanent_override(audience):
    body = b'<html><head><script src="/dashboard-core.js?v=16" defer></script></head></html>'
    version = "core-" + "a" * 64
    projected = project_html(body, audience=audience, core_version=version)
    assert ('dashboard-core.js?v=' + version + '"').encode() in projected
    assert b'access-v2' not in projected
    assert b'dashboard-core.js?v=16' in body


@pytest.mark.parametrize("version", ["", "x\" onload=\"bad", "../bad", "x" * 81])
def test_html_core_version_rejects_untrusted_markup(version):
    with pytest.raises(ValueError, match="invalid dashboard core asset version"):
        project_html(b'<head></head>', core_version=version)


@pytest.mark.parametrize("audience", ["public", "member", "owner"])
def test_shared_core_update_invalidates_unchanged_projected_page_cache(tmp_path, audience):
    import hashlib
    import os

    static = tmp_path / "static"
    static.mkdir()
    core = static / "dashboard-core.js"
    page = static / "index.html"
    core.write_bytes(b"old-shared-core")
    page.write_bytes(b'<html><head><script src="/dashboard-core.js?v=16"></script></head></html>')
    page_before = page.stat()
    with listener(audience) as (server, _):
        server.public_static_root = static
        def read():
            return server.cached_static(page, content_type="text/html; charset=utf-8", cache_control="no-store")
        first = read()
        assert read() is first
        old_version = hashlib.sha256(core.read_bytes()).hexdigest().encode()
        assert b"dashboard-core.js?v=core-" + old_version in first.body
        before = core.stat()
        replacement = static / "core-next.js"
        replacement.write_bytes(b"new-shared-core")
        os.utime(replacement, ns=(before.st_atime_ns, before.st_mtime_ns))
        replacement.replace(core)
        second = read()
        new_version = hashlib.sha256(core.read_bytes()).hexdigest().encode()
        assert new_version != old_version
        assert b"dashboard-core.js?v=core-" + new_version in second.body
        assert first.etag != second.etag
        assert read() is second
        page_after = page.stat()
        assert (page_after.st_ino, page_after.st_size, page_after.st_mtime_ns) == (
            page_before.st_ino, page_before.st_size, page_before.st_mtime_ns)


def test_member_sees_all_page_shells_without_claiming_owner_prices():
    html = (Path(__file__).resolve().parents[1] / "services/public_dashboards/index.html").read_bytes()
    member = project_html(html, audience="member")
    assert b'content="member"' in member
    assert member.count(b'class="dashboard-card ') == 12
    assert access_description(audience="member") == {
        "schema_version": 1, "audience": "member", "pages": "all", "private_prices": False}
    for path in ["/news/", "/tej/", "/finlab/api/status", "/traffic/app.js", "/training/api/status"]:
        assert permitted_path(path, audience="member")


@pytest.mark.parametrize("path", ["/news/", "/tej/", "/finlab/", "/finmind/", "/traffic/",
                                  "/data-monitor/", "/shioaji/", "/taifex/", "/openbb/", "/training/",
                                  "/training/experiment/?run=control-0845", "/training/history/"])
def test_member_can_read_all_registered_page_shells(path):
    with listener("member") as (_, conn):
        conn.request("GET", path)
        response = conn.getresponse()
        assert response.status == 200
        assert response.getheader("X-StockAgent-Audience") == "member"
        assert response.getheader("Cache-Control") == "private, no-store"
        assert b'content="member"' in response.read()


@pytest.mark.parametrize("audience", ["owner", "member"])
def test_training_api_reads_current_snapshot_and_denies_modification(tmp_path, monkeypatch, audience):
    path = tmp_path / "status.json"
    stamp = datetime.now(UTC).isoformat()
    view = {"controls": [{"clock": "08:45", "state": "complete"}], "queue": []}
    path.write_text(json.dumps({"contract": training_monitor.SNAPSHOT_CONTRACT, "observed_at": stamp,
                                "checked_at": stamp, "source_state": "ok", "view": view}), encoding="utf-8")
    monkeypatch.setattr(training_monitor, "SNAPSHOT_PATH", path)
    with listener(audience) as (_, conn):
        conn.request("GET", "/training/api/status")
        response = conn.getresponse()
        assert response.status == 200
        assert response.getheader("Cache-Control") == "private, no-store"
        assert response.getheader("X-StockAgent-Audience") == audience
        assert json.loads(response.read()) == {
            "contract": training_monitor.SNAPSHOT_CONTRACT, "feed_state": "fresh", "view": view,
            "observed_at": stamp, "checked_at": stamp, "refresh_seconds": 60,
        }

        conn.request("POST", "/training/api/status")
        response = conn.getresponse()
        assert response.status == 405
        assert response.getheader("Allow") == "GET, HEAD"
        response.read()


@pytest.mark.parametrize("audience", ["owner", "member"])
def test_training_live_api_keeps_idle_distinct_from_unreachable(monkeypatch, tmp_path, audience):
    path = tmp_path / "live.json"
    stamp = datetime.now(UTC).isoformat()
    path.write_text(json.dumps({"contract": training_live.CONTRACT, "nodes": [
        {"node": "penguin", "source_state": "ok", "observed_at": stamp, "jobs": []},
        {"node": "vastai1T", "source_state": "unavailable", "observed_at": stamp, "jobs": [],
         "ssh_target": "private"},
    ]}), encoding="utf-8")
    monkeypatch.setattr(training_live, "SNAPSHOT_PATH", path)
    with listener(audience) as (_, conn):
        conn.request("GET", "/training/api/live")
        response = conn.getresponse()
        assert response.status == 200 and response.getheader("Cache-Control") == "private, no-store"
        result = response.read()
        body = json.loads(result)
        assert body["refresh_seconds"] == 10 and b"private" not in result
        assert [node["state"] for node in body["nodes"]] == ["fresh", "unreachable"]
        conn.request("GET", "/training/api/live?node=vasti1T")
        response = conn.getresponse()
        assert response.status == 400
        response.read()


def test_training_live_loss_serves_only_the_observed_curve(monkeypatch, tmp_path):
    path = tmp_path / "live.json"
    stamp = datetime.now(UTC).isoformat()
    job_id, revision = "a" * 24, "c" * 64
    path.write_text(json.dumps({"contract": training_live.CONTRACT, "nodes": [
        {"node": "penguin", "source_state": "ok", "observed_at": stamp,
         "jobs": [{"id": job_id, "state": "running", "curve_revision": revision}]},
    ]}), encoding="utf-8")
    curve = training_live.curve_file(path, "penguin", job_id, revision)
    curve.parent.mkdir()
    loss = [[1, 2], [0.3, 0.2], [0.35, 0.3], [0.4, None]]
    curve.write_text(json.dumps({"revision": revision, "loss": loss}), encoding="utf-8")
    monkeypatch.setattr(training_live, "SNAPSHOT_PATH", path)
    with listener("member") as (_, conn):
        for query, code in [(f"node=penguin&job={job_id}", 200), ("node=other&job=" + job_id, 404),
                            (f"node=..&job={job_id}", 400), (f"node=penguin&job={job_id}&fold=42", 400)]:
            conn.request("GET", f"/training/api/live-loss?{query}")
            response = conn.getresponse()
            assert response.status == code
            body = response.read()
            if code == 200:
                data = json.loads(body)
                assert data["loss"] == loss and data["revision"] == revision
                assert "curve_revision" not in data["job"] and response.getheader("Cache-Control") == "private, no-store"


@pytest.mark.parametrize("audience", ["owner", "member"])
def test_training_experiment_api_bounds_scope_and_limits_artifact_locations(monkeypatch, tmp_path, audience):
    from stockagent.live.training_backtest_day import write_day_projection

    # The published roster can enroll a case newer than the gateway code.
    run = "0845-published_new_variant"
    path = "artifacts/markets/experiment/fold_14/model.pt"
    stamp = datetime.now(UTC).isoformat()
    revision = "a" * 64
    marker = {"fold": 14, "revision": revision, "summary": {"fold": 14, "state": "complete",
                                                          "scopes": {"full": {"rows": 1}}}}
    index = {"contract": training_monitor_detail.CONTRACT, "observed_at": stamp, "checked_at": stamp,
             "source_state": "ok", "runs": {run: {"name": "Unit MGDA", "clock": "08:45", "folds": [marker],
                                                  "location": "artifacts/markets/experiment", "reports": []}}}
    (tmp_path / "index.json").write_text(json.dumps(index), encoding="utf-8")
    training_monitor_detail.record_file(tmp_path, run, 14).write_text(json.dumps({
        "revision": revision, "loss": [[1], [0.1], [0.2]], "nav": [["2026-01-02"], [1.1], [1.01]],
        "log_nav": [["2026-01-02"], [0.04139268515822507], [0.004321373782642578]],
        "locations": {"model": path},
    }), encoding="utf-8")
    write_day_projection(tmp_path, run, 14, revision, {"2026-01-02": {"strategy": {"pnl": 100, "positions": [["ABC", 2, 0]]}}})
    monkeypatch.setattr(training_monitor_detail, "detail_root", lambda: tmp_path)
    with listener(audience) as (_, conn):
        route = "/training/api/experiment"
        conn.request("GET", f"{route}?run={run}&fold=14", headers={"X-WireGuard-Role": "owner"})
        response = conn.getresponse()
        assert response.status == 200 and response.getheader("Cache-Control") == "private, no-store"
        body = json.loads(response.read())["view"]
        assert body["loss"] == [[1], [0.1], [0.2]]
        if audience == "owner":
            assert body["locations"]["fold"]["model"] == path
        else:
            assert "locations" not in body and path not in json.dumps(body)
        conn.request("GET", f"{route}?run={run}&fold=14&date=2026-01-02&revision={revision}")
        response = conn.getresponse()
        assert response.status == 200
        day = json.loads(response.read())
        assert day["strategy"]["positions"] == [["ABC", 2, 0]] and day["strategy"]["pnl"] == 100
        assert day["strategy"]["simple_return"] == pytest.approx(0.1)
        assert path not in json.dumps(day)
        for selected, expected in [("2026-01-03", 404), ("2026-02-31", 400)]:
            conn.request("GET", f"{route}?run={run}&fold=14&date={selected}&revision={revision}")
            response = conn.getresponse()
            assert response.status == expected
            response.read()
        for query in ("run=../../etc/passwd", f"run={run}&fold=1", f"run={run}&run={run}",
                      f"run={run}&path=/tmp/model.pt", "", "run=control-0845&fold=15"):
            conn.request("GET", f"{route}?{query}")
            response = conn.getresponse()
            assert response.status == 400
            response.read()


def test_member_provider_payload_keeps_metadata_but_drops_raw_quotes_and_secrets():
    raw = {"summary": {"fields": 42}, "quote": {"symbol": "2330", "last_mark_price": 123.456789},
           "api_key": "do-not-publish", "private_prices": True}
    result = sanitize_member_dashboard_payload(raw)
    assert result["summary"] == {"fields": 42}
    assert result["quote"]["last_mark_price"] is None
    assert "do-not-publish" not in json.dumps(result)
    assert raw["quote"]["last_mark_price"] == 123.456789


def test_private_quotes_require_server_argument_and_keep_credential_redaction_and_source_precision():
    raw = {"simulation_only": True, "production_order_possible": False, "private_prices": True,
           "rows": [{"symbol": "2330", "market": "paper", "entry_price": 123.456789,
                     "last_mark_price": 124.125, "take_profit_price": 126.333333,
                     "api_key": "do-not-publish"}]}
    public = sanitize_tw_positions(raw)
    owner = sanitize_tw_positions(raw, private_prices=True)
    assert public['rows'][0]['entry_price'] is None
    assert public['rows'][0]['last_mark_price'] is None
    assert owner['rows'][0]['entry_price'] == 123.456789
    assert owner['rows'][0]['last_mark_price'] == 124.125
    assert owner['rows'][0]['take_profit_price'] == 126.333333
    assert 'do-not-publish' not in json.dumps(owner)
    assert raw['rows'][0]['entry_price'] == 123.456789
    status = sanitize_tw_status({"simulation_only": True, "production_order_possible": False}, private_prices=True)
    assert status['price_display_policy']['private_view'] is True
    with pytest.raises(Exception):
        sanitize_tw_positions({**raw, "production_order_possible": True}, private_prices=True)


def test_both_http_audiences_separate_quotes_cache_validators_and_ignore_identity_headers(monkeypatch, tmp_path):
    raw = {"simulation_only": True, "production_order_possible": False,
           "rows": [{"symbol": "2330", "market": "paper", "last_mark_price": 123.456789}],
           "offset": 0, "limit": 1, "returned": 1, "total": 1, "has_more": False}
    monkeypatch.setattr(gateway, 'build_dashboard_position_page', lambda **kwargs: raw)
    # This synthetic page tests audience isolation, not the live trading
    # engine's changing commit. Fence behavior has its own integration tests.
    monkeypatch.setattr(gateway, 'committed_paper_read_guard', lambda _: nullcontext())
    with listener('public', repo_root=tmp_path) as (pub, pc), listener('owner', repo_root=tmp_path) as (own, oc):
        pub.content_token = own.content_token = lambda *args, **kwargs: 'fixed-revision'
        path = '/tw-day-trade/api/positions?limit=1'
        pc.request('GET', path, headers={'X-WireGuard-Role': 'owner'})
        pr = pc.getresponse(); pbody = json.loads(pr.read()); petag = pr.getheader('ETag')
        assert pr.status == 200 and pbody['rows'][0]['last_mark_price'] is None
        oc.request('GET', path, headers={'If-None-Match': petag})
        r = oc.getresponse(); body = json.loads(r.read()); oetag = r.getheader('ETag')
        assert r.status == 200 and body['rows'][0]['last_mark_price'] == 123.456789
        assert r.getheader('Cache-Control') == 'private, no-store'
        assert oetag != petag
        pc.request('GET', path, headers={'If-None-Match': oetag})
        r = pc.getresponse()
        assert r.status == 200 and json.loads(r.read())['rows'][0]['last_mark_price'] is None
        oc.request('GET', path, headers={'If-None-Match': oetag})
        r = oc.getresponse(); r.read()
        assert r.status == 304 and r.getheader('Cache-Control') == 'private, no-store'
        assert pub._cache is not own._cache


def test_member_quotes_match_public_policy_and_cannot_validate_owner_cache(monkeypatch, tmp_path):
    raw = {"simulation_only": True, "production_order_possible": False,
           "rows": [{"symbol": "2330", "market": "paper", "last_mark_price": 123.456789}],
           "offset": 0, "limit": 1, "returned": 1, "total": 1, "has_more": False}
    monkeypatch.setattr(gateway, "build_dashboard_position_page", lambda **kwargs: raw)
    monkeypatch.setattr(gateway, "committed_paper_read_guard", lambda _: nullcontext())
    with (listener("owner", repo_root=tmp_path) as (owner, oc),
          listener("member", repo_root=tmp_path) as (member, mc),
          listener("public", repo_root=tmp_path) as (public, pc)):
        for server in (owner, member, public):
            server.content_token = lambda *args, **kwargs: "fixed-revision"
        path = "/tw-day-trade/api/positions?limit=1"
        bodies, etags = {}, {}
        for audience, conn in [("owner", oc), ("member", mc), ("public", pc)]:
            conn.request("GET", path, headers={"X-WireGuard-Role": "owner", "X-StockAgent-Audience": "owner"})
            response = conn.getresponse()
            assert response.status == 200
            bodies[audience] = json.loads(response.read())
            etags[audience] = response.getheader("ETag")
        assert bodies["owner"]["rows"][0]["last_mark_price"] == 123.456789
        assert bodies["member"] == bodies["public"]
        assert bodies["member"]["rows"][0]["last_mark_price"] is None
        assert len(set(etags.values())) == 3
        mc.request("GET", path, headers={"If-None-Match": etags["owner"]})
        response = mc.getresponse()
        assert response.status == 200
        assert response.getheader("Cache-Control") == "private, no-store"
        assert json.loads(response.read())["rows"][0]["last_mark_price"] is None
        mc.request("GET", "/api/access", headers={"X-WireGuard-Role": "owner"})
        response = mc.getresponse()
        assert json.loads(response.read())["private_prices"] is False
        assert member._cache is not owner._cache and member._cache is not public._cache


def test_public_overview_never_reads_private_provider_sources(monkeypatch):
    monkeypatch.setattr(gateway, 'build_compact_tw_overview_status',
                        lambda *args, **kwargs: {'health': 'active', 'modes': [], 'source_age_seconds': 1})
    def forbidden(*args, **kwargs):
        raise AssertionError('private source was read')
    monkeypatch.setattr(gateway, 'build_finmind_public_status', forbidden)
    monkeypatch.setattr(gateway, 'build_tej_public_status', forbidden)
    with listener('public') as (server, conn):
        server.shioaji_status = server.openbb_status = server.data_monitor_status = forbidden
        data = server.public_overview()
        assert set(data) == {'schema_version', 'generated_at_utc', 'access', 'tw', 'overnight', 'unavailable_sources'}
        assert data['unavailable_sources'] == []
        conn.request('GET', '/api/access', headers={'X-WireGuard-Role': 'owner'})
        r = conn.getresponse(); access = json.loads(r.read())
        assert access['audience'] == 'public' and access['private_prices'] is False


@pytest.mark.parametrize("audience", ["owner", "member"])
def test_owner_listener_refuses_public_bind_before_opening_socket(audience):
    with pytest.raises(ValueError, match='loopback-only'):
        gateway.PublicDashboardServer(('0.0.0.0', 0), audience=audience,
            public_static_root=Path('.'), taifex_static_root=Path('.'), tw_static_root=Path('.'),
            shioaji_static_root=Path('.'), openbb_static_root=Path('.'),
            data_monitor_static_root=Path('.'), traffic_static_root=Path('.'), repo_root=Path('.'),
            taifex_upstream='http://127.0.0.1:1', tw_upstream='http://127.0.0.1:1')


def test_policy_defaults_do_not_allow_unrelated_paths():
    assert permitted_path('/tw-day-trade/api/status', owner=False)
    assert not permitted_path('/tw-day-trade-other/api/status', owner=False)
    assert not permitted_path('//tej/api/status', owner=False)
