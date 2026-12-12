"""Actual content, not HEAD, filename age, heartbeat or a prior success, identifies a release."""
import hashlib
import json
import os
from pathlib import Path
import subprocess

import pytest

from scripts import record_public_dashboard_version as history
from scripts import serve_public_dashboards as gateway
from stockagent.live import service_code_release as releases
from stockagent.live.dashboard_access import tw_shell_assets, public_release_version
from test_service_code_release import workspace, prepare


def test_gate_rejects_late_sibling_and_stale_rollback_and_accepts_exact_parent(workspace):
    output=workspace/"artifacts/operations/service_code_releases"
    base=prepare(workspace)
    def child(parent):
        return releases.freeze_source(workspace,output,base_receipt=parent,include_sources=(releases.ENTRYPOINT,))
    first,late = child(base),child(base)
    newest=child(first)
    releases._public_transition(base,first)
    releases._public_transition(newest,first,rollback_from=newest)
    releases._public_transition(first,first)
    with pytest.raises(ValueError,match="base changed"):
        releases._public_transition(first,late)
    with pytest.raises(ValueError,match="owns"):
        releases._public_transition(newest,base,rollback_from=first)
    with pytest.raises(ValueError,match="not to"):
        releases._public_transition(newest,base,rollback_from=newest)


def test_real_ui_freeze_inherits_instead_of_serving_uncommitted_work_and_git_deduplicates(workspace):
    folder=workspace/"artifacts/operations"
    ui=folder/"reviewed"
    for member in releases.public_asset_members():
        path=ui/member
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text("approved "+member)
    output=folder/"service_code_releases"
    base=prepare(workspace)
    child=releases.freeze_source(workspace,output,base_receipt=base,public_ui_root=ui)
    spec=json.loads(child.read_bytes())["public_ui"]
    frozen=releases.verified_public_assets(workspace,spec)
    owner="services/tw_day_trade_dashboard/app.js"
    (ui/owner).write_text("untested editor buffer")
    assert (frozen/owner).read_text()=="approved "+owner
    following=releases.freeze_source(workspace,output,base_receipt=child,include_sources=(releases.ENTRYPOINT,))
    assert json.loads(following.read_bytes())["public_ui"]==spec
    without=folder/"sibling.json"
    without.write_text(json.dumps({"source_overlay":{"base_receipt":str(child)}}))
    with pytest.raises(ValueError,match="drops"):
        releases._public_transition(child,without)
    # Record in its own ref; do not stage, switch branches, or ingest .env or any data.
    git=lambda *a:subprocess.check_output(["git","-C",str(workspace),*a])
    before=(git("rev-parse","HEAD"),git("write-tree"))
    manifest=history.published_manifest("a"*64,"b"*64,before[0].decode().strip(),"c"*64,
        {n:"e"*64 for n in {"/dashboard-core.js"}|{"/tw-day-trade/"+s for s in history.REQUIRED}},spec["sha256"])
    add=lambda m:history.record(workspace,m,verify_current=lambda:None,ui_root=frozen,ui_files=spec["files"])
    first=add(manifest)
    assert add(manifest)==first
    assert add({**manifest,"source_bundle_sha256":"1"*64})==first
    new=add({**manifest,"source_sha256":"f"*64,"public_release_version":public_release_version("f"*64,spec["sha256"])})
    assert git("rev-parse",new+"^").decode().strip()==first
    assert (git("rev-parse","HEAD"),git("write-tree"))==before
    names=set(git("ls-tree","-r","--name-only",new).decode().splitlines())
    assert names=={"release.json"}|{"ui/"+n for n in releases.public_asset_members()}
    assert git("show",new+":ui/"+owner)==(frozen/owner).read_bytes()
    def failed(): raise ValueError("no current acceptance")
    with pytest.raises(ValueError,match="no current"):
        history.record(workspace,manifest,verify_current=failed,ui_root=frozen,ui_files=spec["files"])
    assert git("rev-parse",history.REF).decode().strip()==new


def test_unchanged_template_picks_new_dependencies_without_flushing_the_site(tmp_path):
    import threading
    from types import SimpleNamespace
    root=tmp_path/"tw"
    common=tmp_path/"shared"
    root.mkdir();common.mkdir()
    (common/"dashboard-core.js").write_bytes(b"core")
    path=root/"app.js"
    path.write_bytes(b"old")
    template=root/"index.html"
    template.write_bytes(b'<html><head></head><body><script src="app.js?v=wrong"></script></body></html>')
    server=SimpleNamespace(public_static_root=common,tw_static_root=root,overnight_static_root=root,
        _static_cache_lock=threading.Lock(),_static_cache={},audience="public",_cache_observation=lambda *_:None)
    server.cached_static=gateway.PublicDashboardServer.cached_static.__get__(server)
    def read():
        return server.cached_static(template,content_type="text/html",cache_control="no-cache")
    old=read()
    assert hashlib.sha256(b"old").hexdigest()[:12].encode() in old.body
    old_time=path.stat()
    new=root/"pending"
    new.write_bytes(b"new");new.replace(path)
    os.utime(path,ns=(old_time.st_atime_ns,old_time.st_mtime_ns))
    fresh=read()
    assert fresh.etag!=old.etag and hashlib.sha256(b"new").hexdigest()[:12].encode() in fresh.body
    assert read() is fresh
    # Never fingerprint a traversal, an external URL, or a credential-bearing query.
    unexpected=b'<script src="https://other/app.js?v=x"></script><script src="../secret.js"></script>'
    assert tw_shell_assets(unexpected,"/tw-day-trade/",lambda *_:"bad")== (unexpected,())


def test_cached_status_cannot_cross_new_price_or_valuation_generations():
    scope=gateway.PublicDashboardServer._status_owner_prefix
    p="tw-status:latest@2026-12-11:"
    r={"engine_generation":"engine","public_quote_revision":"price1","history_revision":"history1"}
    assert scope(p,r)==scope(p,{**r,"state_revision":123})
    for k in ("engine_generation","public_quote_revision","history_revision"):
        assert scope(p,r)!=scope(p,{**r,k:"replacement"})


def test_downloader_promotion_changes_public_quote_with_unchanged_git_and_flat_file(tmp_path):
    import pyarrow as pa
    from test_public_daily_quotes import DAY, official_row, source_at
    from stockagent.data.working_parquet import reference_path, store_table
    source=source_at(tmp_path)
    legacy=source.paths[0]
    baseline=hashlib.sha256(legacy.read_bytes()).hexdigest()
    assert source.session(DAY)["2330"]["close"]==2480
    for n in (2473,2470):
        table=pa.Table.from_pylist([official_row(收盤價=str(n))])
        store_table(legacy,table,source_identity={"provider":"test","revision":n})
        assert source.session(DAY)["2330"]["close"]==n
        assert hashlib.sha256(legacy.read_bytes()).hexdigest()==baseline
    reference_path(legacy).write_text("{}")
    assert not source.session(DAY)  # an invalid current head must never revive the old flat price


def test_full_git_manifest_never_takes_prices_dates_account_or_credentials():
    args=("a"*64,"b"*64,"d"*40,"c"*64)
    assets={n:"e"*64 for n in {"/dashboard-core.js"}|{"/tw-day-trade/"+s for s in history.REQUIRED}}
    assert public_release_version(args[0],"0"*64)!=public_release_version(args[0],"1"*64)
    for invalid in ({"api/status":"e"*64}, {**assets,"/.env":"e"*64}, {**assets,"/dashboard-core.js":"token"}):
        with pytest.raises(ValueError):
            history.published_manifest(*args,invalid,"f"*64)


def test_edge_challenge_nonce_is_an_observation_not_a_new_software_version(tmp_path,monkeypatch):
    assets={"/tw-day-trade/"+n:"a"*64 for n in history.REQUIRED}
    assets["/dashboard-core.js"]="b"*64
    files={"services/tw_day_trade_dashboard/"+n:"a"*64 for n in history.REQUIRED}
    files.update({"services/public_dashboards/dashboard-core.js":"b"*64,
                  "services/tw_day_trade_dashboard/index.html":"c"*64})
    p=tmp_path/"release.json"; p.write_text(json.dumps({"public_ui":{"sha256":"d"*64,"files":files}}))
    monkeypatch.setattr(history,"configured_release",lambda *a,**k:p)
    monkeypatch.setattr(history,"native_owner_pid",lambda *a,**k:123)
    monkeypatch.setattr(history,"verify_owner_namespace",lambda *a,**k:{"source_sha256":"e"*64,"git_head":"a"*40,
        "public_ui_sha256":"d"*64,"source_bundle_sha256":"0"*64})
    samples=iter(("1"*64,"2"*64))
    monkeypatch.setattr(history,"browser_version",lambda *args:(next(samples),assets))
    first=history.observe(tmp_path,store=False);second=history.observe(tmp_path,store=False)
    assert first["version"]==second["version"]
    assert first["transport_observation"]!=second["transport_observation"]
