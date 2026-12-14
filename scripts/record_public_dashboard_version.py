"""Content-address the verified public website in local Git without touching the checkout or index.

Git records software identities only. The live paper commit and official market
data heads remain independent; no financial data, absolute paths or credentials
are copied to Git. A digest in this manifest is not an execution receipt.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from stockagent.live.dashboard_access import TW_LOCAL_ASSETS, TW_SHARED_ASSETS, tw_asset_version, public_release_version
from stockagent.live.service_code_release import PUBLIC_DROP_IN, configured_release, native_owner_pid, verify_owner_namespace

ORIGIN = "https://penguin72487.dpdns.org"
REF = "refs/stockagent/deployments/public-dashboard"
HASH = re.compile("[0-9a-f]{64}")
REQUIRED = {"app.js", "live-snapshot.js", "presentation.js", "detail-components.js", "published-signals.js",
            "chart-renderer.js", "execution-notifications.js", "styles.css"}


def _git(root, *args, data=None, check=True):
    return subprocess.run(["git", "-C", str(root), "-c", "user.name=StockAgent release verifier",
                           "-c", "user.email=release-verifier@localhost", *args],
                          input=data, capture_output=True, check=check, timeout=12)


def published_manifest(code, bundle, head, template, assets, ui):
    allowed = {"/tw-day-trade/"+s for s in TW_LOCAL_ASSETS} | {"/"+s for s in TW_SHARED_ASSETS}
    if (not all(isinstance(v,str) and HASH.fullmatch(v) for v in (code,bundle,template,ui,*assets.values()))
            or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})",head)
            or not {"/tw-day-trade/"+s for s in REQUIRED} | {"/dashboard-core.js"} <= set(assets) <= allowed):
        raise ValueError("incomplete or unexpected public asset/code identity")
    return {"schema":2, "scope":"public_tw_dashboard", "git_source_base":head, "source_sha256":code,
            "public_release_version":public_release_version(code,ui),
            "source_bundle_sha256":bundle,"ui_source_sha256":ui,"public_template_sha256":template,
            "public_asset_sha256":dict(assets)}


def _stamp(info):
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
            info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _control_bytes(path, *, maximum=None, receipt=False, expected=None):
    """Frozen overlays may supply this file alone. Keep the original per-input limits."""

    if receipt:
        from stockagent.live import service_code_release as owner

        if hasattr(owner, "_receipt_bytes"):
            return owner._receipt_bytes(path)
    before = path.lstat() if expected is None else expected
    if maximum is not None and before.st_size > maximum:
        raise ValueError("public control file exceeds limit")
    # A standalone recovery worker must not import deployment code to read a proof.
    reader = getattr(sys.modules.get("stockagent.runtime_identity"), "read_regular_bytes", None)
    if reader is not None:
        return reader(path, expected=before)

    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode):
            raise ValueError("public control is not a regular file")
        if _stamp(before) != _stamp(opened):
            raise RuntimeError("public control changed before open")
        os.set_blocking(fd, True)
        with os.fdopen(fd, "rb", closefd=False) as stream:
            data = stream.read(opened.st_size + 1)
        if (len(data) != opened.st_size or _stamp(os.fstat(fd)) != _stamp(opened)
                or _stamp(path.lstat()) != _stamp(opened)):
            raise RuntimeError("public control changed during read")
        return data
    finally:
        os.close(fd)


def _ui_generation(ui_root, hashes, *, expected=None):
    """Reject unexpected or unsealed paths before handing a directory to the scanner."""
    from contextlib import ExitStack
    from stockagent.live.service_code_release import public_asset_members
    if (set(hashes) != public_asset_members() or ui_root.resolve(strict=True) != ui_root
            or not all(isinstance(h,str) and HASH.fullmatch(h) for h in hashes.values())):
        raise ValueError("refusing to archive non-UI members")
    members = set(map(Path, hashes))
    folders = {parent for name in members for parent in name.parents}
    entries, dirs = {}, {}
    with ExitStack() as stack:
        for rel in sorted(folders):
            flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            fd = (os.open(ui_root, flags) if not rel.parts
                  else os.open(rel.name, flags, dir_fd=dirs[rel.parent]))
            stack.callback(os.close, fd)
            dirs[rel] = fd
            entries[rel] = os.fstat(fd)
            with os.scandir(fd) as children:
                for child in children:
                    path = rel / child.name
                    if path in folders:
                        continue
                    if path not in members:
                        raise ValueError("unexpected public UI member")
                    info = child.stat(follow_symlinks=False)
                    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 2 << 20:
                        raise ValueError("expected bounded regular UI member")
                    entries[path] = info
    if set(entries) != folders | members or any(s.st_mode & 0o222 for s in entries.values()):
        raise ValueError("incomplete or mutable public UI")
    if expected is not None and any(_stamp(s)!=_stamp(expected[p]) for p,s in entries.items()):
        raise ValueError("public UI changed during Git capture")
    return entries


def _source_tree(root, ui_root, hashes, *, expected=None):
    hashes = dict(hashes)
    generation = _ui_generation(ui_root, hashes, expected=expected)
    for name, digest in hashes.items():
        if hashlib.sha256(_control_bytes(ui_root / name, maximum=2 << 20,
                                         expected=generation[Path(name)])).hexdigest() != digest:
            raise ValueError("UI changed before Git capture")
    _ui_generation(ui_root, hashes, expected=generation)
    # Scan only the sealed, explicitly reviewed UI, before storing any source
    # blobs. Never scan the repository's data, or adopt its working index.
    scan=subprocess.run(["gitleaks","detect","--no-git","--source",str(ui_root),"--redact","--no-banner"],
                        env={k:v for k,v in os.environ.items() if k!="GITLEAKS_CONFIG"},
                        capture_output=True,timeout=30)
    if scan.returncode:
        raise ValueError("public UI did not pass the release credential scan")
    _ui_generation(ui_root, hashes, expected=generation)
    tree = {}
    for name, expected in hashes.items():
        source = ui_root / name
        if source.resolve(strict=True) != source or source.stat().st_size > 2 * 1024**2:
            raise ValueError("unexpected UI source")
        data = _control_bytes(source, maximum=2 << 20, expected=generation[Path(name)])
        if hashlib.sha256(data).hexdigest() != expected:
            raise ValueError("UI changed before Git capture")
        node = tree
        for part in name.split("/")[:-1]:
            node = node.setdefault(part,{})
        node[source.name] = _git(root,"hash-object","-w","--stdin",data=data).stdout.strip()
        del data
    def write(node):
        entries = [((b"040000 tree "+write(v)) if isinstance(v,dict) else b"100644 blob "+v)
                   + b"\t"+k.encode()+b"\n" for k,v in sorted(node.items())]
        return _git(root,"mktree",data=b"".join(entries)).stdout.strip()
    return write(tree)


def record(root, manifest, *, verify_current, ui_root, ui_files):
    """An append-only CAS. Failure or concurrent promotion never rewinds another receipt."""
    body = json.dumps(manifest, sort_keys=True, separators=(",",":")).encode() + b"\n"
    probe = _git(root,"rev-parse","--verify","--quiet",REF+"^{commit}",check=False)
    if probe.returncode not in (0,1):
        raise ValueError("cannot read deployment history")
    old = probe.stdout.decode().strip()
    verify_current()
    manifest = json.loads(body)
    previous = json.loads(_git(root,"show",old+":release.json").stdout) if old else {}
    identity = ("schema","scope","source_sha256","ui_source_sha256","public_release_version",
                "public_template_sha256","public_asset_sha256")
    if old and all(previous.get(k)==manifest[k] for k in identity):
        if _git(root,"rev-parse","--verify",REF).stdout.decode().strip()!=old:
            raise ValueError("deployment history moved during observation")
        return old
    ui_files = dict(ui_files)
    from stockagent.runtime_identity import identity_sha256
    if manifest != published_manifest(
        manifest["source_sha256"], manifest["source_bundle_sha256"], manifest["git_source_base"],
        manifest["public_template_sha256"], manifest["public_asset_sha256"], identity_sha256(ui_files)
    ):
        raise ValueError("unexpected public software manifest")
    generation = _ui_generation(ui_root, ui_files)
    ui_tree = _source_tree(root, ui_root, ui_files, expected=generation)
    blob = _git(root,"hash-object","-w","--stdin",data=body).stdout.strip()
    tree = _git(root,"mktree",data=b"100644 blob "+blob+b"\trelease.json\n040000 tree "+ui_tree+b"\tui\n").stdout.decode().strip()
    commit = _git(root,"commit-tree",tree,*(("-p",old) if old else ()),
                  "-m","Verify public TW dashboard "+manifest["public_release_version"][:12]).stdout.decode().strip()
    verify_current()
    _ui_generation(ui_root, ui_files, expected=generation)
    _git(root,"update-ref","-m","accepted public dashboard readback",REF,commit,old or "0"*len(commit))
    return commit


def browser_version(origin, digest, ui=None):
    """Read the actual shell and every same-origin script/stylesheet loaded by a clean, anonymous browser."""
    from playwright.sync_api import sync_playwright
    base=origin.rstrip("/")+"/tw-day-trade/"
    with sync_playwright() as p:
        browser=p.chromium.launch(args=["--no-sandbox"])
        page=browser.new_page(service_workers="block")
        responses=[]
        page.on("response",lambda response: responses.append(response))
        shell=page.goto(base,wait_until="load",timeout=45000)
        if shell is None or shell.status!=200 or shell.headers.get("x-stockagent-public-version")!=digest:
            raise ValueError("served HTML is not from the expected verified code generation")
        if ui and (shell.headers.get("x-stockagent-ui-version")!=ui
                   or page.locator('meta[name="stockagent-ui-version"]').get_attribute("content",timeout=4000)!=ui):
            raise ValueError("open document does not identify its approved UI")
        assets={}
        for item in responses:
            url=urlsplit(item.url)
            if (url.scheme+"://"+url.netloc!=origin or item.request.resource_type not in {"stylesheet","script"}):
                continue
            if not (url.path in {"/"+v for v in TW_SHARED_ASSETS}
                    or url.path in {"/tw-day-trade/"+v for v in TW_LOCAL_ASSETS}):
                continue
            actual=hashlib.sha256(item.body()).hexdigest()
            if item.status!=200 or url.query!="v="+tw_asset_version(url.path.rsplit("/",1)[-1],'"sha256-'+actual+'"'):
                raise ValueError("public asset bytes do not match their URL: "+url.path)
            if url.path in assets and assets[url.path]!=actual:
                raise ValueError("mixed public asset generation")
            assets[url.path]=actual
        if not ({"/tw-day-trade/"+s for s in REQUIRED}|{"/dashboard-core.js"}) <= assets.keys():
            raise ValueError("the browser did not receive every required dashboard module")
        shell_sha=hashlib.sha256(shell.body()).hexdigest()
        # A shell alone is insufficient: require the same backend to serve a
        # current versioned response and the canonical eight-mode simulation.
        for endpoint in ("revision","live-snapshot"):
            api=page.request.get(base+"api/"+endpoint,headers={"Cache-Control":"no-cache"},timeout=30000)
            if api.status!=200 or api.headers.get("x-stockagent-public-version")!=digest:
                raise ValueError("public API is not from the same code generation: "+endpoint)
            if ui and api.headers.get("x-stockagent-ui-version")!=ui:
                raise ValueError("public API is missing its approved UI version")
            value=api.json()
            if endpoint=="revision" and not value.get("revision_token"):
                raise ValueError("paper revision unavailable")
            if endpoint=="live-snapshot" and (value.get("simulation_only") is not True
                    or value.get("production_order_possible") is not False or not value.get("display_session_date")
                    or len({m["market"] for m in value["modes"]})!=8):
                raise ValueError("version has no usable eight-mode paper snapshot")
        browser.close()
        return shell_sha, assets


def observe(root, *, expected=None, origin=ORIGIN, store=True):
    from stockagent.live.day_trade_maintenance import control_lease
    if store and origin!=ORIGIN:
        raise ValueError("only the actual public origin can enter release history")
    receipt=configured_release(root,role="public")
    if receipt is None or expected is not None and receipt!=expected:
        raise ValueError("configured public release differs from expected")
    pid=native_owner_pid(root,role="public")
    proof=verify_owner_namespace(receipt,root,pid,role="public")
    ui=proof.get("public_ui_sha256")
    shell,assets=browser_version(origin,public_release_version(proof["source_sha256"],ui),ui)
    raw = _control_bytes(receipt, receipt=True)
    if "receipt_sha256" in proof and hashlib.sha256(raw).hexdigest() != proof["receipt_sha256"]:
        raise ValueError("public release changed after native verification")
    spec=json.loads(raw).get("public_ui")
    if not spec or spec["sha256"]!=proof.get("public_ui_sha256"):
        raise ValueError("no verified public UI in the running release")
    for path,sha in assets.items():
        local=path.startswith("/tw-day-trade/")
        name=("services/tw_day_trade_dashboard/"+path.split("/",2)[2] if local
              else "services/public_dashboards/"+path.lstrip("/"))
        if spec["files"].get(name)!=sha:
            raise ValueError("public asset differs from the approved release: "+path)
    # An edge may append a different challenge nonce/request ID on each visit.
    # Record transport bytes in the observation, never in the software identity.
    manifest=published_manifest(proof["source_sha256"],proof["source_bundle_sha256"],proof["git_head"],
                                spec["files"]["services/tw_day_trade_dashboard/index.html"],assets,spec["sha256"])
    observed={"http_shell_sha256":shell}
    def still_current():
        if configured_release(root,role="public")!=receipt or native_owner_pid(root,role="public")!=pid:
            raise ValueError("public owner changed during acceptance")
    still_current()
    if not store:
        return {"status":"version_verified","version":manifest,"transport_observation":observed}
    # Never hold the deployment lease while waiting for the external browser.
    with control_lease(owner="public-version-git-readback",timeout_seconds=10):
        # Also serialize the final CAS with all direct public pin installers.
        fd=os.open(PUBLIC_DROP_IN.parent,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        try:
            fcntl.flock(fd,fcntl.LOCK_SH|fcntl.LOCK_NB)
            commit=record(root,manifest,verify_current=still_current,ui_root=Path(proof["public_ui_root"]),ui_files=spec["files"])
        finally:
            os.close(fd)
    return {"status":"version_recorded","ref":REF,"commit":commit,"version":manifest,"transport_observation":observed}


if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--expected",type=Path)
    cli.add_argument("--origin",default=ORIGIN)
    cli.add_argument("--record",action="store_true",help="append the verified software manifest to the local Git ref")
    args=cli.parse_args()
    print(json.dumps(observe(ROOT,expected=args.expected,origin=args.origin,store=args.record),sort_keys=True))
