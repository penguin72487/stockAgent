"""Identify obsolete replay *scratch*, never an account, a rollback, or an original quote.

The join is deliberately exact: the decision must name this simulation's manifest
SHA, not merely another candidate made by the same account on the same date.
This module cannot publish, remove, or grant permission to retire anything.
"""
from __future__ import annotations

from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import stat

NAME = re.compile(r"tw_day_trade_simulation\.opening-repair-[0-9a-f]{32}\.candidate")
KEY = re.compile(r"[a-z][a-z0-9_]+")
ATTEMPT = re.compile(r"attempt-[a-z0-9_]+")
DAY = re.compile(r"20[0-9]{2}-[0-9]{2}-[0-9]{2}")


def control(path: Path):
    if path.resolve(strict=True) != path or not stat.S_ISREG(path.lstat().st_mode) or path.stat().st_size > 64 << 20:
        raise ValueError("invalid or redirected evidence")
    raw = path.read_bytes()
    return json.loads(raw), hashlib.sha256(raw).hexdigest()


def binding(repo: Path, directory: Path, manifest: Path):
    base = repo / "service_data/live"
    parent = repo / "service_data/operations/tw_day_trade_minute_curves/postclose_recovery"
    parts = manifest.relative_to(parent).parts
    if (len(parts) != 6 or not DAY.fullmatch(parts[0]) or not ATTEMPT.fullmatch(parts[1])
            or parts[2] != "candidate" or not KEY.fullmatch(parts[3])
            or parts[4:] != ("replay", "ledger_repair_manifest.json")
            or directory.parent != base or not NAME.fullmatch(directory.name)
            or directory.resolve(strict=True) != directory or not directory.is_dir()
            or directory.stat().st_dev != base.stat().st_dev):
        raise ValueError("not an exact staged replay")
    m, mh = control(manifest)
    application = parent / parts[0] / parts[1] / "application.json"
    a, ah = control(application)
    if (m.get("status") != "candidate_validated_not_applied" or a.get("status") != "blocked_not_applied"
            or a.get("live_ledger_replaced") is not False or type(a.get("broker_orders")) is not int
            or a["broker_orders"] != 0 or m.get("candidate_dir") != str(directory)
            or m.get("live_dir") != str(base/"tw_day_trade_simulation") or m.get("market") != parts[3]
            or a.get("session_date") != parts[0]
            or any(v.get("simulation_only") is not True or v.get("production_order_possible") is not False for v in (m,a))
            or a.get("verified",{}).get(parts[3],{}).get("manifest_sha256") != mh):
        raise ValueError("no paired terminal application for this exact candidate")
    expected = m.get("candidate_files_sha256",{})
    if not isinstance(expected,dict) or not all(isinstance(expected.get(k),str) and re.fullmatch("[a-f0-9]{64}",expected[k])
                                                 for k in ("signals.jsonl","marks.jsonl","orders.jsonl","fills.jsonl","state.json","events.jsonl")):
        raise ValueError("missing original simulation member digests")
    return {"source":str(directory),"inode":directory.stat().st_ino,"device":directory.stat().st_dev,
            "manifest":str(manifest),"manifest_sha256":mh,"application":str(application),"application_sha256":ah,
            "session":parts[0],"market":parts[3],"expected":expected}


def fixed_enrollments(repo: Path):
    """Only an explicit bounded local plan with verified source digests can join the private D owner."""
    pointer = repo/"service_data/operations/archived-working-sets/closed-opening-enrollment.json"
    if not pointer.exists() and not pointer.is_symlink():
        return {}
    opt, _ = control(pointer)
    if opt.get("contract") != "fixed_private_opening_scratch_cohort_v1":
        raise ValueError("invalid opening scratch enrollment")
    work = Path(opt["work"])
    if work.parent != repo/"artifacts/operations" or not re.fullmatch(r"tw-wsl-opening-recovery-\d{8}\.[A-Za-z0-9]{8}",work.name):
        raise ValueError("invalid operations scope")
    plan, digest = control(work/"space-selection.json")
    verified, proof = control(work/"space-source-check.json")
    entries=plan.get("selected",[])
    if (digest != opt.get("inventory_sha256") or proof != opt.get("verification_sha256")
            or plan.get("contract")!="inactive_opening_scratch_inventory_v1" or not 1<=len(entries)<=100
            or verified.get("source_hash_verified")!=[e["source"] for e in entries]
            or verified.get("source_removed") is not False or verified.get("selected_bytes")!=plan.get("selected_bytes")):
        raise ValueError("incomplete immutable opening scratch evidence")
    approved=opt.get("approved_sources")
    if (not isinstance(approved,list) or not approved or len(set(approved))!=len(approved)
            or not set(approved)<={e["source"] for e in entries}):
        raise ValueError("an explicit subset of the verified exact paths is required")
    out={}
    for e in entries:
        if e["source"] not in approved: continue
        d=Path(e["source"])
        if d.parent!=repo/"service_data/live" or not NAME.fullmatch(d.name) or type(e["inode"]) is not int:
            raise ValueError("invalid frozen scratch root")
        key="offline-staged-open-"+d.name.split("-")[-1].split(".")[0]
        if key in out: raise ValueError("duplicate opening scratch")
        out[key]=e
    return out


def current_binding(repo, item):
    now=binding(repo,Path(item["source"]),Path(item["manifest"]))
    if any(now[k]!=item.get(k) for k in ("source","inode","manifest","manifest_sha256","application",
                                         "application_sha256","session","market","expected")):
        raise ValueError("original simulation candidate or terminal decision changed")
    attempt=Path(now["application"]).parent
    latest,_=control(attempt.parent/"latest.json")
    retry_pins=latest.get("active_retry_replay_hashes",{})
    if not isinstance(retry_pins,dict) or now["manifest_sha256"] in retry_pins.values():
        raise ValueError("latest owner retains this replay payload or has malformed retry pins")
    requested=Path(latest.get("attempt",""))
    authorised_parent=repo/"artifacts/operations/tw_day_trade_minute_curves/postclose_recovery"/now["session"]
    if requested.parent not in {attempt.parent,authorised_parent} or requested.resolve(strict=True)!=requested:
        raise ValueError("unexpected owner attempt path")
    active=requested
    a,_=control(Path(now["application"]))
    if (active.samefile(attempt) or not active.parent.samefile(attempt.parent) or not ATTEMPT.fullmatch(active.name)
            or latest.get("session_date")!=now["session"] or latest.get("simulation_only") is not True
            or latest.get("production_order_possible") is not False
            or datetime.fromisoformat(latest["observed_at"])<=datetime.fromisoformat(a["recorded_at"])):
        raise ValueError("owner has not superseded this exact historical attempt")


def source_matches(item, source):
    """Capture enrollment is finite; do not absorb new files or an independently replaced inode."""
    import os
    expected={r[0]:tuple(r[2:]) for r in item["files"]}
    observed={}
    def fail(exc): raise exc
    for root, dirs, names in os.walk(source, followlinks=False, onerror=fail):
        for name in dirs:
            s=(Path(root)/name).lstat()
            if not stat.S_ISDIR(s.st_mode) or s.st_dev!=source.stat().st_dev: raise ValueError("unexpected directory")
        for name in names:
            path=Path(root)/name; key=path.relative_to(source).as_posix();s=path.lstat()
            if (not stat.S_ISREG(s.st_mode) or s.st_nlink!=1 or s.st_dev!=source.stat().st_dev):
                raise ValueError("external links or non-regular candidate")
            if key==".download.lock" and s.st_size==0 and key not in expected: continue
            observed[key]=(s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns,s.st_blocks*512)
    if observed!=expected: raise ValueError("candidate no longer matches the frozen enrollment")


def full_recovery(status):
    p=status.get("D_full_source_readback") or {}
    return (status.get("independent_D_readback") is True and bool(status.get("D_manifest_sha256"))
            and bool(status.get("D_snapshot_id")) and type(status.get("files")) is int and status["files"]>0
            and p.get("snapshot_id")==status["D_snapshot_id"] and p.get("manifest_sha256")==status["D_manifest_sha256"]
            and p.get("independently_reconstructed_files")==status["files"]+1
            and type(status.get("logical_bytes")) is int and status["logical_bytes"]>0
            and p.get("independently_reconstructed_bytes")==status["logical_bytes"])
