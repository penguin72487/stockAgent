"""Read-only space plan: bind each retired simulation scratch to the original terminal attempt.

Never count raw prices, live ledger files, unclassified/rollback copies, external links,
or an earlier day's inventory as reclaimed space.
"""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import stat
import time
from concurrent.futures import ThreadPoolExecutor

from downloader.artifact_io import atomic_write_json
from stockagent.data_sync.closed_opening_replay import binding
from stockagent.data_sync.artifact_consumers import artifact_service_references
from stockagent.data_sync.artifact_maintenance import artifact_process_references_many
from stockagent.data_sync.remote_legacy_return import active_configuration_references_many


def files(directory):
    rows = []
    cutoff = time.time_ns() - 7*86400*10**9
    def raise_error(error):
        raise error
    dev = directory.stat().st_dev
    for base, dirs, names in os.walk(directory,onerror=raise_error,followlinks=False):
        for name in dirs + names:
            p=Path(base)/name
            s=p.lstat()
            if (s.st_dev!=dev or s.st_uid!=os.geteuid() or s.st_mtime_ns>cutoff
                    or not (stat.S_ISDIR(s.st_mode) if name in dirs else stat.S_ISREG(s.st_mode) and s.st_nlink==1)):
                raise ValueError("recent, linked, redirected, or nonlocal candidate member")
            if name in names:
                rows.append((str(p.relative_to(directory)),s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns,s.st_blocks*512))
    return sorted(rows)


def candidate_plan(repo,census,limit):
    seen=set(); skipped=Counter(); eligible=[]
    for row in census["candidates"]:
        d=repo/row["candidate"]
        hints=row.get("linked_operation_manifests",[])
        try:
            if d in seen or len(hints)!=1:
                raise ValueError("unclassified or ambiguous")
            seen.add(d)
            b=binding(repo,d,repo/hints[0]["manifest"])
            members=files(d)
            if not set(b["expected"]) <= {i[0] for i in members}:
                raise ValueError("recorded candidate member absent")
        except (OSError, ValueError, KeyError, TypeError) as e:
            skipped[str(e)[:120]]+=1
            continue
        b.update(allocated_bytes=sum(r[-1] for r in members),files=members)
        eligible.append(b)
    eligible.sort(key=lambda b:(-b["allocated_bytes"],b["source"]))
    paths=[Path(b["source"]) for b in eligible]
    services=artifact_service_references(paths,repo) if paths else {}
    configs=active_configuration_references_many(paths,repo) if paths else {}
    proc=artifact_process_references_many(paths,repo/"service_data/live") if paths else []
    selected=[]; size=0
    for b in eligible:
        d=Path(b["source"])
        if services[str(d)] or configs[str(d)] or (proc and artifact_process_references_many([d],repo/"service_data/live")):
            skipped["active or configured reader"]+=1
            continue
        if size<limit:
            selected.append(b);size+=b["allocated_bytes"]
    return {"contract":"inactive_opening_scratch_inventory_v1","selected":selected,"selected_bytes":size,
            "eligible_before_references":len(eligible),"excluded":dict(skipped),"retirement_authorized":False,
            "reclaimed_bytes":0,"no_trade_account_mutation":True}


def hash_members(item):
    directory=Path(item["source"])
    if files(directory)!=[tuple(i) for i in item["files"]]:
        raise ValueError("candidate changed before hash")
    for relative,expected in item["expected"].items():
        path=directory/relative
        if path.parent!=directory: raise ValueError("invalid manifest member")
        with path.open("rb") as stream:
            if hashlib.file_digest(stream,"sha256").hexdigest()!=expected:
                raise ValueError("candidate digest changed: "+str(path))
    if files(directory)!=[tuple(i) for i in item["files"]]:
        raise ValueError("candidate changed while hashing")
    return item["source"]


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--census",type=Path,required=True)
    p.add_argument("--work",type=Path,required=True)
    p.add_argument("--gib",type=int,default=54)
    args=p.parse_args(); repo=Path(__file__).resolve().parents[1]
    work=args.work.absolute()
    if (work.resolve(strict=True)!=work or not work.is_relative_to(repo/"artifacts/operations")
            or not 1<=args.gib<=100 or (work/"space-selection.json").exists()):
        raise ValueError("use a fresh private operations directory")
    report=candidate_plan(repo,json.loads(args.census.read_bytes()),args.gib*2**30)
    atomic_write_json(work/"space-selection.json",report,durable=True)
    with ThreadPoolExecutor(max_workers=3) as pool:
        matches=list(pool.map(hash_members,report["selected"]))
    atomic_write_json(work/"space-source-check.json",{"source_hash_verified":matches,"selected_bytes":report["selected_bytes"],
        "cold_restore_verified":False,"source_removed":False},durable=True)
    print(len(matches),report["selected_bytes"])


if __name__=="__main__":
    main()
