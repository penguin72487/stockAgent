"""Single writer for the private research topic; no broker, trading or ledger imports."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import sqlite3
import sys

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path: sys.path.insert(0, str(REPO))
from downloader.tw_liquidation_index import ROOT, RULES, Store, TZ
from downloader.tw_liquidation_archive import archive_pass
from downloader.tw_liquidation_projection import build_snapshot, write_if_changed
from downloader.tw_liquidation_sources import Sources


def refresh(store, source, now, credentials, rules, limit=4000):
    def isolate(work):
        try:
            return work()
        except (ValueError, TypeError, KeyError, OSError, RuntimeError, sqlite3.Error) as err:
            # Never serialize request headers, token, password or document text.
            return {"status":"error","reason":type(err).__name__}
    def foi():
        listing=store.foi(source,now)
        work=store.read_jobs(source,"foi",now,limit)
        pending=len(store.jobs("foi",limit+1))
        return dict(listing,work=work,pending=pending,status="catching_up" if pending else "checked")

    status = {"checked_at":now.isoformat(), "judicial_delta":isolate(
        lambda:store.judicial(source,now,credentials,limit=limit)),
        "foi":isolate(foi), "judicial_archives":isolate(lambda:archive_pass(store,source,now,credentials))}
    # If one source is temporarily unavailable, preserve its last verified facts;
    # explicit corrections and withdrawals still take effect independently.
    snapshot=build_snapshot(store,rules)
    status["published_changed"]=write_if_changed(store.root/"published.json",snapshot)
    status["counts"]=snapshot["counts"]
    status["document_counts"]={r[0]:r[1] for r in store.db.execute(
        "select source,count(*) from docs where sha!='' and retired=0 group by source")}
    status["pending_jobs"]=store.db.execute("select count(*) from jobs").fetchone()[0]
    status["last_judicial_list"]=store.get("jdg_latest_list")
    write_if_changed(store.root/"status.json",status)
    return status


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo",type=Path,default=REPO)
    args=parser.parse_args()
    os.umask(0o077)
    root=args.repo/ROOT
    root.mkdir(exist_ok=True,parents=True,mode=0o700)
    from dotenv import dotenv_values
    with (root/"worker.lock").open("a+b") as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:return 75
        rules=json.loads((args.repo/RULES).read_bytes())
        cfg=dotenv_values(args.repo/".env",interpolate=False)
        store=Store(root)
        with closing(store.db):
            credentials=store.credentials(cfg.get("JUDICIAL_OPEN_DATA_USER") or "",
                                          cfg.get("JUDICIAL_OPEN_DATA_PASSWORD") or "")
            source=Sources()
            with closing(source.http):
                report=refresh(store,source,datetime.now(TZ),credentials,rules)
        print(json.dumps({k:v.get("status") for k,v in report.items() if k in {
            "foi","judicial_delta","judicial_archives"}} | {"pending":report["pending_jobs"]}))
        return int(any(report[k]["status"]=="error" for k in ("foi","judicial_delta","judicial_archives")))


if __name__=="__main__":
    raise SystemExit(main())
