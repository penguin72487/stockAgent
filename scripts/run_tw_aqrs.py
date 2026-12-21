"""Bounded offline StockAgent research campaign. Run at repository root."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import fcntl
import hashlib
import json
from pathlib import Path
import platform
import signal
import sys
import time

import numpy as np
import torch

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.research import aqrs, aqrs_tw, aqrs_verify
from stockagent.storage_layout import admit_output

PLAN = Path("configs/research/tw_aqrs_20261221.json")
PIN = "3e7b5c57e9b95826616c99340c4e7a544a5e4aedf3ceff13bbea251f18fece8e"
PROGRAM = ("scripts/run_tw_aqrs.py", "stockagent/research/aqrs.py",
           "stockagent/research/aqrs_tw.py", "stockagent/research/aqrs_verify.py",
           "stockagent/backtest/tw_futures_account_calendar.py",
           "stockagent/backtest/tw_futures_portfolio.py",
           "stockagent/data/tw_futures_account_calendar.py", "stockagent/data/tw_futures_margin.py",
           "stockagent/models/futures_account_policy.py", "stockagent/data/futures_feature_hierarchy.py")


def read(path):
    return json.loads(path.read_bytes())


def digest(doc):
    return hashlib.sha256(json.dumps(doc, sort_keys=True, allow_nan=False, separators=(",",":")).encode()).hexdigest()


def now():
    return datetime.now(timezone.utc).isoformat()


def protocol():
    p = read(aqrs_tw.checked(PLAN, PIN))
    expected = len(p["actors"])*(p["pilot"]+2*(p["promote_families"]+p["review_families"]))
    if expected != p["budget"]["paired_trials"] or len(aqrs.FAMILIES)*4 != p["potential_comparisons"]:
        raise ValueError("budget or hypothesis family changed")
    return dict(policy=p, pin=PIN, code={k:sha256_file(k) for k in PROGRAM},
                runtime={"python":platform.python_version(),"numpy":str(np.__version__),"torch":str(torch.__version__)})


class Pause(Exception):
    """A deliberate yield between durable trials."""


def timeout(*_):
    raise TimeoutError("paired trial exceeded protocol limit")


class Campaign:
    def __init__(self, root, design, *, verify=False, limit=None):
        self.root, self.design = root, design
        self.plan = design["policy"]
        self.identity = digest(design)
        self.verify, self.limit = verify, limit
        self.timeline = []
        self.cache = {}
        self.panels = {}
        self.count = 0
        self.journal = root/"journal.json"
        self.lock = root/"selection.json"
        self.closed = root/"report.json"
        self.once(root/"design.json",design)
        if self.journal.exists():
            self.state = read(self.journal)
        elif not verify and not self.lock.exists() and not self.closed.exists() and not any(root.glob("*/trial-*.json")):
            self.state = dict(identity=self.identity, attempts=[], receipts={})
            self.save()
        else:
            raise ValueError("missing journal")
        if self.state["identity"] != self.identity:
            raise ValueError("identity drift")
        if self.closed.exists() and not self.lock.exists():
            raise ValueError("missing pre-review seal")

    def once(self, path, value):
        if path.exists():
            if digest(read(path)) != digest(value):
                raise ValueError(f"sealed evidence differs: {path.name}")
        elif self.verify:
            raise ValueError(f"missing evidence: {path.name}")
        else:
            atomic_write_json(path,value)

    def save(self):
        if self.verify:
            raise ValueError("read-only verification")
        atomic_write_json(self.journal,self.state)

    def panel(self, stage, clock):
        if stage == "review" and not self.lock.exists():
            raise ValueError("review blocked until selection is sealed")
        if (stage,clock) not in self.panels:
            self.panels[stage,clock] = aqrs_tw.load_market(self.plan, clock, stage)
        return self.panels[stage,clock]

    def reserve(self, ident):
        if self.limit is not None and self.count >= self.limit:
            raise Pause()
        budget, attempts = self.plan["budget"], self.state["attempts"]
        if len(attempts) >= budget["paired_trials"] + budget["interruption_reserve"]:
            raise RuntimeError("physical trial limit reached")
        if attempts and attempts[-1]["status"] != "done":
            if attempts[-1]["id"] != ident or attempts[-1]["status"] != "reserved":
                raise ValueError("unresolved failure, inspect before re-running")
            attempts[-1]["status"] = "interrupted"
        attempts.append(dict(id=ident,status="reserved",started=now()))
        self.save()
        self.count += 1

    def run_trial(self, path, ident, stage, key):
        if self.verify or self.closed.exists() or (stage!="review" and self.lock.exists()):
            raise ValueError("cannot reopen a sealed trial")
        self.reserve(ident)
        t0 = time.monotonic()
        attempt = self.state["attempts"][-1]
        try:
            signal.setitimer(signal.ITIMER_REAL,self.plan["budget"]["seconds_per_pair"])
            results = {c:aqrs_tw.replay(self.panel(stage,c), key, self.plan) for c in self.plan["slices"]}
            aqrs_verify.score(self.plan,stage,results)
            seconds = time.monotonic()-t0
            if seconds > self.plan["budget"]["seconds_per_pair"]:
                raise TimeoutError(ident)
            doc = dict(identity=self.identity, id=ident, stage=stage, key=key,
                       attempt=len(self.state["attempts"]), results=results, seconds=seconds,
                       seal=sha256_file(self.lock) if stage=="review" else None)
            signal.setitimer(signal.ITIMER_REAL,0)
            atomic_write_json(path,doc)
        except Exception as e:
            attempt.update(status="failed",error=f"{type(e).__name__}: {e}",seconds=time.monotonic()-t0)
            self.save()
            raise
        finally:
            signal.setitimer(signal.ITIMER_REAL,0)

    def trial(self, method, stage, key):
        if len(self.timeline) >= self.plan["budget"]["paired_trials"]:
            raise RuntimeError("logical trial limit reached")
        ident = stage+"/"+key
        path = self.root/stage/("trial-"+key+".json")
        records = self.state["receipts"]
        shared = ident in self.cache
        if not shared:
            if not path.exists():
                if ident in records:
                    raise ValueError("missing billed result")
                self.run_trial(path,ident,stage,key)
            sha = sha256_file(path)
            doc = read(path)
            expected = (self.identity,ident,stage,key,sha256_file(self.lock) if stage=="review" else None)
            if tuple(doc[k] for k in ("identity","id","stage","key","seal")) != expected:
                raise ValueError("trial origin or stage seal mismatch")
            if not 0 < doc["seconds"] <= self.plan["budget"]["seconds_per_pair"]:
                raise ValueError("invalid resource charge")
            attempt = self.state["attempts"][doc["attempt"]-1]
            if attempt["id"] != ident or doc["attempt"] < 1:
                raise ValueError("reservation mismatch")
            if ident not in records:
                if self.verify or attempt["status"] != "reserved" or doc["attempt"] != len(self.state["attempts"]):
                    raise ValueError("unregistered evidence")
                # A process may have exited between the atomic result and journal publication.
                attempt.update(status="done",seconds=doc["seconds"])
                records[ident] = sha
                self.save()
            if records[ident] != sha or attempt["status"] != "done" or attempt["seconds"] != doc["seconds"]:
                raise ValueError("changed evidence")
            self.cache[ident] = doc
            if not self.verify:
                print("evidence",ident,round(doc["seconds"],3),flush=True)
        results = self.cache[ident]["results"]
        stat = aqrs_verify.score(self.plan,stage,results)
        if stage=="development" and key.endswith(".direction"):
            for clock, full in results.items():
                early = self.cache["pilot/"+key]["results"][clock]
                n = len(early["dates"])
                if early["dates"] != full["dates"][:n] or early["log_returns"] != full["log_returns"][:n]:
                    raise ValueError("noncausal prefix change")
        self.timeline.append(dict(method=method, trial=ident, shared=shared, sha256=records[ident]))
        return stat

    def finish(self):
        choices = aqrs.search(self.plan,self.trial)
        sealed = dict(identity=self.identity, decisions=choices, lineage=list(self.timeline))
        self.once(self.lock, sealed)
        self.panels.clear()
        reviews = {}
        for method, nomination in choices.items():
            for field in ("diagnostic","paired"):
                key = nomination[field]
                self.trial(method,"review",key)
                reviews[key] = self.cache["review/"+key]["results"]
        attempts = self.state["attempts"]
        if (set(self.cache) != set(self.state["receipts"])
                or len(self.timeline) != self.plan["budget"]["paired_trials"]
                or sum(a["status"]!="done" for a in attempts) > self.plan["budget"]["interruption_reserve"]
                or sum(a["status"]=="done" for a in attempts) != len(self.cache)):
            raise ValueError("accounting failure")
        summary = aqrs_verify.review(self.plan,choices,reviews)
        report = dict(identity=self.identity, seal=sha256_file(self.lock), journal=sha256_file(self.journal),
                      requests=self.timeline, **summary, unique_pairs=len(self.cache),
                      logical_pairs=len(self.timeline), reused_pairs=len(self.timeline)-len(self.cache),
                      measured_pair_seconds=sum(d["seconds"] for d in self.cache.values()),
                      interrupted=len(attempts)-len(self.cache), stop="all registered comparisons complete")
        self.once(self.closed,report)
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command",choices=("plan","run","verify","status"))
    parser.add_argument("--max-new",type=int,help="pause after N new paired evaluations")
    args = parser.parse_args()
    if args.max_new is not None and (args.max_new < 0 or args.command != "run"):
        parser.error("--max-new requires run and a nonnegative number")
    design = protocol()
    if args.command=="plan":
        print(json.dumps(design,indent=2))
        return
    plan = design["policy"]
    root = admit_output(Path(plan["output"]),"training")
    if args.command=="status":
        j = read(root/"journal.json")
        print(json.dumps(dict(identity=j["identity"],attempts=len(j["attempts"]),
                              results=len(j["receipts"]),last=j["attempts"][-1:] or None,
                              sealed=(root/"selection.json").exists(),finished=(root/"report.json").exists())))
        return
    torch.set_num_threads(plan["budget"]["threads"])
    signal.signal(signal.SIGALRM,timeout)
    verify = args.command=="verify"
    if not verify:
        root.mkdir(exist_ok=True,parents=True)
    with (root/"campaign.lock").open("rb" if verify else "ab") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
        task = Campaign(root,design,verify=verify,limit=args.max_new)
        try:
            r = task.finish()
        except Pause:
            print("paused after",task.count,"new trials")
            return
        print(json.dumps(dict(root=str(root),new=task.count,unique=r["unique_pairs"],seal=r["seal"],
                              selected={m:x["selected"] for m,x in r["methods"].items()})))


if __name__ == "__main__":
    main()
