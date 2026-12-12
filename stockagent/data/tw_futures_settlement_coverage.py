"""Advance only across exchange sessions with a dated release or an exact earlier review."""
from datetime import date
import json
from pathlib import Path

import polars as pl
from downloader.artifact_io import sha256_file


def prior_scoped_reviews(root, prior, reviewer):
    """Re-verify the coverage actually observed, not today's revised daily universe.

    An absence certificate stays limited to its own keys. No economic admission or
    right to process extra contracts is inherited by subsequent trading days.
    """
    data=Path(root).resolve()
    history=prior.get("scoped_no_reported_final_settlements",[])
    if not history:
        return [], []
    receipts=[];files=[];seen=set()
    for old in history:
        day=date.fromisoformat(old["date"])
        if (day in seen or day.isoformat()>prior["through"]
                or day.isoformat() not in prior["decision_dates"]):
            raise ValueError("invalid previous settlement review day")
        seen.add(day)
        folder=data/"settlement-coverage-reviews"/str(day)
        def verified(ref):
            digest=ref["sha256"]
            if len(digest)!=64 or set(digest)-set("0123456789abcdef"):
                raise ValueError("illegal settlement review digest")
            path=folder/"objects"/digest
            if path.resolve(strict=True)!=path or sha256_file(path)!=digest:
                raise ValueError("settlement review member changed")
            return path
        index=folder/"index.json"
        if index.resolve(strict=True)!=index:
            raise ValueError("redirected settlement review")
        signature=json.loads(index.read_bytes())["review"]
        if old["review_sha256"]!=signature["sha256"]:
            raise ValueError("review differs from the published scope")
        original=json.loads(verified(signature).read_bytes())
        coverage=pl.read_parquet(verified(original["coverage"]))
        checked=reviewer(data,day,coverage)
        if not checked or checked[0]!=old:
            raise ValueError("previous scoped settlement observation differs")
        receipts.append(checked[0])
        files.extend(checked[1])
    return receipts, files


def settlement_watermark(dates,cutoff,end,releases,reviews):
    """Never let a later download cover an interior missing decision date."""
    if dates!=sorted(set(dates)):
        raise ValueError("ambiguous exchange sessions")
    intervals=[]
    for r in releases:
        if r.get("status")!="complete":
            continue
        stop=date.fromisoformat(r["requested_end_date"])
        start=date.fromisoformat(r.get("requested_start_date",r["requested_end_date"]))
        if start>stop or r.get("scope","all_listed_futures")!="all_listed_futures":
            raise ValueError("incorrect settlement release")
        intervals.append((start,stop))
    verified={date.fromisoformat(r["date"]) for r in reviews}
    through=cutoff
    for d in map(date.fromisoformat,dates):
        if not cutoff<d<=end:
            continue
        if d not in verified and not any(lo<=d<=hi for lo,hi in intervals):
            break
        through=d
    return through
