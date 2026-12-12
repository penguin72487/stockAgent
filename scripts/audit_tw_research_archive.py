"""Owner-only, read-only acceptance of every registered research source.

Audit the catalog denominator, native membership, representative real values,
and an exact observed date on each checked logical table. Report *unknown*
explicitly. Bounded member sampling is not a full raw-data integrity sweep.
The receipt deliberately stores no raw observations, paths or credentials.
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import socket
from time import monotonic
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import ProxyHandler, build_opener

from downloader.artifact_io import atomic_write_bytes


AXIS_KEYS = {"date", "time", "timestamp", "datetime", "mdate", "period",
             "trade_date", "trading_date", "source_index", "stock_id", "symbol",
             "ticker", "coid", "證券代號", "公司代號", "日期", "資料日期"}


class ArchiveReader:
    def __init__(self, base: str, timeout: float):
        u = urlsplit(base)
        if (u.scheme != "http" or u.hostname not in {"127.0.0.1", "::1", "localhost"}
                or not u.port or u.path or u.query or u.fragment or u.username or u.password):
            raise ValueError("use an explicit dedicated local owner HTTP origin")
        self.base, self.timeout = base, timeout

    def __call__(self, **query):
        kind = query["kind"]
        try:
            with build_opener(ProxyHandler({})).open(self.base + "/tw-day-trade/api/research-library?"
                    + urlencode({k: v for k, v in query.items() if v is not None}), timeout=self.timeout) as r:
                raw = r.read(12 * 1024**2 + 1)
            if len(raw) > 12 * 1024**2:
                return {"status": "response_above_audit_bound"}
            data = json.loads(raw)
            if data.get("read_only") is not True or data.get("contract") != "tw_research_archive_v1" or data.get("kind") != kind:
                return {"status": "unexpected_contract"}
            if "dataset" in query and data.get("dataset") != query["dataset"]:
                return {"status": "wrong_source"}
            return data
        except HTTPError as e:
            return {"status": "http_" + str(e.code)}
        except (TimeoutError, socket.timeout):
            return {"status": "audit_deadline"}
        except (OSError, ValueError, AttributeError) as e:
            return {"status": "transport_" + type(e).__name__}


def row_day(row):
    return row.get("date") or row.get("period_start")


def has_value(row):
    value = row.get("value")
    return row.get("state") == "observed" and value is not None and not (
        isinstance(value, str) and not value.strip()
    )


def unresolved(entry):
    return entry.get("status") != "value_and_date_verified"


def page_walk(read, query, *, maximum, wanted_row=None):
    position = 0
    rows, matching, observed = [], 0, 0
    end_status = None
    for page in range(1, maximum + 1):
        data = read(**query, position=position)
        end_status = data["status"]
        if end_status not in {"observed", "not_observed", "search_continues"}:
            break
        if data.get("version") != query["version"] or data.get("members_revision") != query["members_revision"]:
            end_status = "fence_mismatch"
            break
        if data.get("position") != position or data.get("field") != query["field"]:
            end_status = "wrong_page"
            break
        for row in data.get("rows", []):
            if has_value(row):
                rows.append(row)
                observed += 1
                if wanted_row is not None and row == wanted_row:
                    matching += 1
        if (wanted_row is None and any(row_day(r) for r in rows)) or matching:
            break
        next_pos = data.get("next_position")
        if next_pos is None:
            break
        if type(next_pos) is not int or next_pos <= position:
            end_status = "non_advancing_cursor"
            break
        position = next_pos
    return rows, {"status": end_status, "pages": page, "observations": observed, "same_row_verified": matching == 1}


def inspect_member(read, dataset, member, rev, pages):
    q = dict(dataset=dataset, member=member["index"], members_revision=rev)
    schema = read(kind="columns", **q)
    summary = {"member_handle": member["index"], "status": schema["status"]}
    if schema["status"] != "observed":
        return summary
    if (schema.get("member") != q["member"] or schema.get("members_revision") != rev
            or not isinstance(schema.get("version"), str)):
        return {**summary, "status": "fence_mismatch"}
    candidates = [c for c in schema.get("columns", []) if c.get("can_read")]
    candidates.sort(key=lambda c: (
        c["key"].casefold() in AXIS_KEYS or c["key"].casefold() == str(schema.get("date_field")).casefold(),
        c.get("kind") != "number"))
    summary.update(version=schema["version"], source_rows=schema["source_rows"],
                   schema_columns=schema.get("total"), time_field=schema.get("date_field"),
                   metadata_span=schema.get("available_dates"), fields=[])
    if not candidates:
        summary["status"] = "no_admitted_field_in_schema_page" if schema.get("next_offset") else "no_admitted_field"
        return summary
    for c in candidates[:5]:
        query = dict(q, kind="records", version=schema["version"], field=c["key"])
        rows, receipt = page_walk(read, query, maximum=pages)
        metadata=schema.get("available_dates")
        f = {"name": c["key"], "type": c["kind"], "records": receipt}
        if not rows and isinstance(metadata,list) and len(metadata)==2 and metadata[0]!=metadata[1]:
            # The earliest wide-panel tiles can be genuinely all NULL. The
            # footer's latest native day is a distinct endpoint, not an imputation.
            bound=metadata[1]
            rows,f["latest_metadata_endpoint"]=page_walk(read,dict(query,start=bound,end=bound),maximum=pages)
        point = next((r for r in rows if row_day(r)), rows[0] if rows else None)
        summary["fields"].append(f)
        if point is None:
            continue
        f["observation_sha256"] = sha256(json.dumps(point, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        if day := row_day(point):
            f["selected_day"] = day
            _, f["selected"] = page_walk(read, dict(query,start=day,end=day), maximum=pages, wanted_row=point)
            if f["selected"]["same_row_verified"]:
                summary["status"] = "value_and_date_verified"
                break
        else:
            summary["status"] = "value_undated" if not schema.get("date_field") else "value_date_unresolved"
            if not schema.get("date_field"):
                break
    if summary["status"] not in {"value_and_date_verified","value_undated","value_date_unresolved"}:
        summary["status"] = (
            "value_date_unresolved" if any("observation_sha256" in f for f in summary["fields"])
            else "no_value_in_audited_pages")
    return summary


def inspect_source(read, item, sample, max_pages):
    dataset = item["id"]
    receipt = {"dataset":dataset,"family":item["family"],"members":[]}
    t = monotonic()
    try:
        listing = read(kind="members", dataset=dataset, offset=0)
        receipt["status"] = listing["status"]
        if listing["status"] != "observed":
            return receipt
        n, rev = listing.get("member_count"), listing.get("members_revision")
        if not isinstance(n,int) or n < 0 or not rev:
            receipt["status"] = "invalid_membership"
            return receipt
        receipt.update(registered_members=n,membership_revision=rev)
        if n == 0:
            receipt["status"] = "no_member"
            return receipt
        head = listing.get("members", [])
        # Sample actual membership ordering, not guessed chronological order.
        # A provider's ordering is native; temporal boundaries come from anchors.
        at = [0] if sample == 1 else sorted({0, n - 1, *([n // 2] if sample == 3 else [])})
        chosen = []
        if head:
            chosen.append(head[0])
        for offset in at[1:]:
            if offset < len(head):
                chosen.append(head[offset])
                continue
            tail = read(kind="members",dataset=dataset,offset=offset,members_revision=rev)
            if tail.get("members_revision") == rev and tail.get("members"):
                chosen.append(tail["members"][0])
            else:
                receipt["members"].append({"membership_offset":offset,"status":tail["status"]})
        for m in chosen:
            receipt["members"].append(inspect_member(read,dataset,m,rev,max_pages))
        if n > 1 and not any(m["status"].startswith("value_") for m in receipt["members"]):
            sampled = {m["index"] for m in chosen}
            for spare in [m for m in head if m["index"] not in sampled][:2]:
                row = inspect_member(read,dataset,spare,rev,max_pages)
                receipt["members"].append(row)
                if row["status"].startswith("value_"):
                    break
        counts = Counter(m["status"] for m in receipt["members"])
        receipt["status"] = next((s for s in ("value_and_date_verified", "value_undated","value_date_unresolved")
                                  if counts[s]), "no_verified_value")
        receipt["member_outcomes"] = dict(counts)
        return receipt
    except (ValueError, TypeError, KeyError, IndexError) as exc:
        receipt["status"] = "invalid_evidence_" + type(exc).__name__
        return receipt
    finally:
        receipt["elapsed_ms"] = round(1000 * (monotonic() - t), 2)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--base",default="http://127.0.0.1:8771")
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--workers",type=int,choices=range(1,5),default=2)
    p.add_argument("--member-sample",type=int,choices=(1,2,3),default=2)
    p.add_argument("--pages",type=int,choices=range(1,17),default=3)
    p.add_argument("--timeout",type=float,default=12.)
    p.add_argument("--only-from",type=Path,help="rerun the original 511 IDs or unresolved subset")
    p.add_argument("--unresolved-only",action="store_true")
    p.add_argument("--resume-unvisited",action="store_true")
    args=p.parse_args()
    if (args.output.exists() or not 2 <= args.timeout <= 120
            or (args.unresolved_only or args.resume_unvisited) and not args.only_from
            or args.unresolved_only and args.resume_unvisited):
        p.error("use a new output; timeout 2–120s; subset requires original receipt")
    read=ArchiveReader(args.base,args.timeout)
    started=datetime.now(timezone.utc).isoformat()
    catalog=read(kind="datasets")
    if catalog["status"]!="observed":
        raise RuntimeError("owner catalog not admitted: "+catalog["status"])
    all_items={v["id"]:v for v in catalog["datasets"]}
    if len(all_items)!=len(catalog["datasets"]):
        raise ValueError("duplicate catalog identities")
    before=json.loads(args.only_from.read_text()) if args.only_from else None
    denominator=(before["denominator"] if before else sorted(all_items))
    results={x["dataset"]:x for x in before["sources"]} if before and (args.unresolved_only or args.resume_unvisited) else {}
    selected=[i for i in denominator if i not in results or args.unresolved_only and unresolved(results[i])]
    completed_now=set()
    missing=set(selected)-set(all_items)
    for i in missing:
        results[i]={"dataset":i,"status":"no_longer_registered","members":[]}
        completed_now.add(i)
    def store(complete):
        outcomes=[results[k] for k in denominator if k in results]
        receipt={"contract":"tw_research_archive_census_v1","started_at_utc":started,
            "checkpoint_at_utc":datetime.now(timezone.utc).isoformat(),"all_sources_visited":complete,
            "scope":"exact catalog identities; bounded logical-member and field evidence, not all partitions or dates",
            "denominator":denominator,"catalog_now":len(all_items),"new_outside_denominator":sorted(set(all_items)-set(denominator)),
            "rechecked_this_run":[k for k in denominator if k in completed_now],
            "recheck_outcomes":dict(Counter(results[k]["status"] for k in completed_now)),
            "outcomes":dict(Counter(r["status"] for r in outcomes)),"sources":outcomes}
        atomic_write_bytes(args.output,json.dumps(receipt,ensure_ascii=False,indent=2).encode(),mode=0o600,durable=complete)
    store(False)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        def inspect(i):
            return inspect_source(read,all_items[i],args.member_sample,args.pages)
        jobs=[pool.submit(inspect,i) for i in selected if i not in missing]
        for pos,finished in enumerate(as_completed(jobs),1):
            r=finished.result()
            results[r["dataset"]]=r
            completed_now.add(r["dataset"])
            if pos%16==0:
                store(False)
                print(json.dumps({"audited":len(results),"total":len(denominator)}),flush=True)
    store(len(results)==len(denominator) and completed_now==set(selected))
    print(dict(Counter(r["status"] for r in results.values())),flush=True)


if __name__=="__main__":
    main()
