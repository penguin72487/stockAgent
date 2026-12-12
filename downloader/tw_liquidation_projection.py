"""Publish only traceable event facts, never the legal text or account identifiers."""
from __future__ import annotations

from datetime import date, datetime
import json
import math

from downloader.artifact_io import atomic_write_json
from downloader.tw_liquidation_sources import checked_id, link
from downloader.tw_liquidation_index import INDEX_CONTRACT


def with_verified_additions(store, reviewed):
    """A new fully documented FOI episode can publish without an operator.

    Appeals and ambiguous matches are intentionally not new cases. Never infer
    that two people are the same from date/strike/price. Known event IDs survive
    an independently parseable single-document price correction.
    """
    proposals={}
    for r in store.db.execute("""select d.key,d.title,d.decision,d.sha,d.observed,s.value
                    from suggestions s join docs d using(key) where d.retired=0 and d.relevant=1"""):
        v=json.loads(r["value"])
        if v.get("grammar")=="foi_uncontested_week_option_v1":proposals[r["key"]]=(r,v)
    by_doc={d["id"]:e for e in reviewed for d in e["documents"]}
    dates={e["date"] for e in reviewed}
    pending_days={}
    for id,(_,v) in proposals.items():
        if id not in by_doc:pending_days[v["date"]]=pending_days.get(v["date"],0)+1
    revised={}
    added=[]
    for id,(r,v) in proposals.items():
        original=by_doc.get(id)
        if original:
            ds,gs=original["documents"],original["products"]
            if (len(ds)!=1 or ds[0]["sha256"]==r["sha"] or original["date"]!=v["date"]
                or len(gs)!=1 or gs[0]["product"]!=v["product"] or len(gs[0]["parts"])!=1):continue
            p=gs[0]["parts"][0]
            if (p["position"],p["strike"],p["quantity"])!=(v["position"],v["strike"],v["quantity"]):continue
        elif v["date"] in dates or pending_days[v["date"]]!=1:
            continue  # Ambiguous relationship. No automatic extra count.
        part=dict(position=v["position"],quantity=v["quantity"],strike=v["strike"],contract=v["series"]+"（原載代碼）",
                  fills=[{"price":v["price"],"quantity":v["quantity"]}])
        e=dict(key=original["key"] if original else "event-"+id.replace(":","-"),date=v["date"],
               time_note=v["clock"]+" 執行代沖銷",execution_start=v["clock"],
               evidence="依評議書雙方不爭執事項的進場方向、代沖銷時間、契約、口數與實際成交價交叉核對。",
               products=[{"product":v["product"],"position":v["position"],"parts":[part]}],
               documents=[{"id":id,"sha256":r["sha"],"label":"金融消費評議中心 "+r["title"],
                           "decision_date":r["decision"],"observed_at":r["observed"]}])
        if original:revised[e["key"]]=e
        else:added.append(e)
    return [revised.get(e["key"],e) for e in reviewed]+added


def write_if_changed(path, value):
    try:
        if json.loads(path.read_bytes()) == value:
            return False
    except (FileNotFoundError, ValueError):
        pass
    atomic_write_json(path, value, compact=True)
    return True


def build_snapshot(store, rules):
    if rules.get("schema") != 1:
        raise ValueError("unsupported event review schema")
    rows, seen, accepted, held = [], set(), set(), set()
    for e in with_verified_additions(store,rules["events"]):
        key = e["key"]
        day = date.fromisoformat(e["date"])
        if key in seen or not e["documents"] or not e["products"]:
            raise ValueError("duplicate or empty event")
        seen.add(key)
        evidence = []
        for d in e["documents"]:
            source, identity = d["id"].split(":", 1)
            if source not in {"foi", "judicial"}:
                raise ValueError("unknown source")
            checked_id(source, identity)
            r = store.db.execute("select sha,retired,decision from docs where key=?", (d["id"],)).fetchone()
            t = datetime.fromisoformat(d["observed_at"])
            if not t.tzinfo or date.fromisoformat(d["decision_date"]) < day:
                raise ValueError("invalid event evidence clocks")
            if not r or r["retired"] or not r["sha"] or r["sha"] != d["sha256"] or r["decision"] != d["decision_date"]:
                held.add(key)
                break
            evidence.append({k: d[k] for k in ("label", "decision_date", "observed_at")} |
                            {"url": link(source, identity)})
        if key in held:
            continue  # A conflicting version or removal needs review, never resurrect stale facts.
        accepted.update(d["id"] for d in e["documents"])
        if len({g["product"] for g in e["products"]}) != len(e["products"]):
            raise ValueError("duplicate product group in event")
        for group in e["products"]:
            parts = group["parts"]
            if not parts or any(type(p["quantity"]) is not int or p["quantity"] <= 0 for p in parts):
                raise ValueError("invalid evidenced quantity")
            fills = [f for p in parts for f in p.get("fills", [])]
            for p in parts:
                for f in p.get("fills", []):
                    if (type(f["price"]) not in (int,float) or not math.isfinite(f["price"]) or f["price"] <= 0
                        or f["quantity"] is not None and (type(f["quantity"]) is not int or f["quantity"] <= 0)):
                        raise ValueError("invalid documented price or quantity")
                if sum(f["quantity"] or 0 for f in p.get("fills", [])) > p["quantity"]:
                    raise ValueError("more priced contracts than observed")
            q = sum(p["quantity"] for p in parts)
            unique = {f["price"] for f in fills}
            price = next(iter(unique)) if (len(unique) == 1 and all(f["quantity"] is not None for f in fills)
                                          and sum(f["quantity"] for f in fills) == q) else None
            rows.append({"case_key": key, "date": e["date"], "product": group["product"],
                         "quantity": q, "position": group["position"], "parts": parts, "fill_price": price,
                         "price_detail": "；".join(
                              (f"履約 {f['strike']:,}：" if f.get("strike") else "") +
                              f"{f['price']:,} 點" + (f" × {f['quantity']} 口" if f["quantity"] else "（口數未列）")
                              for f in fills) or None,
                         "time_note": e["time_note"], "execution_start": e.get("execution_start"),
                         "evidence": e["evidence"], "sources": evidence,
                         **{k:evidence[0][k] for k in ("label","url","decision_date")},
                         "observed_at":max(d["observed_at"] for d in evidence)})
    candidates = {r[0] for r in store.db.execute("select key from docs where relevant=1 and retired=0")}
    return {"schema": INDEX_CONTRACT, "rows": sorted(rows,key=lambda r:(r["date"],r["case_key"],r["product"])),
            "counts":{"events":len(seen-held),"product_rows":len(rows),"witnesses":len(accepted),
                      "unadmitted_documents":len(candidates-accepted),"held_event_versions":len(held)}}
