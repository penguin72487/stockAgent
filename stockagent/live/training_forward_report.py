"""Publish dated portfolio research to the training site through the existing fold-record mirror."""
import csv
import hashlib
import io
import json
import math
import re
from statistics import StatisticsError, correlation, fmean

from stockagent.live.training_monitor import (
    _document, _mapping, _number, _read_file, _read_json, read_training_monitor_snapshot,
    snapshot_freshness, training_experiment_key,
)

PERIODS = (("2025", 243), ("2026", 177), ("prospective", 60))
METRICS = ("cumulative_return", "sharpe", "sortino", "max_drawdown", "tx_correlation")


def _period(root, period, count, request, reg, verified):
    path = root / "research" / period
    raw = _read_file(path / "results.json")
    result = _document(raw)
    if (result.get("request") != request or result.get("fit") != reg.get("fit") or result.get("fold") != 14
            or result.get("days") != count or result.get("period") != period
            or result.get("scope") != ("prospective" if period == "prospective" else "historical development")):
        return None
    if period == "prospective" and not verified:
        return None
    if period == "prospective":
        complete_ref={"path":str(path/"results.json"),"sha256":hashlib.sha256(raw).hexdigest()}
        for key in reg["case_order"]:
            proof=_read_json(root/key/"completion.json")
            if proof.get("request")!=request or proof.get("results")!=complete_ref or proof.get("scored_days")!=count:
                return None
    daily = _read_file(path / "decision-returns.csv", limit=512*1024)
    if not daily:
        return None
    daily_ref = result.get("daily")
    if daily_ref and daily_ref != {"path":str(path / "decision-returns.csv"),"sha256":hashlib.sha256(daily).hexdigest()}:
        return None
    rows = list(csv.DictReader(io.StringIO(daily.decode("utf-8"))))
    days = [row["date"] for row in rows]
    if (len(days)!=count or days!=sorted(set(days)) or any(not re.fullmatch(r"\d{4}-\d{2}-\d{2}",d) for d in days)
            or (days[0],days[-1]) != (result.get("first"),result.get("last"))):
        return None
    if period=="prospective" and days[0]<=reg["last_excluded_taipei_date"]:
        return None
    metrics = {**_mapping(result.get("benchmarks")), **_mapping(result.get("comparison"))}
    for case, record in result["cases"].items():
        if record.get("default") is False:
            metrics[case] = record["metrics"]
        else:
            metrics.pop(case, None)
    tx = [math.expm1(float(row["TX"])) for row in rows]
    if not all(math.isfinite(v) for v in tx):
        return None
    masks = {name:[i for i, x in enumerate(tx) if x*sign>0] for name, sign in (("up",1),("down",-1))}
    series = {}
    for name, source in metrics.items():
        if not isinstance(source,dict) or name not in rows[0] or any(row[name]=="" for row in rows):
            continue
        rates = {k:_number(source.get(k)) for k in METRICS}
        logs = [float(row[name]) for row in rows]
        if rates["cumulative_return"] is None or not all(math.isfinite(x) for x in logs):
            continue
        if not math.isclose(math.expm1(math.fsum(logs)),rates["cumulative_return"],rel_tol=1.e-6,abs_tol=1.e-7):
            raise ValueError("daily path does not match its registered account return")
        simple = [math.expm1(x) for x in logs]
        for direction, indices in masks.items():
            vals = [simple[i] for i in indices]
            try:
                rho = correlation([tx[i] for i in indices],vals) if len(vals)>=3 else None
            except StatisticsError:
                rho = None
            rates[f"tx_{direction}_correlation"] = rho
            rates[f"tx_{direction}_mean"] = fmean(vals) if vals else None
        series[name] = {"metrics":rates, "log_returns":logs}
    return {"dates":days, "up_days":len(masks["up"]), "down_days":len(masks["down"]), "series":series}


def study_periods(root, expected_request, registered):
    request = {"path":str(root/"request.json"),"sha256":expected_request}
    raw = _read_file(root/"request.json")
    if hashlib.sha256(raw).hexdigest()!=expected_request:
        return {}
    reg = _document(raw)
    periods = {}
    for period,count in PERIODS:
        try:
            view = _period(root,period,count,request,reg,registered)
        except (ValueError, KeyError, TypeError, OverflowError, csv.Error):
            # A partial publication in one period must not hide other verified windows.
            continue
        if view:
            periods[period]=view
    return periods


def case_record(repo, location, job, name, key, periods, known):
    case = key.split("/",1)[1]
    ident = job["report_run"]
    dest = repo/location
    root = dest.parents[1]
    labels = [case,"fourfold","TX","stock"]
    if case == "consensus_collateral":
        labels += ["path_collateral","year_consensus"]
    windows = {}
    files = {}
    for period, source in periods.items():
        allowed = {k:source["series"][k] for k in labels if k in source["series"]}
        if case not in allowed or "TX" not in allowed:
            continue
        windows[period] = {**source,"series":allowed}
        path=root/"research"/period
        files[period]={"metrics":str((path/"results.json").relative_to(repo)),
                       "daily":str((path/"decision-returns.csv").relative_to(repo))}
    for label, src in (("protocol",root/"research/protocol.json"),("report",root/"research/report.md")):
        if src.is_file():
            files[label]=str(src.relative_to(repo))
    fit_ref=_mapping(_read_json(root/"request.json").get("fit"))
    if fit_ref.get("path"):
        fit_file=(repo/fit_ref["path"]).resolve()
        if fit_file.is_relative_to((repo/"artifacts/markets").resolve()):
            fit_body=_read_file(fit_file)
            if fit_body and hashlib.sha256(fit_body).hexdigest()==fit_ref.get("sha256"):
                files["fit"]=str(fit_file.relative_to(repo))
                clocks=_mapping(_document(fit_body).get("clocks"))
                for clock in ("0845","0900"):
                    trained=_mapping(clocks.get(clock))
                    is_neural = case in {"funded_path_net", "two_regime_mgda", "separate_direction"}
                    ref=_mapping(_mapping(trained.get("neural")).get("weights") if is_neural else trained.get("weights"))
                    if ref.get("path"):
                        weights=(repo/ref["path"]).resolve()
                        if weights.is_relative_to(fit_file.parent):
                            blob=_read_file(weights,limit=512*1024)
                            if blob and hashlib.sha256(blob).hexdigest()==ref.get("sha256"):
                                files[clock]=str(weights.relative_to(repo))
    payload={"case":case,"windows":windows,"files":files}
    # Keep the formal prospective clock independent of the historical record.
    # The existing delta transport only sends arrays when the publication changed.
    revision=hashlib.sha256(json.dumps([ident,payload],sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()
    fold={"fold":14,"revision":revision,"reusable":True,"summary":{"fold":14,"state":"pending","scopes":{}}}
    if known.get("14")!=revision:
        fold["record"]={"revision":revision,"forward":payload}
    return {"name":name,"clock":"08:45＋09:00","location":str(location),"forward_run":ident,
            "started_at":job["registration_time"],"reports":[],"folds":[fold]}


def read_case(index, root, run, fold, include_locations):
    matches=[(key,entry) for key,entry in _mapping(index.get("runs")).items() if entry.get("forward_run")==run]
    if not matches:
        return None
    if len(matches)!=1 or fold not in (None,14):
        raise ValueError("unknown forward experiment or fold")
    key, entry=matches[0]
    if (not re.fullmatch(r"dual-[a-z][a-z0-9_]{0,63}",key) or training_experiment_key(entry["location"],entry["started_at"])!=run):
        return None
    snap=read_training_monitor_snapshot(root.with_suffix(".json"))
    entries=_mapping(snap.get("view")).get("queue",[])
    job=next((j for j in entries if j.get("case_key")==key.replace("-","/",1)
              and _mapping(j.get("forward_validation")).get("report_run")==run),None)
    if not job:
        return None
    saved=_read_json(root/f"{key}.14.json",limit=4*1024**2)
    folds=entry.get("folds",[])
    content=_mapping(saved.get("forward")) if (len(folds)==1 and saved.get("revision")==folds[0].get("revision")) else {}
    info={field:job.get(field) for field in ("name","clock","state","position","case_key","forward_validation")}
    info.update(kind="forward",periods=_mapping(content.get("windows")),locations=content.get("files") if include_locations else None)
    return {"contract":"stockagent_training_experiment_v1","run":run,"revision":saved.get("revision") if content else None,
            **snapshot_freshness(index),"view":info}
