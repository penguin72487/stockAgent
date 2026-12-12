"""Process-cold HTTP comparison of the private, read-only public-position reader.

Run from inside the selected release namespace. Workers and contenders share
two dedicated-to-the-probe affinity choices (not reserved from the host).
Never drop host caches or generate traffic against the public/trading services.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import functools
import hashlib
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
from statistics import median


def qualify(directory: Path, *, base: Path, candidate: Path, source: str, day: str) -> dict:
    """Fail closed on a different workload, incomplete timings, stale data, or unequal economics."""
    routes = ["live-snapshot", "status", "published-signals", "live-events", "live-snapshot"]
    runs = {"A": [], "B": []}
    cpus = None
    for side, release in (("A", base), ("B", candidate)):
        for i in (1, 2, 3):
            r = json.loads((directory / f"{side}{i}.json").read_bytes())
            samples = r["samples"]
            if (r.get("contract") != "cold_live_positions_http_v1" or r.get("release") != str(release)
                    or r["source_revision"] != source or r["source_after"] != source or not source
                    or r["process_cold"] is not True or r["host_cache_dropped"] is not False
                    or len(set(r["cpus"])) != 2 or r["contenders"] != 2 or r["deadline_ms"] != 30_000
                    or r["routes"] != routes or [s.get("route") for s in samples] != routes
                    or any(s.get("status") != 200 or s.get("retained") or not 0 < s["body_ms"] < 95_000 for s in samples)
                    or side == "B" and any(s["body_ms"] >= 30_000 for s in samples)):
                raise ValueError("invalid or failed live-position cold trial: " + side + str(i))
            if cpus is None:
                cpus = r["cpus"]
            if cpus != r["cpus"]:
                raise ValueError("incomparable CPU assignment")
            live = [s for s in samples if s["route"] == "live-snapshot"]
            if any(s.get("modes") != 8 or s.get("session") != day or s.get("rows", 0) <= 0
                   or len(s.get("economic_sha", "")) != 64 for s in live):
                raise ValueError("unproven eight-mode live response")
            runs[side].append(max(s["body_ms"] for s in live))
    oracles = [json.loads((directory / f"oracle-{s}.json").read_bytes()) for s in ("A", "B")]
    if ([p.pop("release", None) for p in oracles] != [str(base), str(candidate)] or oracles[0] != oracles[1]
            or oracles[0].get("contract") != "fixed_durable_ack_full_response_v1"
            or oracles[0].get("source") != source or oracles[0].get("modes") != 8
            or oracles[0].get("rows", 0) <= 0 or oracles[0].get("simulation_only") is not True
            or oracles[0].get("production_order_possible") is not False
            or len(oracles[0].get("response_sha256", "")) != 64):
        raise ValueError("complete public responses did not match at one verified commit")
    if any(new >= old for old, new in zip(runs["A"], runs["B"], strict=True)):
        raise ValueError("not faster in every paired cold trial: " + str(runs))
    return {"contract": "same_load_live_inventory_acceptance_v1", "paired_max_ms": runs,
            "median_ms": {s: median(a) for s, a in runs.items()}, "oracle": oracles[0],
            "deadline_ms": 30_000, "host_cache_dropped": False, "cpus":cpus}


def accounting_oracle(capture, *, write_capture=False):
    """Compare full outputs at one real durable ACK. Never use this replay for timing."""
    from downloader.artifact_io import atomic_write_json
    import stockagent.live.tw_day_trade_live_snapshot as live
    from stockagent.live.public_daily_quotes import OfficialDailyQuoteSource
    root = Path.cwd()
    state = root / "artifacts/live/tw_day_trade_simulation"
    source = OfficialDailyQuoteSource(root / "data_tw_public")
    if write_capture:
        if capture.exists():
            raise FileExistsError("never overwrite a previous ACK fixture")
        ack, files = live._capture_live_projection(state)
        atomic_write_json(capture, [ack, files], durable=True)
    data = capture.read_bytes()
    ack, files = json.loads(data)
    source_version = source.revision()
    original = live._capture_live_projection
    try:
        live._capture_live_projection = lambda _: (ack, files)
        result = live.build_live_paper_snapshot(state_dir=state, quote_source=source)
    finally:
        live._capture_live_projection = original
    if source_version != source.revision():
        raise ValueError("quote generation advanced during fixed-ACK comparison")
    payload = json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return {"contract": "fixed_durable_ack_full_response_v1", "release": os.environ.get("STOCKAGENT_SERVICE_CODE_RELEASE"),
            "capture_sha256": hashlib.sha256(data).hexdigest(), "source": source_version,
            "response_sha256": hashlib.sha256(payload).hexdigest(), "state": result["state_revision"],
            "content": result["content_revision"], "rows": len(result["rows"]), "modes": len(result["modes"]),
            "official": len(result["session_close_references"]), "zero": len(result["session_no_trade_symbols"]),
            "simulation_only": result["simulation_only"], "production_order_possible": result["production_order_possible"]}


def compare_releases(base, candidate, *, out, cpus, day):
    from datetime import date
    from downloader.artifact_io import atomic_write_json
    from stockagent.live.public_daily_quotes import OfficialDailyQuoteSource
    from stockagent.live.service_code_release import run_in_namespace
    root = Path.cwd()
    parent = root / "artifacts/operations"
    out = out.absolute()
    if (not out.is_relative_to(parent) or out.resolve() != out or out.exists()
            or date.fromisoformat(day).isoformat() != day or base == candidate):
        raise ValueError("need two releases, an exact session and a fresh private operations directory")
    out.mkdir(mode=0o700)
    worker = out / "reader-probe.py"
    shutil.copyfile(__file__, worker)
    releases = {"A": base, "B": candidate}
    def isolated(side, args, name):
        p = run_in_namespace(releases[side], root, ["-B", str(worker), *args],
                             timeout=160, mount_role="public")
        if p.returncode:
            atomic_write_json(out / (name + "-failed.json"), {"exit":p.returncode,
                              "stderr":p.stderr[-1800:]}, durable=True)
            raise RuntimeError("isolated read failed; samples retained: " + name)
    for trial in ("A1", "B1", "B2", "A2", "A3", "B3"):
        isolated(trial[0], ["--cpus", cpus, "--contenders","2","--output", str(out/(trial+".json"))], trial)
    for side in ("A", "B"):
        isolated(side, ["--compare-ack", str(out/"durable-ack-fixture.json"),
                        "--output", str(out/("oracle-"+side+".json"))] + (["--capture"] if side=="A" else []), "oracle-"+side)
    check = qualify(out, base=base, candidate=candidate,
                    source=OfficialDailyQuoteSource(root/"data_tw_public").revision(), day=day)
    atomic_write_json(out/"comparison.json", check, durable=True)
    print(json.dumps({"directory":str(out),"paired_max_ms":check["paired_max_ms"],"median_ms":check["median_ms"]}))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--cpus")
    parser.add_argument("--contenders",type=int,choices=(0,1,2),default=2)
    parser.add_argument("--compare-ack",type=Path,help="Correctness only; feed the identical captured commit into each reader")
    parser.add_argument("--capture",action="store_true",help="Capture an original verified accounting commit for --compare-ack")
    parser.add_argument("--baseline-release", type=Path)
    parser.add_argument("--candidate-release", type=Path)
    parser.add_argument("--session", help="Taipei display date in the measured sessions")
    args=parser.parse_args(); root=Path.cwd()
    sys.path.insert(0,str(root))
    if args.baseline_release or args.candidate_release or args.session:
        if not (args.baseline_release and args.candidate_release and args.cpus and args.session) or args.compare_ack or args.capture:
            parser.error("comparison needs both receipts, --cpus, --session and --output (a fresh directory)")
        compare_releases(args.baseline_release.absolute(), args.candidate_release.absolute(),
                         out=args.output, cpus=args.cpus, day=args.session)
        return
    if args.compare_ack:
        from downloader.artifact_io import atomic_write_json
        proof = accounting_oracle(args.compare_ack, write_capture=args.capture)
        atomic_write_json(args.output, proof, durable=True)
        return
    if args.capture or not args.cpus:
        parser.error("use --cpus for timing, or --compare-ack for the independent financial oracle")
    cpus={int(i) for i in args.cpus.split(",")}
    if len(cpus)!=2 or not cpus<=os.sched_getaffinity(0): raise ValueError("two available probe CPUs required")
    os.sched_setaffinity(0,cpus)
    from downloader.artifact_io import atomic_write_json
    import scripts.serve_public_dashboards as gateway
    import stockagent.live.tw_day_trade_live_snapshot as snap
    import stockagent.live.carried_valuation_view as carry
    from stockagent.live.public_daily_quotes import OfficialDailyQuoteSource
    from stockagent.data import partitioned_parquet as pqsrc
    pressure=lambda:{name:Path("/proc/pressure",name).read_text().splitlines()[0] for name in ("cpu","io","memory")}
    stages=defaultdict(list); thread=threading.local(); lock=threading.Lock()
    def trace(owner,name,label):
        original=getattr(owner,name)
        @functools.wraps(original)
        def measured(*a,**kw):
            clock=time.perf_counter();cpu=time.thread_time();previous=getattr(thread,"kind","other")
            if label=="snapshot": thread.kind="snapshot"
            try:return original(*a,**kw)
            finally:
                item=[round((time.perf_counter()-clock)*1000,3),round((time.thread_time()-cpu)*1000,3)]
                with lock:stages[thread.kind if hasattr(thread,"kind") else "other",label].append(item)
                thread.kind=previous
        setattr(owner,name,measured)
    for owner,name,label in ((gateway,"build_live_paper_snapshot","snapshot"),(snap,"_capture_live_projection","account_ack"),
        (snap,"sanitize_tw_positions","public_projection"),(carry,"closed_mode_summaries","closing_valuation"),
        (OfficialDailyQuoteSource,"_load_sessions","daily_quotes"),(pqsrc.ParquetSource,"__init__","source_open"),
        (gateway.PublicDashboardServer,"_tw_live_view","live_route"),(gateway,"_prepared","encode_gzip")):
        trace(owner,name,label)
    names=("live-snapshot","status","published-signals","live-events","live-snapshot")
    barrier=threading.Barrier(len(names)); contenders=[]; before=pressure(); load=os.getloadavg()
    source=OfficialDailyQuoteSource(root/'data_tw_public').revision()
    system=root/"services"
    def fetch(path):
        c=HTTPConnection("127.0.0.1",server.server_port,timeout=95)
        try:
            barrier.wait(timeout=15); start=time.perf_counter()
            c.request("GET","/tw-day-trade/api/"+path,headers={"Accept-Encoding":"identity"})
            res=c.getresponse(); headers=time.perf_counter(); body=res.read(); end=time.perf_counter()
            item={"route":path,"status":res.status,"headers_ms":round((headers-start)*1000,3),
                  "body_ms":round((end-start)*1000,3),"bytes":len(body),"retained":res.getheader("X-StockAgent-Paper-View")}
            if path=="live-snapshot" and res.status==200:
                p=json.loads(body)
                fields=("modes","rows","display_session_date","close_reference_session","session_no_trade_symbols",
                        "session_close_references","simulation_only","production_order_possible","scope","engine_generation")
                item.update(session=p["display_session_date"],rows=len(p["rows"]),modes=len(p["modes"]),
                    official=len(p["session_close_references"]),state_revision=p["state_revision"],content_revision=p["content_revision"],
                    economic_sha=hashlib.sha256(json.dumps({k:p[k] for k in fields},sort_keys=True,allow_nan=False,
                                                           separators=(",",":")).encode()).hexdigest())
            return item
        except (OSError,ValueError,TimeoutError) as error:
            return {"route":path,"error":type(error).__name__,"body_ms":round((time.perf_counter()-start)*1000,3)}
        finally:c.close()
    with gateway.PublicDashboardServer(("127.0.0.1",0),public_static_root=system/'public_dashboards',
          taifex_static_root=system/'taifex_dashboard',tw_static_root=system/'tw_day_trade_dashboard',
          shioaji_static_root=system/'shioaji_api_dashboard',openbb_static_root=system/'openbb_archive_dashboard',
          data_monitor_static_root=system/'data_monitor_dashboard',traffic_static_root=system/'traffic_dashboard',
          repo_root=root,taifex_upstream='http://127.0.0.1:8765',tw_upstream='http://127.0.0.1:8766',
          traffic_history_root=args.output.parent/("traffic-"+args.output.stem)) as server:
        serving=threading.Thread(target=server.serve_forever,daemon=True);serving.start()
        try:
            for _ in range(args.contenders):
                worker=subprocess.Popen([sys.executable,"-Ic","import hashlib,time; b=bytes(65536); end=time.monotonic()+100; print('ready',flush=True)\nwhile time.monotonic()<end: hashlib.sha256(b).digest()"],
                    stdout=subprocess.PIPE,text=True)
                contenders.append(worker)
                if worker.stdout.readline().strip()!="ready":raise RuntimeError("contention worker failed")
            with ThreadPoolExecutor(len(names)) as pool: samples=list(pool.map(fetch,names))
        finally:
            for worker in contenders:
                worker.terminate();worker.wait(timeout=5);worker.stdout.close()
            server.shutdown();serving.join(3)
    summary={group+"/"+name:{"calls":len(values),"wall_sum_ms":round(sum(v[0] for v in values),3),
                "wall_max_ms":max(v[0] for v in values),"thread_cpu_ms":round(sum(v[1] for v in values),3)}
             for (group,name),values in stages.items()}
    receipt={"contract":"cold_live_positions_http_v1","release":os.environ.get("STOCKAGENT_SERVICE_CODE_RELEASE"),
             "cpus":sorted(cpus),"contenders":args.contenders,"routes":names,"process_cold":True,"host_cache_dropped":False,
             "source_revision":source,"source_after":OfficialDailyQuoteSource(root/'data_tw_public').revision(),
             "deadline_ms":30000,"load_before":load,"pressure_before":before,"pressure_after":pressure(),
             "samples":samples,"stages":summary}
    atomic_write_json(args.output,receipt,durable=True)
    print([(s["route"],s.get("status"),s["body_ms"]) for s in samples])


if __name__=="__main__":
    main()
