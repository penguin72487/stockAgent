"""Keep already-approved, dated read-only audit timers on an immutable tested verifier.

Never (re)schedule a timer or start a service. Preserve the exact original
command, arguments, time, refusal to overwrite and output boundary. Only
change the source mounts and their matching sha256sum preconditions.
"""
import argparse
from datetime import datetime
from pathlib import Path
import re
import shlex
import subprocess
from zoneinfo import ZoneInfo

from downloader.artifact_io import atomic_write_bytes
from stockagent.live.day_trade_maintenance import control_lease
from stockagent.live.score_attribution_store import digest_file, read_object, write_private_json
from stockagent.live.service_code_release import mount_bindings, verify_frozen_source

ROOT=Path(__file__).resolve().parents[1]
OPS=ROOT/"artifacts/operations"
ZONE=ZoneInfo("Asia/Taipei")
LABEL="78-stockagent-score-audit-code.conf"
EXTRA={"scripts/score_observer_http.py","scripts/explainability_offline_checks.py","scripts/verify_tw_research_explorer.py",
       "stockagent/live/score_attribution_evidence.py","stockagent/explainability.py","scripts/screen_explainability_features.py"}
UNIT=re.compile(r"stockagent-tw-score-proof-[0-9a-z-]+\.timer")
def ctl(*args):
    return subprocess.check_output(["systemctl",*args],text=True,timeout=30).strip()


def make_command(argv, output, old, new):
    if len(argv)!=3 or argv[:2]!=["/usr/bin/bash","-c"] or not set(old)<=set(new) or set(new)-set(old)-EXTRA:
        raise ValueError("unexpected executable or code scope")
    parts=argv[2].split(" && ")
    expected=["echo "+shlex.quote(h+"  "+n)+" | sha256sum --check --status" for n,h in old.items()]
    if (parts[0]!="test ! -e "+shlex.quote(str(output)) or len(parts)!=len(expected)+3 or
            sorted(parts[1:-2])!=sorted(expected) or parts[-2]!="source scripts/runtime_env.sh"):
        raise ValueError("original output guard or source checks changed")
    args=shlex.split(parts[-1])
    if args[:3]!=["run_fintech_python","-B","-m"] or args[3] not in {
            "scripts.audit_explainability_health","scripts.audit_tw_score_attribution_opening"} or str(output) not in args:
        raise ValueError("not an existing read-only audit")
    checks=["echo "+shlex.quote(h+"  "+n)+" | sha256sum --check --status" for n,h in sorted(new.items())]
    return " && ".join([parts[0],*checks,*parts[-2:]])


def pin(schedule,release,approval,out,apply):
    if not all(p.resolve(strict=True)==p and p.is_relative_to(OPS) for p in (release,approval,schedule)):
        raise ValueError("source and receipts must be local private canonical objects")
    if out.exists() or out.resolve()!=out or out.parent.parent!=OPS or out.parent.stat().st_mode & 0o077:
        raise ValueError("use a new private operations receipt")
    approved=read_object(approval,65536)
    if (approved.get("role")!="score_audit_observer" or approved.get("release")!=str(release)
            or approved.get("receipt_sha256")!=digest_file(release) or approved.get("test_exit")!=0
            or not approved.get("passed",0)>0):
        raise ValueError("missing frozen observer qualification")
    verify_frozen_source(release,ROOT)
    registered=read_object(schedule,65536)
    old=registered["source_digests"]
    approved_members=approved["members"]
    new={n:digest_file(release.parent/"source"/n) for n in approved_members}
    if new!=approved_members or not set(old)<=set(new) or set(new)-set(old)-EXTRA:
        raise ValueError("unexpected frozen members")
    binds=[f"BindReadOnlyPaths={a}:{b}" for a,b,ro in mount_bindings(release,ROOT,role="public") if ro]
    plans={}
    for item in registered["items"]:
        name=item["timer"]; output=Path(item["output"])
        if (not UNIT.fullmatch(name) or output.parent!=schedule.parent or
                datetime.fromisoformat(item["at"]).replace(tzinfo=ZONE)<=datetime.now(ZONE)):
            if UNIT.fullmatch(name) and output.parent==schedule.parent:continue
            raise ValueError("unregistered observer target")
        unit=name.removesuffix(".timer")+".service"
        raw=Path("/run/systemd/transient")/unit
        if ctl("show",unit,"-p","FragmentPath","--value")!=str(raw) or raw.resolve(strict=True)!=raw:
            raise ValueError("unexpected unit origin")
        read_only=ctl("show",unit,"-p","ReadOnlyPaths","--value")
        write=ctl("show",unit,"-p","ReadWritePaths","--value")
        if read_only!=str(ROOT) or write!=str(output.parent) or output.exists() or ctl("is-active",name)!="active":
            raise ValueError("observer scope, timer or output changed")
        entry,=[l.partition("=")[2] for l in raw.read_text().splitlines() if l.startswith("ExecStart=") and l!="ExecStart="]
        cmd=make_command(shlex.split(entry),output,old,new)
        escaped=cmd.replace("\\","\\\\").replace('"','\\"').replace("%","%%").replace("$","$$")
        body=("[Service]\n"+"\n".join(binds)+"\nExecStart=\nExecStart=/usr/bin/bash -c \""+escaped+"\"\n").encode()
        dest=Path("/run/systemd/system")/(unit+".d")/LABEL
        if dest.exists() or dest.parent.resolve()!=dest.parent:
            raise ValueError("existing observer overlay requires explicit reconciliation")
        plans[unit]=(name,dest,body,ctl("show",name,"-p","NextElapseUSecRealtime","--value"))
    if not plans:raise ValueError("no pending registered observers")
    done=[]
    if apply:
        with control_lease(owner="dated-readonly-score-audit",timeout_seconds=5,path=OPS/"score-audit-observer-deploy.lock"):
            try:
                for unit,(name,dest,body,nxt) in plans.items():
                    if dest.exists() or ctl("show",unit,"-p","ActiveState","--value")!="inactive":
                        raise ValueError("observer busy or changed")
                    dest.parent.mkdir(mode=0o755,exist_ok=True)
                    atomic_write_bytes(dest,body,mode=0o644,durable=True);done.append(dest)
                ctl("daemon-reload")
                for unit,(name,dest,body,nxt) in plans.items():
                    if (str(dest) not in ctl("show",unit,"-p","DropInPaths","--value").split()
                            or not all(line.partition("=")[2] in ctl("show",unit,"-p","BindReadOnlyPaths","--value") for line in binds)
                            or ctl("show",name,"-p","NextElapseUSecRealtime","--value")!=nxt
                            or new["scripts/audit_explainability_health.py"] not in ctl("show",unit,"-p","ExecStart","--value")):
                        raise ValueError("manager did not retain the verified observer and original time")
            except BaseException:
                for unit,(_,dest,body,_) in plans.items():
                    if dest in done and dest.read_bytes()==body: dest.unlink()
                ctl("daemon-reload");raise
    write_private_json(out,{"status":"pending_timers_pinned" if apply else "preflight_only","release":str(release),
        "observed_at":datetime.now(ZONE).isoformat(),"timers":{name:v[3] for name,v in plans.items()},
        "started_services":0,"trading_or_ledger_changes":False})


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for n in ("schedule","release","approval","output"):p.add_argument("--"+n,type=Path,required=True)
    p.add_argument("--apply",action="store_true")
    a=p.parse_args();pin(*(path.absolute() for path in (a.schedule,a.release,a.approval,a.output)),a.apply)
