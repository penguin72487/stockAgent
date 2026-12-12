"""Capture one ACK, publish the compact private carrier, restore from D and boot in isolation.

This command has no ledger promotion or broker capability. Run in a private
systemd temporary namespace. Only small evidence survives locally; the fixed
backup survives on D. No source, old backup, or other task's scratch is removed.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack, closing, contextmanager, nullcontext
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from zoneinfo import ZoneInfo

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from downloader.artifact_io import atomic_write_bytes, atomic_write_json
from scripts import audit_tw_day_trade_fixed_restore as fixed
from scripts.audit_tw_day_trade_restart import audit
from scripts.run_bounded_storage_maintenance import TradingPriorityGuard
from stockagent.data_sync import packed_snapshots as packed, paper_candidate_stream as physical
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.dataset_migration import private_history_root, _publication_write_admission
from stockagent.data_sync.dataset_version_layout import version_policy
from stockagent.live import paper_recovery

D=Path("/srv/stockagent-packed")
CONTRACT=physical.FIXED_CARRIER_CONTRACT
TZ=ZoneInfo("Asia/Taipei")


def _checked_private_mounts(live):
    if not os.environ.get("INVOCATION_ID") or any(
        os.path.samestat(p.stat(),(Path("/proc/1/root")/p.relative_to("/")).stat())
        for p in (Path("/var/tmp"),Path("/dev/shm"))):
        raise ValueError("requires systemd PrivateTmp and a private /dev/shm; no unmanaged temporary bypass")
    if Path("/var/tmp").stat().st_dev!=live.stat().st_dev:
        raise ValueError("temporary restore is not on the capacity-guarded live filesystem")


def _ram_admission(path, growth=None):
    """Bound scratch through the private tmpfs itself, not a guessed ZIP ratio."""
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred

    mounts = (line.split(" - ", 1) for line in Path("/proc/self/mountinfo").read_text().splitlines())
    if not any(len(parts) == 2 and parts[0].split()[4] == "/dev/shm"
               and parts[1].split()[0] == "tmpfs" and "noswap" in parts[1].split()[2].split(",")
               for parts in mounts):
        raise ValueError("the isolated scratch needs a private, non-swappable tmpfs")
    free=shutil.disk_usage(path).free
    growth=free if growth is None else growth
    available=int(next(line.split()[1] for line in Path("/proc/meminfo").read_text().splitlines()
                       if line.startswith("MemAvailable:")))*1024
    reserve=16<<30
    if growth > free or available - growth < reserve:
        raise CapacityDeferred("private_paper_restore_memory", available_bytes=available,
            private_tmpfs_free_bytes=free, required_growth_bytes=growth, reserve_bytes=reserve)
    return {"state":"private_tmpfs_admitted","growth_bound":growth,"memory_available_bytes":available,
            "memory_reserve_bytes":reserve,"tmpfs_free_bytes":free}


def _capture(live,work,target,update,*,reserved_growth=None,prior_signal_capture=None,ram_only=False):
    inventory=paper_recovery.inventory(live)
    budget=fixed.fixed_restore_budget(inventory)
    growth=fixed._stage_limit(target.parent,inventory)
    if reserved_growth is not None and growth>reserved_growth:
        raise ValueError("source grew beyond the private C staging reservation")
    atomic_write_json(work/"estimated.json",{**budget,"actual_temporary_5pct_exception":not ram_only,
        "large_temporary_io_medium":"private_tmpfs" if ram_only else "native_C_with_tmpfs_capture",
        "applies_only_to_automatically_cleaned_private_restore":True,
        "local_windows_volume_guard_unchanged":True,"global_capacity_policy_modified":False})
    fence,docs,receipt=bound=fixed.capture(live,freeze_broker=True)
    update({"phase":"ack_bound_capture","revision":fence["state_revision"],"growth_bound":growth},force=True)
    captured=fixed.stage(live,target,bound,inventory,progress=update,prior_signal_capture=prior_signal_capture)
    result={"contract":"fixed_committed_paper_restore_v1","source":str(live),"staged":str(target),
        "fence":fence,"durability_ack":receipt["durability_ack"],"storage_capacity_growth":growth,
        "exact_complete_original_commit_captured":True,"original_live_ledger_modified":False,**captured}
    atomic_write_json(work/"capture.json",result,durable=True)
    return result


def _sqlite_readback(root, manifest):
    """Recover the native paper DB from DB/WAL, never from copied live locks."""
    database=root/paper_recovery.BROKER_WAL_INDEX.removesuffix("-shm")
    if database.name not in manifest["files"]:
        if database.exists():
            raise ValueError("unexpected broker database outside the restored manifest")
        return {"present":False}
    wal=database.with_name(database.name+"-wal")
    members=(database,wal) if wal.name in manifest["files"] else (database,)
    if any(p.is_symlink() or not p.is_file() for p in members) or (wal.exists() and wal not in members):
        raise ValueError("restored broker database/WAL members do not match D")
    before={p:paper_recovery._hash(p) for p in members}
    # Mode=ro recovers any committed WAL frames. immutable=1 can hide the
    # WAL's newest committed records, so it must not be used here.
    with closing(sqlite3.connect(database.as_uri()+"?mode=ro",uri=True,timeout=3)) as db:
        db.execute("PRAGMA query_only=ON")
        if (db.execute("PRAGMA quick_check").fetchall()!=[("ok",)]
                or not {"schema","account","journal_id"} <= {r[0] for r in db.execute("SELECT key FROM meta")}):
            raise ValueError("independent paper SQLite readback failed")
        tables=("intents","fills","events","broker_first_routes","broker_first_cancels")
        occupied=[name for name in tables if db.execute(f"SELECT EXISTS(SELECT 1 FROM {name})").fetchone()[0]]
    if any(paper_recovery._hash(p)!=sha for p,sha in before.items()):
        raise ValueError("read-only SQLite recovery changed durable bytes")
    return {"present":True,"integrity_verified":True,"wal_retained":wal in members,
            "original_wal_index_not_required":True,"nonempty_tables":occupied}


def _private_store():
    _check_d_primary_mount(D)
    return private_history_root(D,version_policy(ROOT),initialize=False)


def _publish(work,packdir,manifest,capture,update):
    store=_private_store()
    files={"original.zip":packdir/"original.zip","manifest.json":packdir/"manifest.json",
           "capture.json":work/"capture.json"}
    dataset,metadata=physical.fixed_carrier_identity(capture["durability_ack"],physical.sha(files["capture.json"].read_bytes()),
        manifest["archive_sha256"],paper_recovery._hash(files["manifest.json"]))
    stats={name:paper_recovery._source_stat(p.lstat()) for name,p in files.items()}
    def guard():
        TradingPriorityGuard().check()
        _check_d_primary_mount(D)
        if any(paper_recovery._source_stat(files[n].lstat())!=s for n,s in stats.items()):
            raise OSError("fixed private recovery carrier changed")
    guard()
    # The private tmpfs is disposable. Preserve the verified identity and
    # actual encoded demand even when the D owner cannot admit this write.
    atomic_write_json(work/"sealed-private-carrier.json", {
        "contract":"fixed_private_carrier_not_D_publication_v1","revision":capture["fence"]["state_revision"],
        "archive_bytes":manifest["archive_bytes"],"archive_sha256":manifest["archive_sha256"],
        "capture_sha256":metadata["capture_sha256"],
        "D_reference_available":False,"standalone_restore_proven":False},durable=True)
    def capacity_progress(observation):
        guard()
        update({"phase":"waiting_for_D_sealed_object_capacity",**observation})
    with tempfile.TemporaryDirectory(prefix="paper-part-fixed-",dir="/dev/shm") as view:
        view=Path(view)
        for n in files:
            (view/n).touch(mode=0o600,exist_ok=False)
        def report(row):
            update({"phase":"publish_fixed_carrier_to_D","step":row["stage"],
                    "D_copied":row.get("completed_bytes")})
        # Reuse the archive if another publication owns D briefly. This
        # repeats only the sealed carrier, never the production capture.
        from stockagent.data_sync.dataset_migration import _PublicationObjectCapacity
        deadline=time.monotonic()+600
        while True:
            guard()
            remaining=max(0,deadline-time.monotonic())
            # Never nest the actual writer under its own lock, or substitute
            # a wrapper for the identity-checked canonical D admission.
            with _publication_write_admission(manifest["archive_bytes"],progress=capacity_progress,
                    wait_seconds=min(180,remaining),capacity_wait_seconds=min(120,remaining),
                    preserve_work_seconds=remaining):
                pass
            try:
                result=physical.wait_for_owner(lambda:packed.publish_packed_snapshot(store,dataset,view,metadata=metadata,
                    file_overrides=files,private_observation_cohort=True,loose_file_threshold_bytes=1,
                    large_file_layout=packed.WHOLE_LARGE_FILE_LAYOUT,batch_directory_fsync=True,
                    publication_lock_nonblocking=True,source_guard=guard,paper_range_in_ram=True,
                    write_admission=_publication_write_admission,progress=report),guard,seconds=remaining)
                break
            except _PublicationObjectCapacity:
                if time.monotonic()>=deadline:
                    raise
    if any(result.manifest.get("metadata",{}).get(k)!=v for k,v in metadata.items()):
        raise ValueError("D publisher did not commit the intended private carrier")
    ref={"dataset":dataset,"snapshot_id":result.manifest["snapshot_id"],"manifest_sha256":result.manifest_sha256,
         "archive_sha256":manifest["archive_sha256"],"capture_sha256":metadata["capture_sha256"],
         "member_manifest_sha256":metadata["manifest_sha256"],"archive_bytes":manifest["archive_bytes"],
         "revision":capture["fence"]["state_revision"]}
    atomic_write_json(work/"D-published.json",ref,durable=True)
    update({"phase":"D_published_not_restored","revision":ref["revision"],"bytes":ref["archive_bytes"]},force=True)
    return ref


def _prior_carrier_admission(path, capture_sha256):
    """A bounded, pinned *prior observed demand*, not a reservation or new archive size."""
    if path is None:
        return 512<<20
    prior = path.parent/"D-published.json"
    if not prior.exists():
        prior=path.parent/"sealed-private-carrier.json"
        if not prior.exists():
            return 512<<20
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    body = json.loads(read_stable_bytes(prior,maximum=65536))
    if (prior.name=="sealed-private-carrier.json"
            and (body.get("contract")!="fixed_private_carrier_not_D_publication_v1"
                 or body.get("D_reference_available") is not False)):
        raise ValueError("invalid unpublished carrier demand receipt")
    n = body.get("archive_bytes")
    if (body.get("capture_sha256") != capture_sha256 or type(n) is not int or n<=0
            or not isinstance(body.get("archive_sha256"),str) or len(body["archive_sha256"])!=64):
        raise ValueError("prior immutable D carrier identity/size does not match the selected capture")
    return max(512<<20,n)


def _from_d(ref):
    store=_private_store()
    generation=physical.physical_generation(store,ref["dataset"],ref["snapshot_id"],ref["manifest_sha256"])
    capture_body=physical.read_blob(store,generation,"capture.json",8<<20)
    manifest_body=physical.read_blob(store,generation,"manifest.json",128<<20)
    pack,size,sha=physical.packed_file(store,generation,"original.zip")
    if (physical.sha(capture_body)!=ref["capture_sha256"] or physical.sha(manifest_body)!=ref["member_manifest_sha256"]
            or sha!=ref["archive_sha256"] or size!=ref["archive_bytes"]):
        raise ValueError("D members differ from the pinned capture")
    capture=json.loads(capture_body)
    manifest=json.loads(manifest_body)
    expected,metadata=physical.fixed_carrier_identity(capture["durability_ack"],ref["capture_sha256"],sha,ref["member_manifest_sha256"])
    if (ref["dataset"]!=expected or any(generation.manifest.get("metadata",{}).get(k)!=v for k,v in metadata.items())):
        raise ValueError("D carrier identity or paper-only binding differs")
    fixed.verify_manifest_binding(manifest,capture,Path(capture["staged"]))
    if (manifest["archive_sha256"]!=sha or capture["fence"]["state_revision"]!=ref["revision"]
            or capture.get("exact_complete_original_commit_captured") is not True):
        raise ValueError("D archive does not belong to the captured financial commit")
    return pack,manifest,capture


@contextmanager
def _native_d_spool(pack, ref, work, update):
    """Read the pinned physical D object once; decode the verified RAM copy."""
    from stockagent.data_sync import windows_cold_io

    size, expected = ref["archive_bytes"], ref["archive_sha256"]
    _check_d_primary_mount(D)
    if windows_cold_io.windows_path(pack) is None or pack.resolve(strict=True) != pack:
        raise ValueError("native readback requires the exact enrolled physical D carrier")
    generation = paper_recovery._source_stat(pack.lstat())
    local = work/"original-from-D.zip"
    digest, seen = hashlib.sha256(), 0
    with windows_cold_io.binary_reader(pack, expected_bytes=size, read_idle_timeout=120) as stream, \
            local.open("xb") as output:
        while block := stream.read(paper_recovery.BLOCK):
            seen += len(block)
            if seen > size:
                raise OSError("physical D carrier exceeded its pinned byte range")
            digest.update(block)
            output.write(block)
            update({"phase":"stream_native_D_readback_to_private_ram", "bytes":seen, "total_bytes":size})
    if (seen != size or digest.hexdigest() != expected
            or paper_recovery._source_stat(pack.lstat()) != generation):
        raise ValueError("native physical D carrier differs from its pinned SHA or generation")
    update({"phase":"verified_native_D_carrier", "bytes":seen, "total_bytes":size},force=True)
    yield local
    _check_d_primary_mount(D)
    if paper_recovery._source_stat(pack.lstat()) != generation:
        raise OSError("physical D carrier changed during independent decode")


def handoff_state(prior):
    if (prior/"D-published.json").is_file():
        return "original_published"
    state=json.loads((prior/"progress.json").read_bytes())
    if state.get("phase")!="not_accepted":
        return "wait"
    if (state.get("error_type") not in ("CapacityDeferred","WorkspaceHeadroom","_PublicationObjectCapacity")
            or state.get("original_modified") is not False or state.get("D_reference_available") is not False):
        raise ValueError("original owner rejected an unverified or non-capacity condition")
    return "retry_sealed"


def follow_sealed(work, prior, unit, invocation):
    """Hand off a *completed* carrier from our own transient verifier, not a live book.

    Used when upgrading the spooler mid-capture. An open fd holds the same
    inode when the first namespace disappears. No file in that job is changed.
    """
    live=(ROOT/"artifacts/live/tw_day_trade_simulation").resolve(strict=True)
    _checked_private_mounts(live)
    operations=ROOT/"artifacts/operations"
    for path in (work,prior):
        if (path.resolve(strict=True)!=path or not path.is_relative_to(operations) or path==operations
                or path.stat().st_uid!=os.geteuid() or path.stat().st_mode&0o077):
            raise ValueError("handoff requires owner-private operation directories")
    if (work==prior or any(work.iterdir()) or not re.fullmatch(r"stockagent-paper-d-restore-[0-9-]+(?:\.service)?",unit)
            or not re.fullmatch("[0-9a-f]{32}",invocation)):
        raise ValueError("need an exact running paper verifier and a new destination")
    unit=unit if unit.endswith(".service") else unit+".service"
    fields=dict(line.split("=",1) for line in subprocess.check_output(["systemctl","show",unit,"-p","MainPID",
        "-p","InvocationID","-p","ActiveState"],text=True,timeout=10).splitlines())
    pid=int(fields["MainPID"])
    if fields["InvocationID"]!=invocation or fields["ActiveState"]!="active" or pid<=1:
        raise ValueError("paper carrier handoff invocation changed")
    proc=Path("/proc")/str(pid)
    if not any(line.endswith("/"+unit) for line in (proc/"cgroup").read_text().splitlines()):
        raise ValueError("paper carrier process left its unit")
    root=proc/"root/var/tmp"
    if os.path.samestat(root.stat(),Path("/proc/1/root/var/tmp").stat()):
        raise ValueError("source has no private temporary namespace")
    [spool]=list(root.glob("paper-carrier-*"))
    if spool.is_symlink() or spool.stat().st_uid!=os.geteuid() or spool.stat().st_mode&0o077:
        raise ValueError("invalid temporary handoff directory")
    pack=spool/"archive/original.zip"
    manifest_file=pack.with_name("manifest.json")
    capture_body=(prior/"capture.json").read_bytes()
    capture=json.loads(capture_body)
    deadline=time.monotonic()+4*3600
    def wait_for(path):
        while not path.is_file():
            if time.monotonic()>deadline or not proc.exists():
                raise ValueError("source stopped without a sealed private archive")
            time.sleep(1)
    def note(phase):
        atomic_write_json(work/"handoff.json",{"phase":phase,"source_unit":unit,"invocation":invocation,
            "source_revision":capture["fence"]["state_revision"],"observed_at":datetime.now(TZ).isoformat(),
            "ledger_modified":False,"broker_orders":0},durable=True)
    with pack.open("rb") as held:
        note("waiting_for_source_archive_verification")
        wait_for(manifest_file)
        with manifest_file.open("rb") as f:
            manifest_body=f.read((128<<20)+1)
        if len(manifest_body)>128<<20:
            raise ValueError("oversized recovery manifest")
        manifest=json.loads(manifest_body)
        fixed.verify_manifest_binding(manifest,capture,Path(capture["staged"]))
        size=manifest["archive_bytes"]
        if size!=os.fstat(held.fileno()).st_size or not os.path.samestat(os.fstat(held.fileno()),pack.lstat()):
            raise ValueError("open archive is not the sealed carrier")
        note("sealed_verified_waiting_for_original_owner")
        while True:
            decision=handoff_state(prior)
            if decision=="original_published":
                note("original_owner_published_no_duplicate_restore")
                return False
            if decision=="retry_sealed":
                break
            if time.monotonic()>deadline or not proc.exists():
                raise ValueError("original owner lost without a terminal capacity receipt")
            time.sleep(1)
        # A different private mount may not support a cross-namespace hard
        # link. One admitted temporary compressed copy is bounded by actual
        # bytes, and is gone before the independent 34.84 GiB unpack starts.
        with fixed.c_capacity(Path("/var/tmp"),size+len(manifest_body)+(64<<20),key=str(work)+":handoff"), \
                tempfile.TemporaryDirectory(dir="/var/tmp",prefix="paper-sealed-handoff-") as tmp:
            tmp=Path(tmp)
            with (tmp/"original.zip").open("xb") as out:
                shutil.copyfileobj(held,out,length=8<<20)
            if paper_recovery._hash(tmp/"original.zip")!=manifest["archive_sha256"]:
                raise ValueError("sealed temporary handoff digest differs")
            atomic_write_bytes(tmp/"manifest.json",manifest_body,durable=True,mode=0o600)
            atomic_write_bytes(work/"capture.json",capture_body,durable=True,mode=0o600)
            note("private_D_stream_publication")
            _publish(work,tmp,manifest,capture,lambda row,**kw:print(json.dumps(row),flush=True))
    return True


def verify(work,*,resume=False,workers=4,capture_on_disk=False,verified_signal_path=None,ram_only=False,
           native_ram_readback=False):
    if not 1<=workers<=8:
        raise ValueError("invalid independent readback concurrency")
    live=(ROOT/"artifacts/live/tw_day_trade_simulation").resolve(strict=True)
    work=work.absolute()
    if (work.resolve(strict=True)!=work or not work.is_relative_to(ROOT/"artifacts/operations")
            or work==ROOT/"artifacts/operations" or work.stat().st_uid!=os.geteuid() or work.stat().st_mode&0o077):
        raise ValueError("use a new owner-private operations directory")
    _checked_private_mounts(live)
    if (capture_on_disk and ram_only) or (native_ram_readback and not ram_only):
        raise ValueError("native RAM readback needs private RAM, not disk capture")
    prior_signal_capture=None
    prior_capture_sha256=None
    if verified_signal_path is not None:
        info=verified_signal_path.lstat()
        if (verified_signal_path.resolve(strict=True)!=verified_signal_path or not verified_signal_path.is_file()
                or not verified_signal_path.is_relative_to(ROOT/"artifacts/operations")
                or info.st_uid!=os.geteuid() or info.st_mode&0o077 or info.st_size>8<<20):
            raise ValueError("reuse requires a bounded, owner-private original capture receipt")
        original_bytes=verified_signal_path.read_bytes()
        prior_signal_capture=json.loads(original_bytes)
        prior_capture_sha256=hashlib.sha256(original_bytes).hexdigest()
    started=time.monotonic()
    last=0.
    def update(row,*,force=False):
        nonlocal last
        ts=time.monotonic()
        if not force and ts-last<8:
            return
        last=ts
        item={**row,"elapsed_s":round(ts-started,3),"observed_at":datetime.now(TZ).isoformat()}
        atomic_write_json(work/"progress.json",item)
        print(json.dumps(item),flush=True)
    guard=TradingPriorityGuard()
    guard.check()
    if (work/"restored.json").exists() or (not resume and any(work.iterdir())):
        raise FileExistsError("will not replace earlier evidence")
    ref=None
    try:
        if resume:
            ref=json.loads((work/"D-published.json").read_bytes())
        else:
            # Verify the actual D owner/admission before paying for capture.
            # This is not a long-lived reservation. The immutable writer
            # rechecks that same capacity and kernel lock on every install.
            from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage
            _private_store()
            if tmpfs_stage(17<<20) is None:
                raise OSError("fixed carrier metadata needs bounded RAM")
            preflight_size=_prior_carrier_admission(verified_signal_path,prior_capture_sha256)
            with _publication_write_admission(preflight_size,wait_seconds=180):
                update({"phase":"D_direct_publication_preflight","admitted":True,
                        "preflight_object_bytes":preflight_size,"guarantees_final_capacity":False},force=True)
            # Drop the isolated staging tree, then the temporary local ZIP,
            # before unpacking from D. Both temporary mounts auto-clean.
            spool_root = Path("/dev/shm" if ram_only else "/var/tmp")
            if ram_only:
                admit = _ram_admission(spool_root)
                update({"phase":"private_ram_carrier_preflight", **admit},force=True)
            with tempfile.TemporaryDirectory(dir=spool_root,prefix="paper-carrier-") as disk:
                disk=Path(disk)
                with ExitStack() as stack:
                    parent=Path(stack.enter_context(tempfile.TemporaryDirectory(
                        dir=disk if capture_on_disk else "/dev/shm",prefix="paper-capture-")))
                    if capture_on_disk:
                        initial=paper_recovery.inventory(live)
                        growth=fixed.fixed_restore_budget(initial)["capture_growth_bytes"]
                        stack.enter_context(fixed.c_capacity(parent,growth,key=str(work)+":capture"))
                    target=parent/"captured"
                    capture=_capture(live,work,target,update,reserved_growth=growth if capture_on_disk else None,
                                     prior_signal_capture=prior_signal_capture,ram_only=ram_only)
                    guard.check()
                    inv=paper_recovery.inventory(target)
                    limits=paper_recovery.recovery_growth_bounds(inv,allocation_unit=os.statvfs(disk).f_frsize)
                    packdir=disk/"archive"
                    # The private tmpfs caps actual compressed output, even
                    # if it expands. ENOSPC unwinds without any D publication.
                    pack_admission = (nullcontext(_ram_admission(disk)) if ram_only else
                                      fixed.c_capacity(disk,limits["archive_bytes"],key=str(work)+":archive"))
                    with pack_admission:
                        manifest=paper_recovery.prepare_archive(target,packdir,expected_observation=inv,
                            fixed_signal_capture=capture,progress=update)
                        fixed.verify_manifest_binding(manifest,capture,target)
                    update({"phase":"detached_archive_verified","stored_bytes":manifest["stored_bytes"],
                        "archive_bytes":manifest["archive_bytes"]},force=True)
                ref=_publish(work,packdir,manifest,capture,update)
        pack,manifest,capture=_from_d(ref)
        growth=manifest["stored_bytes"]+(len(manifest["files"])+len(manifest["directories"]))*16384+(512<<20)
        if native_ram_readback:
            growth += ref["archive_bytes"]
        guard.check()
        restore_root = Path("/dev/shm" if ram_only else "/var/tmp")
        restore_admission = (nullcontext(_ram_admission(restore_root,growth)) if ram_only else
                             fixed.c_capacity(restore_root,growth,key=str(work)+":standalone"))
        with restore_admission as admitted:
            with tempfile.TemporaryDirectory(prefix="paper-D-restore-",dir=restore_root) as out:
                restored=Path(out)/"verified"
                transfer = (_native_d_spool(pack,ref,Path(out),update) if native_ram_readback else nullcontext(pack))
                with transfer as read_pack:
                    report=paper_recovery.restore_archive_file(read_pack,manifest,restored,workers=workers,
                        filesystem_commit=True,progress=update)
                    layouts=paper_recovery.rebind_fixed_restore(restored,manifest,capture["source_pointers"])
                    if (set(layouts)!=set(capture["source_pointers"]) or any(v["head_sha256"]!=capture["source_pointers"][k]["head"]["sha256"]
                            for k,v in layouts.items())):
                        raise ValueError("independent D restore recovered a different journal")
                    broker_sqlite=_sqlite_readback(restored,manifest)
                    broker_sqlite["same_paper_commit_capture_verified"]=bool(
                        broker_sqlite["present"] and capture["fence"].get("broker_sqlite"))
                    runtime=audit(restored,work/"isolated-engine.json",require_full_modes=True)
                    if (runtime["status"]!="accepted" or not runtime["complete_mode_values_verified"]
                            or not runtime["inventory_restored_exactly"] or runtime["production_order_possible"] is not False):
                        raise ValueError("native paper engine rejected independent D restore")
        result={"contract":CONTRACT,"state":"independent_D_restore_verified_temporary_tree_released",
            "recorded_at":datetime.now(TZ).isoformat(),"ref":ref,"growth_bound":growth,
            "admission":admitted,"restored":report,"journal_heads":layouts,"runtime":runtime,
            "broker_sqlite":broker_sqlite,
            "local_private_restore_removed":True,"original_modified":False,"broker_orders":0,
            "restoration_medium":"private_tmpfs" if ram_only else "native_C_ext4",
            "D_read_transport":"native_stream_verified_in_private_tmpfs" if native_ram_readback else "mounted_D",
            "runtime_scope":"isolated_engine_constructor_not_a_native_service_cutover",
            "live_generation_recheck_required":True,"current_native_generation_proven":False,
            "financial_delta_applied":False}
        atomic_write_json(work/"restored.json",result,durable=True)
        update({"phase":"independent_D_restore_verified","revision":ref["revision"]},force=True)
        return result
    except BaseException as exc:
        capacity_evidence={name:getattr(exc,name) for name in ("encoded_bytes","available","reserve")
                           if type(getattr(exc,name,None)) is int}
        update({"phase":"not_accepted","error_type":type(exc).__name__,"reason":str(exc)[:500],
                **({"D_capacity":capacity_evidence} if capacity_evidence else {}),
                "D_reference_available":(work/"D-published.json").is_file(),"original_modified":False},force=True)
        raise


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--resume-from-d",action="store_true")
    parser.add_argument("--workers",type=int,default=4)
    parser.add_argument("--capture-on-disk",action="store_true",
                        help="Use an admitted private C snapshot instead of large resident RAM.")
    parser.add_argument("--ram-only",action="store_true",
                        help="Keep large archive spool and independent readback in reserved private tmpfs.")
    parser.add_argument("--native-ram-readback",action="store_true",
                        help="Read the pinned D object once through native Windows I/O into private tmpfs.")
    parser.add_argument("--reuse-verified-signal",type=Path,
                        help="Reuse only the same byte-for-byte live signal generation from a private capture.")
    parser.add_argument("--follow-unit")
    parser.add_argument("--source-invocation")
    parser.add_argument("--source-work",type=Path)
    args=parser.parse_args()
    def interrupted(_sig,_frame):
        raise InterruptedError("private restore stopped; original ledger unchanged")
    signal.signal(signal.SIGTERM,interrupted)
    handoff=(args.follow_unit,args.source_invocation,args.source_work)
    if any(handoff) and (not all(handoff) or args.resume_from_d or args.ram_only or args.native_ram_readback):
        parser.error("use all three handoff options together and separately from --resume-from-d")
    if not any(handoff):
        verify(args.output,resume=args.resume_from_d,workers=args.workers,capture_on_disk=args.capture_on_disk,
               verified_signal_path=args.reuse_verified_signal,ram_only=args.ram_only,
               native_ram_readback=args.native_ram_readback)
    elif follow_sealed(args.output,args.source_work,args.follow_unit,args.source_invocation):
        verify(args.output,resume=True,workers=args.workers)
