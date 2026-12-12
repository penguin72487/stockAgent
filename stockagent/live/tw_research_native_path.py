"""Owner-only projection of the optional, verified finite-change score method."""
from contextlib import contextmanager, nullcontext
import fcntl
import math
import os
import stat

from .score_attribution_store import RESULT_LIMIT,read_object,revision_directory,report_name


@contextmanager
def _read_lease(path):
    # The real HTTPS reader runs on a read-only mount. It can share a lock
    # already created by the producer; it must never open it for writing/create.
    if path.resolve()!=path:raise ValueError("redirected read lease")
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):raise ValueError("invalid read lease")
        fcntl.flock(fd,fcntl.LOCK_SH)
        yield
    finally:os.close(fd)


def native_path(study,root,*,market,day,key,symbol,phase,score=None):
    # The caller first authenticates the user, exact publication and original
    # score. Head summaries do not read full matrices. Never return private paths.
    if study.get("status") not in {"partial", "group_ready"}:return study
    from .tw_signal_versions import close_head,is_current_close,rolling_input_root
    rolling=phase=="close" and close_head(root,market).is_file()
    guard=_read_lease(close_head(root,market).with_suffix(".use.lock")) if rolling else nullcontext()
    try:
        with guard:
            if rolling and not is_current_close(root,market,day,key):return {"status":"source_changed"}
            vault=rolling_input_root(root,market,day,key) if rolling else root
            d=revision_directory(vault,market,day,key);p=d/report_name(symbol)
            if rolling:
                from .score_rank_pack import read_rank_pack

                try:
                    capture=read_object(d/"capture.json",8192);reference=read_object(d/"reference.json",8192)
                    if reference["input_receipt"]!=capture["receipt_id"]:raise ValueError("rank reference changed")
                    v=read_rank_pack(root,market=market,day=day,key=key,symbol=symbol,
                        input_receipt=capture["receipt_id"],reference_receipt=reference["receipt_id"],
                        score=study.get("score",score),detail="methods" in study)
                    if not is_current_close(root,market,day,key):return {"status":"source_changed"}
                    if v is None:
                        return study|{"status":"partial", "method_states":study["method_states"]|{"native_path":"verified"}}
                    result=add_verified(study,v)
                    if result.get("method_states",{}).get("native_path")=="verified":return result|{"status":"partial"}
                except (OSError,ValueError,KeyError,OverflowError,TypeError):
                    pass  # Independent legacy per-stock path or group evidence remains available.
            if study.get("status")!="partial":return study
            header=read_object(p.with_suffix(".status.json"),8192)
            if header["methods"].get("native_path",{}).get("status")!="verified":return study
            capture=read_object(d/"capture.json",8192);reference=read_object(d/"reference.json",8192)
            if (header.get("market"),header.get("day"),header.get("key"),header.get("symbol"),header.get("score"),
                    header.get("input_receipt"),header.get("reference_input_receipt"))!=(market,day,key,symbol,
                    study["score"],capture["receipt_id"],reference["receipt_id"]) or reference.get("input_receipt")!=capture["receipt_id"]:
                return study
            if "methods" not in study:
                # The minute refresh observes readiness without loading a wide matrix.
                if rolling and not is_current_close(root,market,day,key):return {"status":"source_changed"}
                return study|{"method_states":study["method_states"]|{"native_path":"verified"}}
            b=read_object(p,RESULT_LIMIT)
            if (any(b.get(k)!=header.get(k) for k in ("market","day","key","symbol","score","input_receipt","reference_input_receipt"))
                    or b["features"]!=study["features"] or b["window_dates"]!=study["window_dates"]):
                return study
            v=b["methods"]["native_path"]
            result=add_verified(study,v)
            if rolling and not is_current_close(root,market,day,key):return {"status":"source_changed"}
            return result
    except (OSError,ValueError,KeyError,OverflowError,TypeError):
        return study  # Preserve independently validated group evidence.


def add_verified(study,v):
    finite=lambda x:type(x) in (float,int) and math.isfinite(x)
    mat,effects=v["signed_time_matrix"],v["feature_effects"]
    if (v.get("contract")!="two_order_native_time_feature_replacement_v1" or v.get("status")!="verified" or v.get("orders")!=2
            or not isinstance(effects,list) or len(effects)!=len(study["features"]) or not all(map(finite,effects))
            or not isinstance(mat,list) or len(mat)!=len(study["window_dates"])
            or not all(isinstance(row,list) and len(row)==len(effects) and all(map(finite,row)) for row in mat)
            or not all(math.isclose(e,math.fsum(col),rel_tol=1e-10,abs_tol=1e-9) for e,col in zip(effects,zip(*mat,strict=True)))
            or not math.isclose(math.fsum(effects),study["score"]-study["reference_score"],rel_tol=1e-10,abs_tol=1e-9)):
        return study
    return study|{"methods":study["methods"]|{"native_path":{k:v[k] for k in (
        "contract","status","orders","signed_time_matrix","feature_effects")}},
        "method_states":study["method_states"]|{"native_path":"verified"}}
