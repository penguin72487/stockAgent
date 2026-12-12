"""Evidence contracts belonging only to the offline attribution role."""
from datetime import date
import hashlib
import os
from pathlib import Path
import re

import numpy as np
from .score_attribution_store import INPUT_LIMIT, read_object, revision_directory, write_private_json

ANCHOR = "close_reference_input_v1"
_HEX = re.compile("[0-9a-f]{64}")
_FIELDS = ("day","session_date","key","market","phase","published_at","score_field","features",
           "symbols","mask","window_dates","shared_features","resolved_config_sha256","code_sha256",
           "runtime","window","receipt_id")

# Directed and deliberately explicit: the 11/25 publication-only revision
# added receipt indexing/retention AFTER scoring. Neither preprocessing, model
# graph, score selector nor inference runtime changed. Unknown code pairs
# require a fresh review. Every pair additionally needs the entire earlier
# published, unrounded vector to reproduce under the admitted scorer.
_FIRST = "c95c203301e11515bb2f76bf46217482329b3965c7733ca02a7f504ea633199e"
_ROLLING = "7fd33188da5eac82fb112dcbd3beb64e8322dddb330db8a5dcbf5a83cf9c5bec"
_READER_FIRST = "9b57cbf90ec67424de64b551974ad579ccea08c2b93c31d0d1d77aeccab675c2"
_CAPTURE_RETRY = "e56937862cb6655b31111b846aee90bbef2fc6306b85c4bd9a614eb5839a5607"
_PREOPEN_PROGRESS = "1798a562113fd57044777effef0299068f7690296a0f791e90fa90d2fbf60b38"
_REVIEWED_FROZEN_SCORE_PAIRS = frozenset({
    (_FIRST, _ROLLING),
    # The second release also defers optional panel cache writes, verifies
    # reader-first replacement parquet and adds an accounting contract.
    # Those changes are not part of the offline forward on the original
    # normalized tensor. Same config/checkpoint/axis and exact endpoint oracles
    # are still required; this does not approve a rebuild from revised data.
    (_FIRST, _READER_FIRST),
    (_ROLLING, _READER_FIRST),
    # Reviewed frozen diff contains only the post-pointer capture writer.
    # A previous INPUT receipt never changes its original producer digest.
    (_READER_FIRST, _CAPTURE_RETRY),
    (_ROLLING, _CAPTURE_RETRY),
    (_FIRST, _CAPTURE_RETRY),
    # 246/247 scoring-dependency hashes match _CAPTURE_RETRY. The sole
    # difference appends a private record_preopen_progress() diagnostic;
    # it has no caller on the captured-window forward. Retain the same
    # exact full-vector oracle; never infer equivalence from a version name.
    (_CAPTURE_RETRY, _PREOPEN_PROGRESS),
    (_READER_FIRST, _PREOPEN_PROGRESS),
    (_ROLLING, _PREOPEN_PROGRESS),
    (_FIRST, _PREOPEN_PROGRESS),
})


def equivalent_score_implementation(earlier, current):
    return earlier==current or (earlier,current) in _REVIEWED_FROZEN_SCORE_PAIRS


def earlier_session(earlier,current):
    # A Saturday publication of Friday's close is not a second trading day.
    if earlier.get("phase")=="close" and current.get("phase")=="close":
        return (date.fromisoformat(earlier.get("session_date",earlier["day"])) <
                date.fromisoformat(current.get("session_date",current["day"])) and
                date.fromisoformat(earlier["window_dates"][-1]) < date.fromisoformat(current["window_dates"][-1]))
    return True


def score_digest(values,eligible):
    mask=np.asarray(eligible)
    axis=np.asarray(values,dtype="<f4")
    if mask.dtype!=np.bool_ or mask.ndim!=1 or axis.shape!=mask.shape or not mask.any():
        raise ValueError("invalid score oracle axes")
    selected=axis[mask]
    if not np.isfinite(selected).all():
        raise ValueError("nonfinite eligible score")
    # IEEE signed zero is equal under the original array_equal contract.
    selected[selected==0]=0
    h=hashlib.sha256(b"eligible-stock-score-f32-v1\0")
    h.update(mask.tobytes());h.update(selected.tobytes())
    return h.hexdigest()


def _location(root,market,day,key):
    revision_directory(root,market,day,key)  # canonical name validation
    folder=root/"close_reference_inputs"/market/key
    if folder.resolve()!=folder:raise ValueError("redirected historical reference")
    return folder


def read_anchor(root,market,day,key):
    from .completed_inference_cache import identity_digest
    folder=_location(root,market,day,key)
    obj=read_object(folder/"anchor.json",INPUT_LIMIT)
    h=obj["input"]
    if (obj["contract"]!=ANCHOR or set(h)!=set(_FIELDS)|{"checkpoint"}
            or (h["market"],h["day"],h["key"],h["phase"])!=(market,day,key,"close")
            or not _HEX.fullmatch(obj["scores_sha256"]) or not _HEX.fullmatch(h["receipt_id"])
            or obj["seal"]!=identity_digest({k:v for k,v in obj.items() if k!="seal"})):
        raise ValueError("unverified historical reference")
    return {**h,"_anchor":{"seal":obj["seal"],"scores_sha256":obj["scores_sha256"]}}


def anchor_window_root(root,job):
    h=read_anchor(root,job["market"],job["day"],job["key"])
    if h!=job:raise ValueError("historical reference binding changed")
    return _location(root,job["market"],job["day"],job["key"])


def _pin(root,head):
    """Private input plus one vector digest, NOT a second published signal.

    All large source members are checked hardlinks to the immutable input or
    content-hashed factor proof. Never copy large arrays or query a provider.
    Caller owns the worker lease and the per-market rolling input lease.
    """
    from .completed_inference_cache import identity_digest
    from .score_attribution_worker import _base, _manifest_targets, _prove_object
    from .tw_signal_versions import rolling_input_root, rolling_object_owner
    m,d,k=head["market"],head["day"],head["key"]
    dest=_location(root,m,d,k)
    if (dest/"anchor.json").is_file():
        a=read_anchor(root,m,d,k)
        if a["published_at"]!=head["published_at"]:raise ValueError("anchor clock differs")
        return a
    scope=rolling_input_root(root,m,d,k)
    rev=revision_directory(scope,m,d,k)
    if not (rev/"capture.json").is_file():return None
    hdr=read_object(rev/"capture.json",8192)
    if hdr.get("status")!="captured":return None
    j=_prove_object(rev)
    if (read_object(scope/".owner.json",8192)!=rolling_object_owner(head)
            or (j["market"],j["day"],j["key"],j["published_at"],j["signal_id"])!=
               (m,d,k,head["published_at"],head["signal_id"])
            or j["session_date"]!=head["session"] or j["phase"]!="close"
            or j["reference_commit"]["summary_path"]!=head["summary_path"]
            or j["reference_commit"]["execution_weights_path"]!=j["execution_weights_path"]):
        raise ValueError("earlier publication not bound to original capture")
    values,mask,_=_manifest_targets(j)
    w=j["window"]
    if w["kind"]=="dense":base=w["base"];members=[]
    elif w["kind"]=="factorized_members":
        fk=w["factorized"]
        if not _HEX.fullmatch(fk):raise ValueError("invalid factor reference")
        fp=scope/"factorized"/(fk+".json");meta=read_object(fp,INPUT_LIMIT)
        if identity_digest(meta)!=fk:raise ValueError("changed factor reference")
        base=meta["base"];members=[fp]
    else:raise ValueError("unknown reference window")
    _base(scope,base)  # read-only file, including exact typed-byte digest
    members.append(scope/"input_bases"/(base["sha256"]+".npy"))
    for src in members:
        out=dest/src.relative_to(scope)
        if src.resolve()!=src or out.resolve()!=out:raise ValueError("redirected baseline member")
        out.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
        try:os.link(src,out,follow_symlinks=False)
        except FileExistsError:
            if not src.samefile(out):raise ValueError("existing baseline member differs")
        from .tw_signal_versions import _sync_directory
        _sync_directory(out.parent)
    body={"contract":ANCHOR,"input":{f:j[f] for f in _FIELDS}|{"checkpoint":{"sha256":j["checkpoint"]["sha256"]}},
          "scores_sha256":score_digest(values,mask)}
    write_private_json(dest/"anchor.json",body|{"seal":identity_digest(body)})
    return read_anchor(root,m,d,k)


def anchor_inventory(root,market):
    folder=root/"close_reference_inputs"/market
    if folder.resolve()!=folder:raise ValueError("redirected anchor inventory")
    rows=[]
    for path in folder.glob("*/anchor.json"):
        h=read_object(path,INPUT_LIMIT)["input"]
        rows.append(read_anchor(root,market,h["day"],path.parent.name))
    return rows


def _release_linked_anchor(root,h):
    """Remove only this owner's sealed anchor and exact, named members."""
    p=anchor_window_root(root,h);w=h["window"];files={p/"anchor.json"}
    if w["kind"]=="dense":base=w["base"]
    else:
        f=p/"factorized"/(w["factorized"]+".json");files.add(f)
        base=read_object(f,INPUT_LIMIT)["base"]
    files.add(p/"input_bases"/(base["sha256"]+".npy"))
    entries=set(p.rglob("*"));folders={f.parent for f in files}-{p}
    if entries!=files|folders or any(f.resolve()!=f for f in entries) or not all(f.is_file() for f in files):
        raise ValueError("unexpected historical-reference members")
    for f in files:f.unlink()
    for folder in folders:folder.rmdir()
    p.rmdir()


def retain_close_references(root,market):
    """One reference per distinct data cut; keep current and previous only,
    plus any older input still fixed as the current study's comparator."""
    from .tw_signal_versions import (LIMIT, _identity, close_artifact_root, close_head, close_input_use,
                                    rolling_input_root, clock)
    hp=close_head(root,market)
    if not hp.is_file():return
    latest=read_object(hp,LIMIT)
    m,d,session,phase,k,published=_identity(root,latest)
    if m!=market or phase!="close":raise ValueError("invalid latest close")
    with close_input_use(root,m,d,k) as is_current:
        if not is_current:return
        for marker in (root/"close_retiring"/m).glob("*.json"):
            old=read_object(marker,LIMIT);om,_,osession,op,ok,ot=_identity(root,old)
            if (om!=m or op!="close" or ok!=marker.stem or ok==k or (osession,ot)>=(session,published)
                    or close_artifact_root(old)!=close_artifact_root(latest)):continue
            _pin(root,old)
        current=_pin(root,latest)
        if not current:return  # Do not discard a predecessor while capture is pending.
        keep={k}
        rev=revision_directory(rolling_input_root(root,m,d,k),m,d,k)
        try:keep.add(read_object(rev/"reference.json",8192)["key"])
        except FileNotFoundError:pass
        anchors=anchor_inventory(root,m)
        preceding=[row for row in anchors if earlier_session(row,current)]
        if preceding:
            keep.add(max(preceding,key=lambda a:(a["session_date"],clock(a["published_at"])))["key"])
        for h in anchors:
            if h["key"] not in keep and clock(h["published_at"])<=published:
                _release_linked_anchor(root,h)
