"""Pack causal session forecasts and source-proven margin/commission observations once."""
import argparse
import json
from pathlib import Path

import numpy as np

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.data import futures_one_lot_value as lot
from stockagent.data import tw_futures_horizon as horizon
from stockagent.data.futures_feature_hierarchy import axis_hash
from stockagent.data.futures_margin_price import CHANNELS, CONTRACT, load_margin_basis


def prepare(snapshot, lot_path, lot_sha, horizon_path, horizon_sha, output, capital):
    snap = json.loads(snapshot.read_bytes())
    root = Path(snap["root"])
    if sha256_file(root/"manifest.json") != snap["manifest_sha256"] or capital <= 0:
        raise ValueError("invalid original account or reference capital")
    m = json.loads((root/"manifest.json").read_bytes())
    lm = lot.read_source(lot_path, lot_sha)
    hm = horizon.read_manifest(horizon_path, horizon_sha)
    if any(lm[k] != hm[k] for k in ("clock","date_sha256","slot_sha256","snapshot_sha256","days")) or (
            lm["snapshot_sha256"] != snap["manifest_sha256"] or snap["clock"] != lm["clock"]):
        raise ValueError("forecast and margin sources must represent the same clock and axes")
    def array(key):
        path = root / (key+".npy")
        if sha256_file(path) != m["arrays"][key]["sha256"]:
            raise ValueError("changed decision source "+key)
        return np.load(path, mmap_mode="r", allow_pickle=False)
    fields, permitted, days = array("candidate_features"), array("candidate_mask"), array("dates")
    if axis_hash(days.astype("datetime64[D]")) != hm["date_sha256"] or axis_hash(m["metadata"]["symbols"]) != hm["slot_sha256"]:
        raise ValueError("original account axes differ from the signed forecasts")
    n, universe = permitted.shape
    original = lot.load_source(lot_path, lot_sha)
    forecasts = horizon.load_values(horizon_path, horizon_sha, universe)
    lanes = original["slots"]
    output.mkdir(parents=True, exist_ok=True)
    receipt = output/"manifest.json"
    inputs = dict(lot=lot_sha,horizon=horizon_sha)
    if receipt.exists():
        old = json.loads(receipt.read_bytes())
        if (old["inputs"] != inputs or old["reference_capital"] != capital or
                old["snapshot_sha256"] != snap["manifest_sha256"]):
            raise ValueError("different margin-price dataset already exists")
        load_margin_basis(receipt,sha256_file(receipt),universe)
        return
    pending = output/"values.pending.npy"
    values = np.lib.format.open_memmap(pending,mode="w+",dtype="float32",shape=(*lanes.shape,len(CHANNELS)))
    usable = 0
    for d in range(n):
        visible = lanes[d] < universe
        ids = lanes[d,visible]
        if not np.array_equal(ids,np.flatnonzero(permitted[d])):
            raise ValueError(f"native slot order differs on row {d}")
        v = fields[d,ids].astype(np.float64)
        f = forecasts[d,ids].astype(np.float64)
        # Original candidate schema: prior cash requirement 21, margin 22, margin/notional 23.
        im, ratio = v[:,22], v[:,23]
        ok = (im>0)&(ratio>0)&(v[:,21]>0)
        frac = np.where(ok,ratio,1.)
        notional = im/frac
        cost = np.maximum(v[:,21]-notional,0.) / np.maximum(im,1.)
        supported = (f[:,2:]>0).all(1)
        scale = np.maximum(np.where(supported,.01*f[:,2:].sum(1),0.),np.abs(v[:,25]))/frac
        rate,coverage = original["values"][d,visible,26:28].astype(np.float64).T
        historical_print = (1. + 32.*coverage*rate)/(2. + 32.*coverage)
        row = np.column_stack((np.where(supported,.01*f[:,0]/frac,0.),
                np.where(supported,.01*f[:,1]/frac,0.),v[:,1]/frac*v[:,26],
                v[:,27]/frac*v[:,28],scale,cost,im/capital,historical_print))
        ok &= scale>0
        if not np.isfinite(row).all() or np.any((historical_print<0)|(historical_print>1)):
            raise ValueError("nonfinite or invalid causal basis")
        row[~ok]=0.
        values[d,visible]=row.astype("float32")
        usable += int(ok.sum())
    values.flush()
    del values
    pending.replace(output/"values.npy")
    # Hard-link only the identical, verified, immutable signed slot axis when supported.
    slots = output/"slots.npy"
    if not slots.exists():
        try: slots.hardlink_to(lot_path.parent/"slots.npy")
        except OSError: np.save(slots,np.asarray(lanes),allow_pickle=False)
    if sha256_file(slots) != lm["arrays"]["slots"]:
        raise ValueError("packed slot axis differs")
    atomic_write_json(receipt,dict(contract=CONTRACT,channels=CHANNELS,clock=lm["clock"],days=n,
        lanes=lanes.shape[1],slot_count=universe,usable=usable,reference_capital=capital,inputs=inputs,
        snapshot_sha256=snap["manifest_sha256"],calendar_range=hm["calendar_range"],
        date_sha256=lm["date_sha256"],slot_sha256=lm["slot_sha256"],entries_sha256=lm["entries_sha256"],
        decision_source=lm["decision_source"],arrays={k:sha256_file(output/(k+".npy")) for k in ("slots","values")}))


if __name__=="__main__":
    p=argparse.ArgumentParser()
    for arg in ("snapshot","lot-path","horizon-path","output"):
        p.add_argument("--"+arg,type=Path,required=True)
    for arg in ("lot-sha","horizon-sha"):p.add_argument("--"+arg,required=True)
    p.add_argument("--capital",type=float,required=True)
    prepare(**vars(p.parse_args()))
