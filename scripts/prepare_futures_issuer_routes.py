"""Publish decision-visible representative slots from an enrolled futures snapshot."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import numpy as np
from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.data.futures_feature_hierarchy import axis_hash
from stockagent.data.tw_futures_issuer_route import CONTRACT, preferred_issuer_slots


def build(snapshot_path, snapshot_sha, stock_axis, output):
    if sha256_file(snapshot_path) != snapshot_sha:
        raise ValueError("futures snapshot manifest hash mismatch")
    proof = json.loads(snapshot_path.read_bytes())
    symbols = json.loads(stock_axis.read_bytes())
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError("invalid stock axis")
    def mapped(name):
        path = snapshot_path.parent / (name + ".npy")
        if sha256_file(path) != proof["arrays"][name]["sha256"]:
            raise ValueError(f"decision source changed: {name}")
        return np.load(path, mmap_mode="r", allow_pickle=False)
    days, features, mask = (mapped(n) for n in ("dates", "candidate_features", "candidate_mask"))
    slot_names = proof["metadata"]["symbols"]
    if len(days) != len(mask) or len(slot_names) != mask.shape[1] or mask.dtype != np.bool_:
        raise ValueError("dated candidate axes disagree")
    result = preferred_issuer_slots(features, mask, len(symbols))
    if output.exists():
        previous = json.loads((output / "manifest.json").read_bytes())
        packed = output / "preferred.npy"
        if (previous["snapshot_sha256"] != snapshot_sha or previous["symbol_sha256"] != axis_hash(symbols)
                or previous["contract"] != CONTRACT or sha256_file(packed) != previous["packed_sha256"]
                or not np.array_equal(np.load(packed, allow_pickle=False), np.packbits(result, axis=1, bitorder="little"))):
            raise ValueError("an incompatible issuer route already occupies the output")
        return output / "manifest.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as temp:
        stage = Path(temp) / "panel"
        stage.mkdir()
        payload = stage / "preferred.npy"
        np.save(payload, np.packbits(result, axis=1, bitorder="little"), allow_pickle=False)
        atomic_write_json(stage / "manifest.json", dict(contract=CONTRACT, snapshot_sha256=snapshot_sha,
            snapshot=str(snapshot_path.resolve()), date_sha256=axis_hash(days.astype("datetime64[D]")),
            symbol_sha256=axis_hash(symbols), slot_sha256=axis_hash(slot_names), stocks=len(symbols),
            slots=mask.shape[1], dates=len(days), stock_axis_sha256=sha256_file(stock_axis),
            first=str(days[0].astype("datetime64[D]")), last=str(days[-1].astype("datetime64[D]")),
            selected_issuer_days=int(result.sum()), packed_sha256=sha256_file(payload),
            policy="nearest visible tenor, largest prior observed volume, smallest positive known cash requirement, fixed slot",
            created_at=datetime.now(timezone.utc).isoformat()))
        stage.rename(output)
    return output / "manifest.json"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", required=True, type=Path)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--stock-axis", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    print(build(args.snapshot, args.sha256, args.stock_axis, args.output))
