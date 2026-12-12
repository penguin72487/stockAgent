"""Dated predecision inputs for a single price of portfolio margin."""
import json
from pathlib import Path

import numpy as np

from downloader.artifact_io import sha256_file

CONTRACT = "tw_native_margin_opportunity_shadow_price_v1"
CHANNELS = ("day_edge_on_margin", "night_edge_on_margin", "prior_move_on_margin",
            "known_open_move_on_margin", "risk_on_margin", "roundtrip_cost_on_margin",
            "first_lot_margin_share", "prior_print_probability")


def read_manifest(path, digest):
    if sha256_file(path) != digest:
        raise ValueError("margin-price manifest digest differs")
    manifest = json.loads(Path(path).read_bytes())
    if manifest["contract"] != CONTRACT or tuple(manifest["channels"]) != CHANNELS:
        raise ValueError("unsupported margin-price observation contract")
    return manifest


def load_margin_basis(path, digest, slot_count):
    meta = read_manifest(path, digest)
    if meta["slot_count"] != slot_count:
        raise ValueError("margin-price execution slot count differs")
    arrays = []
    shape = (meta["days"], meta["lanes"])
    for name, dims, dtype in (("slots", shape, "int16"), ("values", (*shape, len(CHANNELS)), "float32")):
        source = Path(path).parent / (name + ".npy")
        if sha256_file(source) != meta["arrays"][name]:
            raise ValueError(f"changed margin-price input {name}")
        value = np.load(source, mmap_mode="c", allow_pickle=False)
        if value.shape != dims or value.dtype != np.dtype(dtype):
            raise ValueError(f"invalid margin-price input {name}")
        arrays.append(value)
    return tuple(arrays)
