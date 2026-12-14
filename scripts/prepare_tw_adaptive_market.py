"""Build or independently rederive the immutable adaptive input bank.

Use a new data directory to build. With --verify, reconstruct every value in
memory and require byte identities for the accepted arrays and slot packs.
The training cutoff determines only the available powers of two, never the
contents of any earlier row.
"""

import argparse
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.data.adaptive_market import SOURCE, checked_source
from stockagent.data.factorized_panel import _BlockCache
from stockagent.data.futures_feature_hierarchy import axis_hash
from stockagent.data.panel_cache import array_content_fingerprint


def read(p):
    return json.loads(p.read_bytes())


def verify(p, sha):
    if sha256_file(p) != sha:
        raise ValueError("source drift: " + str(p))
    return p


def err(msg):
    raise ValueError(msg)


def ratio(a, b):
    # Scale free contrast; disagreement at zero is a support transition
    # rather than an assumed financial return.
    denom = np.abs(a) + np.abs(b)
    return np.divide(a - b, denom, out=np.zeros_like(a), where=denom > 0)


def summaries(cur, last):
    # No names, units or hand-made industries in this transform.
    active = cur != 0
    new = active & (last == 0)
    lost = (~active) & (last != 0)
    paired = active & (last != 0)
    change = paired & (cur != last)
    delta = np.where(change, ratio(cur, last), 0.0)
    pop = active.sum(-1)
    altered = change.sum(-1)
    den = altered.clip(min=1)
    return np.stack(
        (
            np.log1p(pop),
            np.log1p(altered),
            np.log1p(new.sum(-1)),
            np.log1p(lost.sum(-1)),
            np.sign(cur).sum(-1) / np.maximum(pop, 1),
            delta.sum(-1) / den,
            np.abs(delta).sum(-1) / den,
            np.sqrt(np.square(delta).sum(-1) / den),
        ),
        axis=-1,
    ).astype("f4")


def block_history(factor_dir, blocks):
    first = blocks[0]
    width = first["shape"][1]
    hist = np.zeros((width, first["shape"][2]), dtype="f4")
    cache = _BlockCache(factor_dir.resolve(), blocks, 0)
    out = []
    old = np.array([], np.int64)
    for j, proof in enumerate(blocks):
        packet = cache.get(j)
        ids = packet.columns.astype("i8")
        x = packet.values
        if not np.isfinite(x).all() or x.shape[1] != width:
            err("unverified values")
        # Only a boundary row needs the previous tile union.
        union = np.union1d(ids, old)
        now = np.zeros((width, len(union)), dtype="f4")
        now[:, np.searchsorted(union, ids)] = x[0]
        y = np.empty((len(x), width, 8), dtype="f4")
        y[0] = summaries(now, hist[:, union])
        # Bound working memory independent of the logical panel width.
        for k in range(1, len(x), 4):
            y[k : k + 4] = summaries(x[k : k + 4], x[k - 1 : k + 3][: len(x[k : k + 4])])
        hist[:, old] = 0
        hist[:, ids] = x[-1]
        old = ids
        out.append(y)
    return first["symbol_start"], np.concatenate(out)


def peers(ret, ok):
    # At session t, compare direction suffixes ending at t-1, then
    # predict the observed move at t with OTHER matched series only.
    # Every member has a current observation. A missing session ends its suffix.
    # Stop individually when a longer suffix has no other member.
    n, d = ret.shape
    p = np.zeros((n, d, 3), "f4")
    code = np.sign(ret).astype("i1") + 1
    for t in range(n):
        idx = np.flatnonzero(ok[t])
        group = np.zeros(len(idx), np.int32)
        lag = 0
        while len(idx) > 1:
            cnt = np.bincount(group)
            sums = np.bincount(group, weights=ret[t, idx])
            npeer = cnt[group] - 1
            p[t, idx, 0] = (sums[group] - ret[t, idx]) / npeer
            p[t, idx, 1] = np.log1p(npeer)
            p[t, idx, 2] = np.log1p(lag)
            lag += 1
            if lag > t:
                break
            good = ok[t - lag, idx]
            idx = idx[good]
            g = group[good] * 3 + code[t - lag, idx]
            cnt = np.bincount(g)
            keep = cnt[g] > 1
            group = (np.cumsum(cnt > 1, dtype=np.int32) - 1)[g[keep]]
            idx = idx[keep]
            # Identical constant histories remain unanimous. If all current
            # outcomes coincide we still compute the full match depth.
    return p


def prepare(base_dir, factor_dir, base_digest, factor_digest, training_last):
    fm = read(verify(factor_dir / "factorized_manifest.json", factor_digest))
    meta = read(verify(base_dir / "meta.json", base_digest))
    if fm["feature_lag"] != 1 or [
        len(fm[k]) for k in ("base_feature_names", "individual_channels", "common_channels")
    ] != [6, 14655, 65]:
        err("adaptive source needs the lag-one 14,726 channel layout")

    def load(name):
        r = meta["arrays"][name]
        x = np.load(base_dir / r["file"], allow_pickle=False, mmap_mode="r")
        if array_content_fingerprint(x) != r["content_fingerprint"]:
            err("stock cache identity")
        return x

    days = load("dates").astype("datetime64[D]")
    syms = read(base_dir / meta["symbols_file"])
    if syms != fm["symbols"] or days.astype(str).tolist() != fm["dates"]:
        err("feature calendar or assets changed")
    if read(base_dir / meta["feature_names_file"]) != [
        "open_raw",
        "high_raw",
        "low_raw",
        "close_raw",
        "trading_volume_raw",
    ]:
        err("unexpected raw OHLCV layout")
    n, d = len(days), len(syms)
    if n < 2 or d <= 0 or not (days[1:] > days[:-1]).all() or days[0] > np.datetime64(training_last):
        err("invalid session axis or training cutoff")
    base = load("features")
    o, h, l, c, v = base.transpose(2, 0, 1)
    old = np.vstack([np.zeros((1, d), "f4"), c[:-1]])
    alive = (c > 0) & np.isfinite(c)
    ok = alive & (old > 0) & np.isfinite(old)
    r = np.log(np.divide(c, old, out=np.ones_like(c), where=ok))
    if not np.isfinite(r).all():
        err("invalid price change")
    common = np.load(verify(factor_dir / fm["common"]["path"], fm["common"]["sha256"]), allow_pickle=False)
    if common.shape != (n, 65) or not np.isfinite(common).all():
        err("invalid market layout")
    market = summaries(common, np.vstack([np.zeros_like(common[:1]), common[:-1]]))
    # Preserve exact session dates, peer-free native paths and masks.
    # At training time the learned gate chooses the scale from the data.
    horizons = [1 << e for e in range(int(np.log2((days <= np.datetime64(training_last)).sum())) + 1)]
    K = 8 + 8 + 3 + len(horizons)
    values = np.zeros((n, d, K), dtype="f4")
    values[:, :, 0] = r
    values[:, :, 1] = ok
    values[:, :, 2] = np.where((o > 0) & alive, ratio(o, old), 0.0) * ok
    values[:, :, 3] = np.where((o > 0) & alive, ratio(c, o), 0.0)
    values[:, :, 4] = np.where((h > 0) & (l > 0), ratio(h, l), 0.0)
    volume = np.nan_to_num(v, copy=True, nan=0.0, posinf=0.0, neginf=0.0).clip(min=0)
    values[:, :, 5] = np.log1p(volume)
    values[1:, :, 6] = ratio(volume[1:], volume[:-1])
    values[:, :, 7] = alive

    blocks = fm["blocks"]
    lanes = list(zip(*(b["symbol_blocks"] for b in blocks), strict=True))
    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = [pool.submit(block_history, factor_dir, list(lane)) for lane in lanes]
        future_peer = pool.submit(peers, r, ok)
        seen = 0
        for fut in futures:
            j, y = fut.result()
            if j != seen or len(y) != n:
                err("incomplete signal tile")
            values[:, j : j + y.shape[1], 8:16] = y
            seen += y.shape[1]

        if seen != d:
            err("incomplete symbol axis")
        values[:, :, 16:19] = future_peer.result()

    cs = np.concatenate([np.zeros((1, d)), r.cumsum(axis=0, dtype="f8")])
    cr = np.concatenate([np.zeros((1, d)), np.square(r).cumsum(axis=0, dtype="f8")])
    for i, w in enumerate(horizons):
        a = np.maximum(0, np.arange(1, n + 1) - w)
        net = cs[1:] - cs[a]
        energy = np.maximum(0, cr[1:] - cr[a])
        values[:, :, 19 + i] = np.divide(
            net, np.sqrt(energy), out=np.zeros_like(net), where=energy > 1.0e-14
        )
    if not np.isfinite(values).all():
        err("nonfinite compact source")

    return dict(
        contract=SOURCE,
        dates=days.astype(str).tolist(),
        symbol_sha256=axis_hash(syms),
        horizons=horizons,
        features=K,
        inputs=14726,
        base_generation=meta["generation"],
        factor_sha256=factor_digest,
    ), {"values": values, "market": market}


def lane_map(mask, pos, n):
    count, s = mask.shape
    if (
        mask.dtype != np.bool_
        or s > np.iinfo(np.int16).max
        or count != len(pos)
        or not count
        or pos[0] < 0
        or pos[-1] >= n
        or not (np.diff(pos) == 1).all()
    ):
        err("invalid slot source or causal join")
    width = max(16, int((mask.sum(1).max() + 15) // 16) * 16)
    lanes = np.full((n, width), s, dtype="i2")
    for i, j in enumerate(pos):
        ids = np.flatnonzero(mask[i])
        lanes[j, : len(ids)] = ids
    return lanes


def member(path, arr, verify_only, spec=None):
    if verify_only:
        verify(path, spec["sha256"])
        stored = np.load(path, mmap_mode="r", allow_pickle=False)
        if (
            stored.shape != arr.shape
            or stored.dtype != arr.dtype
            or not np.array_equal(stored.view("u1"), arr.view("u1"))
        ):
            err("reconstructed bytes differ: " + path.name)
        return spec
    with path.open("xb") as f:
        np.save(f, arr, allow_pickle=False)
    return {"sha256": sha256_file(path), "shape": list(arr.shape), "dtype": str(arr.dtype)}


def bind(root, manifest, clock, receipt, digest, verify_only, existing):
    doc = read(verify(receipt, digest))
    account = Path(doc["root"])
    spec = read(verify(account / "manifest.json", doc["manifest_sha256"]))
    c = spec["metadata"]["decision_clock_contract"]
    if (
        c["decision_time"].replace(":", "") != clock
        or c["feature_clock"] != "completed_prior_session_zero_current_cash_open_gap"
    ):
        err("incorrect clock or information set")

    def array(key):
        path = verify(account / (key + ".npy"), spec["arrays"][key]["sha256"])
        return np.load(path, mmap_mode="r", allow_pickle=False)

    mask = array("candidate_mask")
    x = array("candidate_features")
    days = array("dates").astype("datetime64[D]")
    axis = np.asarray(manifest["dates"], dtype="datetime64[D]")
    pos = np.searchsorted(axis, days) - 1
    lanes = lane_map(mask, pos, len(axis))
    if pos[-1] + 1 >= len(axis) or not np.array_equal(axis[pos + 1], days):
        err("candidate days do not align to source")
    if x.shape[:2] != mask.shape or x.shape[2] < 24:
        err("incorrect derivative context")
    for j in range(0, len(days), 64):
        v = x[j : j + 64][mask[j : j + 64]]
        ids = v[:, 18]
        if (
            not np.isfinite(v).all()
            or not (
                (ids >= -1) & (ids < manifest["arrays"]["values"]["shape"][1]) & (ids == np.floor(ids))
            ).all()
        ):
            err("invalid underlying symbol address")
    slots = member(root / (clock + "-lanes.npy"), lanes, verify_only, existing.get("lanes"))
    return dict(
        manifest,
        execution="tw_stock_context_futures_portfolio",
        clock=clock,
        source_sha=sha256_file(root / "manifest.json"),
        date_sha256=axis_hash(days),
        slot_sha256=axis_hash(spec["metadata"]["symbols"]),
        snapshot_sha256=doc["manifest_sha256"],
        slot_count=mask.shape[1],
        first_row=int(pos[0]),
        decision_rows=len(days),
        lanes=slots,
        visible=int(mask.sum()),
        join_index=18,
        features_sha256=spec["arrays"]["candidate_features"]["sha256"],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("base", "factors", "output"):
        parser.add_argument("--" + key, type=Path, required=True)
    for key in ("base-sha256", "factors-sha256", "training-last"):
        parser.add_argument("--" + key, required=True)
    parser.add_argument(
        "--snapshot", nargs=3, action="append", default=[], metavar=("CLOCK", "RECEIPT", "SHA256")
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Read-only. Use the deployed bindings and compare every array.",
    )
    args = parser.parse_args()
    directory = args.output
    if not args.verify:
        directory.mkdir(parents=True, exist_ok=False)
    manifest, arrays = prepare(
        args.base, args.factors, args.base_sha256, args.factors_sha256, args.training_last
    )
    p = directory / "manifest.json"
    prior = read(p) if args.verify else {}
    if args.verify and any(prior.get(k) != v for k, v in manifest.items()):
        err("bank metadata drift")
    details = {
        k: member(directory / (k + ".npy"), a, args.verify, prior.get("arrays", {}).get(k))
        for k, a in arrays.items()
    }
    if args.verify:
        manifest = prior
    else:
        manifest.update(
            arrays=details,
            script=sha256_file(Path(__file__)),
            base_metadata_sha256=args.base_sha256,
            training_last=args.training_last,
            empirical="Research. Structural zeros are not evidence of observations.",
        )
        atomic_write_json(p, manifest)

    def binding(path, data):
        if args.verify:
            if data != read(path):
                err("binding differs: " + path.name)
        else:
            atomic_write_json(path, data)
        checked_source(path, sha256_file(path))
        return sha256_file(path)

    bound = {
        "cash0900": binding(
            directory / "cash0900.json",
            dict(
                manifest,
                execution="tw_day_trade",
                source_sha=sha256_file(p),
                clock="cash0900",
                slot_count=0,
            ),
        )
    }
    for c, path, h in args.snapshot:
        if c not in ("0845", "0900") or c in bound:
            err("expected unique futures clocks")
        m = directory / (c + "-verified.json")
        bound[c] = binding(
            m, bind(directory, manifest, c, Path(path), h, args.verify, read(m) if args.verify else {})
        )
    print(
        json.dumps(
            dict(
                mode="verified" if args.verify else "built",
                bound=bound,
                arrays=details,
                days=len(manifest["dates"]),
                script_sha256=sha256_file(Path(__file__)),
            )
        )
    )


if __name__ == "__main__":
    main()
