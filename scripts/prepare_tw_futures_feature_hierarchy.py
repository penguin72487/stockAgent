"""Build a clock-safe, native-grain companion to an enrolled final-fold futures panel."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
import numpy as np
import polars as pl
from downloader.artifact_io import sha256_file, atomic_write_json
from stockagent.data.futures_feature_hierarchy import (
    CONTRACT,
    SECTORS,
    VENUE_FEATURES,
    SECTOR_FEATURES,
    CALENDAR_HORIZONS,
    axis_hash,
    calendar_values,
)
from stockagent.data.polars_io import read_parquet as read_source_parquet


def read(p):
    return json.loads(Path(p).read_bytes())


def pinned(p):
    return {"path": str(Path(p).resolve()), "sha256": sha256_file(Path(p))}


def frozen_daily(base, name, sources):
    # This published single-file generation already covers the fixed study cutoff.
    # A current mutable provider pointer is never an input to a checkpoint.
    p = base / (name + ".parquet")
    doc = read(p.with_suffix(".parquet.source.json"))
    saved = doc["preserved_legacy"]
    info = pinned(p)
    if info["sha256"] != saved["sha256"]:
        raise ValueError(f"preserved provider generation changed: {p}")
    sources[name] = info
    return pl.scan_parquet(p)


def number(name):
    return (
        pl.col(name)
        .cast(pl.String)
        .str.replace_all(",", "")
        .cast(pl.Float64, strict=False)
    )


def rows(days, strings):
    d = np.asarray(strings, dtype="datetime64[D]")
    i = np.searchsorted(days, d)
    valid = (i < len(days)) & (days[np.minimum(i, len(days) - 1)] == d)
    return i, valid


def expanding_scale(x):
    x = x.astype(np.float64)
    seen = np.isfinite(x) & (x != 0)
    y = np.where(seen, x, 0)
    ss = np.cumsum(y * y, axis=0)
    nn = np.cumsum(seen, axis=0)
    ss[1:] = ss[:-1].copy()
    nn[1:] = nn[:-1].copy()
    ss[0] = 0
    nn[0] = 0
    scale = np.sqrt(ss / np.maximum(nn, 1))
    return (
        np.arcsinh(np.divide(y, scale, out=np.zeros_like(y), where=scale > 1e-12))
        .clip(-6, 6)
        .astype("float32")
    )


def price_cube(base, days, symbols, sources):
    ids = pl.DataFrame({"symbol": symbols, "s": np.arange(len(symbols), dtype="int32")})
    close = np.full((len(days), len(symbols)), np.nan, np.float32)
    venue = np.zeros(close.shape, np.uint8)
    conflict = np.zeros_like(venue, dtype=bool)
    for v, (name, c, p) in enumerate(
        [
            ("twse_daily_ohlcv", "證券代號", "收盤價"),
            ("tpex_daily_ohlcv", "代號", "收盤"),
        ],
        1,
    ):
        source = frozen_daily(base, name, sources)
        frame = (
            source.select(
                "date",
                pl.col(c).cast(pl.String).str.strip_chars().alias("symbol"),
                number(p).alias("px"),
            )
            .filter(
                pl.col("date").is_between(pl.lit(str(days[0])), pl.lit(str(days[-1])))
            )
            .join(ids.lazy(), on="symbol", how="inner")
            .group_by("date", "s")
            .agg(
                pl.when(pl.col("px").drop_nulls().n_unique() == 1)
                .then(pl.col("px").drop_nulls().first())
                .otherwise(None)
                .alias("px")
            )
            .collect()
        )
        di, keep = rows(days, frame["date"].to_numpy())
        si = frame["s"].to_numpy()[keep]
        di = di[keep]
        conflict[di, si] |= venue[di, si] != 0
        venue[di, si] = v
        px = frame["px"].to_numpy()[keep]
        close[di, si] = np.where(px > 0, px, np.nan)
    venue[conflict] = 0
    close[conflict] = np.nan
    ret = np.full_like(close, np.nan)
    good = (
        (venue[:-1] == venue[1:])
        & (venue[1:] != 0)
        & np.isfinite(close[1:])
        & np.isfinite(close[:-1])
    )
    ret[1:] = np.where(good, np.log(close[1:] / close[:-1]), np.nan)
    # Bounded descriptive factors; these returns never enter the account ledger.
    return venue, np.clip(ret, -0.15, 0.15)


def sector_history(base, days, sources):
    s = frozen_daily(base, "twse_market_index", sources)
    aliases = {v[1] + "類指數": i for i, v in enumerate(SECTORS.values(), 1) if v[1]}
    aliases["觀光類指數"] = list(SECTORS).index("16") + 1
    aliases["發行量加權股價指數"] = 0
    frame = (
        s.select("date", "指數", "_table_title", number("收盤指數").alias("px"))
        .filter(
            pl.col("_table_title").str.contains("價格指數")
            & pl.col("指數").is_in(list(aliases))
            & pl.col("date").is_between(pl.lit(str(days[0])), pl.lit(str(days[-1])))
        )
        .with_columns(
            pl.col("指數")
            .replace_strict(aliases, return_dtype=pl.Int32)
            .alias("sector")
        )
        .group_by("date", "sector")
        .agg(
            pl.when(pl.col("px").drop_nulls().n_unique() == 1)
            .then(pl.col("px").drop_nulls().first())
            .otherwise(None)
            .alias("px")
        )
        .collect()
    )
    px = np.full((len(days), len(SECTORS) + 1), np.nan, np.float32)
    di, ok = rows(days, frame["date"].to_numpy())
    si = frame["sector"].to_numpy()[ok]
    px[di[ok], si] = frame["px"].to_numpy()[ok]
    px[px <= 0] = np.nan
    returns = np.full_like(px, np.nan)
    returns[1:] = np.log(px[1:] / px[:-1])
    return returns


def market_states(venue, returns):
    state = np.zeros((len(returns), 3, len(VENUE_FEATURES)), np.float32)
    for v in (1, 2):
        ok = (venue == v) & np.isfinite(returns)
        count = ok.sum(1)
        y = np.where(ok, returns, 0.0)
        n = np.maximum(1, count)
        mean = y.sum(1, dtype=np.float64) / n
        std = np.sqrt(np.maximum(0, (y * y).sum(1, dtype=np.float64) / n - mean**2))
        state[:, v] = np.stack(
            (
                mean * 100,
                std * 100,
                (y > 0).sum(1) / n,
                np.log1p(count) / 10,
                count > 0,
            ),
            axis=-1,
        )
    return state


def industry_states(ret):
    ok = np.isfinite(ret)
    y = np.where(ok, ret, 0.0).astype(np.float64)

    def rolling(a, n):
        sums = np.r_[np.zeros_like(a[:1]), np.cumsum(a, axis=0)]
        return sums[1:] - sums[np.maximum(0, np.arange(1, len(a) + 1) - n)]

    n5 = np.maximum(1, rolling(ok, 5))
    n20 = rolling(ok, 20)
    a = np.stack(
        (
            100 * y,
            100 * rolling(y, 5) / n5,
            100 * rolling(y, 20) / np.maximum(1, n20),
            100 * np.sqrt(np.maximum(0, rolling(y * y, 20) / np.maximum(1, n20))),
            ok,
            n20 / 20,
        ),
        axis=-1,
    ).astype(np.float32)
    a[:, 0] = 0
    return a


def pairwise_sector_exposure(stock, sector):
    """Largest positive trailing residual correlation; 40 jointly observed returns required."""
    a = np.isfinite(stock).astype("float64")
    b = np.isfinite(sector).astype("float64")
    x = np.nan_to_num(stock).astype("float64")
    y = np.nan_to_num(sector).astype("float64")
    n = a.T @ b
    nx = np.maximum(1, n)
    sx = x.T @ b
    sy = a.T @ y
    cov = x.T @ y - sx * sy / nx
    varx = (x * x).T @ b - sx * sx / nx
    vary = a.T @ (y * y) - sy * sy / nx
    den = np.sqrt(np.maximum(0, varx) * np.maximum(0, vary))
    corr = np.divide(
        cov, den, out=np.full_like(cov, -np.inf), where=(den > 1e-8) & (n >= 40)
    )
    return np.where(corr.max(1) >= 0.15, 1 + np.argmax(corr, axis=1), 0).astype("uint8")


def official_membership(base, finlab, days, symbols, venues, sources):
    label = {v[0]: i for i, v in enumerate(SECTORS.values(), 1)}
    for alias, code in (
        ("金融業", "17"),
        ("觀光事業", "16"),
        ("其他業", "20"),
        ("電子零組件", "28"),
        ("綠能環保業", "35"),
        ("數位雲端業", "36"),
        ("運動休閒業", "37"),
        ("居家生活業", "38"),
    ):
        label[alias] = list(SECTORS).index(code) + 1
    ids = {name: i for i, name in enumerate(symbols)}
    events = []
    (rec,) = finlab.glob("receipts/security_categories_history-*.json")
    receipt = read(rec)
    p = finlab / receipt["parquet_path"]
    if sha256_file(p) != receipt["sha256"]:
        raise ValueError("FinLab native receipt mismatch")
    sources["finlab_disclosed_changes"] = pinned(p)
    df = read_source_parquet(p).filter(pl.col("source_kind") == "official_change")
    import re

    for row in df.to_dicts():
        v = {"sii": 1, "otc": 2}.get(row["market"])
        sym = row["symbol"]
        url = row["source_url"]
        if (
            v is None
            or sym not in ids
            or not re.match(
                r"^https://(?:www\.twse\.com\.tw|(?:www|dsp)\.tpex\.org\.tw)/",
                url or "",
            )
        ):
            continue
        if not row["announced_on"] or not row["effective_on"]:
            continue
        # A date-only public announcement can be used from the following civil day.
        ann = np.datetime64(row["announced_on"].date()) + 1
        eff = np.datetime64(row["effective_on"].date())
        if ann < eff:
            events.append((ann, ids[sym], v, label.get(row["old_category"], 0)))
        events.append((max(ann, eff), ids[sym], v, label.get(row["category"], 0)))
    for venue, (table, sym, cat, release) in enumerate(
        (
            ("twse_listed_company_basic", "公司代號", "產業別", "出表日期"),
            (
                "tpex_basic_company",
                "SecuritiesCompanyCode",
                "SecuritiesIndustryCode",
                "Date",
            ),
        ),
        1,
    ):
        snap = (
            frozen_daily(base, table, sources)
            .select(
                pl.col(sym).cast(pl.String).alias("symbol"),
                pl.col(cat).cast(pl.String).alias("category"),
                pl.col(release).cast(pl.String).alias("printed"),
                pl.col("_downloaded_at_utc").cast(pl.String).alias("captured"),
            )
            .unique()
            .collect()
        )
        for r in snap.iter_rows(named=True):
            k = ids.get(r["symbol"])
            pdate = r["printed"] or ""
            stamp = r["captured"]
            if k is None or not re.fullmatch(r"\d{7}", pdate) or not stamp:
                continue
            available = max(
                np.datetime64(f"{int(pdate[:3]) + 1911}-{pdate[3:5]}-{pdate[5:7]}") + 1,
                np.datetime64(
                    (datetime.fromisoformat(stamp).astimezone(timezone.utc)).date()
                )
                + 2,
            )
            code = (r["category"] or "").zfill(2)
            events.append(
                (
                    available,
                    k,
                    venue,
                    list(SECTORS).index(code) + 1 if code in SECTORS else 0,
                )
            )
    # Preserve conflicts as unknown. Never extrapolate backwards from a later roster.
    daily = {}
    for d, k, v, g in events:
        if d > days[-1]:
            continue
        key = (int(np.searchsorted(days, d)), k, v)
        daily[key] = g if key not in daily or daily[key] == g else 0
    state = np.zeros((3, len(symbols)), np.uint8)
    out = np.zeros(venues.shape, np.uint8)
    grouped = {}
    for (i, k, v), g in sorted(daily.items()):
        grouped.setdefault(i, []).append((v, k, g))
    for i in range(len(days)):
        for v, k, g in grouped.get(i, ()):
            state[v, k] = g
        out[i] = state[venues[i], np.arange(len(symbols))]
    return out, len(daily)


def build(axes, base, finlab, dest):
    if dest.exists():
        raise FileExistsError(dest)
    fs = read(axes / "factor-source.json")
    schema = read(axes / "channels.json")
    days = np.asarray(fs["dates"], dtype="datetime64[D]")
    decision = np.load(axes / "decision-dates.npy").astype("datetime64[D]")
    ix, ok = rows(days, decision)
    assert (
        ok.all()
        and ix.min() > 0
        and fs["feature_lag"] == 1
        and np.all(np.diff(days) > np.timedelta64(0, "D"))
    )
    syms = read(axes / "stock-symbols.json")
    assert len(set(syms)) == len(syms)
    sources = {
        "stock_panel": dict(path=fs["path"], sha256=fs["sha256"]),
        "feature_dictionary_sha256": fs["dictionary_sha256"],
    }
    if sha256_file(axes / "common.npy") != fs["common"]["sha256"]:
        raise ValueError("shared input array changed")
    common = expanding_scale(np.load(axes / "common.npy", allow_pickle=False))[ix - 1]
    import csv

    with (axes / "panel-catalog.csv").open() as f:
        scopes = {r["name"]: r["scope"] for r in csv.DictReader(f)}
    global_idx = [
        i for i, n in enumerate(schema["common_channels"]) if scopes[n] == "global"
    ]
    taiwan_idx = [
        i for i, n in enumerate(schema["common_channels"]) if scopes[n] == "market"
    ]
    assert len(global_idx) + len(taiwan_idx) == common.shape[1]
    venue, ret = price_cube(base, days, syms, sources)
    market = market_states(venue, ret)
    sector = sector_history(base, days, sources)
    sector_state = industry_states(sector)
    ex_venue = venue[ix - 1]
    hard, changes = official_membership(base, finlab, decision, syms, ex_venue, sources)
    stock_res = ret - np.take_along_axis(market[:, :, 0], venue, axis=1) / 100
    index_res = sector[:, 1:] - sector[:, :1]
    soft = np.zeros_like(hard)
    months = decision.astype("datetime64[M]")
    last = None
    for i, month in enumerate(months):
        if last != month:
            stop = ix[i]
            window = slice(max(0, stop - 126), stop)
            exposure = pairwise_sector_exposure(stock_res[window], index_res[window])
            last = month
        soft[i] = np.where(ex_venue[i] > 0, exposure, 0)
    merged = np.where(hard > 0, hard, soft)
    perm = np.zeros_like(merged)
    import hashlib

    order = np.argsort([hashlib.sha256(n.encode()).hexdigest() for n in syms])
    for i in range(len(perm)):
        for v in (1, 2):
            subset = order[(ex_venue[i, order] == v) & (merged[i, order] > 0)]
            perm[i, subset] = np.roll(merged[i, subset], 1)
    outputs = dict(
        global_values=common[:, global_idx],
        taiwan_values=common[:, taiwan_idx],
        venue_values=market[ix - 1],
        sector_values=sector_state[ix - 1],
        calendar=calendar_values(decision),
        venue_ids=ex_venue,
        official_ids=hard,
        exposure_ids=soft,
        permuted_ids=perm,
    )
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as temp:
        stage = Path(temp) / "publication"
        stage.mkdir()
        arr = {}
        for name, value in outputs.items():
            p = stage / (name + ".npy")
            np.save(p, np.ascontiguousarray(value), allow_pickle=False)
            arr[name] = dict(
                shape=list(value.shape), dtype=value.dtype.str, sha256=sha256_file(p)
            )
        per_year = {}
        for yr in np.unique(decision.astype("datetime64[Y]")):
            take = decision.astype("datetime64[Y]") == yr
            per_year[str(yr)] = dict(
                decisions=int(take.sum()),
                prior_venue_stock_days=int((ex_venue[take] > 0).sum()),
                disclosed_sector_stock_days=int((hard[take] > 0).sum()),
                proxy_only_stock_days=int(((hard[take] == 0) & (soft[take] > 0)).sum()),
                unknown_stock_days_with_venue=int(
                    ((ex_venue[take] > 0) & (merged[take] == 0)).sum()
                ),
            )
        atomic_write_json(
            stage / "manifest.json",
            dict(
                contract=CONTRACT,
                dates=len(decision),
                stocks=len(syms),
                first=str(decision[0]),
                last=str(decision[-1]),
                date_sha256=axis_hash(decision),
                symbol_sha256=axis_hash(syms),
                arrays=arr,
                sources=sources,
                roster_events=changes,
                coverage=per_year,
                global_channels=[schema["common_channels"][i] for i in global_idx],
                taiwan_channels=[schema["common_channels"][i] for i in taiwan_idx],
                venue_channels=VENUE_FEATURES,
                sector_channels=SECTOR_FEATURES,
                sectors=SECTORS,
                calendar_horizons=list(CALENDAR_HORIZONS),
                exposure_model="monthly; prior 126 sessions; venue-residual price return versus TAIEX residual sector index; minimum 40 shared observations and correlation >= 0.15",
                parent_historical_point_in_time=fs["historical_point_in_time"],
                research_only=True,
                created_at=datetime.now(timezone.utc).isoformat(),
            ),
        )
        os.rename(stage, dest)
    return dest / "manifest.json"


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--axes", type=Path, required=True)
    parser.add_argument("--public", type=Path, required=True)
    parser.add_argument("--finlab", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    a = parser.parse_args()
    print(build(a.axes, a.public, a.finlab, a.output))
