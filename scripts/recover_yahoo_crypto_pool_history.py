"""Recover pool-level daily USD candles for a finite list of damaged Yahoo assets."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
from datetime import UTC, date, datetime, timedelta
import fcntl
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import time
from urllib.error import HTTPError, URLError

import polars as pl

from downloader.artifact_io import atomic_write_bytes, atomic_write_json, atomic_write_parquet, sha256_file
from downloader.common import load_env_file
from downloader.download_crypto_keyed_context import HttpClient
from stockagent.data_sync.workspace_source_handoff import guard_locked_path, guard_path

CONTRACT = "yahoo_crypto_geckoterminal_pool_recovery_v1"
SOURCE = "https://api.coingecko.com/api/v3/onchain"
NETWORKS = {
    "ethereum": "eth", "linea": "linea", "solana": "solana", "base": "base",
    "binance-smart-chain": "bsc", "optimistic-ethereum": "optimism",
    "arbitrum-one": "arbitrum", "cronos": "cro", "iotex": "iotex", "somnia": "somnia",
}
TOKEN_KEY = ("network", "pool_address", "token_address", "event_date")


def _address(value):
    return value.lower() if isinstance(value, str) and value.startswith("0x") else value


def _closed_candles(body, *, asset, network, pool, token, side, through):
    # Inverted pool charts may return the selected quote token as meta.base.
    # The request pins the mint/contract itself and the pool discovery pins its side.
    if not any(_address(meta.get("address")) == _address(token)
               and meta.get("coingecko_coin_id") == asset["id"]
               for meta in body["meta"].values() if isinstance(meta, dict)):
        raise ValueError("provider candle identity differs from the selected token")
    records = {}
    for stamp, opening, high, low, closing, volume in body["data"]["attributes"]["ohlcv_list"]:
        if type(stamp) is not int or stamp % 86400:
            raise ValueError("OHLCV date is not a UTC daily candle")
        day = datetime.fromtimestamp(stamp, UTC).date()
        if day > through:
            continue
        if (not all(type(x) in (float, int) and math.isfinite(x) for x in (opening, high, low, closing, volume))
                or volume < 0 or not 0 < low <= min(opening, closing) <= max(opening, closing) <= high):
            raise ValueError("invalid candle envelope or volume")
        if stamp in records:
            raise ValueError("duplicate pool candle date")
        records[stamp] = dict(event_date=day, asset_id=asset["id"], yahoo_symbol=asset["yahoo_symbol"],
            network=network, pool_address=pool, token_address=token, token_side=side,
            currency="usd", open=opening, high=high, low=low, close=closing, volume_usd=volume)
    return [records[stamp] for stamp in sorted(records)]


def _select_pool(client, headers, asset):
    candidates, sources = [], []
    for platform, token in asset["platforms"].items():
        network = NETWORKS.get(platform)
        if not network or not token or not token.isalnum():
            continue
        path = f"/networks/{network}/tokens/{token}/pools"
        try:
            body, _ = client.get_json(SOURCE + path, profile_name="coingecko_demo", headers=headers)
        except HTTPError as error:
            if error.code == 404:
                sources.append({"endpoint": path, "status": "http_404"})
                continue
            raise
        sources.append({"endpoint": path, "payload": body})
        for pool in body["data"]:
            for side in ("base", "quote"):
                actual = pool["relationships"][side + "_token"]["data"]["id"]
                if _address(actual.removeprefix(network + "_")) != _address(token):
                    continue
                attrs = pool["attributes"]
                address = attrs["address"]
                if not address.isalnum():
                    continue
                reserve = float(attrs.get("reserve_in_usd") or 0)
                volume = float((attrs.get("volume_usd") or {}).get("h24") or 0)
                if math.isfinite(reserve) and reserve >= 0 and math.isfinite(volume):
                    candidates.append((volume, reserve, network, token, address, side))
    return (max(candidates)[2:] if candidates else None), sources


def _recover_one(asset, client, headers, root, through, catalog_sha):
    code = asset["code"]
    plan = {"asset": asset, "through": through.isoformat(), "catalog_sha256": catalog_sha}
    receipt = root / "receipts" / f"{code}.json"
    if receipt.is_file():
        previous = json.loads(receipt.read_bytes())
        if (previous.get("plan") == plan and previous.get("status") == "available"
                and all(sha256_file(root / previous[k]["path"]) == previous[k]["sha256"]
                        for k in ("parquet", "raw"))):
            return previous
    try:
        pool, sources = _select_pool(client, headers, asset)
        if pool is None:
            return {"code": code, "status": "no_identified_pool", "plan": plan}
        network, token, address, side = pool
        path = f"/networks/{network}/pools/{address}/ohlcv/day"
        query = dict(aggregate=1, limit=1000, token=token, currency="usd", include_empty_intervals="false",
                     before_timestamp=int(datetime.combine(through + timedelta(days=1), datetime.min.time(), UTC).timestamp()) - 1)
        body, _ = client.get_json(SOURCE + path, profile_name="coingecko_demo", headers=headers, params=query)
        records = _closed_candles(body, asset=asset, network=network, pool=address, token=token,
                                  side=side, through=through)
    except HTTPError as error:
        return {"code": code, "status": f"http_{error.code}", "plan": plan}
    except (URLError, TimeoutError, ValueError, KeyError) as error:
        return {"code": code, "status": f"invalid_or_unavailable:{type(error).__name__}", "plan": plan}
    capture = json.dumps(dict(pool_sources=sources, candle_source=path, query=query, candles=body),
                         sort_keys=True, separators=(",", ":")).encode()
    capture_sha = hashlib.sha256(capture).hexdigest()
    raw = root / "raw" / f"{capture_sha}.json.gz"
    if not raw.exists():
        atomic_write_bytes(raw, gzip.compress(capture, mtime=0))
    if gzip.decompress(raw.read_bytes()) != capture:
        raise ValueError("immutable pool response hash conflict")
    if not records:
        return {"code": code, "status": "no_closed_candles", "plan": plan}
    frame = pl.DataFrame(records)
    target = root / "normalized" / code / f"{capture_sha}.parquet"
    stamp = datetime.now(UTC).isoformat()
    if not target.exists():
        atomic_write_parquet(target, frame.with_columns(pl.lit(stamp).alias("observed_at_utc")))
    actual = pl.read_parquet(target)
    if not actual.select(frame.columns).equals(frame) or actual.select(TOKEN_KEY).n_unique() != frame.height:
        raise ValueError("pool candle independent readback differs")
    evidence = lambda path: dict(path=str(path.relative_to(root)), sha256=sha256_file(path))
    payload = dict(contract=CONTRACT, code=code, status="available", plan=plan, rows=frame.height,
                   first=str(records[0]["event_date"]), last=str(records[-1]["event_date"]),
                   raw=evidence(raw), parquet=evidence(target), quote_currency="usd",
                   observed_at_utc=stamp, source_grain="onchain_pool_ohlcv_1d_utc")
    atomic_write_json(receipt, payload, durable=True)
    return payload


def recover(root, catalog_root, symbols, gaps, client, headers, *, through):
    catalog = json.loads((catalog_root / "latest/coingecko_asset_catalog.json").read_bytes())
    raw = gzip.decompress(Path(catalog["raw_path"]).read_bytes())
    if hashlib.sha256(raw).hexdigest() != catalog["raw_sha256"]:
        raise ValueError("CoinGecko catalog raw hash differs")
    names = {r["code"]: r for r in csv.DictReader(symbols.read_text().splitlines())}
    missing = json.loads(gaps.read_bytes())["results"]
    mapping = {}
    for item in json.loads(raw):
        key = (item.get("name", "").casefold(), item.get("symbol", "").casefold())
        mapping.setdefault(key, []).append(item)
    candidates, results = [], {}
    for source in missing:
        code, symbol = source["code"], source["yahoo_symbol"]
        name = names[code]
        if not code.isalnum() or name["yahoo_symbol"] != symbol:
            raise ValueError("Yahoo catalog identity differs from the repair scope")
        choices = mapping.get((name["name"].casefold(), symbol.removesuffix("-USD").casefold()), [])
        if len(choices) != 1:
            results[code] = dict(code=code, status="ambiguous_asset_identity" if choices else "unmapped_asset_identity")
            continue
        match = choices[0]
        candidates.append(dict(code=code, yahoo_symbol=symbol, id=match["id"], platforms=match["platforms"]))
    guard_path(root)
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".download.lock").open("a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        guard_locked_path(root, lock)
        started = time.monotonic()

        def publish(state):
            observed = datetime.now(UTC)
            success = [item for item in results.values() if item["status"] == "available"]
            elapsed = time.monotonic() - started
            attempts = len(results) - (len(missing) - len(candidates))
            seconds = round((len(missing) - len(results)) * elapsed / attempts) if (
                state == "running" and attempts > 0) else None
            report = dict(contract=CONTRACT, state=state, observed_at_utc=observed.isoformat(),
                          target=len(missing), checked=len(results), available=len(success),
                          rows=sum(item["rows"] for item in success), elapsed_seconds=round(elapsed, 2),
                          estimated_finish_at_utc=(observed + timedelta(seconds=seconds)).isoformat()
                          if seconds is not None else None, results=list(results.values()),
                          original_yahoo_files_replaced=0)
            atomic_write_json(root / "progress.json", report)
            return report

        publish("running")
        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs = {pool.submit(_recover_one, asset, client, headers, root, through, catalog["raw_sha256"]): asset
                    for asset in candidates}
            for future in as_completed(jobs):
                result = future.result()
                results[result["code"]] = result
                publish("running")
        return publish("checked")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gaps", type=Path, required=True)
    parser.add_argument("--through", type=date.fromisoformat, default=datetime.now(UTC).date() - timedelta(days=1))
    args = parser.parse_args()
    if args.through >= datetime.now(UTC).date():
        parser.error("through must be a closed UTC day")
    load_env_file(Path(".env"), allowed_names={"COINGECKO_DEMO_API_KEY"})
    key = os.getenv("COINGECKO_DEMO_API_KEY", "").strip()
    if not key:
        raise ValueError("CoinGecko Demo credential unavailable")
    report = recover(Path("data_crypto_historical_public/recovery/yahoo_pool_daily"),
        Path("data_crypto_reference"), Path("configs/fallback_crypto_symbols.csv"), args.gaps,
        HttpClient(max_retries=0, retry_base=1), {"x-cg-demo-api-key": key}, through=args.through)
    print(json.dumps({key: value for key, value in report.items() if key != "results"}))


if __name__ == "__main__":
    main()
