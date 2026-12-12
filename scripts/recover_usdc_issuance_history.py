"""Read Ethereum USDC issuance from finalized ERC-20 logs and reconcile supply."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
import fcntl
import gzip
import hashlib
from itertools import batched
import json
from pathlib import Path
import re
from time import monotonic

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from downloader.artifact_io import atomic_write_bytes, atomic_write_json, atomic_write_parquet, sha256_file
from downloader.common import SharedRateLimiter, retry_delay_seconds
from stockagent.data_sync.workspace_source_handoff import guard_locked_path, guard_path

CONTRACT = "ethereum_usdc_zero_address_issuance_v1"
RPC_URL = "https://eth-mainnet.g.alchemy.com/public"
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
ZERO = "0x" + "0" * 64
WORD = re.compile(r"0x[0-9a-f]{64}")
WINDOW_BLOCKS = 100  # Public endpoint's verified eth_getLogs maximum.
INDEX_URL = "https://api.etherscan.io/v2/api"
INDEX_PAGE_ROWS = 1_000
INDEX_RANGE_CONTRACT = "ethereum_usdc_indexed_issuance_range_v1"
SCHEMA = pa.schema([
    ("event_date", pa.date32()), ("chain_id", pa.int32()), ("blockchain", pa.string()),
    ("asset_symbol", pa.string()), ("token_address", pa.string()), ("supply_direction", pa.string()),
    ("transfer_count", pa.int64()), ("exact_transaction_count", pa.int64()),
    ("amount_native", pa.decimal128(38, 6)), ("amount_usd", pa.float64()),
])


class Rpc:
    def __init__(self, root):
        self.root = root
        self.limiter = SharedRateLimiter(1, name="alchemy_public")

    def fetch(self, method, params, *, cache):
        request = dict(jsonrpc="2.0", id=1, method=method, params=params)
        key = hashlib.sha256(json.dumps([RPC_URL, request], sort_keys=True).encode()).hexdigest()
        path = self.root / "rpc" / f"{key}.json"
        if cache and path.is_file():
            document = json.loads(path.read_bytes())
            if document["request"] != request or document["url"] != RPC_URL:
                raise ValueError("cached RPC query identity differs")
            response = document["response"]
        else:
            for attempt in range(3):
                self.limiter.wait()
                try:
                    network = requests.post(RPC_URL, json=request, timeout=30)
                    network.raise_for_status()
                    response = network.json()
                except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as exc:
                    failed_response = exc.response
                    if attempt == 2 or (failed_response is not None and
                            failed_response.status_code not in {408, 429, 500, 502, 503, 504}):
                        raise
                    self.limiter.defer(retry_delay_seconds(attempt, base=1,
                        retry_after=failed_response.headers.get("Retry-After") if failed_response is not None else None))
                else:
                    break
            if not isinstance(response, dict) or response.get("id") != 1 or "result" not in response:
                raise ValueError("Ethereum RPC response incomplete")
            document = dict(url=RPC_URL, request=request, response=response)
            if cache:
                atomic_write_json(path, document, durable=True)
            else:
                # A moving RPC tag (for example finalized) must not replace
                # an observation referenced by a historical daily receipt.
                payload = (json.dumps(document, ensure_ascii=False, indent=2) + "\n").encode()
                digest = hashlib.sha256(payload).hexdigest()
                path = self.root / "rpc" / "observations" / f"{digest}.json"
                if not path.is_file():
                    atomic_write_bytes(path, payload, durable=True)
        if not isinstance(response, dict) or response.get("jsonrpc") != "2.0" or response.get("id") != 1:
            raise ValueError("Ethereum RPC envelope differs")
        return response["result"], path


class Explorer:
    """Use Etherscan's shared account limiter and retain key-free query evidence."""

    def __init__(self, root, key):
        from downloader.download_crypto_keyed_context import HttpClient

        self.client = HttpClient(max_retries=2, retry_base=1)
        self.root = root
        self.key = key

    def fetch(self, **params):
        params = {"chainid": 1, **params}
        key = hashlib.sha256(json.dumps([INDEX_URL, params], sort_keys=True).encode()).hexdigest()
        path = self.root / "etherscan" / f"{key}.json.gz"
        previous = path.with_suffix("")
        if path.is_file() or previous.is_file():
            evidence = path if path.is_file() else previous
            raw = gzip.decompress(evidence.read_bytes()) if evidence == path else evidence.read_bytes()
            stored = json.loads(raw)
            if stored["url"] != INDEX_URL or stored["query"] != params:
                raise ValueError("Cached Etherscan request differs")
            return stored["body"]["result"], evidence
        body, _ = self.client.get_json(INDEX_URL, profile_name="etherscan_free", params={**params, "apikey": self.key})
        result = body.get("result")
        empty_logs = (params["module"] == "logs" and result == [] and body.get("message") == "No records found")
        if body.get("status") != "1" and not empty_logs:
            raise ValueError("Etherscan did not return a verified result or a recognized empty page")
        raw = json.dumps(dict(url=INDEX_URL, query=params, body=body), separators=(",", ":")).encode()
        atomic_write_bytes(path, gzip.compress(raw, compresslevel=3, mtime=0), durable=True)
        return result, path

    def boundary(self, day):
        start = int(datetime.combine(day, time(), UTC).timestamp())
        # The last block before UTC midnight plus one is the first block of the day.
        number, evidence = self.fetch(module="block", action="getblocknobytime", timestamp=start - 1, closest="before")
        return int(number) + 1, evidence

    def events(self, first, end):
        combined = dict(topic1=ZERO, topic2=ZERO, topic0_1_opr="and", topic0_2_opr="and", topic1_2_opr="or")
        events, pins = self._event_pages(first, end, combined)
        if events is not None:
            return events, pins
        # Some index rows match only topic2 because the provider evaluates the
        # combined operators without grouping. Use exact two-topic requests.
        mint, mint_pins = self._event_pages(first, end, dict(topic1=ZERO, topic0_1_opr="and"), direction="mint")
        burn, burn_pins = self._event_pages(first, end, dict(topic2=ZERO, topic0_2_opr="and"), direction="burn")
        if any(mint[event] != burn[event] for event in mint.keys() & burn.keys()):
            raise ValueError("Etherscan directional queries disagree on identical event keys")
        return mint | burn, pins + mint_pins + burn_pins

    def _event_pages(self, first, end, topics, *, direction=None):
        events, pins = {}, []
        for page in range(1, 101):
            result, proof = self.fetch(module="logs", action="getLogs", address=USDC,
                fromBlock=first, toBlock=end - 1, page=page, offset=INDEX_PAGE_ROWS, topic0=TRANSFER, **topics)
            pins.append(proof)
            if direction is None and isinstance(result, list) and any(
                    row.get("topics") and row["topics"][0] != TRANSFER for row in result):
                return None, pins
            decoded = _events(result, first, end - 1, direction)
            if events.keys() & decoded.keys() or len(decoded) > INDEX_PAGE_ROWS:
                raise ValueError("Etherscan returned overlapping or oversized pages")
            events.update(decoded)
            if len(decoded) < INDEX_PAGE_ROWS:
                return events, pins
        raise ValueError("Etherscan pagination did not reach a terminal page")


def receipt_evidence_path(root: Path, item: dict) -> Path:
    """Resolve and verify a daily receipt's original immutable bytes."""
    digest = item["sha256"]
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("Invalid evidence digest")
    scope = root.resolve(strict=True)
    path = (scope / item["path"]).resolve()
    if not path.is_relative_to(scope):
        raise ValueError("Evidence path leaves its source root")
    if path.is_file() and sha256_file(path) == digest:
        return path
    final_request = dict(jsonrpc="2.0", id=1, method="eth_getBlockByNumber", params=["finalized", False])
    original_key = hashlib.sha256(json.dumps([RPC_URL, final_request], sort_keys=True).encode()).hexdigest()
    if path == scope / "rpc" / f"{original_key}.json":
        retained = scope / "rpc" / "observations" / f"{digest}.json"
        if retained.is_file() and sha256_file(retained) == digest:
            return retained
    raise ValueError("Exact receipt evidence could not be verified")


def _block(rpc, block, pins, *, cache=True):
    row, evidence = rpc.fetch("eth_getBlockByNumber", [hex(block) if type(block) is int else block, False],
                              cache=cache)
    pins.append(evidence)
    if not row or (type(block) is int and int(row["number"], 16) != block) or not WORD.fullmatch(row["hash"]):
        raise ValueError("Block number or hash not source verified")
    return row


def _eth_call(rpc, selector, block, pins):
    result, path = rpc.fetch("eth_call", [{"to": USDC, "data": selector}, hex(block)], cache=True)
    pins.append(path)
    if not isinstance(result, str) or not WORD.fullmatch(result):
        raise ValueError("USDC state is not an exact uint256")
    return int(result, 16)


def _log_page(rpc, left, right, direction):
    topics = [TRANSFER, ZERO] if direction == "mint" else [TRANSFER, None, ZERO]
    result, path = rpc.fetch("eth_getLogs", [
        dict(address=USDC, fromBlock=hex(left), toBlock=hex(right), topics=topics)
    ], cache=True)
    return _events(result, left, right, direction, raw_rpc=True), path


def _events(result, left, right, direction=None, *, raw_rpc=False):
    if not isinstance(result, list):
        raise ValueError("Source logs must be an array")
    events = {}
    for row in result:
        values = row["topics"]
        block_hash, tx, raw_amount = row["blockHash"], row["transactionHash"], row["data"]
        number = int(row["blockNumber"], 16)
        key = (block_hash, int(row["logIndex"], 16))
        required_zero = (values[1 if direction == "mint" else 2] == ZERO if direction and len(values) == 3
                         else ZERO in values[1:])
        if (row["address"].lower() != USDC or not left <= number <= right or
                (raw_rpc and row.get("removed") is not False)
                or len(values) != 3 or values[0] != TRANSFER
                or not all(WORD.fullmatch(value) for value in (block_hash, tx, raw_amount, *values[1:]))
                or not required_zero or key in events):
            raise ValueError("Ethereum Transfer identity, window or uniqueness verification failed")
        # Match the source SQL precedence when both addresses are zero.
        kind = "mint" if values[1] == ZERO else "burn"
        events[key] = (number, tx, kind, int(raw_amount, 16))
    return events


def recover(root: Path, day: date, first: int, end: int):
    if not 0 < first < end or day >= datetime.now(UTC).date():
        raise ValueError("An ordered finalized block range for a closed UTC date is required")
    root.mkdir(exist_ok=True, parents=True)
    guard_path(root)
    with (root / ".download.lock").open("a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        guard_locked_path(root, lock)
        return _recover_locked(root, day, first, end)


def _recover_locked(root, day, first, end, *, indexed=None, session=None, extra_pins=(), deployment=None):
    rpc = session[0] if session else Rpc(root)
    start = datetime.combine(day, time(), UTC)
    opened = int(start.timestamp())
    closed = opened + 86_400
    started = monotonic()
    windows = [] if indexed else [(left, min(end, left + WINDOW_BLOCKS) - 1, direction)
        for left in range(first, end, WINDOW_BLOCKS) for direction in ("mint", "burn")]
    pins, completed = list(extra_pins), 0

    def progress(state, rows=0):
        if indexed:
            return  # The indexed archive publishes its own date-based progress.
        checked = datetime.now(UTC)
        elapsed = monotonic() - started
        seconds = round((len(windows) - completed) * elapsed / completed) if (
            state == "running" and completed > 0) else None
        atomic_write_json(root / "progress.json", dict(contract=CONTRACT, state=state, day=str(day),
            observed_at_utc=checked.isoformat(), windows_complete=completed, windows_total=len(windows),
            estimated_finish_at_utc=(checked + timedelta(seconds=seconds)).isoformat() if seconds is not None else None,
            rows=rows, scope="ethereum_usdc_native_only"))

    progress("running")
    if session:
        _, latest, chain_pins = session
        pins.extend(chain_pins)
    else:
        latest = _ethereum_finalized(rpc, pins)
    if int(latest["number"], 16) < end:
        raise ValueError("Ethereum Mainnet finalized range not confirmed")
    headers = [_block(rpc, number, pins) for number in (first - 1, first, end - 1, end)]
    before, first_stamp, last_stamp, after = (int(row["timestamp"], 16) for row in headers)
    if not before < opened <= first_stamp <= last_stamp < closed <= after:
        raise ValueError("The explicit block range does not exactly cover the requested UTC date")
    for prior, next_ in ((headers[0], headers[1]), (headers[2], headers[3])):
        if next_["parentHash"] != prior["hash"]:
            raise ValueError("The date boundary headers do not link")
    decimals = _eth_call(rpc, "0x313ce567", end - 1, pins)
    if deployment and first <= deployment[0] < end:
        initial_code, proof = rpc.fetch("eth_getCode", [USDC, hex(first - 1)], cache=True)
        if initial_code != "0x":
            raise ValueError("The USDC address already had code before verified deployment")
        pins.extend([proof, *deployment[2]])
        supply_before = 0
    else:
        supply_before = _eth_call(rpc, "0x18160ddd", first - 1, pins)
    supply_after = _eth_call(rpc, "0x18160ddd", end - 1, pins)
    if decimals != 6:
        raise ValueError("USDC decimals differ from the canonical source contract")
    events = {}
    try:
        if indexed:
            events, pages = indexed.events(first, end)
            pins.extend(pages)
        else:
            with ThreadPoolExecutor(max_workers=3) as workers:
                for wave in batched(windows, 3):
                    for job in as_completed([workers.submit(_log_page, rpc, *window) for window in wave]):
                        page, evidence = job.result()
                        pins.append(evidence)
                        for key, event in page.items():
                            if key in events and events[key] != event:
                                raise ValueError("Duplicate canonical log key with contradictory values")
                            events[key] = event
                        completed += 1
                        if completed % 5 == 0:
                            progress("running")
    except (requests.RequestException, ValueError):
        progress("source_blocked")
        raise
    rows, totals = [], {"mint": 0, "burn": 0}
    for direction in totals:
        directed = [event for event in events.values() if event[2] == direction]
        totals[direction] = sum(event[3] for event in directed)
        if directed:
            rows.append(dict(event_date=day, chain_id=1, blockchain="ethereum", asset_symbol="USDC",
                             token_address=USDC, supply_direction=direction, transfer_count=len(directed),
                             exact_transaction_count=len({event[1] for event in directed}),
                             amount_native=Decimal(f"{totals[direction]}e-{decimals}"), amount_usd=None))
    if totals["mint"] - totals["burn"] != supply_after - supply_before:
        progress("unreconciled")
        raise ValueError("ERC-20 issue and burn totals differ from the contract supply change")
    files = [{"path": str(path.relative_to(root)), "sha256": sha256_file(path)} for path in sorted(set(pins))]
    generation = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    target = root / "normalized" / str(day) / f"{generation}.parquet"
    if not target.is_file():
        atomic_write_parquet(target, table)
    if not pq.read_table(target).equals(table):
        raise ValueError("Issuance parity failed after Parquet write")
    result = dict(contract=CONTRACT, state="reconciled", event_date=str(day), block_start=first,
        block_end_exclusive=end, rows=len(rows), event_logs=len(events), raw_integer_totals=totals,
        before=str(supply_before), after=str(supply_after), generation_sha256=generation,
        source_scope="Ethereum USDC Transfer events to/from zero address",
        log_provider="etherscan_v2" if indexed else "alchemy_public_rpc",
        amount_usd_verified=False, dune_partition_replaced=False,
        observed_at_utc=datetime.now(UTC).isoformat(), evidence=files,
        parquet_path=str(target.relative_to(root)), parquet_sha256=sha256_file(target),
        elapsed_seconds=round(monotonic() - started, 2))
    atomic_write_json(root / "receipts" / f"{day}.json", result, durable=True)
    progress("reconciled", rows=len(rows))
    return result


def _ethereum_finalized(rpc, pins):
    chain, evidence = rpc.fetch("eth_chainId", [], cache=False)
    pins.append(evidence)
    if chain != "0x1":
        raise ValueError("Ethereum Mainnet identity required")
    return _block(rpc, "finalized", pins, cache=False)


def _deployment(index, rpc):
    rows, proof = index.fetch(module="contract", action="getcontractcreation", contractaddresses=USDC)
    if len(rows) != 1 or rows[0]["contractAddress"].lower() != USDC:
        raise ValueError("The explorer did not identify the canonical USDC contract creation")
    record = rows[0]
    block = int(record["blockNumber"])
    pins = [proof]
    header = _block(rpc, block, pins)
    tx, proof = rpc.fetch("eth_getTransactionReceipt", [record["txHash"]], cache=True)
    if (not tx or tx["status"] != "0x1" or tx["contractAddress"].lower() != USDC
            or tx["transactionHash"] != record["txHash"] or tx["blockHash"] != header["hash"]
            or int(tx["blockNumber"], 16) != block or int(header["timestamp"], 16) != int(record["timestamp"])):
        raise ValueError("USDC deployment is not verified on Ethereum Mainnet")
    return block, datetime.fromtimestamp(int(record["timestamp"]), UTC).date(), [*pins, proof]


def _dune_covered_usdc_days(dune_root):
    from downloader.download_dune_crypto_history import _load_contracts
    from pyarrow import compute as pc

    query = "dune_stablecoin_issuance_daily_v1"
    cfg = Path(__file__).resolve().parents[1] / "configs/dune_crypto_queries.json"
    contract = _load_contracts(cfg, selected={query})[0]
    root = dune_root.resolve(strict=True)
    covered = set()
    for path in (root / "receipts" / query).glob("*.json"):
        try:
            receipt = json.loads(path.read_bytes())
            if (receipt.get("status") != "complete" or receipt.get("contract_id") != query
                    or receipt.get("sql_sha256") != contract.sql_sha256 or not receipt.get("execution_id")):
                continue
            parquet = Path(receipt["parquet_path"]).resolve(strict=True)
            if not parquet.is_relative_to(root / "normalized"):
                continue
            source = pq.ParquetFile(parquet)
            if source.metadata.num_rows != receipt.get("rows"):
                continue
            table = source.read(columns=["event_date", "blockchain", "token_address", "amount_native"])
            keep = pc.and_(pc.equal(table["blockchain"], "ethereum"), pc.equal(pc.utf8_lower(table["token_address"]), USDC))
            dates = table.filter(pc.and_(keep, pc.is_valid(table["amount_native"])))["event_date"].to_pylist()
            first = date.fromisoformat(receipt["window_start"])
            stop = date.fromisoformat(receipt["window_end_exclusive"])
            covered.update(day for day in map(lambda value: date.fromisoformat(str(value)), dates) if first <= day < stop)
        except (OSError, ValueError, TypeError, KeyError, pa.ArrowException):
            continue  # Unreadable canonical coverage remains in the worklist.
    return covered


def recover_indexed_range(root: Path, start: date, stop: date, key: str, *, dune_root=None):
    if not key or not start < stop <= datetime.now(UTC).date():
        raise ValueError("An Etherscan credential and a closed half-open UTC date range are required")
    root.mkdir(exist_ok=True, parents=True)
    guard_path(root)
    with (root / ".download.lock").open("a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        guard_locked_path(root, lock)
        return _indexed_range_locked(root, start, stop, key, dune_root)


def _indexed_range_locked(root, start, stop, key, dune_root):
    covered_dune = _dune_covered_usdc_days(dune_root) if dune_root else set()
    all_days = [start + timedelta(days=step) for step in range((stop - start).days)]
    work = [day for day in all_days if day not in covered_dune]
    current_day, results, todo = None, {}, []
    for day in work:
        path = root / "receipts" / f"{day}.json"
        try:
            entry = json.loads(path.read_bytes())
            parquet = (root / entry["parquet_path"]).resolve(strict=True)
            cached = (entry.get("contract") == CONTRACT and entry.get("state") == "reconciled"
                and entry.get("event_date") == str(day) and parquet.is_relative_to((root/"normalized"/str(day)).resolve())
                and sha256_file(parquet) == entry.get("parquet_sha256"))
        except (OSError, ValueError, TypeError, KeyError):
            cached = False
        if cached:
            results[day] = entry
        else:
            todo.append(day)
    started = monotonic()
    measured = 0

    def report(state):
        stamp = datetime.now(UTC)
        elapsed = monotonic() - started
        wait = timedelta(seconds=elapsed / measured * (len(todo) - measured)) if measured and state == "running" else None
        value = dict(contract=INDEX_RANGE_CONTRACT, state=state, observed_at_utc=stamp.isoformat(),
            first=str(start), last=str(stop - timedelta(days=1)), current_day=str(current_day) if current_day else None,
            days_total=len(work), days_already_in_dune=len(all_days) - len(work),
            days_reconciled=len(results), rows=sum(r["rows"] for r in results.values()),
            event_logs=sum(r["event_logs"] for r in results.values()), elapsed_seconds=round(elapsed, 2),
            estimated_finish_at_utc=(stamp + wait).isoformat() if wait else None,
            oldest_verified=str(min(results)) if results else None, newest_verified=str(max(results)) if results else None)
        atomic_write_json(root / "range_progress.json", value)
        return value

    report("running")
    try:
        if todo:
            rpc, index, pins = Rpc(root), Explorer(root, key), []
            session = (rpc, _ethereum_finalized(rpc, pins), pins)
            deployment = _deployment(index, rpc) if dune_root else None
            if deployment and todo[0] < deployment[1]:
                raise ValueError("Requested date precedes the canonical USDC contract deployment")
            boundaries = {}
            for day in todo:
                current_day = day
                next_day = day + timedelta(days=1)
                for limit in (day, next_day):
                    if limit not in boundaries:
                        boundaries[limit] = index.boundary(limit)
                first, left = boundaries[day]
                end, right = boundaries[next_day]
                results[day] = _recover_locked(root, day, first, end, indexed=index, session=session,
                                               extra_pins=(left, right), deployment=deployment)
                measured += 1
                report("running")
    except Exception:
        report("source_blocked")
        raise
    summary = report("reconciled")
    atomic_write_json(root / "completed_ranges" / f"{start}_{stop}.json", summary, durable=True)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument("--date", type=date.fromisoformat)
    scope.add_argument("--indexed-start", type=date.fromisoformat)
    parser.add_argument("--first-block", type=int)
    parser.add_argument("--end-block-exclusive", type=int)
    parser.add_argument("--indexed-stop", type=date.fromisoformat)
    parser.add_argument("--dune-covered-root", type=Path)
    args = parser.parse_args()
    root = Path("data_crypto_historical_public/recovery/ethereum_usdc_issuance")
    if args.indexed_start:
        import os
        from dotenv import load_dotenv

        if not args.indexed_stop:
            parser.error("--indexed-start requires --indexed-stop")
        load_dotenv()
        result = recover_indexed_range(root, args.indexed_start, args.indexed_stop,
            os.getenv("ETHERSCAN_API_KEY", "").strip(), dune_root=args.dune_covered_root)
    else:
        if args.first_block is None or args.end_block_exclusive is None:
            parser.error("--date requires exact start and end block numbers")
        result = recover(root, args.date, args.first_block, args.end_block_exclusive)
    print(json.dumps({k: v for k, v in result.items() if k != "evidence"}), flush=True)


if __name__ == "__main__":
    main()
