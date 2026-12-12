"""A/B the existing full-row and lossless referenced opening-repair journals.

Reads a bounded tail of real observations; writes only to private temporary
directories.  Neither live receipts nor the resident service are changed.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from statistics import median
import tempfile
import time

from stockagent.live.opening_repair_journal import append_attempt, expand_attempt


def _tail_rows(path: Path, count: int) -> list[dict]:
    with path.open("rb") as stream:
        stream.seek(0, os.SEEK_END)
        size = stream.tell()
        start = max(0, size - max(8 * 1024 * 1024, count * 128 * 1024))
        stream.seek(start)
        data = stream.read()
    lines = data.splitlines()
    if start:
        lines = lines[1:]
    rows = [json.loads(line) for line in lines[-count:]]
    if len(rows) < count or not all(isinstance(row, dict) for row in rows):
        raise ValueError("insufficient complete JSON observations in bounded source tail")
    return rows


def _run(root: Path, rows: list[dict], referenced: bool) -> dict[str, float | int]:
    root.mkdir(parents=True)
    path = root / "opening_source_repair_latency.jsonl"
    started = time.perf_counter()
    if referenced:
        for original in rows:
            append_attempt(path, original)
    else:
        for row in rows:
            with path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
    elapsed_ms = (time.perf_counter() - started) * 1000
    if referenced:
        with path.open(encoding="utf-8") as stream:
            for original, line in zip(rows, stream, strict=True):
                if expand_attempt(root, json.loads(line)) != original:
                    raise AssertionError("referenced observation differs from original")
    files = [member for member in root.rglob("*") if member.is_file()]
    return {
        "elapsed_ms": round(elapsed_ms, 3),
        "logical_bytes": sum(member.stat().st_size for member in files),
        "allocated_bytes": sum(member.stat().st_blocks * 512 for member in files),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=30)
    parser.add_argument("--trials", type=int, default=4)
    args = parser.parse_args()
    if args.rows < 2 or args.trials < 2:
        parser.error("rows and trials must both be at least 2")
    rows = _tail_rows(args.source, args.rows)
    times = {"full": [], "referenced": []}
    sizes = {}
    with tempfile.TemporaryDirectory(prefix="opening-repair-benchmark-") as temporary:
        for trial in range(args.trials):
            # Alternate ordering to reduce warm-page-cache or SSD drift bias.
            order = ("full", "referenced") if trial % 2 == 0 else ("referenced", "full")
            for name in order:
                result = _run(Path(temporary) / f"{trial}-{name}", rows, name == "referenced")
                times[name].append(result["elapsed_ms"])
                sizes[name] = {key: result[key] for key in ("logical_bytes", "allocated_bytes")}
    full_ms, referenced_ms = median(times["full"]), median(times["referenced"])
    print(json.dumps({
        "contract": "opening_repair_journal_abba_v1",
        "source": str(args.source), "rows_per_trial": args.rows, "trials_per_variant": args.trials,
        "full_median_ms": round(full_ms, 3),
        "referenced_median_ms": round(referenced_ms, 3),
        "referenced_to_full_latency_ratio": round(referenced_ms / full_ms, 4),
        "full": sizes["full"], "referenced": sizes["referenced"],
        "referenced_to_full_allocated_ratio": round(
            sizes["referenced"]["allocated_bytes"] / sizes["full"]["allocated_bytes"], 4),
    }, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
