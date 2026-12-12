from __future__ import annotations

from datetime import date
import hashlib
import json

import polars as pl
import pytest

from stockagent.data.parquet_lineage import ParquetLineage
from stockagent.data.working_parquet import store_table
from stockagent.live.tw_share_replacement import load_share_replacements


def _receipt(root, path, *, lineage, legacy=False):
    raw = root / "raw" / "response.json"
    raw.parent.mkdir(parents=True)
    raw.write_bytes(b"{}")
    request = {"day": "2026-11-17"}
    item = {"path": "raw/response.json", "request": request,
        "response_size": 2, "response_sha256": hashlib.sha256(b"{}").hexdigest(),
        "request_sha256": hashlib.sha256(json.dumps(request, ensure_ascii=True,
            separators=(",", ":"), sort_keys=True).encode()).hexdigest()}
    raw_manifest = root / "raw" / "manifest.jsonl"
    raw_manifest.write_text(json.dumps(item) + "\n")
    first = lineage["files"][0]
    selected = root / first["path"]
    output = ({"path": str(path.resolve()), "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
               "size": path.stat().st_size} if legacy else
              {"path": str(selected), "sha256": first["sha256"],
               "size": first["bytes"], "source_byte_lineage": lineage})
    summary = {"source_download_complete": True, "failure_count": 0,
        "rows": 2, "coverage_start": "2026-01-01", "coverage_end": "2026-11-17",
        "announced_resumption_query_end": "2026-12-01", "covered_markets": ["twse", "tpex"],
        "output_receipt": output,
        "raw_receipt_manifest": {"relative_path": "raw/manifest.jsonl",
                                 "sha256": hashlib.sha256(raw_manifest.read_bytes()).hexdigest()}}
    path.with_suffix(".summary.json").write_text(json.dumps(summary))


def test_share_replacement_reads_exact_partitioned_receipt(tmp_path):
    path = tmp_path / "tw_share_replacement_reference.parquet"
    frame = pl.DataFrame({"symbol": ["1459", "2330"],
        "suspension_date": [date(2026, 11, 17), None],
        "resume_date": [date(2026, 11, 18), None]})
    store_table(path, frame.to_arrow(), source_identity={
        "contract": "provider_native_working_table_v1", "root": "data_tw_public",
        "logical_name": path.name}, partition_rows=1)
    with ParquetLineage(path) as source:
        assert source.identity["kind"] == "partitioned"
        _receipt(tmp_path, path, lineage=source.identity)
    rows = load_share_replacements(tmp_path, required_end=date(2026, 11, 17))
    assert len(rows) == 2 and {row["symbol"] for row in rows} == {"1459", "2330"}
    summary_path = path.with_suffix(".summary.json")
    summary = json.loads(summary_path.read_text())
    summary["output_receipt"]["source_byte_lineage"]["rows"] = 3
    summary_path.write_text(json.dumps(summary))
    with pytest.raises(ValueError, match="partition receipt differs"):
        load_share_replacements(tmp_path)


def test_share_replacement_accepts_only_exact_legacy_to_partition_value_parity(tmp_path):
    path = tmp_path / "tw_share_replacement_reference.parquet"
    frame = pl.DataFrame({"symbol": ["1459", "2330"],
        "suspension_date": [date(2026, 11, 17), None],
        "resume_date": [date(2026, 11, 18), None]})
    frame.write_parquet(path)
    store_table(path, frame.to_arrow(), source_identity={
        "contract": "provider_native_working_table_v1", "root": "data_tw_public",
        "logical_name": path.name}, partition_rows=1)
    with ParquetLineage(path) as source:
        _receipt(tmp_path, path, lineage=source.identity, legacy=True)
    assert len(load_share_replacements(tmp_path)) == 2
    new = frame.with_columns(pl.Series("symbol", ["1459", "2454"]))
    store_table(path, new.to_arrow(), source_identity={
        "contract": "provider_native_working_table_v1", "root": "data_tw_public",
        "logical_name": path.name}, partition_rows=1)
    with pytest.raises(ValueError, match="conversion differs"):
        load_share_replacements(tmp_path)
