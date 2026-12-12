import csv

import pyarrow as pa
import pyarrow.parquet as pq

from scripts.audit_download_source_redundancy import compare_fx


def test_fx_selector_keeps_distinct_feed_and_matches_unavailable_volume(tmp_path):
    primary = tmp_path / "data_forex_frankfurter"
    other = tmp_path / "data_yahoo/forex"
    primary.mkdir()
    other.mkdir(parents=True)
    table = pa.table({"date": ["2026-11-25"], "open": [2.], "max": [2.], "min": [2.],
                      "close": [2.], "adjclose": [2.], "Trading_Volume": [None]})
    for pair in ("AUDBRL", "USDJPY", "EURCAD"):
        pq.write_table(table, primary / f"{pair}_features.parquet")
    pq.write_table(table, other / "AUDBRL_features.parquet")
    pq.write_table(table.replace_schema_metadata({b"stockagent.source": b"yahoo"}),
                   other / "USDJPY_features.parquet")
    pq.write_table(table.set_column(6, "Trading_Volume", pa.array([0])), other / "EURCAD_features.parquet")

    result = compare_fx(tmp_path, tmp_path)
    assert result["counts"] == {"fully_covered_exact_prices": 3}
    assert result["secondary_series_omitted_from_selector"] == 1
    assert result["selected_series"] == 5
    with (tmp_path / "canonical-fx-sources.csv").open() as handle:
        rows = list(csv.DictReader(handle))
    assert {row["pair"] for row in rows if row["scope"] == "other_native_series"} == {"USDJPY", "EURCAD"}
