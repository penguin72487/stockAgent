"""Publish independently dated financial-statement holdings beside an earlier quarterly disclosure."""

import csv
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from downloader.artifact_io import atomic_write_bytes, atomic_write_text


BOND_STATEMENTS = {
    ("00790B", "2023-12-31"): (
        "2023_04_A00022_D55.pdf",
        "113/04/01 10:42:08",
        "2024-04-01T10:42:08+08:00",
        "49170f0d1d527e409f2e0a29291b1153845b4102c36fdbbf557ecb3f6279dcba",
        "c73f956b056282a8fda2fc277f66ef91715c91eb75b4779a2dd0e86065168d46",
        107835586,
        112049027,
        32,
    ),
    ("00884B", "2021-06-30"): (
        "2021_02_A00026_D52.pdf",
        "110/08/11 14:06:43",
        "2021-08-11T14:06:43+08:00",
        "fa8418a400fa9b0e11d73fc760fd54363f6485c520dcaeadfd89d8810eb03502",
        "0cd25f22213ff90bbfe77dcd1080b95c82f25e5d244c7585266834b6fbe8f173",
        1006924770,
        1028726194,
        51,
    ),
    ("00884B", "2024-06-30"): (
        "2024_02_A00026_D52.pdf",
        "113/08/09 13:53:57",
        "2024-08-09T13:53:57+08:00",
        "cc534c0fa0ce82b32c71c7fdabb3d780c66d588b15cdff4373cefe83eabdf297",
        "7fe93e070bc62513bbb65ea7836212717b652f0bc1bd69ea1b2050d002631257",
        2127791553,
        2172973104,
        79,
    ),
}
BOND_PRIMARY = "/nas/o_t78fun/2021/A00026_04_06_00884B_202102.pdf"


def _quarter(period):
    return f"{period[:4]}-Q{(int(period[5:7]) - 1) // 3 + 1}"


def _balance_cells(symbol, period, review_sha):
    quarter = _quarter(period).lower().replace("-", "")
    review = (
        Path(__file__).resolve().parents[1]
        / f"configs/tw_etf_{symbol.lower()}_{quarter}_financial_positions.csv"
    )
    cells = review.read_bytes()
    if hashlib.sha256(cells).hexdigest() != review_sha:
        raise ValueError("Reviewed financial statement cells changed")
    return [
        {
            "asset_type": c["asset_type"],
            "asset_name": c["printed_name"],
            "asset_symbol": c["isin"] or None,
            "market_value_twd": int(c["value_twd"]),
            "holding_weight_pct": Decimal(c["nav_pct"]) if c["nav_pct"] else None,
            "source_page": int(c["page"]),
            **(
                {
                    "source_pct_of_issued_amount": Decimal(c["issue_pct"])
                    if c["issue_pct"]
                    else None
                }
                if "issue_pct" in c
                else {}
            ),
        }
        for c in csv.DictReader(io.StringIO(cells.decode("utf-8")))
    ]


def bond_filing_positions(raw, filing):
    symbol, period = filing["fund_symbol"], filing["date"]
    if (
        filing["filing_path"] != BOND_PRIMARY
        or (symbol, period) != ("00884B", "2021-06-30")
        or filing["market"] != "tpex"
        or filing["manager_code"] != "A00026"
    ):
        raise ValueError("Unexpected primary exchange bond filing")
    _, _, published, digest, checked, bonds, nav, count = BOND_STATEMENTS[
        (symbol, period)
    ]
    rows = _balance_cells(symbol, period, checked)
    if (
        hashlib.sha256(raw).hexdigest() != digest
        or len(rows) != count
        or sum(r["market_value_twd"] for r in rows) != nav
        or sum(r["market_value_twd"] for r in rows if r["asset_type"] == "bond")
        != bonds
    ):
        raise ValueError(
            "Exchange bond statement original, row count or net assets differ"
        )
    return [
        {
            **filing,
            **r,
            "holding_row": i,
            "quantity": None,
            "quantity_unit": None,
            "source_value_twd": r["market_value_twd"],
            "market_value_twd_thousands": r["market_value_twd"] / 1000,
            "source_report_date": published[:10],
            "source_report_published_at_taipei": published,
            "source_portfolio_date": period,
            "source_read_method": "twse_reviewed_financial_scan_v1",
            "source_coverage": "instrument_values_and_aggregate_balances",
        }
        for i, r in enumerate(rows, 1)
    ]


def materialize_reviewed_positions(
    folder: Path, symbol: str = "00982T", period: str | None = None
) -> dict:
    if symbol == "00982T":
        name, period, raw_clock, published = (
            "2025_04_A00001_D63.pdf",
            "2025-12-31",
            "115/02/24 14:36:03",
            "2026-02-24T14:36:03+08:00",
        )
        digest = "12742689416eba52a3b0a41a559113f66c74f20937de80a7aeb80fcba568a676"
        review_sha = "3798821796765a2a5ba794911b085f858c62b7c56efc80cc8ac4b22a75104bb7"
        stocks, bonds, nav, count = 417255526, 86227042, 514487346, 54
    elif symbol == "00736":
        name, period, raw_clock, published = (
            "2023_04_A00037_D59.pdf",
            "2023-12-31",
            "113/02/26 10:04:40",
            "2024-02-26T10:04:40+08:00",
        )
        digest = "57ae1e6e4acf1201312af23dfaee60790f459919580306224df0bb9a938ac6ba"
        review_sha = "d60b822ec070216b0c532ae04da078421a4f993a9279e22aacb5636fe03778d2"
        stocks, bonds, nav, count = 115037438, 0, 137672176, 207
    elif (symbol, period) in BOND_STATEMENTS:
        name, raw_clock, published, digest, review_sha, bonds, nav, count = (
            BOND_STATEMENTS[(symbol, period)]
        )
        stocks = 0
    else:
        raise ValueError("No reviewed supplementary statement for this fund")
    raw_path, meta = folder / name, folder / (name + ".receipt.json")
    if not meta.is_file() or not raw_path.is_file():
        return {}
    source = json.loads(meta.read_bytes())
    if (
        source.get("state") != "source_archived"
        or source.get("file") != name
        or source.get("sha256") != digest
        or source.get("catalog_uploaded_at_roc") != raw_clock
    ):
        raise ValueError(f"{symbol} audited report or upload clock changed")
    directory = folder / "reviewed-positions"
    directory.mkdir(exist_ok=True)
    key = f"{symbol}-{_quarter(period)}"
    manifest = directory / f"{key}.json"
    rows = _balance_cells(symbol, period, review_sha)
    path = directory / f"{key}.{digest}.v1.parquet"
    src_stat = raw_path.stat()
    identity = [
        src_stat.st_dev,
        src_stat.st_ino,
        src_stat.st_size,
        src_stat.st_mtime_ns,
        src_stat.st_ctime_ns,
    ]
    if manifest.is_file() and path.is_file():
        existing = json.loads(manifest.read_bytes())
        if (
            existing.get("raw_sha256") == digest
            and existing.get("raw_file_identity") == identity
            and existing.get("parquet_sha256")
            == hashlib.sha256(path.read_bytes()).hexdigest()
            and existing.get("rows") == pq.ParquetFile(path).metadata.num_rows == count
        ):
            return existing
    if (
        raw_path.is_symlink()
        or hashlib.sha256(raw_path.read_bytes()).hexdigest() != digest
    ):
        raise ValueError(f"{symbol} archived PDF failed readback")
    if (
        sum(r["market_value_twd"] for r in rows if r["asset_type"] == "stock") != stocks
        or sum(r["market_value_twd"] for r in rows if r["asset_type"] == "bond")
        != bonds
        or sum(r["market_value_twd"] for r in rows) != nav
        or len(rows) != count - (2 if symbol in {"00982T", "00736"} else 0)
    ):
        raise ValueError(f"{symbol} equity, bond or NAV reconciliation failed")
    for qty, entry, pnl in (
        [(2, "28685.00", 32792), (3, "28684.33", 49288)] if symbol == "00982T" else []
    ):
        rows.append(
            dict(
                asset_type="future",
                asset_name="小型台指 2026/01",
                quantity=qty,
                quantity_unit="contracts",
                source_trade_date="2025-12-26",
                source_entry_price_points=Decimal(entry),
                source_close_price_points=Decimal("29014.00"),
                source_twd_per_point=50,
                source_unrealized_pnl_twd=pnl,
                source_page=14,
            )
        )
    if symbol == "00736":
        for asset, qty, margin, nominal, fair, pnl in [
            ("SGX FTSE China A50", 23, 543626, 7924234, 8115562, 191328),
            ("小新興市場指數", 9, 529322, 13717582, 14278705, 561123),
        ]:
            rows.append(
                dict(
                    asset_type="future",
                    asset_name=asset,
                    quantity=qty,
                    quantity_unit="contracts",
                    source_position_side="買方",
                    source_margin_twd=margin,
                    source_notional_twd=nominal,
                    source_fair_value_twd=fair,
                    source_unrealized_pnl_twd=pnl,
                    source_page=23,
                )
            )
    schema = pa.schema(
        [
            ("fund_symbol", pa.string()),
            ("portfolio_date", pa.string()),
            ("holding_row", pa.int32()),
            ("asset_type", pa.string()),
            ("asset_name", pa.string()),
            ("asset_symbol", pa.string()),
            ("quantity", pa.int64()),
            ("quantity_unit", pa.string()),
            ("market_value_twd", pa.int64()),
            ("holding_weight_pct", pa.decimal128(8, 2)),
            ("source_page", pa.int16()),
            ("source_trade_date", pa.string()),
            ("source_entry_price_points", pa.decimal128(12, 2)),
            ("source_close_price_points", pa.decimal128(12, 2)),
            ("source_twd_per_point", pa.int32()),
            ("source_unrealized_pnl_twd", pa.int64()),
            ("source_published_at_taipei", pa.string()),
            ("source_observed_at_utc", pa.string()),
            ("raw_sha256", pa.string()),
        ]
        + (
            [("source_pct_of_issued_amount", pa.decimal128(8, 2))]
            if (symbol, period) in BOND_STATEMENTS
            else []
        )
        + (
            [
                ("source_position_side", pa.string()),
                ("source_margin_twd", pa.int64()),
                ("source_notional_twd", pa.int64()),
                ("source_fair_value_twd", pa.int64()),
            ]
            if symbol == "00736"
            else []
        )
    )
    table = pa.Table.from_pylist(
        [
            {
                **r,
                "fund_symbol": symbol,
                "portfolio_date": period,
                "holding_row": i,
                "source_published_at_taipei": published,
                "source_observed_at_utc": source["observed_at_utc"],
                "raw_sha256": digest,
            }
            for i, r in enumerate(rows, 1)
        ],
        schema=schema,
    )
    stream = pa.BufferOutputStream()
    pq.write_table(table, stream, compression="zstd")
    atomic_write_bytes(path, stream.getvalue().to_pybytes(), durable=True, mode=0o600)
    if not pq.read_table(path).equals(table):
        raise ValueError(
            f"{symbol} financial statement positions failed columnar readback"
        )
    result = {
        "contract": "twse_etf_additional_statement_v1",
        "fund_symbol": symbol,
        "period": _quarter(period),
        "rows": len(rows),
        "raw_sha256": digest,
        "raw_file_identity": identity,
        "source_published_at_taipei": published,
        "source_observed_at_utc": source["observed_at_utc"],
        "relative_path": str(path.relative_to(folder)),
        "parquet_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    }
    atomic_write_text(
        manifest,
        json.dumps(result, ensure_ascii=False) + "\n",
        durable=True,
        mode=0o600,
    )
    return result
