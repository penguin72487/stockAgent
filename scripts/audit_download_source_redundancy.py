#!/usr/bin/env python3
"""Census download roots and compare source-qualified overlap without API calls."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
from datetime import UTC, datetime
import io
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_bytes, atomic_write_json, durable_replace, sha256_file
from scripts.export_data_acquisition_inventory import rows_from_snapshot


# Rules identify candidate scopes. Exact field equivalence comes from readback,
# never from these patterns or the registry's displayed endpoint titles.
GROUPS = (
    ("台股日價量", ("tw-public:twse_daily_ohlcv", "tw-public:tpex_daily_ohlcv",
                   "finlab:price:", "finmind:sponsor:TaiwanStockPrice", "product:tw_listed_stocks:daily"),
     "TWSE／TPEx 各市場現有日價；成交量依交易範圍保存",
     "FinMind 補較早、興櫃、權證與缺鍵；FinLab／TEJ／Yahoo 校驗同口徑欄位",
     "未還原與還原、全日與各交易機制、標的上市生命週期"),
    ("台股分鐘／逐筆", ("finlab:tw_minute:", "finlab:tw_tick:", "shioaji:stock_minute", "shioaji:stock_tick",
                      "finmind:TaiwanStockKBar", "finmind:TaiwanStockPriceTick", "product:tw_listed_stocks:1m"),
     "永豐 1 分 K 與原生逐筆，各交易時段保留實際來源",
     "FinMind／FinLab 補永豐無契約與日期缺口，重疊分鐘比價量",
     "盤中盤後、零股、時間標籤、分 K 與逐筆、零成交與未取得"),
    ("台股財報／公告／月營收", ("tw-public:mops", "finlab:financial_statement:", "finlab:monthly_revenue:",
                             "finmind:sponsor:TaiwanStockFinancialStatements",
                             "finmind:sponsor:TaiwanStockBalanceSheet",
                             "finmind:sponsor:TaiwanStockCashFlowsStatement",
                             "finmind:sponsor:TaiwanStockMonthRevenue"),
     "MOPS 原公告、XBRL、申報版本",
     "FinMind 補歷史數值，FinLab／TEJ 核對可映射欄位和發布時間",
     "單季與累計、合併與個體、會計準則、首次發布與重編"),
    ("台股法人／當沖／借券、融資券", ("finlab:institutional_investors_", "finlab:intraday_trading:",
                                "finlab:security_lending", "finlab:margin",
                                "finmind:sponsor:TaiwanStockInstitutional", "finmind:sponsor:TaiwanStockDayTrading",
                                "finmind:sponsor:TaiwanStockMargin", "finmind:sponsor:TaiwanStockSecuritiesLending"),
     "TWSE／TPEx 原始分類與股數，FinMind 保留已驗證主規格的缺口",
     "FinLab／TEJ 校驗。FinMind 法人寬表由長表衍生",
     "買賣超、分點、法人分類、盤前資格、盤後成交量值與公布時間"),
    ("可轉債", ("finlab:cb_", "finmind:sponsor:TaiwanStockConvertibleBond"),
     "TPEx 發行、交易與轉換原公告；現存長歷史由 FinMind 逐日追新",
     "FinLab 等價成交日價可比，發行／轉換等明細依實際欄位補缺",
     "等價／議價、債券張數、轉換事件、歷史版本"),
    ("期貨／選擇權／交易規則", ("taifex:", "taifex-", "shioaji:futures_history", "finlab:tw_futures_minute:",
                               "product:tw_index_futures:", "product:tw_index_options:",
                               "finmind:sponsor:TaiwanFuturesDaily", "finmind:sponsor:TaiwanOptionDaily"),
     "TAIFEX 官方日線、結算、保證金、規則；永豐自有即時和分鐘",
     "FinMind／FinLab／TEJ 補明確契約日期與來源缺口",
     "實體到期月、履約價、買賣權、日夜盤、成交／結算、公告生效日"),
    ("店頭／上市研究衍生投影", ("tw-public:provisional-feature:", "finlab:collection", "openbb:l1-compaction"),
     "來源原始觀測與可重現規則", "投影按需要從已固定的來源生成", "ABI、發布時間、因果可用性"),
    ("加密交易所", ("binance-", "okx-", "bybit-", "product:binance_", "product:okx_", "product:bybit_"),
     "各場館、商品類型及實體合約自己的原生行情",
     "同場館同合約用官方封存補 API 缺口，有完整分鐘才衍生日 K",
     "交易場館、spot／perp／delivery、標記與指數、基礎／報價量"),
    ("鏈上／加密參考／ETF", ("crypto-fact:", "dune:", "coinmetrics:", "defillama:", "crypto-etf:"),
     "鏈上原始事件、具版本的指標公式、ETF 發行商及 SEC 申報各自保存",
     "同 chain／合約／區塊與同指標公式時才用其他源校驗",
     "區塊重組、日界線、幣種映射、聚合公式、ETF 持倉與申報時間"),
    ("外匯", ("frankfurter:", "group:forex-frankfurter", "product:forex", "inventory:forex"),
     "ECB／指定央行定盤由 Frankfurter 專用根更新；Yahoo、券商市場行情獨立",
     "同央行與同定盤時點才校驗，v2 多央行增加獨有覆蓋",
     "定盤與可交易 OHLC、報價方向、交叉匯率的精度、時區"),
    ("FRED 總體", ("openbb:fred", "fred:", "fred-", "group:fred-crypto-macro"),
     "FRED 現修值用 OpenBB 目前資料，首次發布及歷史版本按 ALFRED",
     "同 series_id 與同 vintage 的回傳可校驗，寬長表同 lineage 是投影",
     "系列原單位、季調、頻率、觀測期與發布／修訂版本"),
    ("同上游 Yahoo／OpenBB", ("yahoo:", "openbb:yfinance", "group:yahoo"),
     "Yahoo 專用行情根保留同口徑原始行情",
     "OpenBB 若來源為 Yahoo 是同上游轉接；其他 vendor 檢查市場與價格調整",
     "unadjusted／adjusted、交易所、已下市與歷史盤中"),
    ("TEJ 桌面／API", ("tej:", "tej-api:", "tej_api:"),
     "TEJ API 已確認同表同欄同期間者先取",
     "Smart Wizard 保留 API 未覆蓋的年份、表與欄，並用來核對重疊",
     "底層表號、查詢欄位、頻率、修訂、試用期間"),
    ("其他官方總體／地政／災害", ("openbb:", "bea:", "census:", "moi:", "keyed-public:", "public-economic:"),
     "原發布機構與具版本的官方序列",
     "OpenBB 與入口網站保留唯一欄、歷史補集或做同口徑校驗",
     "統計系列、區域、頻率、單位、季調和版本"),
    ("新聞", ("news:", "group:news", "inventory:news"),
     "原媒體 canonical URL 與文章版本，已授權可用的全文來源",
     "FinLab／FinMind 提供新聞列表、來源連結與股票映射",
     "URL 及 publisher ID、標題與內文、修訂、可見時間"),
)


def _scope_rows(snapshot):
    rows = rows_from_snapshot(snapshot)
    by_group = defaultdict(list)
    for row in rows:
        key = row["id"]
        for group, prefixes, primary, other, clocks in GROUPS:
            if key.startswith(prefixes):
                row.update(reconciliation_group=group, proposed_primary=primary,
                           secondary_and_coverage=other, critical_identity=clocks)
                break
        else:
            row.update(reconciliation_group="按已登錄來源語義保留",
                       proposed_primary=row.get("provider"), secondary_and_coverage="等價欄位待驗",
                       critical_identity="查來源鍵、標的、語義、時間與修訂")
        if row.get("registry_alias") or row.get("scope") in {"storage_group", "physical_inventory", "credential_gate",
                                                           "crypto_fact_family", "inventory_partition"}:
            row["retention_state"] = "reference_or_projection"
        else:
            row["retention_state"] = "source_partition_proof_required"
        by_group[row["reconciliation_group"]].append(key)
    return rows, by_group


def _write_csv(path, rows):
    selected = tuple(dict.fromkeys(k for row in rows for k in row))
    out = io.StringIO()
    writer = csv.DictWriter(out, selected)
    writer.writeheader()
    writer.writerows(rows)
    atomic_write_bytes(path, out.getvalue().encode("utf-8"), mode=0o600)


def census(root: Path, output: Path) -> dict:
    source = root / "artifacts/live/data_monitor/public_status.json"
    snapshot = json.loads(source.read_bytes())
    rows, groups = _scope_rows(snapshot)
    catalogs = json.loads((root / "configs/data_sync/packed_datasets.json").read_bytes())["datasets"]
    directory = []
    inode_groups = defaultdict(list)
    for path in sorted(root.glob("data_*")):
        raw = path.lstat()
        info = path.stat() if path.exists() else None
        resolved = path.resolve()
        enrolled = []
        for entry in catalogs:
            location = (root / entry["source"]).resolve()
            if location.is_relative_to(resolved):
                enrolled.append(entry["dataset"])
        directory.append({"name": path.name, "kind": "symlink" if path.is_symlink() else
                          "directory" if path.is_dir() else "file", "resolved_to": str(resolved),
                          "device": info.st_dev if info else None, "inode": info.st_ino if info else None,
                          "file_bytes": raw.st_size if not path.is_symlink() and path.is_file() else None,
                          "enrolled_datasets": "|".join(enrolled), "exists": info is not None})
        if info:
            inode_groups[(info.st_dev, info.st_ino)].append(path.name)
    _write_csv(output / "registered-downloads.csv", rows)
    _write_csv(output / "local-data-roots.csv", directory)
    result = {"observed_at_utc": datetime.now(UTC).isoformat(), "registry_snapshot_at_utc": snapshot.get("generated_at_utc"),
              "registry_items": len(rows), "registry_work_state": snapshot.get("integrity_checks", {}).get("state"),
              "registry_violations": snapshot.get("integrity_checks", {}).get("violations"),
              "active_data_endpoints": snapshot.get("summary", {}).get("active_data_endpoints"),
              "registry_aliases": sum(row.get("registry_alias") is True for row in rows),
              "registered_groups": {key: len(values) for key, values in groups.items()},
              "local_root_names": len(directory), "same_inode_root_aliases": [v for v in inode_groups.values() if len(v) > 1],
              "published_root_entries": len(catalogs), "provider_calls": 0, "physical_reclaims": 0}
    atomic_write_json(output / "census.json", result)
    return result


def _fx_view(root, output, selection):
    """Pin the selected member paths and verify the complete routing cardinality."""
    import duckdb
    from stockagent.data.partitioned_parquet import ParquetSource

    files, expected, snapshots = [], {}, []
    for row in selection:
        snapshot = ParquetSource(root / row["source"])
        snapshots.append(snapshot)
        pair, scope = row["pair"], row["scope"]
        expected[pair, scope] = snapshot.rows
        files.extend((str(path), pair, scope) for path in snapshot.members)
    if not files:
        raise ValueError("no validated FX source members")
    target = output / "canonical-fx.duckdb"
    with TemporaryDirectory(dir=output) as directory:
        temp = Path(directory) / target.name
        with duckdb.connect(str(temp)) as con:
            con.execute("SET threads=2")
            con.execute("CREATE TABLE source_members (filename VARCHAR, pair VARCHAR, source_scope VARCHAR)")
            con.executemany("INSERT INTO source_members VALUES (?, ?, ?)", files)
            # CREATE VIEW only accepts a literal file list. The list comes
            # exclusively from receipt-checked local Parquet snapshots above.
            literals = ", ".join("'" + path.replace("'", "''") + "'" for path in sorted({row[0] for row in files}))
            con.execute(f"""CREATE VIEW canonical_fx AS
                SELECT m.pair, m.source_scope, rates.* EXCLUDE (filename)
                FROM read_parquet([{literals}], union_by_name=true, filename=true, hive_partitioning=false) rates
                JOIN source_members m USING (filename)
            """)
            counts = {(pair, scope): rows for pair, scope, rows in con.execute(
                "SELECT pair,source_scope,count(*) FROM canonical_fx GROUP BY 1,2").fetchall()}
            if counts != expected:
                raise ValueError("canonical FX routing changed source cardinality")
            for snapshot in snapshots:
                snapshot.verify()
        os.chmod(temp, 0o600)
        durable_replace(temp, target)
    return {"file": target.name, "sha256": sha256_file(target), "view": "canonical_fx",
            "source_members": len(files), "rows": sum(counts.values()), "unique_series": len(counts)}


def compare_fx(root: Path, output: Path) -> dict:
    # Both directories can contain logical aliases to sealed manifests.
    # Physical generation names have no instrument identity.
    import polars as pl
    from stockagent.data.partitioned_parquet import ParquetSource, discover_sources, logical_name

    def sources(folder):
        return {logical_name(path): path for path in discover_sources(root / folder)}

    main, other = sources("data_forex_frankfurter"), sources("data_yahoo/forex")
    fields = ("open", "max", "min", "close", "adjclose")
    standard = {"date", *fields, "Trading_Volume"}

    def prices(source):
        numeric = (*fields, "Trading_Volume") if "Trading_Volume" in source.schema.names else fields
        return source.scan().select(pl.col("date").cast(pl.String).str.slice(0, 10),
            *(pl.col(key).cast(pl.Float64) for key in numeric)).collect(engine="streaming")

    pairs, projected = [], set()
    for name in sorted(main.keys() & other.keys()):
        row = {"symbol": name.removesuffix("_features.parquet")}
        try:
            with ParquetSource(main[name]) as primary, ParquetSource(other[name]) as secondary:
                first, second = prices(primary), prices(secondary)
                row["other_declared_upstream"] = (secondary.schema.metadata or {}).get(b"stockagent.source", b"").decode()
                row["primary_generation_sha256"] = primary.byte_sha256
                row["other_generation_sha256"] = secondary.byte_sha256
                same_field_set = set(primary.schema.names) == set(secondary.schema.names) == standard
            if any(frame["date"].n_unique() != frame.height or frame["date"].null_count() for frame in (first, second)):
                row["state"] = "ambiguous_date_axis"
            else:
                join = second.join(first, on="date", how="inner", suffix="_main", validate="1:1")
                equal = join.select(pl.all_horizontal(
                    pl.col(key).is_finite() & (pl.col(key) == pl.col(f"{key}_main")) for key in fields).sum()).item()
                row.update(main_rows=first.height, other_rows=second.height, first_main=first["date"].min(),
                           last_main=first["date"].max(), first_other=second["date"].min(),
                           last_other=second["date"].max(), common_dates=join.height, exact_price_rows=equal,
                           changed_price_rows=join.height-equal, other_only_dates=second.height-join.height)
                row["state"] = ("fully_covered_exact_prices" if equal and equal == second.height else
                                "mixed_overlap" if join.height else "no_intersection")
                # The legacy comparison may only shorten an analytical selector
                # for complete matching records, without changing either input.
                volume, main_volume = pl.col("Trading_Volume"), pl.col("Trading_Volume_main")
                # Reference FX stores unavailable volume as NULL. A real
                # reported zero or a numeric feed volume remains a value.
                volume_equal = (same_field_set and join.select((
                    (volume.is_null() & main_volume.is_null())
                    | (volume.is_finite() & main_volume.is_finite() & volume.eq(main_volume))
                ).sum()).item() == second.height)
                can_project = (row["state"] == "fully_covered_exact_prices" and volume_equal
                               and row["other_declared_upstream"] in {"", "frankfurter", "ECB"})
                row["canonical_selector_uses_main_only"] = can_project
                if can_project:
                    projected.add(name)
        except (ValueError, OSError, pl.exceptions.PolarsError) as error:
            row.update(state="unverified", reason=type(error).__name__)
        pairs.append(row)
    _write_csv(output / "fx-pairs.csv", pairs)
    selection = [
        {"pair": name.removesuffix("_features.parquet"), "scope": scope,
         "source": str(path.relative_to(root))}
        for scope, store in (("frankfurter_reference", main), ("other_native_series", other))
        for name, path in sorted(store.items())
        if scope == "frankfurter_reference" or name not in projected
    ]
    _write_csv(output / "canonical-fx-sources.csv", selection)
    result = {"observed_at_utc": datetime.now(UTC).isoformat(), "scope": "date and five stored price columns",
              "canonical_pairs": len(main), "second_root_pairs": len(other), "shared_pair_names": len(pairs),
              "counts": dict(Counter(row["state"] for row in pairs)),
              "common_pair_days": sum(row.get("common_dates", 0) for row in pairs),
              "equal_pair_days": sum(row.get("exact_price_rows", 0) for row in pairs),
              "different_pair_days": sum(row.get("changed_price_rows", 0) for row in pairs),
              "secondary_series_omitted_from_selector": len(projected), "selected_series": len(selection),
              "selector_sha256": sha256_file(output / "canonical-fx-sources.csv"),
              "pair_inventory_sha256": sha256_file(output / "fx-pairs.csv"),
              "canonical_view": _fx_view(root, output, selection)}
    atomic_write_json(output / "fx-comparison.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--compare-fx", action="store_true")
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    result = census(args.root.resolve(), args.output_dir)
    if args.compare_fx:
        result["fx"] = compare_fx(args.root.resolve(), args.output_dir)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
