"""Wire-shaped TWSE/TPEx daily closing files, independent of operator tools."""
import json


def reports(tmp_path, *, close="999", day="2026-08-13", volume="10"):
    root = tmp_path / "raw"
    for exchange in ("twse", "tpex"):
        directory = root / f"{exchange}_daily_ohlcv"
        directory.mkdir(parents=True, exist_ok=True)
        rows = [["2330", close, volume]] if exchange == "twse" else []
        (directory / f"{day}.json").write_text(json.dumps({"stat": "OK", "date": day.replace("-", ""),
            "tables": [{"fields": ["證券代號", "收盤價", "成交股數"], "data": rows}]}))
    return root
