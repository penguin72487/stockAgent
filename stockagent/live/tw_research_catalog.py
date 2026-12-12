"""Display admission for analytical tables, independent of the acquisition daemon.

The public-data manifest and the data monitor own the family names and
patterns. No import of the filesystem observer, OS event pump, credentials
or producer service in a web worker. Offer logical tables, not directories.
"""

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Family:
    owner: str
    pattern: Path
    kind: str

    @property
    def prefix(self):
        fixed = []
        for part in self.pattern.parts:
            if any(x in part for x in "*?["):
                break
            fixed.append(part)
        return (
            self.pattern.parent
            if len(fixed) == len(self.pattern.parts)
            else Path(*fixed)
        )


def display_families(repo):
    from . import data_monitor_inventory as inv

    families = {}

    def register(key, rel, kind="pattern"):
        families[key] = Family(key, repo / rel, kind)

    manifest = inv._read_json(repo / "data_tw_public/dataset_manifest.json")
    names = (
        {
            r["name"]
            for r in manifest
            if isinstance(r, dict)
            and inv._SAFE_NAME.fullmatch(str(r.get("name") or ""))
        }
        if isinstance(manifest, list)
        else set()
    )
    for name in names | {
        "dgbas_release_vintages",
        "cbc_fx_reserve_release_vintages",
        "cbc_money_release_vintages",
        "gcis_open_data_catalog",
        "fsc_open_data_catalog",
    }:
        register("tw-public:" + name, "data_tw_public/" + name + ".parquet", "exact")
    for name in (
        "cbc_overnight_official_pages",
        "cbc_usdtwd_annual_pages",
        "mof_macro_release_dates",
        "mof_trade_release_values",
        "mof_original_release_archive",
    ):
        register(
            "tw-public:" + name,
            "data_tw_public/supplemental/" + name + ".parquet",
            "exact",
        )
    register(
        "tw-public:provisional_macro_feature_events",
        "artifacts/data_quality/tw_public_provisional_macro/events.parquet",
        "exact",
    )
    register(
        "tw-public:mops_xbrl_quarterly",
        "data_tw_public/mops_xbrl/normalized/*/*/*/facts.parquet",
        "raw",
    )
    register(
        "group:tw-minute-train",
        "data_tw_minute/research_dataset/trade_date=*/data.parquet",
        "raw",
    )
    register(
        "group:tw-microstructure-train",
        "data_tw_microstructure/hft_dataset/trade_date=*/data.parquet",
        "raw",
    )
    for x in inv._CRYPTO_EXCHANGES:
        register("group:" + x, f"data_{x}/1m/*_features.parquet", "flat")
    for x in inv._YAHOO_CLASSES:
        register("yahoo:" + x, "data_yahoo/" + x + "/*_features.parquet", "flat")
    for name, folder in (
        ("forex-frankfurter", "data_forex_frankfurter"),
        ("coinmetrics-community", "data_coinmetrics_community/assets"),
    ):
        register("group:" + name, folder + "/*_features.parquet", "flat")
    for key, (_, _, pattern, _) in inv.PHYSICAL_FAMILIES.items():
        register(
            "physical:" + key,
            pattern,
            "flatfiles"
            if pattern.endswith("/*_features.parquet") and pattern.count("*") == 1
            else "pattern",
        )
    return families
