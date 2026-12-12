"""Native-grain, clock-bound companion inputs for the Taiwan futures research policy."""

from __future__ import annotations

from calendar import monthrange
from datetime import date, timedelta
import hashlib
import json
from pathlib import Path
import numpy as np

CONTRACT = "tw_futures_native_feature_hierarchy_v1"
MODES = ("flat", "peers", "official_only", "no_calendar", "permuted")
SECTORS = {
    "01": ("水泥工業", "水泥"),
    "02": ("食品工業", "食品"),
    "03": ("塑膠工業", "塑膠"),
    "04": ("紡織纖維", "紡織纖維"),
    "05": ("電機機械", "電機機械"),
    "06": ("電器電纜", "電器電纜"),
    "08": ("玻璃陶瓷", "玻璃陶瓷"),
    "09": ("造紙工業", "造紙"),
    "10": ("鋼鐵工業", "鋼鐵"),
    "11": ("橡膠工業", "橡膠"),
    "12": ("汽車工業", "汽車"),
    "14": ("建材營造", "建材營造"),
    "15": ("航運業", "航運"),
    "16": ("觀光餐旅", "觀光餐旅"),
    "17": ("金融保險", "金融保險"),
    "18": ("貿易百貨", "貿易百貨"),
    "19": ("綜合", "綜合"),
    "20": ("其他", "其他"),
    "21": ("化學工業", "化學"),
    "22": ("生技醫療業", "生技醫療"),
    "23": ("油電燃氣業", "油電燃氣"),
    "24": ("半導體業", "半導體"),
    "25": ("電腦及週邊設備業", "電腦及週邊設備"),
    "26": ("光電業", "光電"),
    "27": ("通信網路業", "通信網路"),
    "28": ("電子零組件業", "電子零組件"),
    "29": ("電子通路業", "電子通路"),
    "30": ("資訊服務業", "資訊服務"),
    "31": ("其他電子業", "其他電子"),
    "32": ("文化創意業", None),
    "33": ("農業科技業", None),
    "35": ("綠能環保", "綠能環保"),
    "36": ("數位雲端", "數位雲端"),
    "37": ("運動休閒", "運動休閒"),
    "38": ("居家生活", "居家生活"),
}
CALENDAR_HORIZONS = (0, 5, 20)
SECTOR_FEATURES = (
    "prior_log_change",
    "prior_5session_mean",
    "prior_20session_mean",
    "prior_20session_rms",
    "observed",
    "fraction20",
)
VENUE_FEATURES = (
    "prior_equal_weight_log_change",
    "prior_dispersion",
    "prior_rising_fraction",
    "log1p_names",
    "observed",
)
ARRAYS = (
    "global_values",
    "taiwan_values",
    "venue_values",
    "sector_values",
    "calendar",
    "venue_ids",
    "official_ids",
    "exposure_ids",
    "permuted_ids",
)


def axis_hash(values) -> str:
    return hashlib.sha256(
        json.dumps(
            list(map(str, values)), ensure_ascii=False, separators=(",", ":")
        ).encode()
    ).hexdigest()


def calendar_values(days):
    """Covariates for civil-day horizons known even before future trading dates exist."""
    values = []
    for raw in days:
        today = date.fromisoformat(str(raw))
        row = []
        for horizon in CALENDAR_HORIZONS:
            target = today + timedelta(days=horizon)
            angle = 2 * np.pi * target.weekday() / 7
            row.extend(
                (
                    np.sin(angle),
                    np.cos(angle),
                    (monthrange(target.year, target.month)[1] - target.day) / 31,
                )
            )
        values.append(row)
    return np.asarray(values, dtype=np.float32)


def load_manifest(path, digest):
    path = Path(path)
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("hierarchy feature manifest hash mismatch")
    doc = json.loads(raw)
    if doc.get("contract") != CONTRACT or set(doc.get("arrays", {})) != set(ARRAYS):
        raise ValueError("unsupported hierarchy feature schema")
    return doc


def validate_axes(panel, config):
    financial = getattr(
        getattr(config, "training", None), "financial_transformer", None
    )
    if getattr(financial, "futures_hierarchy_mode", "off") == "off":
        return
    m = load_manifest(
        financial.futures_hierarchy_manifest_path,
        financial.futures_hierarchy_manifest_sha256,
    )
    if (
        axis_hash(np.asarray(panel.dates, dtype="datetime64[D]")) != m["date_sha256"]
        or axis_hash(panel.symbols) != m["symbol_sha256"]
    ):
        raise ValueError("hierarchy features do not match the dated stock panel axes")


def load_arrays(path, digest, stock_count):
    from downloader.artifact_io import sha256_file

    m = load_manifest(path, digest)
    if m["stocks"] != stock_count:
        raise ValueError("hierarchy stock axis width changed")
    arrays = {}
    expected = {
        "global_values": (m["dates"], len(m["global_channels"])),
        "taiwan_values": (m["dates"], len(m["taiwan_channels"])),
        "venue_values": (m["dates"], 3, len(VENUE_FEATURES)),
        "sector_values": (m["dates"], len(SECTORS) + 1, len(SECTOR_FEATURES)),
        "calendar": (m["dates"], 3 * len(CALENDAR_HORIZONS)),
    }
    if m["dates"] < 1 or m["stocks"] < 1:
        raise ValueError("empty hierarchy axes")
    for name in ARRAYS:
        rec = m["arrays"][name]
        p = Path(path).parent / (name + ".npy")
        if sha256_file(p) != rec["sha256"]:
            raise ValueError(f"hierarchy payload changed: {name}")
        a = np.load(p, allow_pickle=False)
        if (
            list(a.shape) != rec["shape"]
            or a.dtype.str != rec["dtype"]
            or a.shape[0] != m["dates"]
        ):
            raise ValueError(f"hierarchy array axis mismatch: {name}")
        if name.endswith("_ids"):
            limit = 2 if name == "venue_ids" else len(SECTORS)
            if (
                a.dtype != np.uint8
                or a.shape != (m["dates"], stock_count)
                or a.max() > limit
            ):
                raise ValueError(f"invalid dated group identifiers: {name}")
        elif (
            a.shape != expected[name]
            or a.dtype != np.float32
            or not np.isfinite(a).all()
        ):
            raise ValueError(f"invalid numerical hierarchy features: {name}")
        arrays[name] = a
    if np.any(arrays["venue_values"][:, 0]) or np.any(arrays["sector_values"][:, 0]):
        raise ValueError("unknown group has observed state")
    return arrays
