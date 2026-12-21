"""Immutable tapes. No optimizer, selection labels or testing outcomes in the observation view."""

from __future__ import annotations

import os
from pathlib import Path
import json
import numpy as np
import torch
from stockagent.research import aqrs_tw as original
from stockagent.data.tw_futures_account_calendar import build_futures_account_calendar
from stockagent.data.futures_feature_hierarchy import axis_hash
from downloader.artifact_io import sha256_file


def need(v, message):
    if not v:
        raise ValueError(message)


class Dataset:
    def __init__(self, cfg):
        self.clock = {}
        self.cfg = cfg
        self.read = {}
        self.root = Path(os.environ["HOME_REPO"])
        data = Path(os.environ["DATA"])
        cache = self.root / cfg["source"]
        axes = data / original.AXES
        meta = data / "data_tw_adaptive_market_structure_20261214_v1"
        doc = self.doc(meta / "manifest.json", cfg["panel"])
        for p, digest in doc["source_files"].items():
            self.check(data / p, digest)
        self.check(data / original.RECIPES / "panel.py", doc["script_sha256"])
        self.check(meta / "inputs.npy", doc["data_sha256"])
        self.prices = np.load(meta / "inputs.npy", allow_pickle=False, mmap_mode="r")
        self.days = np.load(axes / "decision-dates.npy", allow_pickle=False)
        symbols = json.loads((axes / "stock-symbols.json").read_bytes())
        feed = json.loads((axes / "factor-source.json").read_bytes())
        dates = np.asarray(feed["dates"], dtype="datetime64[D]")
        ix = np.searchsorted(dates, self.days)
        need(
            feed["feature_lag"] == 1
            and ix[0] >= 1
            and np.array_equal(dates[ix], self.days)
            and (dates[ix - 1] < self.days).all()
            and np.all(np.diff(ix) == 1)
            and axis_hash(symbols) == cfg["symbols"] == doc["symbol_sha256"]
            and axis_hash(self.days) == doc["date_sha256"]
            and self.prices.shape == (len(self.days), len(symbols))
            and len(self.days) == 3850,
            "cash chronology or symbols",
        )
        for c, pin in cfg["clocks"].items():
            src = cache / c
            archive = self.doc(src / "manifest.json", pin)
            md = archive["metadata"]
            rule = md["decision_clock_contract"]
            need(
                md["require_prior_capacity"]
                and md["margin_contract_version"] == 8
                and rule["decision_time"].replace(":", "") == c
                and rule["feature_clock"]
                == "completed_prior_session_zero_current_cash_open_gap",
                "execution contract",
            )

            def get(key):
                p = src / (key + ".npy")
                m = archive["arrays"][key]
                self.check(p, m["sha256"])
                a = np.load(p, mmap_mode="r", allow_pickle=False)
                need(
                    list(a.shape) == m["shape"] and a.dtype == np.dtype(m["dtype"]),
                    "bad array header",
                )
                return a

            need(np.array_equal(get("dates"), self.days), "wrong calendar")
            arr = {
                k: get(k)
                for k in (
                    "account_dates",
                    "account_only_mask",
                    "candidate_mask",
                    "candidate_features",
                    "integer_execution",
                    "account_only_integer_execution",
                )
            }
            need(
                np.array_equal(
                    arr["account_dates"][~arr["account_only_mask"]], self.days
                )
                and arr["candidate_features"].shape == (len(self.days), 2816, 31)
                and arr["integer_execution"].shape == (len(self.days), 2816, 38),
                "source ABI",
            )
            self.clock[c] = arr
        self.stable()

    def check(self, p, sha):
        before = p.stat()
        need(sha256_file(p) == sha, "hash changed " + p.name)
        self.read[p] = (
            before.st_dev,
            before.st_ino,
            before.st_size,
            before.st_mtime_ns,
            before.st_ctime_ns,
        )

    def stable(self):
        for p, a in self.read.items():
            s = p.stat()
            need(
                a == (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns),
                "source moved",
            )

    def doc(self, p, sha):
        self.check(p, sha)
        return json.loads(p.read_bytes())

    def market(self, period, c):
        self.stable()
        a, b, n = self.cfg["periods"][period]
        need("2011-01-03" <= a <= b < "2026-01-01", "held test excluded")
        i, j = self.days.searchsorted(np.array([a, b], dtype="datetime64[D]"))
        sl = slice(i, j + 1)
        dates = self.days[sl]
        need(
            len(dates) == n and str(dates[0]) == a and str(dates[-1]) == b,
            "unexpected dates",
        )
        arr = self.clock[c]
        calendar = build_futures_account_calendar(
            dates, arr["account_dates"], arr["account_only_mask"]
        )
        event_dates = arr["account_dates"][arr["account_only_mask"]]
        ei, ej = np.searchsorted(event_dates, [dates[0], dates[-1] + 1])
        need(
            not np.any(
                (event_dates >= np.datetime64(a[:4] + "-01-01"))
                & (event_dates < dates[0])
            ),
            "event before start",
        )
        # Never expose current-open denomination fields 19-21. 22 is known IM
        # evaluated under previously announced rules against the prior settlement.
        feat = arr["candidate_features"][sl]
        links = feat[:, :, 18]
        need(
            np.all(
                (links == np.floor(links))
                & (links >= -1)
                & (links < self.prices.shape[1])
            ),
            "invalid joins",
        )
        stock = np.take_along_axis(
            self.prices[sl], links.clip(min=0).astype(np.int64), axis=1
        )
        mask = arr["candidate_mask"][sl] & (links >= 0) & np.isfinite(stock)
        prior, margin = feat[:, :, 1], feat[:, :, 22]
        need(
            np.isfinite(prior[mask]).all()
            and (np.isfinite(margin[mask]) & (margin[mask] > 0)).all(),
            "unknown eligible inputs",
        )

        def observed(values):
            return torch.from_numpy(
                np.where(mask, values, 0.0).astype("f4", copy=False)
            )

        x = original.Observations(
            observed(stock), observed(prior), torch.from_numpy(mask)
        )
        execution = torch.from_numpy(arr["integer_execution"][sl].copy())
        extra = torch.from_numpy(arr["account_only_integer_execution"][ei:ej].copy())
        return original.Market(x, calendar, execution, extra), observed(margin)
