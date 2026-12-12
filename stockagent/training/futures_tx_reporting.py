"""Select the independently pinned TX account for a training report window."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from functools import cached_property
import hashlib
import json
from pathlib import Path
import re

import numpy as np

from stockagent.data.tw_futures_account_calendar import FuturesAccountCalendar, slice_futures_account_calendar
from stockagent.data.tw_futures_benchmark import (
    TX_ONE_CONTRACT_INITIAL_MARGIN_POLICY,
    TxOneContractReplayContext,
    slice_verified_tx_one_contract_replay,
    tx_one_contract_replay_from_payload,
)


TX_REPORT_PLAN = "tw_futures_tx_account_report_plan_v1"
TX_FLAT_HOLIDAY_REPORT_PLAN = "tw_futures_tx_flat_holiday_account_report_plan_v1"
TX_CONTINUOUS_MARGIN_REPORT_PLAN = "tw_futures_tx_continuous_initial_margin_report_plan_v1"


def tx_account_report_metadata(trading) -> dict[str, str]:
    from stockagent.backtest.report import TX_CONTINUOUS_MARGIN_LABEL, TX_ONE_CONTRACT_BENCHMARK_LABEL

    contract, label = TX_REPORT_PLAN, TX_ONE_CONTRACT_BENCHMARK_LABEL
    if getattr(trading, "tw_futures_flat_holiday_scope_path", None):
        contract, label = TX_FLAT_HOLIDAY_REPORT_PLAN, "TX one contract rolling (flat over excluded holidays)"
    path = getattr(trading, "tw_futures_tx_account_report_plan_path", None)
    digest = getattr(trading, "tw_futures_tx_account_report_plan_sha256", None)
    if path is not None:
        document = _pinned_object(Path(path).expanduser(), digest)
        if document.get("contract") == TX_CONTINUOUS_MARGIN_REPORT_PLAN:
            contract, label = TX_CONTINUOUS_MARGIN_REPORT_PLAN, TX_CONTINUOUS_MARGIN_LABEL
    return {"contract": contract, "label": label, "plan_sha256": digest}


def tx_account_report_label(trading) -> str:
    return tx_account_report_metadata(trading)["label"]


def _pinned_object(path: Path, digest: str) -> dict:
    with path.open("rb") as stream:
        raw = stream.read(128 * 1024**2 + 1)
    if len(raw) > 128 * 1024**2 or hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError(f"TX report input differs from its pinned file: {path}")
    document = json.loads(raw)
    if not isinstance(document, dict):
        raise ValueError(f"TX report input must be a JSON object: {path}")
    return document


@dataclass(frozen=True)
class TxReportSource:
    path: Path
    sha256: str
    context: TxOneContractReplayContext

    @classmethod
    def from_spec(cls, base: Path, spec: dict) -> TxReportSource:
        if (not isinstance(spec, dict) or set(spec) != {"path", "sha256", "context"}
                or not isinstance(spec["path"], str) or not spec["path"]
                or not isinstance(spec["sha256"], str)
                or re.fullmatch(r"[0-9a-f]{64}", spec["sha256"]) is None
                or not isinstance(spec["context"], dict)
                or set(spec["context"]) != set(TxOneContractReplayContext.__dataclass_fields__)):
            raise ValueError("TX report source requires a replay path, SHA256 and independent context")
        context = TxOneContractReplayContext(**spec["context"])
        context.validate()
        path = (base / spec["path"]).resolve(strict=True)
        return cls(path, spec["sha256"], context)

    def read(self, account_scope: str) -> tuple[dict, float]:
        payload = _pinned_object(self.path, self.sha256)
        replay = tx_one_contract_replay_from_payload(payload, context=self.context)
        if replay["account_scope"] != account_scope:
            raise ValueError(f"TX report source must carry the {account_scope} account: {self.path}")
        return replay, payload["inputs"]["initial_capital_twd"]


@dataclass
class TxReportPlan:
    sha256: str
    folds: dict[int, TxReportSource | tuple[int, int]]
    continuous: TxReportSource
    flat_market_dates: tuple[str, ...] = ()

    @cached_property
    def _independent_replays(self) -> dict[int, dict]:
        return {}

    def independent(self, fold_id: int) -> dict:
        if fold_id not in self.folds:
            raise ValueError(f"TX report plan has no independent account for fold {fold_id}")
        if fold_id not in self._independent_replays:
            source = self.folds[fold_id]
            if isinstance(source, tuple):
                replay, initial_capital = self.continuous_replay
                start, stop = source
                result = slice_verified_tx_one_contract_replay(
                    replay, context=self.continuous.context, initial_capital_twd=initial_capital,
                    start=start, stop=stop,
                )
            else:
                result = source.read("independent_window_reset")[0]
            self._independent_replays[fold_id] = result
        return self._independent_replays[fold_id]

    @cached_property
    def continuous_replay(self) -> tuple[dict, float]:
        replay, capital = self.continuous.read("continuous_from_first_supplied_event")
        if any(isinstance(source, tuple) for source in self.folds.values()):
            if (replay.get("account_policy") != TX_ONE_CONTRACT_INITIAL_MARGIN_POLICY
                    or np.any(replay["end_contract_months"] == "")
                    or np.any(replay["close_trade_count"])
                    or int(replay["open_trade_count"].sum()) != int(replay["cash_settlement_mask"].sum()) + 1):
                raise ValueError("continuous TX plan requires one fully margined position and expiry rolls")
        return replay, capital

    def validate_calendar(self, calendar: FuturesAccountCalendar,
                          fold_dates: Mapping[int, np.ndarray]) -> None:
        if not isinstance(calendar, FuturesAccountCalendar):
            raise ValueError("TX account reporting requires the prepared futures calendar")
        sources = [("continuous", self.continuous_replay[0])]
        for fold_id, expected in fold_dates.items():
            replay = self.independent(fold_id)
            if not np.array_equal(expected, replay["decision_dates"]):
                raise ValueError(f"TX account report decision dates differ for fold {fold_id}")
            sources.append((f"fold {fold_id}", replay))
        for label, replay in sources:
            dates = replay["decision_dates"]
            start = int(np.searchsorted(calendar.decision_dates, dates[0]))
            stop = start + len(dates)
            if not np.array_equal(calendar.decision_dates[start:stop], dates):
                raise ValueError(f"TX account report {label} differs from the prepared decision dates")
            window = slice_futures_account_calendar(calendar, start, stop)
            if window.fingerprint != replay["account_calendar_fingerprint"]:
                raise ValueError(f"TX account report {label} differs from the prepared account days")
            if self.flat_market_dates:
                flat = replay["end_contract_months"] == ""
                if (not np.array_equal(flat[window.decision_indices], np.isin(dates.astype(str), self.flat_market_dates))
                        or not flat[window.account_only_indices].all()):
                    raise ValueError(f"TX account report {label} did not honor excluded holiday holding windows")
        if fold_dates and self.folds.keys() == fold_dates.keys():
            deployment_dates = np.unique(np.concatenate(list(fold_dates.values())))
            if not np.array_equal(deployment_dates, self.continuous_replay[0]["decision_dates"]):
                raise ValueError("TX report continuous account differs from the complete evaluation date range")

    def stitched(self, dates: np.ndarray, *, require_account_start: bool = False) -> dict:
        replay, initial_capital = self.continuous_replay
        parent_dates = replay["decision_dates"]
        dates = np.asarray(dates, dtype="datetime64[D]")
        if dates.ndim != 1 or dates.size == 0:
            raise ValueError("TX report needs nonempty decision dates")
        start = int(np.searchsorted(parent_dates, dates[0]))
        stop = start + len(dates)
        if ((require_account_start and start != 0)
                or not np.array_equal(parent_dates[start:stop], dates)):
            raise ValueError("TX report dates do not match the continuous account window")
        return slice_verified_tx_one_contract_replay(
            replay, context=self.continuous.context, initial_capital_twd=initial_capital,
            start=start, stop=stop,
        )


def load_tx_account_report_plan(trading) -> TxReportPlan | None:
    path = getattr(trading, "tw_futures_tx_account_report_plan_path", None)
    if path is None:
        return None
    digest = trading.tw_futures_tx_account_report_plan_sha256
    path = Path(path).expanduser().resolve(strict=True)
    document = _pinned_object(path, digest)
    flat_scope_sha = getattr(trading, "tw_futures_flat_holiday_scope_sha256", None)
    if document.get("contract") == TX_CONTINUOUS_MARGIN_REPORT_PLAN:
        windows = document.get("fold_windows")
        if (set(document) != {"contract", "decision_time", "fold_windows", "continuous"}
                or document["decision_time"] != trading.tw_futures_portfolio_decision_time
                or not isinstance(windows, dict) or not windows
                or any(re.fullmatch(r"(?:0|[1-9][0-9]*)", key) is None
                       or not isinstance(value, list) or len(value) != 2
                       or any(type(index) is not int for index in value)
                       or not 0 <= value[0] < value[1]
                       for key, value in windows.items())):
            raise ValueError("continuous TX report plan requires exact fold decision windows")
        source = TxReportSource.from_spec(path.parent, document["continuous"])
        return TxReportPlan(digest, {int(key): (value[0], value[1]) for key, value in windows.items()},
                            source)
    expected_keys = {"contract", "decision_time", "independent_folds", "continuous"}
    contract = TX_REPORT_PLAN
    if flat_scope_sha is not None:
        contract = TX_FLAT_HOLIDAY_REPORT_PLAN
        expected_keys.update({"holiday_exclusion_scope_sha256", "flat_market_dates"})
    if (set(document) != expected_keys
            or document["contract"] != contract
            or document["decision_time"] != trading.tw_futures_portfolio_decision_time
            or not isinstance(document["independent_folds"], dict)
            or not document["independent_folds"]
            or any(re.fullmatch(r"(?:0|[1-9][0-9]*)", key) is None
                   for key in document["independent_folds"])):
        raise ValueError("TX report plan contract, clock or independent fold identities differ")
    flat_dates = ()
    if flat_scope_sha is not None:
        scope_path = Path(trading.tw_futures_flat_holiday_scope_path)
        scope = _pinned_object(scope_path, flat_scope_sha)
        import polars as pl
        from downloader.artifact_io import sha256_file

        table = scope["outputs"]["excluded_account_days"]
        table_path = scope_path.parent / table["path"]
        if (document["holiday_exclusion_scope_sha256"] != flat_scope_sha
                or sha256_file(table_path) != table["sha256"]):
            raise ValueError("TX report holiday dates differ from the pinned account exclusion scope")
        cash_dates = pl.read_parquet(table_path, columns=["last_market_date"])["last_market_date"]
        flat_dates = tuple(cash_dates.unique().sort().cast(pl.String).to_list())
        if not flat_dates or list(flat_dates) != document["flat_market_dates"]:
            raise ValueError("TX report does not use the strategy's excluded holiday windows")
    folds = {int(key): TxReportSource.from_spec(path.parent, value)
             for key, value in document["independent_folds"].items()}
    continuous = TxReportSource.from_spec(path.parent, document["continuous"])
    return TxReportPlan(digest, folds, continuous, flat_dates)
