"""TXO calendar reconstruction, separate from prices and publication clocks.

The 2001 rules (article 9, unchanged in the 2003-12-10 edition) used the
third Wednesday, postponed to the next business day, as LAST TRADING day.
Expiry was the following business day.  The 2008-11-07 amendment changed the
settlement method for December 2008 and later monthly contracts.  Treating
all historical series as expiring on the nominal Wednesday loses real rows.

These are reconstructed contract dates, not evidence that a historical
calendar announcement was already public at a particular decision instant.
Neither prices, final settlement VALUES nor later trading volume enter here.
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import date
from functools import lru_cache
import hashlib
import json
from pathlib import Path

from stockagent.data.tw_index_derivatives_tick import taifex_option_expiry

CONTRACT = "taifex_txo_reconstructed_calendar_v1"
REPO_ROOT = Path(__file__).resolve().parents[2]
EARLY_CALENDAR = REPO_ROOT / "configs/calendars/taifex_sessions_2000_2004.json"
FINMIND_CALENDAR = REPO_ROOT / "data_finmind/calendar.json"
RULE_SOURCES = (
    "https://www.selaw.com.tw/Chinese/RegulatoryInformationResult/Article?sysNumber=LW10825679&releaseDate=2003-12-10",
    "https://www.selaw.com.tw/Chinese/RegulatoryInformationResult/Article?sysNumber=LW10825679&releaseDate=2008-11-07",
)


@dataclass(frozen=True, slots=True)
class OptionContractDates:
    nominal: date
    last_trading: date
    expiry: date
    evidence: str


@dataclass(frozen=True)
class TaifexOptionCalendar:
    sessions: tuple[date, ...]
    covered_years: frozenset[int]
    sources: tuple[tuple[str, str], ...] = ()

    def __post_init__(self):
        if not self.sessions or tuple(sorted(set(self.sessions))) != self.sessions:
            raise ValueError("option calendar must contain unique ordered sessions")
        if not self.covered_years <= {day.year for day in self.sessions}:
            raise ValueError("option calendar has an empty declared year")

    def _next_session(self, day: date, *, strictly_after=False) -> date:
        if day.year not in self.covered_years:
            raise ValueError(f"no qualified option calendar for {day.year}")
        index = (bisect_right if strictly_after else bisect_left)(self.sessions, day)
        if index == len(self.sessions):
            raise ValueError(f"option calendar ends before next session after {day}")
        result = self.sessions[index]
        if result.year not in self.covered_years:
            raise ValueError(f"option calendar coverage gap after {day}")
        return result

    @lru_cache(maxsize=4096)
    def dates(self, series: str, official_expiry: date | None = None) -> OptionContractDates:
        nominal = taifex_option_expiry(series)
        if nominal.year not in self.covered_years:
            # Remain explicit about an unqualified nominal fallback.  The
            # normalizer still rejects contradictory positive-volume rows.
            return OptionContractDates(nominal, official_expiry or nominal,
                                       official_expiry or nominal,
                                       "source_expiry" if official_expiry else "nominal_only")
        last = self._next_session(nominal)
        old_next_day = len(series) == 6 and series < "200812"
        expiry = self._next_session(last, strictly_after=True) if old_next_day else last
        if official_expiry is not None and official_expiry != expiry:
            raise ValueError(f"{series}: source expiry {official_expiry} contradicts "
                             f"independent calendar expiry {expiry}")
        return OptionContractDates(nominal, last, expiry, CONTRACT)

    def fingerprint(self, dates) -> str:
        """Bind relevant years, not a mutable calendar's sampling timestamp.

        Adding next year's calendar must not invalidate twenty years of raw
        receipt projections. Include adjacent years for the December horizon.
        """
        years = {date.fromisoformat(str(day)).year for day in dates}
        years |= {year + 1 for year in tuple(years)}
        payload = {"contract": CONTRACT, "covered_years": sorted(years & self.covered_years),
                   "sessions": [day.isoformat() for day in self.sessions if day.year in years]}
        return hashlib.sha256(json.dumps(payload, sort_keys=True,
                                        separators=(",", ":")).encode()).hexdigest()


def load_option_calendar(early_path=EARLY_CALENDAR, finmind_path=FINMIND_CALENDAR):
    sessions, covered, sources = set(), set(), []
    for path, early in ((Path(early_path), True), (Path(finmind_path), False)):
        if not path.is_file():
            continue
        raw = path.read_bytes()
        payload = json.loads(raw)
        if early:
            if payload.get("contract") != "taifex_archived_session_calendar_v1":
                raise ValueError("unrecognized early option calendar")
        elif payload.get("source_dataset") != "TaiwanStockTradingDate":
            raise ValueError("option calendar requires an independent date-only dataset")
        values = [date.fromisoformat(day) for day in payload["dates"]]
        if not early:
            values = [day for day in values if day.year >= 2005]
        sessions.update(values)
        covered.update(day.year for day in values)
        sources.append((str(path), hashlib.sha256(raw).hexdigest()))
    return TaifexOptionCalendar(tuple(sorted(sessions)), frozenset(covered), tuple(sources))
