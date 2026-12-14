"""Reduce an unordered observation stream at a fixed set of decision times.

Inputs must use a common UTC clock. Availability is inclusive. An optional
event day must be strictly earlier than the decision day. Each producer
supplies its own ordering (e.g. vintage day first, then release time).
"""

from bisect import bisect_left, bisect_right
from collections.abc import Hashable, Iterable, Mapping
from datetime import date, datetime
from types import MappingProxyType


class DecisionIndex[K: Hashable, R, V]:
    """Keep just the strongest candidate per key and first eligible cutoff.

    A weaker observation in the same interval cannot win any query. Equal
    ranks keep the first input, so callers include the release in the rank.
    Computing the snapshots is a single forward sweep, sharing unchanged
    results. Callers can replay dates in any order, including duplicates.
    """

    def __init__(self, cutoffs: Iterable[datetime]):
        self._cutoffs = sorted(set(cutoffs))
        self._days = [instant.date() for instant in self._cutoffs]
        self._changes: dict[int, dict[K, tuple[R, V]]] = {}

    def offer(
        self,
        key: K,
        available: datetime,
        rank: R,
        value: V,
        *,
        event_day: date | None = None,
    ) -> None:
        """Record one candidate without retaining a full observation history."""
        slot = bisect_left(self._cutoffs, available)
        if event_day is not None:
            slot = max(slot, bisect_right(self._days, event_day))
        if slot == len(self._cutoffs):
            return
        changes = self._changes.setdefault(slot, {})
        if key not in changes or rank > changes[key][0]:
            changes[key] = rank, value

    def snapshots(self) -> dict[datetime, Mapping[K, V]]:
        winners: dict[K, tuple[R, V]] = {}
        view: Mapping[K, V] = MappingProxyType({})
        snapshots = {}
        for slot, instant in enumerate(self._cutoffs):
            changed = False
            for key, pair in self._changes.get(slot, {}).items():
                if key not in winners or pair[0] > winners[key][0]:
                    winners[key] = pair
                    changed = True
            if changed:
                view = MappingProxyType({key: pair[1] for key, pair in winners.items()})
            snapshots[instant] = view
        return snapshots
