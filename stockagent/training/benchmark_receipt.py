"""Verify completed timed epochs using the training lifecycle's native curve fields."""
from __future__ import annotations

import math
from collections.abc import Mapping, Sequence


def validation_losses_for_timed_epochs(rows: Sequence[Mapping], *, epochs: int) -> list[float]:
    """Require one real validation mean for each timed epoch, including the final one."""
    if epochs < 1 or len(rows) != epochs:
        raise ValueError("timed curve does not cover the declared epoch count")
    values = []
    for epoch, row in enumerate(rows, 1):
        if row.get("epoch") != epoch:
            raise ValueError("timed curve has missing, duplicated or reordered epochs")
        value = row.get("val_mean")
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError(f"timed epoch {epoch} has no finite recorded validation mean")
        values.append(float(value))
    return values
