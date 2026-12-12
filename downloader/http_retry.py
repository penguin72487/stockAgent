"""Dependency-light HTTP Retry-After parsing shared by live and batch owners."""
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import math


def parse_retry_after_seconds(value: str | None, *, now: datetime | None = None) -> float | None:
    """Parse an HTTP Retry-After delta or date into non-negative seconds."""
    text = str(value or "").strip()
    if not text:
        return None
    try:
        seconds = float(text)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(text)
        except (TypeError, ValueError, OverflowError):
            return None
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=timezone.utc)
        current = now or datetime.now(timezone.utc)
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        seconds = (retry_at - current.astimezone(timezone.utc)).total_seconds()
    if not math.isfinite(seconds):
        return None
    return max(0.0, seconds)
