"""Clocks and dates, as each source writes them."""

from __future__ import annotations

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

HALIFAX = ZoneInfo("America/Halifax")


def halifax(day: str, clock: str) -> int:
    """A local Halifax time. Sources write '08:00:00', '8:00:00' or '8:00'."""
    hour, minute, second = (str(clock).split(":") + ["0"])[:3]
    at = datetime.fromisoformat(day).replace(hour=int(hour), minute=int(minute), second=int(second), tzinfo=HALIFAX)
    return int(at.timestamp())


def utc(text: str) -> int:
    """A time with no zone that its source means as UTC."""
    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp())


def instant(text: str) -> int:
    """A time that states its own zone."""
    return int(datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp())


def seconds(clock) -> int | None:
    """'14:09' or, under a minute, '37.2'."""
    if clock is None:
        return None
    parts = str(clock).split(":")
    return int(parts[0]) * 60 + int(parts[1]) if len(parts) == 2 else int(float(parts[0]))


def into_period(period: int, clock: int | None, period_s: int | None, ot_s: int | None) -> int | None:
    """Seconds since the period began, from a clock that counts down. Overtime has its own length.

    None when the length is unknown: an empty time is better than a wrong one."""
    length = period_s if period <= 3 else ot_s
    return length - clock if length and clock is not None and clock <= length else None


def num(value) -> int | None:
    return None if value in (None, "") else int(float(value))
