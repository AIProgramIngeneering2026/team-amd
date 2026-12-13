"""Timing rules for one INTERMAGNET HTTP operation."""
import re
from datetime import datetime, timedelta, timezone
from typing import Optional


ATTEMPT_TIMEOUT = 4.0
OPERATION_TIMEOUT = 8.0
MAX_ATTEMPTS = 2
RETRY_BACKOFF = 0.250

_WEEKDAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")
_SHORT_DAY = "|".join(day[:3] for day in _WEEKDAYS)
_LONG_DAY = "|".join(_WEEKDAYS)
_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
_MONTH = "(?P<month>" + "|".join(_MONTHS) + ")"
_CLOCK = r"(?P<hour>[0-9]{2}):(?P<minute>[0-9]{2}):(?P<second>[0-9]{2})"
_HTTP_DATES = (
    re.compile(rf"(?P<weekday>{_SHORT_DAY}), (?P<day>[0-9]{{2}}) {_MONTH} "
               rf"(?P<year>[0-9]{{4}}) {_CLOCK} GMT"),
    re.compile(rf"(?P<weekday>{_LONG_DAY}), (?P<day>[0-9]{{2}})-{_MONTH}-"
               rf"(?P<year>[0-9]{{2}}) {_CLOCK} GMT"),
    re.compile(rf"(?P<weekday>{_SHORT_DAY}) {_MONTH} (?P<day>[0-9]{{2}}| [0-9]) "
               rf"{_CLOCK} (?P<year>[0-9]{{4}})"),
)


def _http_date(value: str, now: datetime) -> datetime:
    for pattern in _HTTP_DATES:
        match = pattern.fullmatch(value)
        if match is not None:
            break
    else:
        raise ValueError("Invalid HTTP-date")

    year = int(match["year"])
    month = _MONTHS.index(match["month"]) + 1
    day, hour, minute, second = (int(match[key]) for key in ("day", "hour", "minute", "second"))
    if len(match["year"]) == 2:
        # Choose the latest matching year no more than 50 calendar years ahead.
        cutoff = (now.year + 50, now.month, now.day, now.hour, now.minute, now.second)
        year += cutoff[0] // 100 * 100
        if (year, month, day, hour, minute, second) > cutoff:
            year -= 100

    stamp = datetime(year, month, day, hour, minute, min(second, 59), tzinfo=timezone.utc)
    if not _WEEKDAYS[stamp.weekday()].startswith(match["weekday"]) or second > 60:
        raise ValueError("Invalid HTTP-date")
    # HTTP-date permits 23:59:60. datetime has no separate leap-second value.
    if second == 60:
        if (hour, minute) != (23, 59):
            raise ValueError("Invalid HTTP-date")
        stamp += timedelta(seconds=1)
    return stamp


def retry_delay(retry_after: Optional[str], *, remaining: float, now: datetime) -> Optional[float]:
    """Return a delay only if there will still be time for another attempt."""
    if retry_after is None:
        delay = RETRY_BACKOFF
    else:
        value = retry_after.strip(" \t")
        if re.fullmatch(r"[0-9]+", value):
            # A huge valid integer becomes infinity and cannot fit the budget.
            delay = float(value)
        else:
            try:
                delay = max(0.0, (_http_date(value, now) - now).total_seconds())
            except (ValueError, OverflowError):
                return None
    return delay if delay < remaining else None
