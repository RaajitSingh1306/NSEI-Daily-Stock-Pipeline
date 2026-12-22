"""
nsei_utils.py — shared trading-calendar utilities for the NSEI pipeline.
Uses exchange_calendars (XBOM) when installed, with deterministic fallback to
the built-in NSE holiday table + weekend check.
"""

from datetime import date

_NSE_HOLIDAYS: set[str] = {
    # 2024
    "2024-01-22", "2024-01-26", "2024-03-08", "2024-03-25", "2024-03-29",
    "2024-04-11", "2024-04-14", "2024-04-17", "2024-04-21", "2024-05-01",
    "2024-05-23", "2024-06-17", "2024-07-17", "2024-08-15", "2024-10-02",
    "2024-10-13", "2024-11-01", "2024-11-15", "2024-11-20", "2024-12-25",
    # 2025
    "2025-01-26", "2025-02-26", "2025-03-14", "2025-03-31",
    "2025-04-10", "2025-04-14", "2025-04-18", "2025-05-01",
    "2025-08-15", "2025-08-27", "2025-10-02", "2025-10-20",
    "2025-10-21", "2025-11-05", "2025-12-25",
    # 2026
    "2026-01-26", "2026-03-20", "2026-04-02", "2026-04-06",
    "2026-04-14", "2026-05-01", "2026-08-15", "2026-10-02",
    "2026-10-19", "2026-11-04", "2026-12-25",
}

_XBOM_CAL = None
_XBOM_CHECKED = False


def _get_xbom_calendar():
    """Lazily load and cache the XBOM exchange calendar if installed."""
    global _XBOM_CAL, _XBOM_CHECKED
    if not _XBOM_CHECKED:
        _XBOM_CHECKED = True
        try:
            import exchange_calendars as xcals
            _XBOM_CAL = xcals.get_calendar("XBOM")
        except Exception:
            _XBOM_CAL = None
    return _XBOM_CAL


def is_trading_day(ds: str) -> bool:
    """Return True if ds (YYYY-MM-DD) is an NSE/BSE equity trading session."""
    target_date = date.fromisoformat(ds)
    if target_date.weekday() >= 5:
        return False
    calendar = _get_xbom_calendar()
    if calendar is not None:
        try:
            if calendar.first_session.date() <= target_date <= calendar.last_session.date():
                return bool(calendar.is_session(ds))
        except Exception:
            pass
    return ds not in _NSE_HOLIDAYS
