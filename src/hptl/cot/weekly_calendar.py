"""Weekly COT observation policy after the CFTC semiweekly reporting transition."""
from datetime import date

SEMIWEEKLY_START = date(2026, 12, 14)


def latest_weekly_dates(dates):
    """Keep the latest actual report per ISO week from the semiweekly transition.

    Historical observations and raw source files are unchanged.
    """
    buckets = {}
    for value in sorted(set(dates)):
        day = date.fromisoformat(str(value)[:10])
        key = ("weekly", *day.isocalendar()[:2]) if day >= SEMIWEEKLY_START else ("historical", day)
        buckets[key] = value
    return sorted(buckets.values())
