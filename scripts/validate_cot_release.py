"""Fail closed unless every published COT market belongs to one validated week."""
import json
import math
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

MEASURE = 'net_positioning_rolling_156_week_percentile'


# Official CFTC holiday shifts in 2026, mapped from original Friday to Monday.
# Source: https://www.cftc.gov/MarketReports/CommitmentsofTraders/ReleaseSchedule/index.htm
# The report still describes the preceding Tuesday, not Monday's positioning.
_CFTC_HOLIDAY_RELEASES_2026 = {
    '2026-01-02': '2026-01-05',
    '2026-06-19': '2026-06-22',
    '2026-07-03': '2026-07-06',
    '2026-11-13': '2026-11-16',
    '2026-11-27': '2026-11-30',
    '2026-12-25': '2026-12-28',
}


# CFTC semiweekly publication began on 16 December 2026.
# 2026 transition and holiday dates are explicit; 2027 holiday Friday releases
# move to the specified Monday. The reported observation remains Wednesday.
_SEMIWEEKLY_2026 = {
    date(2026, 12, 16): date(2026, 12, 14),
    date(2026, 12, 18): date(2026, 12, 16),
    date(2026, 12, 23): date(2026, 12, 21),
    date(2026, 12, 30): date(2026, 12, 28),
}
_HOLIDAY_FRIDAYS_2027 = {
    date(2027, 1, 1), date(2027, 6, 18), date(2027, 11, 12),
    date(2027, 11, 26), date(2027, 12, 24), date(2027, 12, 31),
}


def _semiweekly_expected(now):
    from zoneinfo import ZoneInfo
    eastern = ZoneInfo('America/New_York')
    day = now.astimezone(eastern).date()
    for offset in range(15):
        release_day = day - timedelta(days=offset)
        if now < datetime.combine(release_day, datetime.min.time(), eastern).replace(hour=15, minute=30):
            continue
        if release_day.year == 2026:
            if release_day in _SEMIWEEKLY_2026:
                return _SEMIWEEKLY_2026[release_day].isoformat()
            if release_day == date(2026, 12, 11):
                return '2026-12-08'
            continue
        if release_day in _HOLIDAY_FRIDAYS_2027:
            continue
        if release_day.weekday() == 0 and release_day - timedelta(days=3) in _HOLIDAY_FRIDAYS_2027:
            return (release_day - timedelta(days=5)).isoformat()
        if release_day.weekday() in (2, 4):
            return (release_day - timedelta(days=2)).isoformat()
    raise ValueError('No scheduled semiweekly CFTC release found')


def expected_week(now=None):
    now = now or datetime.now(timezone.utc)
    day = now.date()
    if day >= date(2026, 12, 16):
        return _semiweekly_expected(now)
    expected = day - timedelta(days=(day.weekday() - 1) % 7)
    # Tuesday observations normally publish Friday 15:30 New York time.
    # Honor the official holiday-adjusted dates; never call unreleased data stale.
    from zoneinfo import ZoneInfo
    friday = expected + timedelta(days=3)
    scheduled = _CFTC_HOLIDAY_RELEASES_2026.get(friday.isoformat(), friday.isoformat())
    release_day = datetime.fromisoformat(scheduled).date()
    release = datetime.combine(release_day, datetime.min.time(), ZoneInfo('America/New_York')).replace(hour=15, minute=30)
    if now < release:
        expected -= timedelta(days=7)
    return expected.isoformat()

def validate(inspector, gate, expected):
    if inspector.get('engine') != 'weekly_inspector_flow' or inspector.get('measure') != MEASURE:
        raise ValueError('Incompatible Weekly Inspector source or measure')
    markets = inspector.get('markets') or {}
    if len(markets) != 26:
        raise ValueError(f'Expected 26 markets, found {len(markets)}')
    for name, market in markets.items():
        rows = market.get('rows') or []
        if not market.get('available') or not rows or rows[-1][0] != expected:
            raise ValueError(f'{name}: missing or stale report; expected {expected}')
        dates = [r[0] for r in rows]
        if dates != sorted(set(dates)):
            raise ValueError(f'{name}: duplicate or unordered history')
        # Do not silently turn 156 weekly observations into 78 weeks.
        recent = [date.fromisoformat(d).isocalendar()[:2] for d in dates if d >= '2026-12-14']
        if len(recent) != len(set(recent)):
            raise ValueError(f'{name}: multiple semiweekly reports in one weekly history bucket')
        for group in rows[-1][1:4]:
            if len(group) < 16 or any(isinstance(group[i], bool) or not isinstance(group[i], (int, float)) or not math.isfinite(group[i]) for i in (0, 1, 4)):
                raise ValueError(f'{name}: missing participant net, change or percentile')
            for i in (4, 12, 13, 14, 15):
                if group[i] is not None and not 0 <= group[i] <= 100:
                    raise ValueError(f'{name}: invalid percentile')
    if gate.get('report_date') != expected or gate.get('checked_count') != 26 or gate.get('passed_count') != 26 or gate.get('failed_count') != 0 or gate.get('error') or gate.get('exit_code') != 0:
        raise ValueError('Source integrity gate does not certify all 26 markets for ' + expected)
    return expected


def main():
    inspector = json.loads(Path('web-dashboard/public/data/cot_weekly_inspector_latest.json').read_text())
    gate = json.loads(Path('data/cot_weekly_integrity_gate_latest.json').read_text())
    # Validate against the actual certified CFTC source week, not an assumed
    # Friday publication. The CFTC can delay releases (or its annual archives
    # can lag). Never label a prior report as the expected current week.
    source_week = gate.get('report_date')
    if not isinstance(source_week, str) or not source_week:
        raise ValueError('Missing certified CFTC report date')
    if source_week > expected_week():
        raise ValueError('Certified source report date is in the future')
    week = validate(inspector, gate, source_week)
    scheduled_week = expected_week()
    if week < scheduled_week:
        print(f'::warning title=COT source publication lag::Official source is {week}; expected calendar week is {scheduled_week}. Dashboard must display source week, not imply current positioning.')
    print(f'PASS: all 26 Inspector markets and source integrity checks agree on certified {week}')


if __name__ == '__main__':
    main()
