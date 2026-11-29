"""Tehran calendar matching with an explicit rolling-history fallback."""
from datetime import datetime,timezone
from zoneinfo import ZoneInfo

TEHRAN=ZoneInfo("Asia/Tehran")


def calendar(ns):
    return datetime.fromtimestamp(int(ns)//1_000_000_000,tz=timezone.utc).astimezone(TEHRAN)


def select(references,target_ns,policy):
    target=calendar(target_ns)
    matched=[r for r in references if (calendar(r["start_ns"]).weekday(),calendar(r["start_ns"]).hour)==(target.weekday(),target.hour)]
    if len(matched)>=policy.minimum_windows and len({calendar(r["start_ns"]).date() for r in matched})>=policy.seasonal_dates:
        return matched,"REFERENCE_SAME_HOUR_WEEKDAY"
    return references[-288:],"SEASONAL_REFERENCE_UNAVAILABLE"
