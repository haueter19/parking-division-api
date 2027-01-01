"""
Meter demand data for the TDM section.

Loads paid sessions (dw.MeterSession) and space metadata (dw.MeterSpace), then hands them
to parking.meters.demand, which is installed on the API host and is not in this repo.
It is imported lazily so the rest of the app still runs where it is missing.

The slow steps are cached in memory (per worker process) so that only a change of dates
goes back to the database:
    meters    -> one entry
    sessions  -> per date range
    cube      -> per (level, date range), built from the cached sessions
    profile   -> per (cube, date parts, holiday setting)
"""

import json
import logging
import re
import threading
import time
from collections import OrderedDict
from datetime import date, datetime, time as time_type
from typing import Any, Callable, Hashable

import pandas as pd
from sqlalchemy import text
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)

# Page toggle value -> (grouping key used by parking.meters.demand, dw.MeterSpace column)
LEVELS = {
    "space": ("space_name", "SpaceName"),
    "block_face": ("BlockFaceID", "BlockFaceID"),
}
# Order matters: it is the order the parts are passed to profile(by=...)
DATE_PARTS = ("month", "dayofweek", "iso_week")

CACHE_TTL_SECONDS = 60 * 60


class DemandUnavailable(Exception):
    """The parking package is not installed on this server."""


class DemandError(Exception):
    """The parking package could not process the request."""


class LocationNotFound(Exception):
    """The requested space or block face is not in dw.MeterSpace."""


class _Cache:
    """Small LRU cache with a TTL. Concurrent requests for one key share a single build."""

    def __init__(self, maxsize: int, ttl: float = CACHE_TTL_SECONDS):
        self._maxsize = maxsize
        self._ttl = ttl
        self._items: "OrderedDict[Hashable, tuple[float, Any]]" = OrderedDict()
        self._building: dict[Hashable, threading.Lock] = {}
        self._lock = threading.Lock()

    def _lookup(self, key: Hashable):
        """Return the live (expiry, value) entry or None. Call with self._lock held."""
        entry = self._items.get(key)
        if entry is None:
            return None
        if entry[0] <= time.monotonic():
            del self._items[key]
            return None
        self._items.move_to_end(key)
        return entry

    def get_or_build(self, key: Hashable, build: Callable[[], Any]) -> Any:
        with self._lock:
            entry = self._lookup(key)
            if entry:
                return entry[1]
            key_lock = self._building.setdefault(key, threading.Lock())

        with key_lock:
            with self._lock:
                entry = self._lookup(key)
            if entry:
                return entry[1]
            try:
                value = build()
                with self._lock:
                    self._items[key] = (time.monotonic() + self._ttl, value)
                    self._items.move_to_end(key)
                    while len(self._items) > self._maxsize:
                        self._items.popitem(last=False)
                return value
            finally:
                with self._lock:
                    self._building.pop(key, None)


# Sessions and cubes can be large, so only a few date ranges are kept
_meters_cache = _Cache(maxsize=1)
_sessions_cache = _Cache(maxsize=3)
_cube_cache = _Cache(maxsize=6)
_profile_cache = _Cache(maxsize=24)


# ── Data ─────────────────────────────────────────────────────────────────────

def _range_bounds(start: date, end: date) -> tuple[datetime, datetime]:
    """Midnight on the first day to the last second of the last day (both days included)."""
    return datetime.combine(start, time_type.min), datetime.combine(end, time_type(23, 59, 59))


def get_meters(db: Session) -> pd.DataFrame:
    return _meters_cache.get_or_build(
        "meters", lambda: pd.read_sql(text("SELECT *, SpaceName AS space_name FROM dw.MeterSpace"), db.connection())
    )


def get_sessions(db: Session, start: date, end: date) -> pd.DataFrame:
    """Paid sessions overlapping the date range, for every space."""

    def build():
        range_start, range_end = _range_bounds(start, end)
        began = time.perf_counter()
        df = pd.read_sql(
            text("""
                SELECT *, SpaceName AS space_name, StartTime AS 'start', EndTime AS 'end'
                FROM dw.MeterSession
                WHERE StartTime <= :range_end AND EndTime >= :range_start
            """),
            db.connection(),
            params={"range_start": range_start, "range_end": range_end},
        )
        logger.info("Loaded %d meter sessions for %s to %s in %.1fs",
                    len(df), start, end, time.perf_counter() - began)
        return df

    return _sessions_cache.get_or_build((start, end), build)


# ── Locations ────────────────────────────────────────────────────────────────

def _label(value: Any) -> str:
    """Text form of an id. Integer ids read as float (because of NULLs) lose the '.0'."""
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value).strip()


def _natural_key(value: str) -> list:
    """Sort 'A2' before 'A10'."""
    return [(0, int(p), "") if p.isdecimal() else (1, 0, p.lower())
            for p in re.split(r"(\d+)", value) if p]


def _first_common(values: pd.Series):
    """Most frequent non-null value, or None."""
    counts = values.dropna().value_counts()
    return str(counts.index[0]) if len(counts) else None


def list_locations(db: Session, level: str) -> list[dict]:
    """
    Selectable spaces or block faces, sorted by LocationType, Facility_Name_Full, then name.
    Missing values sort last. A block face takes the most common value among its spaces.
    """
    column = LEVELS[level][1]
    meters = get_meters(db)

    options = []
    for value, group in meters.dropna(subset=[column]).groupby(column, sort=False):
        options.append({
            "id": _label(value),
            "location_type": _first_common(group["LocationType"]),
            "facility": _first_common(group["Facility_Name_Full"]),
            "space_count": int(group["SpaceName"].nunique()),
        })

    def sort_key(option):
        location_type, facility = option["location_type"], option["facility"]
        return (location_type is None, (location_type or "").lower(),
                facility is None, (facility or "").lower(),
                _natural_key(option["id"]))

    return sorted(options, key=sort_key)


def _resolve_location(db: Session, level: str, location_id: str) -> Any:
    """Turn the id sent by the browser back into the value (and type) stored in the data."""
    for value in get_meters(db)[LEVELS[level][1]].dropna().unique():
        if _label(value) == location_id:
            return value.item() if hasattr(value, "item") else value
    raise LocationNotFound(location_id)


# ── Demand ───────────────────────────────────────────────────────────────────

def _demand_module():
    try:
        from parking.meters import demand
    except ImportError as e:
        raise DemandUnavailable(str(e)) from e
    return demand


def get_holidays(start: date, end: date) -> dict:
    """City holidays within the range, keyed exactly as holidays_for_year returns them."""
    try:
        from parking.core.city_calendar import holidays_for_year
    except ImportError as e:
        raise DemandUnavailable(str(e)) from e

    return {
        day: name
        for year in range(start.year, end.year + 1)
        for day, name in holidays_for_year(year).items()
        if start <= pd.Timestamp(day).date() <= end
    }


def _get_profile(db: Session, level: str, start: date, end: date,
                 by: tuple[str, ...], exclude_holidays: bool):
    def build_cube():
        range_start, range_end = _range_bounds(start, end)
        return _demand_module().accumulate(
            get_sessions(db, start, end), get_meters(db), LEVELS[level][0], range_start, range_end
        )

    def build_profile():
        cube = _cube_cache.get_or_build((level, start, end), build_cube)
        holidays = list(get_holidays(start, end)) if exclude_holidays else []
        return cube.profile(by=by, exclude_dates=holidays)

    return _profile_cache.get_or_build((level, start, end, by, exclude_holidays), build_profile)


def build_figure(db: Session, level: str, location_id: str, start: date, end: date,
                 by: tuple[str, ...], chart: str, exclude_holidays: bool) -> dict:
    """Plotly figure (as a dict of data/layout) for one space or block face."""
    location = _resolve_location(db, level, location_id)
    demand = _demand_module()
    # Query first, so that a database error is not reported as a demand error
    get_sessions(db, start, end)

    try:
        profile = _get_profile(db, level, start, end, by, exclude_holidays)
        plot = demand.plot_profile if chart == "profile" else demand.plot_heatmap
        return json.loads(plot(profile, location, LEVELS[level][0]).to_json())
    except DemandUnavailable:
        raise
    except Exception as e:
        logger.exception("Demand %s failed for %s %s, %s to %s, by %s",
                         chart, level, location_id, start, end, by)
        raise DemandError(f"{type(e).__name__}: {e}") from e
