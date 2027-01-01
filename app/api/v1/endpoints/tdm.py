"""
TDM Endpoints
Paid meter demand by space or block face for the TDM > Meter Demand page

These are plain `def` endpoints on purpose: the queries and pandas work are blocking, so
FastAPI runs them in its threadpool instead of holding up the event loop.
"""

import logging
from datetime import date as date_type
from typing import List, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, status
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.api.dependencies import require_role, UserProxy
from app.db.session import get_db
from app.models.database import UserRole
from app.utils import meter_demand

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/tdm", tags=["tdm"])

MAX_RANGE_DAYS = 366

Level = Literal["space", "block_face"]
DatePart = Literal["month", "dayofweek", "iso_week"]

tdm_user = require_role([UserRole.TDM, UserRole.MANAGER, UserRole.ADMIN])


def _date_range(
    start_date: date_type = Query(...),
    end_date: date_type = Query(..., description="Inclusive"),
) -> tuple[date_type, date_type]:
    if end_date < start_date:
        raise HTTPException(status_code=400, detail="End date must be on or after the start date.")
    if (end_date - start_date).days >= MAX_RANGE_DAYS:
        raise HTTPException(status_code=400, detail=f"Date range is limited to {MAX_RANGE_DAYS} days.")
    return start_date, end_date


def _http_error(e: Exception) -> HTTPException:
    if isinstance(e, meter_demand.DemandUnavailable):
        return HTTPException(
            status_code=status.HTTP_501_NOT_IMPLEMENTED,
            detail=f"The meter demand package is not available on this server: {e}",
        )
    if isinstance(e, meter_demand.LocationNotFound):
        return HTTPException(status_code=404, detail=f"{e} was not found in the meter list.")
    if isinstance(e, meter_demand.DemandError):
        return HTTPException(status_code=500, detail=f"Could not build this chart. {e}")
    logger.error("Meter demand query failed", exc_info=e)
    return HTTPException(status_code=500, detail="Could not read meter data from the database.")


HANDLED = (meter_demand.DemandUnavailable, meter_demand.LocationNotFound,
           meter_demand.DemandError, SQLAlchemyError)


@router.get("/meter-demand/locations")
def get_meter_locations(
    level: Level = Query("space"),
    db: Session = Depends(get_db),
    current_user: UserProxy = Depends(tdm_user),
):
    """Spaces or block faces to choose from, in display order"""
    try:
        return meter_demand.list_locations(db, level)
    except HANDLED as e:
        raise _http_error(e)


@router.get("/meter-demand/sessions")
def load_meter_sessions(
    date_range: tuple = Depends(_date_range),
    db: Session = Depends(get_db),
    current_user: UserProxy = Depends(tdm_user),
):
    """Load (and cache) every paid session in the range; returns a summary, not the rows"""
    start, end = date_range
    try:
        holidays = meter_demand.get_holidays(start, end)
        sessions = meter_demand.get_sessions(db, start, end)
    except HANDLED as e:
        raise _http_error(e)

    return {
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "session_count": len(sessions),
        "holidays": [
            {"date": f"{day:%Y-%m-%d}", "name": name} for day, name in sorted(holidays.items())
        ],
    }


@router.get("/meter-demand/chart")
def get_meter_demand_chart(
    location: str = Query(..., description="SpaceName or BlockFaceID"),
    level: Level = Query("space"),
    by: List[DatePart] = Query(..., description="Date parts to break the profile out by"),
    chart: Literal["heatmap", "profile"] = Query("heatmap"),
    exclude_holidays: bool = Query(True),
    date_range: tuple = Depends(_date_range),
    db: Session = Depends(get_db),
    current_user: UserProxy = Depends(tdm_user),
):
    """Plotly figure for one space or block face"""
    start, end = date_range
    parts = tuple(p for p in meter_demand.DATE_PARTS if p in by)
    try:
        if meter_demand.get_sessions(db, start, end).empty:
            raise HTTPException(status_code=404, detail="No paid sessions in this date range.")
        figure = meter_demand.build_figure(
            db, level, location, start, end, parts, chart, exclude_holidays
        )
    except HANDLED as e:
        raise _http_error(e)

    # Returned directly: the figure is already plain JSON and can be large
    return JSONResponse(figure)
