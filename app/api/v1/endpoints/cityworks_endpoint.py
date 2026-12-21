from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.orm import Session
from sqlalchemy import bindparam, text
from typing import Optional, List
from datetime import datetime
import traceback
from pydantic import BaseModel
from starlette.concurrency import run_in_threadpool
from cityworks import CityworksSession, CityworksConfig
from cityworks.api.work_order import WorkOrderAPI
from cityworks.gis import parking
from cityworks.queries.work_orders import get_work_order_details_json
from app.config import settings
from app.db.session import get_db
from app.api.dependencies import get_current_active_user, require_role, UserProxy
from app.models.database import UserRole


# ==================== Pydantic Models ====================

class AssetProcessData(BaseModel):
    entity_uid: str
    entity_sid: int
    entity_type: str
    space_name: Optional[str] = None
    space_type: Optional[str] = None
    current_sde_status: Optional[str] = None
    recent_space_out_of_service: Optional[str] = None
    ada_relocation: Optional[str] = "Unknown"
    object_id: Optional[int] = None
    event_id: Optional[int] = None
    date_returned: Optional[str] = None
    x: Optional[float] = None
    y: Optional[float] = None
    sign_start_date: Optional[str] = None
    sign_end_date: Optional[str] = None


class ProcessSpacesRequest(BaseModel):
    workflow_type: str  # 'out_of_service', 'return_to_service', or 'out_of_service_and_return'
    assets: List[AssetProcessData]
    # Out of service fields
    revenue_collected: Optional[str] = None
    removal_method: Optional[str] = None
    reason_removed: Optional[str] = None
    # Common fields
    notes: Optional[str] = None

router = APIRouter(prefix="/cityworks", tags=["cityworks"])


@router.get("/work-orders")
async def get_work_orders(
    status_filter: Optional[str] = None,
    submit_to: Optional[str] = None,
    initiate_date_start: Optional[str] = None,
    initiate_date_end: Optional[str] = None,
    actual_start_date_start: Optional[str] = None,
    actual_start_date_end: Optional[str] = None,
    parent_template: Optional[str] = None,
    requested_by: Optional[str] = None,
    db: Session = Depends(get_db),
    current_user: UserProxy = Depends(require_role([UserRole.MANAGER, UserRole.ADMIN]))
):
    """
    Return work orders with TemplateId = '217' (Update GIS).

    Query parameters:
    - status_filter: Filter by work order status
    - submit_to: Filter by assigned user/group
    - initiate_date_start/end: Filter by initiate date range (YYYY-MM-DD)
    - actual_start_date_start/end: Filter by actual start date range (YYYY-MM-DD)
    - parent_template: Filter by parent template description
    - requested_by: Filter by requesting user
    """

    query = text("""
        SELECT 
            wo.WorkOrderId, wo.WorkOrderSid, wo.Description, wo.Status, wo.Supervisor, wo.RequestedBy, wo.InitiatedBy, wo.InitiateDate, wo.SubmitTo, wo.DateSubmitTo, wo.DateSubmitToOpen, wo.WorkCompletedBy, 
            wo.Location, wo.WoAddress, wo.ProjStartDate, wo.ProjFinishDate, wo.ActualStartDate, wo.ActualFinishDate, wo.Cancel, wo.WoXCoordinate x_coord, wo.WOYCOORDINATE y_coord, 
            wo.SupervisorSid, wo.RequestedBySid, wo.InitiatedBySid, wo.SubmitToSid, wo.SubmitToOpenBySid, wo.WorkCompletedBySid,
            pa.WorkOrderId ParentWorkOrderId,
            CASE
                WHEN pa.Description IS NULL AND wo.WOTemplateId = '1586' THEN 'Portable CC Reader Move'
                WHEN pa.Description IS NULL AND wo.WOTemplateId = '217' THEN 'No parent'
                ELSE pa.Description
            END As ParentTemplateDescription,
            CASE
                WHEN pa.Description = 'No Parking Sign Check' THEN pa.ProjStartDate
                WHEN pa.Description IN ('Hood Install', 'Hood/Sign Space') THEN pa.ActualFinishDate
                ELSE NULL
            END AS ParentStartDate,
            CASE
                WHEN pa.Description = 'No Parking Sign Check' THEN pa.ProjFinishDate
                WHEN pa.Description IN ('Hood Removal', 'Hood/Sign Removal') THEN pa.ActualFinishDate
                ELSE NULL
            END AS ParentFinishDate
        FROM CITYWORKS.azteca.WorkOrder wo
        LEFT JOIN CITYWORKS.azteca.ActivityLink al ON (wo.WorkOrderId = al.DestActivityId AND al.DestActivityType = 'WorkOrder' AND al.LinkType = 'Parent' AND al.SourceActivityType = 'WorkOrder')
        LEFT JOIN CITYWORKS.azteca.WorkOrder pa ON (al.SourceActivityId = pa.WorkOrderId)
        WHERE
            wo.DomainID = 3
            AND wo.WOTEMPLATEID IN ('217', '1586')
            AND wo.Status IN ('OPEN', 'HOLD')
        ORDER BY 1 DESC
    """)

    try:
        rows = db.execute(query).fetchall()
        
        work_orders = []
        for row in rows:
            work_orders.append({
                "work_order_id": row.WorkOrderId,
                "work_order_sid": row.WorkOrderSid,
                "description": row.Description,
                "status": row.Status,
                "submit_to": row.SubmitTo,
                "initiate_date": row.InitiateDate.isoformat() if row.InitiateDate else None,
                "actual_start_date": row.ActualStartDate.isoformat() if row.ActualStartDate else None,
                "parent_template": f"{row.ParentWorkOrderId} - {row.ParentTemplateDescription}",
                "parent_start_date": row.ParentStartDate.isoformat() if row.ParentStartDate else None,
                "parent_end_date": row.ParentFinishDate.isoformat() if row.ParentFinishDate else None,
                "requested_by": row.RequestedBy
            })

        return {"work_orders": work_orders, "count": len(work_orders)}

    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error fetching work orders: {str(e)}"
        )


@router.get("/work-orders/{work_order_id}")
async def get_work_order_detail(
    work_order_id: int,
    db: Session = Depends(get_db),
    current_user: UserProxy = Depends(require_role([UserRole.MANAGER, UserRole.ADMIN]))
):
    """
    Return detailed information for a specific work order with validated assets.

    Returns work order details, attached assets enriched with SDE space data,
    per-asset workflow actions, and validation status — all in a single call.
    """

    try:
        response = get_work_order_details_json(work_order_id)

        if not response['work_order']:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Work order {work_order_id} not found"
            )

        # Enrich with workflow, SDE space data, per-asset actions, and validation
        parking.prepare_work_order(response)

        return response

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error fetching work order details: {str(e)}"
        )



def _json_safe(value):
    """Convert pandas/numpy/datetime values (including list-like cells) into plain JSON-friendly types."""
    if value is None:
        return None
    if isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    # List-like cells (lists, tuples, sets, numpy arrays, Series) → list, converted element by element
    if isinstance(value, (list, tuple, set)) or hasattr(value, 'tolist'):
        seq = value.tolist() if hasattr(value, 'tolist') else list(value)
        if isinstance(seq, list):
            return [_json_safe(v) for v in seq]
        value = seq                 # 0-d numpy array → its scalar
    try:
        import pandas as pd
        if pd.isna(value):          # NaN, NaT, pd.NA
            return None
    except (ImportError, TypeError, ValueError):
        pass
    if hasattr(value, 'isoformat'):
        return value.isoformat()
    if hasattr(value, 'item'):      # numpy scalar → Python scalar
        try:
            return value.item()
        except (ValueError, TypeError):
            pass
    if isinstance(value, float):
        return value
    return str(value)               # Decimal, UUID, etc.


def _compliance_records(result):
    """
    Normalize check_work_order output to (columns, list of dicts).
    Handles a DataFrame, a list of dicts, or a tuple/list/dict of DataFrames.
    """
    if result is None:
        return [], []
    if hasattr(result, 'to_dict') and hasattr(result, 'columns'):          # single DataFrame
        return [str(c) for c in result.columns], result.to_dict(orient='records')
    if isinstance(result, dict):
        result = list(result.values())
    parts = list(result)
    if parts and all(hasattr(p, 'to_dict') and hasattr(p, 'columns') for p in parts):  # several DataFrames
        columns, records = [], []
        for part in parts:
            cols, recs = _compliance_records(part)
            columns += [c for c in cols if c not in columns]
            records += recs
        return columns, records
    records = [dict(r) if not isinstance(r, dict) else r for r in parts]   # list of dicts / mappings
    columns = list(dict.fromkeys(str(k) for r in records for k in r.keys()))
    return columns, records


@router.get("/work-orders/{work_order_id}/compliance-check")
async def get_work_order_compliance_check(
    work_order_id: int,
    current_user: UserProxy = Depends(require_role([UserRole.MANAGER, UserRole.ADMIN]))
):
    """
    Run the compliance check for a work order and return its rows split by RowType.

    Uses parking.cityworks.compliance_check.run_check.check_work_order (installed on the
    API host, not in this repo). Columns are passed through as-is, in their original order.
    """
    try:
        from parking.cityworks.compliance_check.run_check import check_work_order
    except ImportError as e:
        raise HTTPException(
            status_code=status.HTTP_501_NOT_IMPLEMENTED,
            detail=f"Compliance check package is not available on this server: {e}"
        )

    try:
        result = await run_in_threadpool(check_work_order, work_order_id)
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error running compliance check: {str(e)}"
        )

    try:
        columns, records = _compliance_records(result)
        tree, findings = [], []
        for rec in records:
            row = {str(k): _json_safe(v) for k, v in rec.items()}
            row_type = str(row.get('RowType') or '').upper()
            if row_type == 'TREE':
                tree.append(row)
            elif row_type == 'FINDING':
                findings.append(row)
    except Exception as e:
        traceback.print_exc()
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error reading compliance check output ({type(result).__name__}): {type(e).__name__}: {e}"
        )

    return {
        "work_order_id": work_order_id,
        "columns": columns,
        "tree": tree,
        "findings": findings,
    }


@router.get("/assets/history")
async def get_asset_work_order_history(
    asset: List[str] = Query(..., description="One or more EntityUids or SpaceNames (repeat the param or comma-separate)"),
    db: Session = Depends(get_db),
    current_user: UserProxy = Depends(require_role([UserRole.CITYWORKS, UserRole.MANAGER, UserRole.ADMIN]))
):
    """
    Return the work order history for one or more assets.

    Each search term is matched against WorkOrderEntity.EntityUid directly, and against
    dw.SpaceLookup.SpaceName (SourceLayer = EntityType, AssetId = EntityUid). The lookup
    is maintained by hand and can lag, so the direct EntityUid match always applies.

    FinalCloseDate is the date the work was actually finished:
    - 'No Parking Sign Check' work orders → ProjFinishDate (the sign's end date)
    - Sign / hood work orders (and anything else) → ActualFinishDate

    HasGis is 1 when the work order has a child Update GIS (template 217) work order.
    """
    terms = sorted({t.strip() for raw in asset for t in raw.split(',') if t.strip()})
    if not terms:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="At least one asset is required")
    if len(terms) > 100:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="At most 100 assets per request")

    # COLLATE DATABASE_DEFAULT guards against collation conflicts between dw (PUReporting) and CITYWORKS
    query = text("""
        WITH matched AS (
            SELECT woe.WorkOrderSid, woe.EntityUid, woe.EntityType
            FROM CITYWORKS.azteca.WORKORDERENTITY woe
            WHERE woe.EntityUid IN :terms
            UNION
            SELECT woe.WorkOrderSid, woe.EntityUid, woe.EntityType
            FROM dw.SpaceLookup sl
            INNER JOIN CITYWORKS.azteca.WORKORDERENTITY woe
                ON (woe.EntityUid COLLATE DATABASE_DEFAULT = sl.AssetId COLLATE DATABASE_DEFAULT
                    AND woe.EntityType COLLATE DATABASE_DEFAULT = sl.SourceLayer COLLATE DATABASE_DEFAULT)
            WHERE sl.SpaceName IN :terms
        )
        SELECT
            m.EntityUid, m.EntityType, sp.SpaceName,
            wo.WorkOrderId, wo.Description, wo.Status,
            wo.InitiateDate, wo.DateSubmitTo, wo.ProjStartDate, wo.ProjFinishDate,
            wo.ActualFinishDate, wo.DateWoClosed, wo.InitiatedBy, wo.WorkCompletedBy,
            CASE
                WHEN wo.Description = 'No Parking Sign Check' THEN wo.ProjFinishDate
                ELSE wo.ActualFinishDate  -- sign / hood work orders
            END AS FinalCloseDate,
            par.ParentId, par.ParentType, par.ParentDescription,
            CASE WHEN EXISTS (
                SELECT 1
                FROM CITYWORKS.azteca.ActivityLink cl
                INNER JOIN CITYWORKS.azteca.WorkOrder ch ON (cl.DestActivityId = ch.WorkOrderId)
                WHERE cl.SourceActivityId = wo.WorkOrderId
                  AND cl.SourceActivityType = 'WorkOrder'
                  AND cl.DestActivityType = 'WorkOrder'
                  AND cl.LinkType = 'Parent'
                  AND ch.WOTemplateId = '217'
            ) THEN 1 ELSE 0 END AS HasGis
        FROM matched m
        INNER JOIN CITYWORKS.azteca.WorkOrder wo ON (m.WorkOrderSid = wo.WorkOrderSid)
        OUTER APPLY (
            SELECT TOP 1 s.SpaceName
            FROM dw.SpaceLookup s
            WHERE s.AssetId COLLATE DATABASE_DEFAULT = m.EntityUid COLLATE DATABASE_DEFAULT
              AND s.SourceLayer COLLATE DATABASE_DEFAULT = m.EntityType COLLATE DATABASE_DEFAULT
            ORDER BY s.RefreshedAt DESC
        ) sp
        OUTER APPLY (
            SELECT TOP 1
                al.SourceActivityId AS ParentId,
                al.SourceActivityType AS ParentType,
                pa.Description AS ParentDescription
            FROM CITYWORKS.azteca.ActivityLink al
            LEFT JOIN CITYWORKS.azteca.WorkOrder pa
                ON (al.SourceActivityType = 'WorkOrder' AND al.SourceActivityId = pa.WorkOrderId)
            WHERE al.DestActivityId = wo.WorkOrderId
              AND al.DestActivityType = 'WorkOrder'
              AND al.LinkType = 'Parent'
            ORDER BY CASE WHEN al.SourceActivityType = 'WorkOrder' THEN 0 ELSE 1 END
        ) par
        WHERE wo.DomainID = 3
        ORDER BY FinalCloseDate DESC, wo.WorkOrderId DESC, wo.InitiateDate DESC
    """).bindparams(bindparam("terms", expanding=True))

    refreshed_sql = text("SELECT MAX(RefreshedAt) AS RefreshedAt FROM dw.SpaceLookup")

    def iso(d):
        return d.isoformat() if d else None

    try:
        rows = db.execute(query, {"terms": terms}).fetchall()
        history = [{
            "entity_uid": row.EntityUid,
            "entity_type": row.EntityType,
            "space_name": row.SpaceName,
            "work_order_id": row.WorkOrderId,
            "description": row.Description,
            "status": row.Status,
            "initiate_date": iso(row.InitiateDate),
            "date_submit_to": iso(row.DateSubmitTo),
            "proj_start_date": iso(row.ProjStartDate),
            "proj_finish_date": iso(row.ProjFinishDate),
            "actual_finish_date": iso(row.ActualFinishDate),
            "date_wo_closed": iso(row.DateWoClosed),
            "initiated_by": row.InitiatedBy,
            "work_completed_by": row.WorkCompletedBy,
            "final_close_date": iso(row.FinalCloseDate),
            "parent_id": str(row.ParentId) if row.ParentId is not None else None,
            "parent_type": row.ParentType,
            "parent_description": row.ParentDescription,
            "has_gis": bool(row.HasGis),
        } for row in rows]

        # Report search terms that matched nothing (e.g. a SpaceName missing from the lookup)
        found = {str(v).strip().lower() for h in history for v in (h["entity_uid"], h["space_name"]) if v}
        unmatched = [t for t in terms if t.lower() not in found]

        refreshed = db.execute(refreshed_sql).scalar()

        return {
            "search_terms": terms,
            "unmatched_terms": unmatched,
            "space_lookup_refreshed_at": iso(refreshed),
            "work_orders": history,
            "count": len(history),
        }

    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error fetching asset history: {str(e)}"
        )


@router.get("/stats")
async def get_cityworks_stats(
    db: Session = Depends(get_db),
    current_user: UserProxy = Depends(require_role([UserRole.CITYWORKS, UserRole.MANAGER, UserRole.ADMIN]))
):
    """
    Return summary stats for the Cityworks landing page.

    Returns:
    - open_count: Current open/hold Update GIS work orders
    - assigned_last_week: Work orders with DateSubmitToOpen in last 7 days
    - closed_last_week: Work orders closed/completed in last 7 days
    - avg_days_to_complete: Moving average (last 90 days) of InitiateDate → ActualFinishDate
    """
    stats_sql = text("""
        SELECT
            -- Open ticket count
            SUM(CASE WHEN wo.Status IN ('OPEN', 'HOLD') THEN 1 ELSE 0 END) AS open_count,

            -- Assigned last 7 days (DateSubmitToOpen populated in last week)
            SUM(CASE
                WHEN wo.InitiateDate >= DATEADD(DAY, -7, GETDATE())
                     AND wo.InitiateDate < GETDATE()
                THEN 1 ELSE 0
            END) AS assigned_last_week,

            -- Closed/completed last 7 days
            SUM(CASE
                WHEN wo.Status IN ('CLOSED', 'COMPLETE', 'FINALREV', 'FINANCE')
                     AND wo.ActualFinishDate >= DATEADD(DAY, -7, GETDATE())
                     AND wo.ActualFinishDate < GETDATE()
                THEN 1 ELSE 0
            END) AS closed_last_week,

            -- Moving average days to complete (last 90 days of closed tickets)
            AVG(CASE
                WHEN wo.Status IN ('CLOSED', 'COMPLETE', 'FINALREV', 'FINANCE')
                     AND wo.ActualFinishDate IS NOT NULL
                     AND wo.InitiateDate IS NOT NULL
                     AND wo.ActualFinishDate >= DATEADD(DAY, -90, GETDATE())
                THEN CAST(DATEDIFF(DAY, wo.InitiateDate, wo.ActualFinishDate) AS FLOAT)
                ELSE NULL
            END) AS avg_days_to_complete,
            -- Closed but not completed
            SUM(CASE
                WHEN wo.Status In ('COMPLETE') AND wo.DateWoClosed IS NULL THEN 1
                ELSE 0
            END) As closed_not_completed

        FROM CITYWORKS.azteca.WorkOrder wo
        WHERE wo.DomainID = 3
          AND wo.WOTEMPLATEID IN ('217', '1586')
    """)

    try:
        row = db.execute(stats_sql).fetchone()
        return {
            "open_count": int(row.open_count or 0),
            "assigned_last_week": int(row.assigned_last_week or 0),
            "closed_last_week": int(row.closed_last_week or 0),
            "avg_days_to_complete": round(float(row.avg_days_to_complete), 1) if row.avg_days_to_complete is not None else None,
            "closed_not_completed": int(row.closed_not_completed or 0)
        }
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error fetching Cityworks stats: {str(e)}"
        )


@router.get("/filter-options")
async def get_filter_options(
    db: Session = Depends(get_db),
    current_user: UserProxy = Depends(require_role([UserRole.MANAGER, UserRole.ADMIN]))
):
    """
    Return distinct values for filter dropdowns.
    """
    filters = {}

    # TODO: Fill the filter lists with actual queries, but set up in the cache so they don't run all the time

    parent_templates = text("""select 
        distinct wo.Description
    from CITYWORKS.azteca.WorkOrder wo
    inner join CITYWORKS.azteca.WOTEMPLATE t On (wo.WOTEMPLATEID = t.WOTEMPLATEID)
    left join CITYWORKS.azteca.ActivityLink al On (wo.WorkorderId=al.SOURCEACTIVITYID)
    left join CITYWORKS.azteca.WorkOrder ch On (al.DESTACTIVITYID=ch.WorkOrderId)
    where
        wo.domainId = 3
        and al.LINKTYPE = 'Parent'
        and al.SOURCEACTIVITYTYPE = 'WorkOrder'
        AND ch.WOTEMPLATEID = '217'
    ORDER BY 1
    """)
    parent_template_results = db.execute(parent_templates).fetchall()

    result_list = [tuple(row)[0] for row in parent_template_results]
    result_list.append('Portable CC Reasder Move')

    filters['statuses'] = ['OPEN', 'HOLD', 'CLOSED', 'CANCEL', 'COMPLETE', 'FINALREV', 'FINANCE']  # Distinct work order statuses
    filters['submit_to_options'] = ["Schmitt, KILEY G", "Haueter, Daniel", "Little, Calla", "Moseson, Hannah"]  # Distinct submit to values
    filters['requested_by_options'] = ["Cox, Stefanie L", "Field Operations , Supervisors", "Hall, Glenn J", "Haueter, Daniel", "Kershner, John F", "Putnam, William H", "SCHULTZ, TRENT W", "Villarreal, Juan A", "Wolfe, Heather A"]  # Distinct requested by values
    filters['parent_templates'] = result_list #[i for i in parent_template_results] # Distinct parent template descriptions
    return filters



# ==================== Space Processing Endpoints ====================

@router.post("/work-orders/{work_order_id}/process-spaces")
async def process_work_order_spaces(
    work_order_id: int,
    request: ProcessSpacesRequest,
    db: Session = Depends(get_db),
    current_user: UserProxy = Depends(require_role([UserRole.MANAGER, UserRole.ADMIN]))
):
    """
    Process multiple spaces for a work order.

    For out_of_service workflow:
    1. Create records in PU_SPACESOUTOFSERVICE for each space
    2. Update space layer Status to "Out of Service" if this is the most recent record

    For return_to_service workflow:
    1. Update Date_Returned on the appropriate PU_SPACESOUTOFSERVICE record
    2. Update space layer Status to "In Service"

    Returns results for each processed space.
    """

    # Get raw work order data (skip validation overhead)
    raw_response = get_work_order_details_json(work_order_id)
    parent_wo = raw_response.get('parent_work_order', {}) or {}
    parent_actual_finish_date = parent_wo.get('ActualFinishDate')
    submit_to = parent_wo.get('SubmitTo')

    now = datetime.now().isoformat(timespec='seconds')
    username = current_user.username.upper()

    results = []
    processed_count = 0
    for asset in request.assets:
        result = {
            'entity_uid': asset.entity_uid,
            'space_name': asset.space_name,
            'success': False,
            'message': None
        }

        try:
            if request.workflow_type == 'out_of_service':
                record_data = {
                    'space_number': asset.space_name,
                    'date_out': parent_actual_finish_date,
                    'meter_type': asset.space_type,
                    'x': asset.x,
                    'y': asset.y,
                    'created_user': username,
                    'last_edited_user': username,
                    'created_date': now,
                    'last_edited_date': now,
                    'note': request.notes,
                    'revenue_collected': request.revenue_collected,
                    'removal_method': request.removal_method,
                    'removed_by': submit_to[:19] if submit_to else None,
                    'reason_removed': request.reason_removed[:25] if request.reason_removed else None,
                    'ada_relocation': asset.ada_relocation,
                }

                records_inserted = parking.add_space_out_of_service([record_data])
                print(f"Inserted {records_inserted} records for space {asset.space_name}")

                if asset.recent_space_out_of_service == 'true':
                    parking.update_space_status(
                        table=asset.entity_type, space_id=asset.entity_uid,
                        status='Out of service', last_edited_date=now, last_edited_user=username,
                    )

                result['success'] = True
                result['message'] = f'Space {asset.space_name} moved out of service'
                processed_count += records_inserted

            elif request.workflow_type == 'return_to_service':
                if asset.object_id is None or asset.event_id is None:
                    raise ValueError(f"Missing object_id or event_id for space {asset.space_name}")

                return_data = {
                    'object_id': asset.object_id,
                    'event_id': asset.event_id,
                    'date_returned': parent_actual_finish_date,
                    'last_edited_user': username,
                    'last_edited_date': now,
                }

                return_count = parking.return_space_to_service(return_data)
                print(f"Updated: {return_count} record for {asset.space_name} returned to service")

                if asset.recent_space_out_of_service == 'true':
                    parking.update_space_status(
                        table=asset.entity_type, space_id=asset.entity_uid,
                        status='In service', last_edited_date=now, last_edited_user=username,
                    )

                result['success'] = True
                result['message'] = f'Space {asset.space_name} returned to service'
                processed_count += 1

            elif request.workflow_type == 'out_of_service_and_return':
                # Temporary No Parking Sign: single INSERT with both dates
                if not asset.sign_start_date:
                    raise ValueError(f"Missing sign_start_date for space {asset.space_name}")

                record_data = {
                    'space_number': asset.space_name,
                    'date_out': asset.sign_start_date,
                    'date_returned': asset.sign_end_date,
                    'meter_type': asset.space_type,
                    'x': asset.x,
                    'y': asset.y,
                    'created_user': username,
                    'last_edited_user': username,
                    'created_date': now,
                    'last_edited_date': now,
                    'note': request.notes,
                    'revenue_collected': request.revenue_collected,
                    'removal_method': request.removal_method or 'Signed',
                    'removed_by': submit_to[:19] if submit_to else None,
                    'reason_removed': request.reason_removed[:25] if request.reason_removed else None,
                    'ada_relocation': asset.ada_relocation,
                }

                records_inserted = parking.add_space_out_of_service([record_data])
                print(f"Inserted {records_inserted} sign OOS records for space {asset.space_name}")

                # Determine SDE status: if sign end is past → In service, else Out of service
                if asset.recent_space_out_of_service == 'true':
                    target_status = 'Out of service'
                    if asset.sign_end_date:
                        end_dt = datetime.fromisoformat(asset.sign_end_date.replace('Z', '+00:00'))
                        if end_dt < datetime.now(end_dt.tzinfo):
                            target_status = 'In service'

                    parking.update_space_status(
                        table=asset.entity_type, space_id=asset.entity_uid,
                        status=target_status, last_edited_date=now, last_edited_user=username,
                    )

                result['success'] = True
                result['message'] = f'Space {asset.space_name} sign OOS record created'
                processed_count += records_inserted            
            
            else:
                result['message'] = f'Unknown workflow type: {request.workflow_type}'
                print(f"Unknown workflow type: {request.workflow_type}")

        except Exception as e:
            result['message'] = f'Error processing space: {str(e)}'
            print(f"Error processing {asset.space_name}: {str(e)}")

        results.append(result)

    return {
        'success': processed_count > 0,
        'processed_count': processed_count,
        'total_count': len(request.assets),
        'results': results,
        'work_order_id': work_order_id,
        'processed_by': current_user.username,
        'timestamp': datetime.now().isoformat()
    }


@router.post("/work-orders/{work_order_id}/close")
async def close_work_order_endpoint(
    work_order_id: int,
    notes: Optional[str] = None,
    db: Session = Depends(get_db),
    current_user: UserProxy = Depends(require_role([UserRole.MANAGER, UserRole.ADMIN]))
):
    """
    Close a work order after processing is complete.

    This endpoint will:
    1. Update the work order with current datetime, user, and status = 'Complete'
    2. Close the work order via Cityworks API
    """

    if current_user.username == 'tndnh':
        update_user_sid = 1629
    elif current_user.username == 'tnkgj':
        update_user_sid = 985
    else:
        update_user_sid = 1629

    try:
        # First, update the work order with completion details
        update_data = {
            'Status': 'Complete',
            'ActualFinishDate': datetime.now().isoformat(),
            'CompletedBySid': update_user_sid,
            'notes': notes
        }
        print(update_data)
        # Configure connection
        config = CityworksConfig(environment='prod')
        
        # Get password from settings
        password = settings.secret_password

        # Create authenticated session
        with CityworksSession(config) as session:
            #session.prompt_credentials()
            session.authenticate('CITY/tndnh', password)
        # Instantiate work order API
        wo_api = WorkOrderAPI(session)
        
        # Call parking.update_work_order to set the completion details
        update_response = wo_api.update_work_order(work_order_id, **update_data)

        if not update_response:
            return {
                'success': False,
                'message': f'Failed to update work order {work_order_id}',
                'work_order_id': work_order_id,
                'closed_by': current_user.username,
                'timestamp': datetime.now().isoformat()
            }
        
        # Now close the work order via Cityworks API
        close_response = wo_api.close_work_order(str(work_order_id))

        if close_response and len(close_response) > 0:
            return {
                'success': True,
                'message': f'Work order {work_order_id} closed successfully',
                'work_order_id': work_order_id,
                'closed_by': current_user.username,
                'timestamp': datetime.now().isoformat()
            }
        else:
            return {
                'success': False,
                'message': f'Work order {work_order_id} updated but failed to close via API',
                'work_order_id': work_order_id,
                'closed_by': current_user.username,
                'timestamp': datetime.now().isoformat()
            }

    except Exception as e:
        return {
            'success': False,
            'message': f'Error closing work order: {str(e)}',
            'work_order_id': work_order_id,
            'closed_by': current_user.username,
            'timestamp': datetime.now().isoformat()
        }
