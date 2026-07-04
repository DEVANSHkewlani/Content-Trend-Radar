"""Export trend and predictions data in CSV format."""
import io
import csv
from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import StreamingResponse
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import get_session
from middleware.auth import AuthUser, get_current_user

router = APIRouter(prefix="/api/v1", tags=["export"])

@router.get("/export/trends")
async def export_trends_csv(
    user: AuthUser = Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    if not user:
        raise HTTPException(401, "Authentication required")

    # Fetch active trends
    rows = await session.execute(text("""
        SELECT tc.id, tc.label, ts.trend_score, ts.velocity, ts.status, ts.scored_at
        FROM trend_clusters tc
        JOIN trend_scores ts ON ts.cluster_id = tc.id
        WHERE tc.is_active = TRUE
          AND ts.scored_at = (
              SELECT MAX(scored_at) FROM trend_scores WHERE cluster_id = tc.id
          )
        ORDER BY ts.trend_score DESC
    """))
    
    # Write to memory stream
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["Cluster ID", "Label", "Trend Score", "Velocity", "Status", "Scored At"])
    
    for r in rows.fetchall():
        writer.writerow([r[0], r[1], r[2], r[3], r[4], r[5].isoformat() if r[5] else ""])
        
    output.seek(0)
    
    # Track usage event
    await session.execute(text("""
        INSERT INTO usage_events (user_id, event_type, endpoint)
        VALUES (CAST(:uid AS uuid), 'export', '/export/trends')
    """), {"uid": user.user_id})
    await session.commit()
    
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=trends_export.csv"}
    )
