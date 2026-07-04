"""
Prophet Forecasting Engine — Phase 3

Runs daily at 03:00 UTC. For each active trend cluster with >= 14
data points in trend_scores, fits a Prophet model and generates a
7-day forward forecast. Also computes per-region scores and writes
regional_trend_scores for the regional intelligence API.

Prophet parameters:
  changepoint_prior_scale=0.05  — conservative, prevents overfit on short series
  seasonality_mode='additive'   — trend scores don't multiply seasonality
  weekly_seasonality=True       — trends DO have weekly patterns (news cycle)
  uncertainty_samples=200       — for confidence interval computation
"""
import asyncio
import os
import signal
import warnings
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Optional

import pandas as pd
from dotenv import load_dotenv
load_dotenv()

from prophet import Prophet
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

from shared.logger import get_logger

warnings.filterwarnings("ignore")   # Prophet prints a lot; suppress routine warnings

log = get_logger("forecast_engine")

engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=5, pool_pre_ping=True)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

MIN_DATA_POINTS = 14
FORECAST_DAYS   = 7
HISTORY_DAYS    = 30


def fit_and_forecast(df: pd.DataFrame, cluster_id: int) -> Optional[List[Dict]]:
    """
    Fit Prophet on trend_score time series and return 7-day forward forecast.
    Falls back to a linear regression model with weekly seasonality if Prophet backend fails.
    """
    try:
        df = df.copy()
        df["ds"] = pd.to_datetime(df["ds"]).dt.tz_localize(None)
        df["y"]  = df["y"].astype(float).clip(0, 100)

        if len(df) < MIN_DATA_POINTS:
            return None

        try:
            model = Prophet(
                changepoint_prior_scale=0.05,
                seasonality_mode="additive",
                daily_seasonality=False,
                weekly_seasonality=True,
                uncertainty_samples=200,
            )
            model.fit(df)

            future   = model.make_future_dataframe(periods=FORECAST_DAYS, freq="D")
            forecast = model.predict(future)

            # Only future rows
            future_only = forecast[forecast["ds"] > df["ds"].max()]

            results = []
            for _, row in future_only.iterrows():
                predicted = float(row["yhat"])
                lower     = float(row["yhat_lower"])
                upper     = float(row["yhat_upper"])
                interval_width = max(upper - lower, 0.001)
                confidence = max(0.0, min(1.0, 1.0 - (interval_width / 100)))
                results.append({
                    "cluster_id":      cluster_id,
                    "forecast_date":   row["ds"].date(),
                    "predicted_score": round(max(0, min(100, predicted)), 2),
                    "lower_bound":     round(max(0, lower), 2),
                    "upper_bound":     round(min(100, upper), 2),
                    "confidence":      round(confidence, 4),
                    "model_version":   "prophet-v1",
                })
            return results
        except Exception as prophet_err:
            log.warning(f"Prophet fit failed for cluster {cluster_id}: {prophet_err}. Falling back to linear regression.")
            import numpy as np
            from sklearn.linear_model import LinearRegression
            
            df = df.sort_values("ds")
            df["time_idx"] = np.arange(len(df))
            df["day_of_week"] = df["ds"].dt.dayofweek
            
            # One-hot encode day of week
            X = pd.get_dummies(df["day_of_week"], prefix="day").astype(float)
            X["time_idx"] = df["time_idx"]
            
            for day in range(7):
                col = f"day_{day}"
                if col not in X.columns:
                    X[col] = 0.0
            
            cols = [f"day_{d}" for d in range(7)] + ["time_idx"]
            X = X[cols]
            
            y = df["y"].values
            lr = LinearRegression()
            lr.fit(X, y)
            
            last_date = df["ds"].max()
            last_idx = df["time_idx"].max()
            
            results = []
            for i in range(1, FORECAST_DAYS + 1):
                f_date = last_date + pd.Timedelta(days=i)
                f_idx = last_idx + i
                f_day = f_date.dayofweek
                
                row_dict = {f"day_{d}": [1.0 if d == f_day else 0.0] for d in range(7)}
                row_dict["time_idx"] = [f_idx]
                future_X = pd.DataFrame(row_dict)[cols]
                
                pred = float(lr.predict(future_X)[0])
                pred = max(0.0, min(100.0, pred))
                
                # Standard error estimate
                residuals = y - lr.predict(X)
                std_err = float(np.std(residuals)) if len(residuals) > 1 else 5.0
                
                lower = max(0.0, pred - 1.96 * std_err)
                upper = min(100.0, pred + 1.96 * std_err)
                confidence = max(0.0, min(1.0, 1.0 - (std_err / 50.0)))
                
                results.append({
                    "cluster_id":      cluster_id,
                    "forecast_date":   f_date.date(),
                    "predicted_score": round(pred, 2),
                    "lower_bound":     round(lower, 2),
                    "upper_bound":     round(upper, 2),
                    "confidence":      round(confidence, 4),
                    "model_version":   "fallback-linear-v1",
                })
            return results

    except Exception as e:
        log.error(f"Fallback forecast failed for cluster {cluster_id}: {e}")
        return None


async def forecast_one_cluster(session: AsyncSession, cluster_id: int, label: str) -> int:
    """Fetch history, fit Prophet, write forecasts. Returns rows written."""
    history_start = datetime.now(timezone.utc) - timedelta(days=HISTORY_DAYS)

    rows = await session.execute(text("""
        SELECT scored_at AS ds, trend_score AS y
        FROM trend_scores
        WHERE cluster_id = :cid AND scored_at >= :start
        ORDER BY scored_at ASC
    """), {"cid": cluster_id, "start": history_start})

    data = rows.fetchall()
    if len(data) < MIN_DATA_POINTS:
        log.info(f"Cluster {cluster_id} ({label}): only {len(data)} pts — skipping")
        return 0

    df      = pd.DataFrame(data, columns=["ds", "y"])
    results = fit_and_forecast(df, cluster_id)
    if not results:
        return 0

    for r in results:
        await session.execute(text("""
            INSERT INTO trend_forecasts
                (cluster_id, forecast_date, predicted_score,
                 lower_bound, upper_bound, confidence, model_version)
            VALUES
                (:cluster_id, CAST(:forecast_date AS date), :predicted_score,
                 :lower_bound, :upper_bound, :confidence, :model_version)
            ON CONFLICT (cluster_id, forecast_date) DO UPDATE SET
                predicted_score = EXCLUDED.predicted_score,
                lower_bound     = EXCLUDED.lower_bound,
                upper_bound     = EXCLUDED.upper_bound,
                confidence      = EXCLUDED.confidence,
                model_version   = EXCLUDED.model_version,
                created_at      = NOW()
        """), r)

    await session.commit()
    log.info(f"Cluster {cluster_id} ({label}): {len(results)} forecast days written")
    return len(results)


async def compute_regional_scores(session: AsyncSession):
    """
    Per-region trend scores for regional intelligence API.
    Counts items per (cluster, region) in last 48h.
    first_mover_score measures how early this region adopted vs global cluster start.
    """
    window_start = datetime.now(timezone.utc) - timedelta(hours=48)

    rows = await session.execute(text("""
        SELECT
            ci.cluster_id,
            ci.region,
            COUNT(*)                              AS item_count,
            tc.label,
            ts.trend_score,
            AVG(EXTRACT(EPOCH FROM (ci.created_at - tc.first_seen_at))) AS avg_lag_sec
        FROM content_items ci
        JOIN trend_clusters tc ON tc.id = ci.cluster_id
        JOIN LATERAL (
            SELECT trend_score FROM trend_scores
            WHERE cluster_id = ci.cluster_id
            ORDER BY scored_at DESC LIMIT 1
        ) ts ON TRUE
        WHERE ci.created_at >= :ws
          AND ci.cluster_id IS NOT NULL
          AND ci.region     != ''
          AND tc.is_active  = TRUE
        GROUP BY ci.cluster_id, ci.region, tc.label, ts.trend_score, tc.first_seen_at
        HAVING COUNT(*) >= 2
    """), {"ws": window_start})

    inserted = 0
    for row in rows.fetchall():
        cluster_id, region, item_count, label, ts, avg_lag = row
        avg_lag      = float(avg_lag or 0)
        # Earlier adoption = higher first_mover_score (0–100)
        first_mover  = max(0.0, 100.0 - (avg_lag / 3600 / 48 * 100))
        # Regional score = global score scaled by local density
        regional_score = float(ts or 0) * min(item_count / 10, 1.0)

        await session.execute(text("""
            INSERT INTO regional_trend_scores
                (cluster_id, region, scored_at, item_count,
                 trend_score, first_mover_score)
            VALUES (:cid, :region, NOW(), :cnt, :score, :fms)
            ON CONFLICT (cluster_id, region, scored_at) DO NOTHING
        """), {
            "cid":    cluster_id,
            "region": region,
            "cnt":    item_count,
            "score":  round(regional_score, 2),
            "fms":    round(first_mover, 2),
        })
        inserted += 1

    await session.commit()
    log.info(f"Regional scores: {inserted} region/cluster pairs written")


async def run_forecast_cycle():
    log.info("Forecast cycle starting...")
    async with AsyncSessionLocal() as session:
        clusters = await session.execute(text("""
            SELECT tc.id, tc.label, COUNT(ts.scored_at) AS pts
            FROM trend_clusters tc
            JOIN trend_scores ts ON ts.cluster_id = tc.id
                AND ts.scored_at >= NOW() - INTERVAL '30 days'
            WHERE tc.is_active = TRUE
            GROUP BY tc.id, tc.label
            HAVING COUNT(ts.scored_at) >= :min_pts
            ORDER BY pts DESC
        """), {"min_pts": MIN_DATA_POINTS})

        cluster_list = clusters.fetchall()
        log.info(f"Forecasting {len(cluster_list)} eligible clusters")

        total = 0
        for cluster_id, label, pts in cluster_list:
            total += await forecast_one_cluster(session, cluster_id, label)

        await compute_regional_scores(session)

    log.info(f"Forecast cycle done — {total} forecast rows written")


async def main():
    log.info("Forecast engine starting")
    scheduler = AsyncIOScheduler(timezone="UTC")
    # Run daily at 03:00 UTC — after midnight data fully ingested
    scheduler.add_job(run_forecast_cycle, CronTrigger(hour=3, minute=0),
                      misfire_grace_time=3600)
    scheduler.start()

    # Run once immediately on startup
    await run_forecast_cycle()

    stop = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()

    scheduler.shutdown()
    await engine.dispose()
    log.info("Forecast engine shutdown")


if __name__ == "__main__":
    asyncio.run(main())
