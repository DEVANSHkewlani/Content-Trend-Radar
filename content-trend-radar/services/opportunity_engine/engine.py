"""Opportunity Engine — runs all detectors every 60 min, deduplicates, writes to DB."""
import asyncio
import os
import signal

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

# Load environment variables
load_dotenv()

from detectors import detect_regional_gaps, detect_velocity_spikes, detect_cross_platform_early
from blueprints import generate_creative_blueprint
from shared.logger import get_logger

log = get_logger("opportunity_engine")
engine = create_async_engine(os.environ["DATABASE_URL"], pool_size=5, pool_pre_ping=True)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


async def run_opportunity_cycle():
    log.info("Opportunity cycle starting...")
    async with AsyncSessionLocal() as session:
        all_opps = []
        for detector in [detect_regional_gaps, detect_velocity_spikes, detect_cross_platform_early]:
            try:
                # Add default category metadata key if missing
                detector_opps = await detector(session)
                for o in detector_opps:
                    if "category" not in o:
                        o["category"] = "General"
                all_opps.extend(detector_opps)
            except Exception as e:
                log.error(f"{detector.__name__} failed: {e}")

        inserted = 0
        for opp in all_opps:
            try:
                dup = await session.execute(text("""
                    SELECT id FROM opportunities
                    WHERE cluster_id=:cid AND opportunity_type=:ot
                      AND created_at > NOW() - INTERVAL '6 hours'
                    LIMIT 1
                """), {"cid": opp["cluster_id"], "ot": opp["opportunity_type"]})
                if dup.fetchone():
                    continue

                # Generate AI or template creative blueprint details
                blueprint = await generate_creative_blueprint(session, opp)
                opp["recommended_format"] = blueprint.get("recommended_format", "")
                opp["target_hook"] = blueprint.get("target_hook", "")
                opp["action_blueprint"] = blueprint.get("action_blueprint", "")
                opp["niche"] = blueprint.get("niche", opp.get("category", "General"))

                await session.execute(text("""
                    INSERT INTO opportunities
                        (cluster_id,opportunity_type,title,description,
                         competition_level,urgency_hours,target_region,score,
                         recommended_format,target_hook,action_blueprint,niche)
                    VALUES
                        (:cluster_id,:opportunity_type,:title,:description,
                         :competition_level,:urgency_hours,:target_region,:score,
                         :recommended_format,:target_hook,:action_blueprint,:niche)
                """), opp)
                inserted += 1
            except Exception as e:
                log.error(f"Opp insert failed: {e}")
        await session.commit()
        log.info(f"Opportunities: {inserted} new")


async def main():
    scheduler = AsyncIOScheduler(timezone="UTC")
    scheduler.add_job(run_opportunity_cycle, IntervalTrigger(minutes=60))
    scheduler.start()
    await run_opportunity_cycle()
    stop = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    scheduler.shutdown()
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
