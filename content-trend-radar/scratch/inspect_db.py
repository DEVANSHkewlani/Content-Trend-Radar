import asyncio
import os
import asyncpg
from dotenv import load_dotenv

# Load env file
dotenv_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), '.env')
load_dotenv(dotenv_path)

async def main():
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        print("DATABASE_URL not found")
        return
    clean_url = db_url.replace("postgresql+asyncpg://", "postgresql://")
    conn = await asyncpg.connect(clean_url)
    try:
        # Get list of tables
        tables = await conn.fetch("""
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public'
        """)
        print("Tables in database:")
        for t in tables:
            print(f"- {t['table_name']}")
            
        # Get details for audio_trends if it exists
        cols = await conn.fetch("""
            SELECT column_name, data_type, column_default, is_nullable
            FROM information_schema.columns
            WHERE table_name = 'audio_trends'
        """)
        if cols:
            print("\nColumns in audio_trends:")
            for c in cols:
                print(f"  {c['column_name']}: {c['data_type']} (default: {c['column_default']}, nullable: {c['is_nullable']})")
        else:
            print("\nTable audio_trends does not exist")
            
        # Get details for content_items
        ci_cols = await conn.fetch("""
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_name = 'content_items'
        """)
        print("\nColumns in content_items:")
        for c in ci_cols:
            print(f"  {c['column_name']}: {c['data_type']}")
            
        # Check count of content_items needing embedding
        count_res = await conn.fetchrow("""
            SELECT 
                COUNT(*) FILTER (WHERE embedding IS NOT NULL) AS embedded,
                COUNT(*) FILTER (WHERE embedding IS NULL) AS pending
            FROM content_items
        """)
        print(f"\ncontent_items stats: embedded={count_res['embedded']}, pending={count_res['pending']}")

        # Query top 15 clusters
        clusters = await conn.fetch("""
            SELECT id, label, category, item_count, is_active
            FROM trend_clusters
            ORDER BY item_count DESC
            LIMIT 15
        """)
        print("\nTop 15 Trend Clusters in Database:")
        for c in clusters:
            print(f"- Cluster #{c['id']}: '{c['label']}' (Category: {c['category']}, Count: {c['item_count']}, Active: {c['is_active']})")

        # Query count of clustered items
        clustered_count = await conn.fetchval("""
            SELECT COUNT(*) FROM content_items WHERE cluster_id IS NOT NULL
        """)
        print(f"\nClustered content_items: {clustered_count}")

        # Query counts grouped by source in content_items
        source_counts = await conn.fetch("""
            SELECT source, COUNT(*) FROM content_items GROUP BY source ORDER BY count DESC
        """)
        print("\ncontent_items by source:")
        for sc in source_counts:
            print(f"- {sc['source']}: {sc['count']} items")

        # Query counts grouped by source in raw_events
        raw_counts = await conn.fetch("""
            SELECT source, COUNT(*) FROM raw_events GROUP BY source ORDER BY count DESC
        """)
        print("\nraw_events by source:")
        for rc in raw_counts:
            print(f"- {rc['source']}: {rc['count']} events")

        # Query top scored trends
        scores = await conn.fetch("""
            SELECT cluster_id, label, trend_score, status, velocity, momentum, sources
            FROM trend_scores
            WHERE scored_at >= NOW() - INTERVAL '30 minutes'
            ORDER BY trend_score DESC
            LIMIT 15
        """)
        print("\nTop 15 Trend Scores in Database (Last 30 Min):")
        for s in scores:
            print(f"- Trend #{s['cluster_id']}: '{s['label']}' (Score: {s['trend_score']}, Status: {s['status']}, Vel: {s['velocity']}, Mom: {s['momentum']}, Platforms: {s['sources']})")

    finally:
        await conn.close()

if __name__ == "__main__":
    asyncio.run(main())
