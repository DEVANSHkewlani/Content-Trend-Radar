import asyncio
import sys
import os

# Add parent and local path to sys.path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.append(os.path.abspath(os.path.dirname(__file__)))

from full_pipeline import (
    restore_from_raw_events,
    mark_for_embedding,
    generate_embeddings,
    run_clustering,
    run_scoring,
    run_opportunities,
    print_final_stats,
    engine
)

async def main():
    print("Starting fast restoration and processing cycle...")
    await restore_from_raw_events()
    await mark_for_embedding()
    await generate_embeddings()
    await run_clustering()
    await run_scoring()
    await run_opportunities()
    await print_final_stats()
    await engine.dispose()
    print("Done!")

if __name__ == "__main__":
    asyncio.run(main())
