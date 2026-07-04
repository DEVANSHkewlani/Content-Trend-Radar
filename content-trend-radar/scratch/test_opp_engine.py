import asyncio
import os
import sys
from dotenv import load_dotenv

# Add parent and opportunity_engine path to sys.path
sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
sys.path.append(os.path.join(os.path.dirname(__file__), "../services/opportunity_engine"))

# Load env variables
dotenv_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'content-trend-radar/.env')
if not os.path.exists(dotenv_path):
    # Fallback to local folder if executed from content-trend-radar directory
    dotenv_path = os.path.join(os.path.dirname(__file__), '../.env')
load_dotenv(dotenv_path)

print("DATABASE_URL is:", os.getenv("DATABASE_URL"))

from engine import run_opportunity_cycle, engine

async def main():
    try:
        print("Starting opportunity cycle test...")
        await run_opportunity_cycle()
        print("Cycle completed successfully!")
    finally:
        await engine.dispose()

if __name__ == "__main__":
    asyncio.run(main())
