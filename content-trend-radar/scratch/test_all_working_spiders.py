import asyncio
import os
import sys
import time
import redis
from dotenv import load_dotenv

# Add paths to sys.path
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "services", "collector"))
sys.path.append(os.path.join(os.path.dirname(__file__), ".."))

# Load env
dotenv_path = os.path.join(os.path.dirname(__file__), "..", ".env")
load_dotenv(dotenv_path)

from shared.logger import get_logger
from spiders.hackernews_spider import run_hackernews_spider
from spiders.rss_spider import run_rss_spider
from spiders.youtube_rss_spider import run_youtube_rss_spider
from spiders.google_trends_spider import run_google_trends_spider
from spiders.github_spider import run_github_spider
from spiders.product_hunt_spider import run_product_hunt_spider
from spiders.arxiv_spider import run_arxiv_spider
from spiders.wikipedia_spider import run_wikipedia_spider

log = get_logger("test_spiders")

async def test_spider(name, fn, r_client):
    log.info(f"=== Starting Spider: {name} ===")
    start_time = time.time()
    try:
        count = await fn(r_client)
        elapsed = time.time() - start_time
        log.info(f"=== Success: {name} collected {count} items in {elapsed:.2f}s ===\n")
        return name, count, True
    except Exception as e:
        elapsed = time.time() - start_time
        log.error(f"=== Failed: {name} failed after {elapsed:.2f}s: {e} ===\n")
        return name, 0, False

async def main():
    r_url = os.environ.get("REDIS_URL")
    if not r_url:
        print("REDIS_URL not set in env!")
        return

    r_client = redis.from_url(r_url)
    
    spiders_to_test = [
        ("hackernews", run_hackernews_spider),
        ("rss", run_rss_spider),
        ("youtube_rss", run_youtube_rss_spider),
        ("google_trends", run_google_trends_spider),
        ("github", run_github_spider),
        ("product_hunt", run_product_hunt_spider),
        ("arxiv", run_arxiv_spider),
        ("wikipedia", run_wikipedia_spider)
    ]
    
    results = []
    for name, fn in spiders_to_test:
        res = await test_spider(name, fn, r_client)
        results.append(res)
        
    print("\nSummary of Spider Executions:")
    print("-----------------------------")
    for name, count, success in results:
        status = "SUCCESS" if success else "FAILED"
        print(f"{name:<15} : {status:<10} (Collected {count} items)")

if __name__ == "__main__":
    asyncio.run(main())
