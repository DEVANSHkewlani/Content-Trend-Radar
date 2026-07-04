import asyncio
import httpx
import re
from playwright.async_api import async_playwright

async def debug_tiktok():
    print("=== Debugging TikTok tag page via Playwright ===")
    url = "https://www.tiktok.com/tag/coding"
    viewport = {"width": 1366, "height": 768}
    user_agent = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    )
    browser_args = [
        "--no-sandbox", "--disable-setuid-sandbox",
        "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled",
    ]
    
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True, args=browser_args)
        context = await browser.new_context(
            viewport=viewport, user_agent=user_agent,
            locale="en-US", timezone_id="America/New_York",
        )
        page = await context.new_page()
        try:
            print(f"Navigating to {url}...")
            await page.goto(url, wait_until="networkidle", timeout=20000)
            await asyncio.sleep(5)
            
            # Print page title
            title = await page.title()
            print(f"Page Title: {title}")
            
            # Check current URL
            current_url = page.url
            print(f"Current URL: {current_url}")
            
            # Save screenshot
            screenshot_path = "/Users/devanshkewlani/Downloads/trend/content-trend-radar/scratch/tiktok_debug.png"
            await page.screenshot(path=screenshot_path)
            print(f"Tiktok Screenshot saved to {screenshot_path}")
            
            # Check all links
            links = await page.query_selector_all("a")
            print(f"Total links: {len(links)}")
            
            tt_video_links = []
            for link in links:
                href = await link.get_attribute("href") or ""
                if "/video/" in href:
                    tt_video_links.append(href)
                    
            print(f"Found {len(tt_video_links)} video links containing '/video/'")
            print(f"Sample video links: {tt_video_links[:5]}")

        except Exception as e:
            print(f"TikTok debug failed: {e}")
        finally:
            await context.close()
            await browser.close()

async def debug_instagram():
    print("\n=== Debugging Instagram tag page ===")
    url = "https://www.instagram.com/explore/tags/startup/"
    viewport = {"width": 1366, "height": 768}
    user_agent = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    )
    browser_args = [
        "--no-sandbox", "--disable-setuid-sandbox",
        "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled",
    ]
    
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True, args=browser_args)
        context = await browser.new_context(
            viewport=viewport, user_agent=user_agent,
            locale="en-US", timezone_id="America/New_York",
        )
        page = await context.new_page()
        try:
            print(f"Navigating to {url}...")
            await page.goto(url, wait_until="networkidle", timeout=20000)
            await asyncio.sleep(5)
            
            # Check current URL
            current_url = page.url
            print(f"Current URL: {current_url}")
            
            # Check all links
            links = await page.query_selector_all("a")
            print(f"Total links: {len(links)}")
            
            ig_post_links = []
            ig_reel_links = []
            other_links = []
            for link in links:
                href = await link.get_attribute("href") or ""
                if "/p/" in href:
                    ig_post_links.append(href)
                elif "/reel/" in href:
                    ig_reel_links.append(href)
                else:
                    other_links.append(href)
                    
            print(f"Found {len(ig_post_links)} links containing '/p/'")
            print(f"Found {len(ig_reel_links)} links containing '/reel/'")
            print(f"Sample /p/ links: {ig_post_links[:5]}")
            print(f"Sample /reel/ links: {ig_reel_links[:5]}")
            print(f"Sample other links: {other_links[:10]}")

        except Exception as e:
            print(f"Instagram debug failed: {e}")
        finally:
            await context.close()
            await browser.close()

if __name__ == "__main__":
    asyncio.run(debug_tiktok())
    asyncio.run(debug_instagram())
