import asyncio
from playwright.async_api import async_playwright
import os

async def main():
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True)
        page = await browser.new_page(
            viewport={"width": 1280, "height": 720},
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        )
        url = "https://www.instagram.com/popular/reels/"
        print(f"Loading {url}...")
        try:
            await page.goto(url, wait_until="domcontentloaded", timeout=20000)
            await asyncio.sleep(5)
            print("Loaded. Current URL:", page.url)
            # Save screenshot to scratch
            os.makedirs("scratch", exist_ok=True)
            await page.screenshot(path="scratch/instagram_debug.png")
            print("Screenshot saved to scratch/instagram_debug.png")
        except Exception as e:
            print("Failed to load:", e)
        await browser.close()

if __name__ == "__main__":
    asyncio.run(main())
