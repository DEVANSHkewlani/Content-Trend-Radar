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
        # Directly load one of the reels we found
        url = "https://www.instagram.com/reel/DVlQSpfk8tl/"
        print(f"Loading Reel {url}...")
        try:
            await page.goto(url, wait_until="domcontentloaded", timeout=20000)
            await asyncio.sleep(5)
            
            # Dismiss cookie modals if any
            for selector in [
                'button:has-text("Decline optional cookies")',
                'button:has-text("Allow essential and optional cookies")',
                '[aria-label="Close"]',
            ]:
                try:
                    btn = await page.query_selector(selector)
                    if btn:
                        await btn.click()
                        await asyncio.sleep(1)
                except:
                    pass
                    
            # Save HTML
            html = await page.content() or ""
            os.makedirs("scratch", exist_ok=True)
            with open("scratch/instagram_reel.html", "w") as f:
                f.write(html)
            print("HTML saved to scratch/instagram_reel.html")
            
            # Take screenshot with 5s timeout and animations disabled to avoid wait hang
            await page.screenshot(path="scratch/instagram_reel_debug.png", timeout=5000, animations="disabled")
            print("Screenshot saved to scratch/instagram_reel_debug.png")
            
        except Exception as e:
            print("Failed:", e)
        await browser.close()

if __name__ == "__main__":
    asyncio.run(main())
