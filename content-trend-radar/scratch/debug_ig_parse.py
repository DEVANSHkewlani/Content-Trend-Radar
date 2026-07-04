import asyncio
import re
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
        print(f"Loading popular page {url}...")
        try:
            await page.goto(url, wait_until="domcontentloaded", timeout=20000)
            await asyncio.sleep(5)
            
            # Find links
            all_links = await page.query_selector_all("a")
            reels = []
            for link in all_links:
                href = await link.get_attribute("href") or ""
                if "/reel/" in href:
                    full_url = f"https://www.instagram.com{href}" if href.startswith("/") else href
                    if full_url not in reels:
                        reels.append(full_url)
                        
            print(f"Found {len(reels)} Reels:")
            for r in reels[:5]:
                print("-", r)
                
            if reels:
                target_reel = reels[0]
                print(f"\nLoading individual Reel {target_reel}...")
                await page.goto(target_reel, wait_until="domcontentloaded", timeout=20000)
                await asyncio.sleep(4)
                
                # Take screenshot of reel
                await page.screenshot(path="scratch/instagram_reel_debug.png")
                print("Reel screenshot saved to scratch/instagram_reel_debug.png")
                
                # Try finding audio link
                audio_el = await page.query_selector('a[href*="/reels/audio/"]')
                if audio_el:
                    audio_url = await audio_el.get_attribute("href") or ""
                    audio_text = await audio_el.inner_text() or ""
                    print("Found audio element!")
                    print("Audio URL:", audio_url)
                    print("Audio Text:", audio_text)
                else:
                    print("Audio element not found via selectors.")
                    # List all links on page to check
                    links_on_reel = await page.query_selector_all("a")
                    print(f"Total links on Reel page: {len(links_on_reel)}")
                    for l in links_on_reel[:20]:
                        lh = await l.get_attribute("href") or ""
                        lt = await l.inner_text() or ""
                        if "/audio/" in lh or "audio" in lh.lower() or "music" in lh.lower():
                            print(f"Match: text='{lt}', href='{lh}'")
                            
        except Exception as e:
            print("Failed:", e)
        await browser.close()

if __name__ == "__main__":
    asyncio.run(main())
