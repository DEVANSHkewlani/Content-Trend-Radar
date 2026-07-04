import asyncio
import re
from playwright.async_api import async_playwright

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
            
            all_links = await page.query_selector_all("a")
            reels = []
            for link in all_links:
                href = await link.get_attribute("href") or ""
                if "/reel/" in href:
                    full_url = f"https://www.instagram.com{href}" if href.startswith("/") else href
                    if full_url not in reels:
                        reels.append(full_url)
                        
            print(f"Found {len(reels)} Reels.")
            if reels:
                target_reel = reels[0]
                print(f"\nLoading individual Reel {target_reel}...")
                await page.goto(target_reel, wait_until="domcontentloaded", timeout=20000)
                await asyncio.sleep(5)
                
                # Check for audio element
                audio_el = await page.query_selector('a[href*="/reels/audio/"]')
                if audio_el:
                    audio_url = await audio_el.get_attribute("href") or ""
                    audio_text = await audio_el.inner_text() or ""
                    print("Found audio element!")
                    print("Audio URL:", audio_url)
                    print("Audio Text:", audio_text)
                else:
                    print("Audio element not found directly.")
                    # List all links containing "audio"
                    all_links_reel = await page.query_selector_all("a")
                    for l in all_links_reel:
                        lh = await l.get_attribute("href") or ""
                        lt = await l.inner_text() or ""
                        if "/reels/audio/" in lh or "audio" in lh.lower():
                            print(f"Potential Audio Match: text='{lt}', href='{lh}'")
                            
        except Exception as e:
            print("Failed:", e)
        await browser.close()

if __name__ == "__main__":
    asyncio.run(main())
