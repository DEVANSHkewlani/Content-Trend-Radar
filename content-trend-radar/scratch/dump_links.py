import asyncio
from playwright.async_api import async_playwright

async def main():
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True)
        page = await browser.new_page(
            viewport={"width": 1280, "height": 720},
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        )
        url = "https://www.instagram.com/reel/DV79WToDXwb/"
        print(f"Loading Reel {url}...")
        try:
            await page.goto(url, wait_until="domcontentloaded", timeout=20000)
            await asyncio.sleep(5)
            
            all_links = await page.query_selector_all("a")
            print(f"Found {len(all_links)} links:")
            for l in all_links:
                href = await l.get_attribute("href") or ""
                text = (await l.inner_text() or "").strip()
                print(f" - href='{href}', text='{text}'")
                
        except Exception as e:
            print("Failed:", e)
        await browser.close()

if __name__ == "__main__":
    asyncio.run(main())
