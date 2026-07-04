"""
Cleans raw text from collected items.
Strips HTML, normalises whitespace, removes boilerplate.
Also extracts outbound links.
"""
import re
from urllib.parse import urlparse
from bs4 import BeautifulSoup


def clean_html(text: str) -> str:
    """Strip HTML tags and decode entities."""
    if not text:
        return ""
    if "<" not in text or ">" not in text:
        return _normalise_whitespace(text)
    try:
        soup = BeautifulSoup(text, "lxml")
        # Remove script/style blocks entirely
        for tag in soup(["script", "style", "nav", "footer", "header"]):
            tag.decompose()
        text = soup.get_text(separator=" ")
    except Exception:
        # Fallback: regex strip
        text = re.sub(r"<[^>]+>", " ", text)
    return _normalise_whitespace(text)


def _normalise_whitespace(text: str) -> str:
    text = re.sub(r"[\r\n\t]+", " ", text)
    text = re.sub(r" {2,}", " ", text)
    return text.strip()


def clean_title(title: str) -> str:
    """Clean a title — remove leading/trailing junk."""
    if not title:
        return ""
    title = _normalise_whitespace(title)
    # Remove common RSS title suffixes like " | TechCrunch"
    title = re.sub(r"\s*[|·—–-]\s*\w[\w\s]{0,30}$", "", title)
    return title[:300].strip()


def build_text_for_embedding(title: str, body: str) -> str:
    """Combine title and body for NLP. Title gets 3x weight by repetition."""
    title_clean = clean_title(title)
    body_clean = clean_html(body)[:800]
    return f"{title_clean}. {title_clean}. {title_clean}. {body_clean}".strip()


def extract_links_from_html(html_content: str, max_links: int = 10) -> list[str]:
    """
    Extract outbound links from anchor tags in HTML content.
    Filters out local anchors, invalid links, and duplicate targets.
    """
    if not html_content:
        return []
    if "<a" not in html_content.lower():
        # Fast regex fallback for plain text or simple links
        matches = re.findall(r'(https?://[^\s"\'><]+)', html_content)
        links = []
        for link in matches:
            if link not in links:
                links.append(link)
                if len(links) >= max_links:
                    break
        return links
    
    links = []
    try:
        soup = BeautifulSoup(html_content, "lxml")
        for tag in soup.find_all("a", href=True):
            href = tag["href"].strip()
            # Parse URL to make sure it's valid and absolute (http/https)
            parsed = urlparse(href)
            if parsed.scheme in ("http", "https") and parsed.netloc:
                # Avoid duplicates
                if href not in links:
                    links.append(href)
                    if len(links) >= max_links:
                        break
    except Exception:
        # Regex fallback if BeautifulSoup fails
        matches = re.findall(r'href=["\'](https?://[^"\']+)["\']', html_content)
        for link in matches:
            if link not in links:
                links.append(link)
                if len(links) >= max_links:
                    break
                    
    return links
