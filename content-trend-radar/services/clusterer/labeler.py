"""
Generates human-readable labels for HDBSCAN clusters.
Uses keyword frequency across cluster members — no LLM needed.
"""
from collections import Counter

STOPWORDS = {
    "the","a","an","and","or","but","in","on","at","to","for","of","with",
    "by","from","is","are","was","were","be","been","being","have","has",
    "had","do","does","did","will","would","could","should","may","might",
    "can","this","that","these","those","it","its","new","use","using",
    "used","via","now","get","got","make","made","say","says","said","one",
    "two","also","just","more","than","over","about","into","other","which",
    "when","how","what","why","who","after","before",
}


import re

def generate_label(keywords_lists: list[list[str]], titles: list[str], max_words: int = 3) -> str:
    valid_titles = [t.strip() for t in (titles or []) if t and len(t.strip()) > 8]
    # Filter out raw spider captions prefix
    filtered_titles = [t for t in valid_titles if not t.lower().startswith("ig ") and not t.lower().startswith("instagram") and not t.lower().startswith("yt ")]
    if not filtered_titles:
        filtered_titles = valid_titles

    if filtered_titles:
        # Select a natural, medium-length title (15-60 chars) as the representative trend name
        best_title = None
        for t in sorted(filtered_titles, key=len):
            if 15 <= len(t) <= 65:
                best_title = t
                break
        if not best_title:
            best_title = filtered_titles[0]
            
        # Clean title suffix noise
        best_title = re.sub(r'^[\[\-\s\•]+', '', best_title)
        best_title = re.sub(r'[\]\-\s\•]+$', '', best_title)
        for suffix in ["| Hacker News", "- YouTube", "- GitHub", "Show HN:", "Ask HN:"]:
            best_title = best_title.replace(suffix, "").strip()
        if len(best_title) > 6:
            return best_title

    # Fallback: most common keywords
    counter: Counter = Counter()
    for kw_list in keywords_lists:
        for kw in (kw_list or []):
            clean = kw.lower().strip()
            if clean and clean not in STOPWORDS and len(clean) > 2:
                counter[clean] += 1
    top = [kw for kw, _ in counter.most_common(max_words)]
    if top:
        return " ".join(top).title()
    return "Unknown Topic"


def categorize_cluster(keywords: list[str], sources: list[str]) -> str:
    kw_str  = " ".join(keywords).lower()
    src_str = " ".join(sources).lower()
    rules = [
        (["ai","llm","gpt","model","neural","machine learning","transformer","agent"], "AI & ML"),
        (["startup","funding","vc","seed","series","valuation","acquisition","ipo"],   "Startups & Funding"),
        (["crypto","bitcoin","ethereum","nft","defi","blockchain","web3"],             "Crypto & Web3"),
        (["tiktok","instagram","reels","shorts","viral","creator","influencer"],       "Creator Economy"),
        (["react","python","javascript","typescript","rust","golang","github"],        "Dev & Engineering"),
        (["climate","energy","solar","ev","electric","sustainability"],                "Climate & Energy"),
        (["health","medical","drug","fda","clinical","pharma","mental health"],        "Health & Medical"),
        (["politics","election","government","policy","regulation"],                   "Politics & Policy"),
        (["gaming","game","esports","playstation","xbox","nintendo"],                  "Gaming"),
    ]
    for triggers, category in rules:
        if any(t in kw_str for t in triggers):
            return category
    if "arxiv" in src_str:
        return "Research & Academia"
    return "General"
