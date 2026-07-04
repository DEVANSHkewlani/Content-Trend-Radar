"""
Auto-categorizer and audio trend detector.
"""
from __future__ import annotations
from typing import Any, TypedDict, Optional

# Keywords map for category detection
CATEGORY_KEYWORDS = {
    "tech":      ["AI", "model", "API", "code", "developer", "startup", "software",
                  "app", "cloud", "data", "python", "javascript", "machine learning",
                  "headset", "vision", "metaverse", "vr", "ar", "algorithm", "database"],

    "finance":   ["stock", "crypto", "bitcoin", "ETF", "investing", "market", "VC",
                  "funding", "revenue", "IPO", "inflation", "interest rate", "DeFi",
                  "trading", "ethereum", "solana", "arbitrage", "options"],

    "creative":  ["design", "illustration", "art", "UI", "UX", "figma", "branding",
                  "typography", "color palette", "motion", "animation", "3D", "blender",
                  "photoshop", "creative", "behance", "dribbble", "aesthetic"],

    "dance":     ["dance", "choreography", "reel", "trend", "challenge", "moves",
                  "routine", "viral dance", "hook", "transition", "tiktok trend"],

    "audio":     ["audio", "sound", "song", "music", "beat", "track", "artist",
                  "playlist", "album", "viral sound", "trending audio", "spotify"],

    "lifestyle": ["fashion", "style", "aesthetic", "outfit", "beauty", "skincare",
                  "wellness", "fitness", "recipe", "travel", "photography", "outfit of the day",
                  "ootd", "grwm", "morning routine", "apartment tour"],

    "study":     ["research", "paper", "study", "learning", "education", "tutorial",
                  "course", "university", "science", "explained", "arxiv", "theorem",
                  "concept", "how to"],
}


class AudioTrendData(TypedDict):
    platform: str
    audio_id: str
    audio_name: str
    artist: str
    use_count: int


def auto_categorize(keywords: list[str], title: str) -> str:
    """
    Categorizes the item into one of the CATEGORY_KEYWORDS based on keyword matching.
    Falls back to 'general' if there are no matches.
    """
    text = (title + " " + " ".join(keywords)).lower()
    scores = {cat: 0 for cat in CATEGORY_KEYWORDS}
    
    for cat, terms in CATEGORY_KEYWORDS.items():
        for term in terms:
            # Match whole-phrase/word substrings or specific patterns
            if term.lower() in text:
                # Give more weight to matching terms in the title vs body keywords
                if term.lower() in title.lower():
                    scores[cat] += 3
                else:
                    scores[cat] += 1
                    
    best = max(scores, key=scores.get)
    return best if scores[best] > 0 else "general"


def detect_audio(source: str, engagement: dict[str, Any]) -> Optional[AudioTrendData]:
    """
    Scans the engagement payload for audio/sound properties.
    Returns AudioTrendData dict if details are found, otherwise None.
    """
    if not engagement:
        return None
        
    audio_name = engagement.get("audio_name") or engagement.get("sound_name")
    audio_id = engagement.get("audio_id") or engagement.get("sound_id")
    artist = engagement.get("artist") or engagement.get("sound_artist") or ""
    use_count = engagement.get("audio_uses") or engagement.get("sound_uses") or 0

    # Fallback for youtube_shorts music attribution
    if source == "youtube_shorts" and not audio_name:
        music_name = engagement.get("music")
        if music_name:
            import hashlib
            audio_name = music_name
            audio_id = f"yt_{hashlib.md5(music_name.encode()).hexdigest()[:10]}"
            artist = engagement.get("channel") or "Unknown Artist"
            use_count = engagement.get("views") or 0
    
    if audio_name and audio_id:
        try:
            use_count = int(use_count)
        except (ValueError, TypeError):
            use_count = 0
            
        return {
            "platform": source,
            "audio_id": str(audio_id),
            "audio_name": str(audio_name),
            "artist": str(artist),
            "use_count": use_count,
        }
        
    return None
