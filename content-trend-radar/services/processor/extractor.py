"""
Keyword and entity extractor.
Uses spaCy for NER and KeyBERT for keyword extraction.
Both models are loaded once at module level (expensive to load).
"""
from __future__ import annotations
import re

import spacy
from keybert import KeyBERT

from shared.logger import get_logger

log = get_logger("processor.extractor")

# Load models once — these are expensive
_nlp = None
_kw_model = None


def get_nlp():
    global _nlp
    if _nlp is None:
        log.info("Loading spaCy en_core_web_sm...")
        try:
            _nlp = spacy.load("en_core_web_sm", disable=["parser", "textcat"])
        except OSError:
            # Fallback if model not downloaded yet
            log.warning("spaCy model 'en_core_web_sm' not found, downloading...")
            from spacy.cli import download
            download("en_core_web_sm")
            _nlp = spacy.load("en_core_web_sm", disable=["parser", "textcat"])
    return _nlp


def get_kw_model():
    global _kw_model
    if _kw_model is None:
        log.info("Loading KeyBERT model...")
        _kw_model = KeyBERT(model="all-MiniLM-L6-v2")
    return _kw_model


def extract_keywords(text: str, top_n: int = 8) -> list[str]:
    """
    Extract top keywords using KeyBERT.
    Returns list of keyword strings, most relevant first.
    Falls back to empty list on any error.
    """
    if not text or len(text.strip()) < 20:
        return []
    try:
        kw_model = get_kw_model()
        results = kw_model.extract_keywords(
            text[:1000],          # cap input length
            keyphrase_ngram_range=(1, 2),
            stop_words="english",
            top_n=top_n,
            diversity=0.5,        # avoid near-duplicate keywords
        )
        return [kw for kw, _score in results]
    except Exception as e:
        log.error(f"KeyBERT extraction failed: {e}")
        return []


def extract_entities(text: str) -> dict[str, list[str]]:
    """
    Extract named entities using spaCy NER.
    Returns dict: {entity_type: [entity_strings]}
    Useful entity types: ORG, PERSON, GPE (places), PRODUCT, EVENT
    """
    if not text or len(text.strip()) < 10:
        return {}
    try:
        nlp = get_nlp()
        doc = nlp(text[:500])   # NER on first 500 chars is enough
        entities: dict[str, list[str]] = {}
        for ent in doc.ents:
            if ent.label_ in ("ORG", "PERSON", "GPE", "PRODUCT", "EVENT", "WORK_OF_ART"):
                entities.setdefault(ent.label_, [])
                val = ent.text.strip()
                # Clean up entity text (lowercase filters, etc.)
                if val and val not in entities[ent.label_]:
                    entities[ent.label_].append(val)
        return entities
    except Exception as e:
        log.error(f"spaCy NER failed: {e}")
        return {}


def extract_hashtags_from_text(text: str) -> list[str]:
    """Extract #hashtag mentions from body text."""
    if not text:
        return []
    return list(set(re.findall(r"#(\w{2,30})", text.lower())))


def detect_language_simple(text: str) -> str:
    """
    Simple language detection heuristic.
    Checks for obvious non-English characters as a heuristic.
    """
    if not text:
        return "en"
    # Check for Devanagari (Hindi)
    if any("\u0900" <= c <= "\u097F" for c in text[:100]):
        return "hi"
    # Check for Arabic
    if any("\u0600" <= c <= "\u06FF" for c in text[:100]):
        return "ar"
    # Check for CJK
    if any("\u4E00" <= c <= "\u9FFF" for c in text[:100]):
        return "zh"
    return "en"
