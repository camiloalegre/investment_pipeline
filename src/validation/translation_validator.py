from dataclasses import dataclass
import re
from typing import Iterable, Optional

_SPANISH_STOPWORDS = {
    "el", "la", "los", "las", "de", "del", "en", "para", "por", "con", "una", "un",
    "que", "como", "sobre", "tras", "según", "más", "sus", "pero", "este", "esta",
    "entre", "hacia", "hasta", "mercado", "acciones", "ganancias", "resultados",
    "caen", "suben", "anuncia", "inversores",
}
_ENGLISH_STOPWORDS = {
    "the", "and", "for", "with", "that", "from", "this", "will", "are", "was",
    "stocks", "stock", "shares", "earnings", "buy", "sell", "why", "here", "what",
    "could", "more", "than", "after", "over", "into", "about", "amid", "as",
}
_NUMBER_TOKEN_RE = re.compile(r"\d+(?:[.,]\d+)?%?")
_WORD_RE = re.compile(r"[a-zA-ZáéíóúñÁÉÍÓÚÑ]+")


@dataclass(frozen=True)
class ValidationOutcome:
    is_valid: bool
    reason: Optional[str] = None


def is_likely_spanish(title: str, declared_language: Optional[str] = None) -> bool:
    """
    Detect if a headline is already written in Spanish to avoid unnecessary
    translation API calls.
    """
    if declared_language and declared_language.strip().lower().startswith("es"):
        return True

    if not title or not title.strip():
        return False

    lower = title.lower()
    # Strong Spanish diacritic signal combined with at least one Spanish word
    has_spanish_chars = bool(re.search(r"[áéíóúñ¿¡]", lower))
    words = [w.lower() for w in _WORD_RE.findall(lower)]
    if not words:
        return False

    es_hits = sum(1 for w in words if w in _SPANISH_STOPWORDS)
    en_hits = sum(1 for w in words if w in _ENGLISH_STOPWORDS)

    if has_spanish_chars and es_hits >= 1 and es_hits >= en_hits:
        return True
    if es_hits >= 2 and es_hits > en_hits:
        return True
    return False


def _normalize_number_token(token: str) -> str:
    """Normalize English/Spanish decimal separators for numeric comparison."""
    has_pct = token.endswith("%")
    core = token[:-1] if has_pct else token
    # Collapse separators so "1,000.5" / "1.000,5" / "10.5" / "10,5" align
    digits_only = re.sub(r"[.,]", "", core)
    return f"{digits_only}%" if has_pct else digits_only


def validate_translation(
    original_title: str,
    translated_title: Optional[str],
    expected_tickers: Optional[Iterable[str]] = None,
) -> ValidationOutcome:
    """
    Validate a translated headline before storing it as 'translated'.

    Checks:
    - Non-empty string response
    - Not an HTML/error payload
    - Expected tickers mentioned as standalone uppercase tokens in the original
      are preserved in the Spanish translation
    - Numeric tokens and percentages from the original are preserved
    """
    if not original_title or not original_title.strip():
        return ValidationOutcome(False, "Original title is empty")

    if translated_title is None or not str(translated_title).strip():
        return ValidationOutcome(False, "Empty translation response")

    cleaned = str(translated_title).strip()
    if "<html" in cleaned.lower() or "<!doctype" in cleaned.lower():
        return ValidationOutcome(False, "Invalid HTML error response from provider")

    # Verify ticker preservation for tickers explicitly present in original title
    if expected_tickers:
        for ticker in expected_tickers:
            sym = (ticker or "").strip().upper()
            if not sym:
                continue
            pattern = rf"(?<![A-Za-z0-9]){re.escape(sym)}(?![A-Za-z0-9])"
            if re.search(pattern, original_title) and not re.search(pattern, cleaned):
                return ValidationOutcome(
                    False,
                    f"Missing ticker '{sym}' in translated title",
                )

    # Verify numeric/percentage conservation
    orig_nums = [_normalize_number_token(t) for t in _NUMBER_TOKEN_RE.findall(original_title)]
    trans_nums = {_normalize_number_token(t) for t in _NUMBER_TOKEN_RE.findall(cleaned)}
    for num_tok in orig_nums:
        if num_tok not in trans_nums:
            return ValidationOutcome(
                False,
                f"Numeric token '{num_tok}' missing in translated title",
            )

    return ValidationOutcome(True, None)
