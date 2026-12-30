from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
import html
import re
from typing import Any, Iterable, Optional
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import pandas as pd

NEWS_COLUMNS = [
    "news_id",
    "provider",
    "source_article_id",
    "symbol",
    "title",
    "summary",
    "source",
    "url",
    "published_at",
    "category",
    "language",
    "sentiment",
    "sentiment_label",
    "ingestion_date",
    "ingested_at",
]

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_MULTISPACE_RE = re.compile(r"\s+")
_TRACKING_PARAMS = {
    ".tsrc",
    "tsrc",
    "guccounter",
    "guce_referrer",
    "guce_referrer_sig",
    "ref",
    "src",
}


def clean_text(value: Optional[str]) -> Optional[str]:
    """Strip HTML tags, unescape HTML entities, and normalize whitespace."""
    if value is None:
        return None
    text = html.unescape(str(value))
    text = _HTML_TAG_RE.sub(" ", text)
    text = _MULTISPACE_RE.sub(" ", text).strip()
    return text or None


def normalize_url(raw_url: Optional[str]) -> Optional[str]:
    """Canonicalize an article URL by removing tracking query params and fragments."""
    if not raw_url:
        return None
    text = str(raw_url).strip()
    if not text:
        return None
    parsed = urlparse(text)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return None

    filtered_params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if k.lower() not in _TRACKING_PARAMS and not k.lower().startswith("utm_")
    ]
    clean_query = urlencode(filtered_params, doseq=True)
    return urlunparse(
        (
            parsed.scheme.lower(),
            parsed.netloc.lower(),
            parsed.path,
            parsed.params,
            clean_query,
            "",  # drop fragment
        )
    )


def extract_source_from_url(url: Optional[str], fallback: Optional[str] = None) -> Optional[str]:
    """Return publisher name if given, otherwise clean domain name from URL."""
    cleaned_fallback = clean_text(fallback)
    if cleaned_fallback:
        return cleaned_fallback
    if not url:
        return None
    host = urlparse(url).netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    return host or None


def normalize_timestamp_utc(raw_value: Any) -> Optional[datetime]:
    """Parse RFC-2822 or ISO-8601 timestamps into timezone-aware UTC datetime."""
    if raw_value is None:
        return None
    if isinstance(raw_value, datetime):
        if raw_value.tzinfo is None:
            return raw_value.replace(tzinfo=timezone.utc)
        return raw_value.astimezone(timezone.utc)

    text = str(raw_value).strip()
    if not text:
        return None

    # Try RFC-2822 (RSS pubDate) first
    try:
        dt = parsedate_to_datetime(text)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (TypeError, ValueError, IndexError):
        pass

    # Fallback: ISO-8601
    try:
        iso_text = text[:-1] + "+00:00" if text.endswith("Z") else text
        dt = datetime.fromisoformat(iso_text)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def compute_news_id(
    provider: str,
    source_article_id: Optional[str],
    canonical_url: Optional[str],
    title: Optional[str],
    published_at: Optional[datetime],
) -> str:
    """
    Generate a deterministic SHA-256 news_id.
    Uses provider + source_article_id when available; otherwise hashes normalized
    canonical URL, title, and UTC publication timestamp.
    """
    norm_provider = (provider or "unknown").strip().lower()
    norm_source_id = (source_article_id or "").strip().lower()

    if norm_source_id:
        seed = f"{norm_provider}|id|{norm_source_id}"
    else:
        url_part = (canonical_url or "").strip().lower()
        title_part = (title or "").strip().lower()
        pub_part = published_at.astimezone(timezone.utc).isoformat() if published_at else ""
        seed = f"{norm_provider}|fallback|{url_part}|{title_part}|{pub_part}"

    return hashlib.sha256(seed.encode("utf-8")).hexdigest()


def resolve_tickers(
    queried_symbol: str,
    title: Optional[str],
    summary: Optional[str],
    known_symbols: Optional[Iterable[str]] = None,
) -> list[str]:
    """
    Resolve associated stock tickers for an article.
    Always includes the queried symbol, plus any additional symbols from
    known_symbols explicitly referenced as standalone uppercase tickers in title.
    """
    primary = queried_symbol.strip().upper()
    resolved = [primary] if primary else []

    if not known_symbols or not title:
        return resolved

    universe = {s.strip().upper() for s in known_symbols if s and s.strip()}
    universe.discard(primary)

    # Match standalone tickers like "NVDA", "(AAPL)", "$MSFT", "NVDA,"
    title_upper = title
    for candidate in sorted(universe):
        pattern = rf"(?<![A-Za-z0-9]){re.escape(candidate)}(?![A-Za-z0-9])"
        # Require uppercase occurrence in original title to avoid false positives
        if re.search(pattern, title_upper):
            if candidate not in resolved:
                resolved.append(candidate)

    return resolved


def normalize_language(raw_language: Optional[str]) -> Optional[str]:
    """Normalize language codes such as 'en-US' to 'en'."""
    if not raw_language:
        return "en"
    code = str(raw_language).strip().lower().replace("_", "-")
    if not code:
        return "en"
    return code.split("-")[0][:10]


def normalize_articles(
    raw_items: list[dict[str, Any]],
    known_symbols: Optional[Iterable[str]] = None,
    ingested_at: Optional[datetime] = None,
) -> tuple[list[dict[str, Any]], int]:
    """
    Normalize raw provider articles into flat records at (news_id, symbol) grain.

    Returns:
        (records, dropped_unparseable_count)
    """
    now_utc = (ingested_at or datetime.now(timezone.utc)).astimezone(timezone.utc)
    ingestion_date = now_utc.date()
    records: list[dict[str, Any]] = []
    dropped = 0

    for raw in raw_items:
        provider = (raw.get("provider") or "unknown").strip().lower()
        queried_symbol = (raw.get("queried_symbol") or raw.get("symbol") or "").strip().upper()
        title = clean_text(raw.get("title"))
        summary = clean_text(raw.get("summary"))
        url = normalize_url(raw.get("url"))
        published_at = normalize_timestamp_utc(raw.get("published_at_raw") or raw.get("published_at"))
        source_article_id = clean_text(raw.get("source_article_id"))

        # Track unparseable essentials so orchestrator logs accurate rejection stats
        if not title or not url or not published_at or not queried_symbol:
            dropped += 1
            continue

        news_id = compute_news_id(
            provider=provider,
            source_article_id=source_article_id,
            canonical_url=url,
            title=title,
            published_at=published_at,
        )
        source = extract_source_from_url(url, raw.get("source"))
        category = clean_text(raw.get("category"))
        language = normalize_language(raw.get("language"))

        sentiment_raw = raw.get("sentiment")
        sentiment: Optional[float] = None
        if sentiment_raw is not None:
            try:
                sentiment = float(sentiment_raw)
            except (TypeError, ValueError):
                sentiment = None

        sentiment_label = clean_text(raw.get("sentiment_label"))
        tickers = resolve_tickers(queried_symbol, title, summary, known_symbols=known_symbols)

        for symbol in tickers:
            records.append(
                {
                    "news_id": news_id,
                    "provider": provider,
                    "source_article_id": source_article_id,
                    "symbol": symbol,
                    "title": title,
                    "summary": summary,
                    "source": source,
                    "url": url,
                    "published_at": published_at,
                    "category": category,
                    "language": language,
                    "sentiment": sentiment,
                    "sentiment_label": sentiment_label,
                    "ingestion_date": ingestion_date,
                    "ingested_at": now_utc,
                }
            )

    return records, dropped


def deduplicate_records(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """
    Deduplicate normalized news DataFrame on (news_id, symbol).
    Keeps the row with the longest non-null summary and latest published_at.
    """
    if df.empty:
        return df.copy(), 0

    work = df.copy()
    work["_summary_len"] = work["summary"].fillna("").astype(str).str.len()
    work = work.sort_values(
        by=["news_id", "symbol", "_summary_len", "published_at"],
        ascending=[True, True, False, False],
    )
    before = len(work)
    deduped = work.drop_duplicates(subset=["news_id", "symbol"], keep="first")
    deduped = deduped.drop(columns=["_summary_len"]).reset_index(drop=True)
    duplicates_removed = before - len(deduped)
    return deduped, duplicates_removed


def filter_by_date_window(
    df: pd.DataFrame,
    start_utc: Optional[datetime] = None,
    end_utc: Optional[datetime] = None,
) -> tuple[pd.DataFrame, int]:
    """Filter normalized news DataFrame strictly within [start_utc, end_utc] UTC."""
    if df.empty:
        return df.copy(), 0

    work = df.copy()
    pub_series = pd.to_datetime(work["published_at"], utc=True, errors="coerce")
    mask = pub_series.notna()

    if start_utc is not None:
        start_ts = pd.Timestamp(start_utc)
        if start_ts.tzinfo is None:
            start_ts = start_ts.tz_localize("UTC")
        else:
            start_ts = start_ts.tz_convert("UTC")
        mask &= pub_series >= start_ts

    if end_utc is not None:
        end_ts = pd.Timestamp(end_utc)
        if end_ts.tzinfo is None:
            end_ts = end_ts.tz_localize("UTC")
        else:
            end_ts = end_ts.tz_convert("UTC")
        mask &= pub_series <= end_ts

    filtered = work.loc[mask].reset_index(drop=True)
    return filtered, len(work) - len(filtered)


def records_to_dataframe(records: list[dict[str, Any]]) -> pd.DataFrame:
    """Build a typed DataFrame with canonical NEWS_COLUMNS ordering."""
    if not records:
        return pd.DataFrame(columns=NEWS_COLUMNS)

    df = pd.DataFrame(records)
    for col in NEWS_COLUMNS:
        if col not in df.columns:
            df[col] = None

    df = df[NEWS_COLUMNS].copy()
    df["published_at"] = pd.to_datetime(df["published_at"], utc=True, errors="coerce")
    df["ingested_at"] = pd.to_datetime(df["ingested_at"], utc=True, errors="coerce")
    df["sentiment"] = pd.to_numeric(df["sentiment"], errors="coerce")
    return df
