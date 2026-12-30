from dataclasses import dataclass, field
from datetime import datetime, timezone
import os
from typing import Optional

from dotenv import load_dotenv

load_dotenv()


def _parse_symbols(raw: str) -> list[str]:
    seen = set()
    symbols = []
    for item in raw.split(","):
        symbol = item.strip().upper()
        if symbol and symbol not in seen:
            seen.add(symbol)
            symbols.append(symbol)
    return symbols


def _parse_optional_int(value: Optional[str], default: int) -> int:
    if value is None or not value.strip():
        return default
    return int(value.strip())


def _parse_optional_float(value: Optional[str], default: float) -> float:
    if value is None or not value.strip():
        return default
    return float(value.strip())


DEFAULT_SYMBOLS = "AAPL,MSFT,NVDA,GOOGL,AMZN,META,TSLA,SPCX"


@dataclass(frozen=True)
class NewsConfig:
    news_provider: str = "yahoo_finance_rss"
    news_symbols: list[str] = field(default_factory=lambda: _parse_symbols(DEFAULT_SYMBOLS))
    news_lookback_days: int = 7
    news_overlap_minutes: int = 120
    news_max_results: int = 50
    news_batch_size: int = 200
    news_request_timeout: int = 15
    news_rate_limit_delay: float = 0.5
    news_max_retries: int = 3
    news_retry_backoff_seconds: float = 1.5
    news_start_date: Optional[str] = None
    news_end_date: Optional[str] = None
    gcp_project_id: str = ""
    bigquery_dataset: str = "investment_data"
    bigquery_news_table: str = "financial_news"
    bq_location: str = "us-central1"
    load_target: str = "bigquery"

    @property
    def full_table_id(self) -> str:
        return f"{self.gcp_project_id}.{self.bigquery_dataset}.{self.bigquery_news_table}"

    @property
    def full_dataset_id(self) -> str:
        return f"{self.gcp_project_id}.{self.bigquery_dataset}"

    @classmethod
    def from_env(cls, load_target_override: Optional[str] = None) -> "NewsConfig":
        raw_symbols = os.getenv("NEWS_SYMBOLS") or os.getenv("SYMBOLS") or DEFAULT_SYMBOLS
        load_target = (
            load_target_override
            or os.getenv("NEWS_LOAD_TARGET")
            or os.getenv("LOAD_TARGET")
            or "bigquery"
        ).strip().lower()

        config = cls(
            news_provider=(os.getenv("NEWS_PROVIDER") or "yahoo_finance_rss").strip().lower(),
            news_symbols=_parse_symbols(raw_symbols),
            news_lookback_days=_parse_optional_int(os.getenv("NEWS_LOOKBACK_DAYS"), 7),
            news_overlap_minutes=_parse_optional_int(os.getenv("NEWS_OVERLAP_MINUTES"), 120),
            news_max_results=_parse_optional_int(os.getenv("NEWS_MAX_RESULTS"), 50),
            news_batch_size=_parse_optional_int(os.getenv("NEWS_BATCH_SIZE"), 200),
            news_request_timeout=_parse_optional_int(os.getenv("NEWS_REQUEST_TIMEOUT"), 15),
            news_rate_limit_delay=_parse_optional_float(os.getenv("NEWS_RATE_LIMIT_DELAY"), 0.5),
            news_max_retries=_parse_optional_int(os.getenv("NEWS_MAX_RETRIES"), 3),
            news_retry_backoff_seconds=_parse_optional_float(
                os.getenv("NEWS_RETRY_BACKOFF_SECONDS"), 1.5
            ),
            news_start_date=(os.getenv("NEWS_START_DATE") or "").strip() or None,
            news_end_date=(os.getenv("NEWS_END_DATE") or "").strip() or None,
            gcp_project_id=(os.getenv("GCP_PROJECT_ID") or os.getenv("PROJECT_ID") or "").strip(),
            bigquery_dataset=(
                os.getenv("BIGQUERY_DATASET") or os.getenv("DATASET_ID") or "investment_data"
            ).strip(),
            bigquery_news_table=(os.getenv("BIGQUERY_NEWS_TABLE") or "financial_news").strip(),
            bq_location=(os.getenv("BQ_LOCATION") or "us-central1").strip(),
            load_target=load_target,
        )
        config.validate()
        return config

    def validate(self) -> None:
        if not self.news_symbols:
            raise EnvironmentError("NEWS_SYMBOLS/SYMBOLS debe contener al menos un ticker.")
        if self.news_provider not in {"yahoo_finance_rss"}:
            raise EnvironmentError(
                f"NEWS_PROVIDER no soportado: '{self.news_provider}'. "
                "Proveedores soportados: yahoo_finance_rss"
            )
        if self.news_lookback_days < 0:
            raise ValueError("NEWS_LOOKBACK_DAYS debe ser >= 0.")
        if self.news_overlap_minutes < 0:
            raise ValueError("NEWS_OVERLAP_MINUTES debe ser >= 0.")
        if self.news_max_results <= 0:
            raise ValueError("NEWS_MAX_RESULTS debe ser > 0.")
        if self.news_batch_size <= 0:
            raise ValueError("NEWS_BATCH_SIZE debe ser > 0.")
        if self.load_target not in {"bigquery", "csv", "all", "none"}:
            raise ValueError(
                f"LOAD_TARGET no soportado: '{self.load_target}'. Use bigquery, csv, all o none."
            )
        if self.load_target in {"bigquery", "all"}:
            missing = []
            if not self.gcp_project_id:
                missing.append("GCP_PROJECT_ID (o PROJECT_ID)")
            if not self.bigquery_dataset:
                missing.append("BIGQUERY_DATASET (o DATASET_ID)")
            if not self.bigquery_news_table:
                missing.append("BIGQUERY_NEWS_TABLE")
            if missing:
                raise EnvironmentError(
                    f"Faltan variables requeridas para BigQuery: {', '.join(missing)}"
                )


def parse_iso_utc(value: Optional[str]) -> Optional[datetime]:
    """Parse an ISO-8601 date or datetime string into a timezone-aware UTC datetime."""
    if not value:
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)
