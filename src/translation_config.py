from dataclasses import dataclass
import os
from typing import Optional

from dotenv import load_dotenv

load_dotenv()


def _parse_bool(value: Optional[str], default: bool = False) -> bool:
    if value is None or not value.strip():
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _parse_int(value: Optional[str], default: int) -> int:
    if value is None or not value.strip():
        return default
    return int(value.strip())


def _parse_float(value: Optional[str], default: float) -> float:
    if value is None or not value.strip():
        return default
    return float(value.strip())


@dataclass(frozen=True)
class TranslationConfig:
    gcp_project_id: str = ""
    bigquery_dataset: str = "investment_data"
    news_table: str = "financial_news"
    translations_table: str = "financial_news_translations"
    usage_table: str = "translation_usage_monthly"
    bq_location: str = "us-central1"
    translation_provider: str = "google_cloud_translate_nmt"
    translation_location: str = "global"
    target_language: str = "es"
    monthly_char_limit: int = 450_000
    free_tier_char_limit: int = 500_000
    batch_size: int = 50
    max_articles_per_run: int = 500
    max_retries: int = 3
    retry_backoff_seconds: float = 1.5
    request_timeout: int = 15
    max_failed_attempts: int = 3
    translation_enabled: bool = False

    @property
    def full_news_table_id(self) -> str:
        return f"{self.gcp_project_id}.{self.bigquery_dataset}.{self.news_table}"

    @property
    def full_translations_table_id(self) -> str:
        return f"{self.gcp_project_id}.{self.bigquery_dataset}.{self.translations_table}"

    @property
    def full_usage_table_id(self) -> str:
        return f"{self.gcp_project_id}.{self.bigquery_dataset}.{self.usage_table}"

    @classmethod
    def from_env(cls, enabled_override: Optional[bool] = None) -> "TranslationConfig":
        enabled = (
            enabled_override
            if enabled_override is not None
            else _parse_bool(os.getenv("TRANSLATION_ENABLED"), default=False)
        )
        config = cls(
            gcp_project_id=(os.getenv("GCP_PROJECT_ID") or os.getenv("PROJECT_ID") or "").strip(),
            bigquery_dataset=(
                os.getenv("BIGQUERY_DATASET") or os.getenv("DATASET_ID") or "investment_data"
            ).strip(),
            news_table=(os.getenv("BIGQUERY_NEWS_TABLE") or "financial_news").strip(),
            translations_table=(
                os.getenv("BIGQUERY_TRANSLATIONS_TABLE") or "financial_news_translations"
            ).strip(),
            usage_table=(
                os.getenv("BIGQUERY_TRANSLATION_USAGE_TABLE") or "translation_usage_monthly"
            ).strip(),
            bq_location=(os.getenv("BQ_LOCATION") or "us-central1").strip(),
            translation_provider=(
                os.getenv("TRANSLATION_PROVIDER") or "google_cloud_translate_nmt"
            )
            .strip()
            .lower(),
            translation_location=(os.getenv("TRANSLATION_LOCATION") or "global").strip(),
            target_language=(os.getenv("TRANSLATION_TARGET_LANG") or "es").strip().lower(),
            monthly_char_limit=_parse_int(os.getenv("TRANSLATION_MONTHLY_CHAR_LIMIT"), 450_000),
            free_tier_char_limit=_parse_int(os.getenv("TRANSLATION_FREE_TIER_LIMIT"), 500_000),
            batch_size=_parse_int(os.getenv("TRANSLATION_BATCH_SIZE"), 50),
            max_articles_per_run=_parse_int(os.getenv("TRANSLATION_MAX_ARTICLES_PER_RUN"), 500),
            max_retries=_parse_int(os.getenv("TRANSLATION_MAX_RETRIES"), 3),
            retry_backoff_seconds=_parse_float(
                os.getenv("TRANSLATION_RETRY_BACKOFF_SECONDS"), 1.5
            ),
            request_timeout=_parse_int(os.getenv("TRANSLATION_REQUEST_TIMEOUT"), 15),
            max_failed_attempts=_parse_int(os.getenv("TRANSLATION_MAX_FAILED_ATTEMPTS"), 3),
            translation_enabled=enabled,
        )
        config.validate()
        return config

    def validate(self) -> None:
        if not self.gcp_project_id:
            raise EnvironmentError("Falta GCP_PROJECT_ID (o PROJECT_ID).")
        if not self.bigquery_dataset:
            raise EnvironmentError("Falta BIGQUERY_DATASET (o DATASET_ID).")
        if self.translation_provider not in {"google_cloud_translate_nmt"}:
            raise ValueError(
                f"TRANSLATION_PROVIDER no soportado: '{self.translation_provider}'. "
                "Solo se admite google_cloud_translate_nmt (sin LLM/Gemini)."
            )
        if self.target_language != "es":
            raise ValueError("TRANSLATION_TARGET_LANG debe ser 'es'.")
        if self.monthly_char_limit <= 0:
            raise ValueError("TRANSLATION_MONTHLY_CHAR_LIMIT debe ser > 0.")
        if self.monthly_char_limit > self.free_tier_char_limit:
            raise ValueError(
                f"El límite operativo ({self.monthly_char_limit}) no puede superar "
                f"la cuota gratuita ({self.free_tier_char_limit})."
            )
        if self.batch_size <= 0:
            raise ValueError("TRANSLATION_BATCH_SIZE debe ser > 0.")
        if self.max_articles_per_run <= 0:
            raise ValueError("TRANSLATION_MAX_ARTICLES_PER_RUN debe ser > 0.")
