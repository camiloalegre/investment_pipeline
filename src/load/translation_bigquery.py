from dataclasses import dataclass
from datetime import datetime, timezone
import time
from typing import Any, Optional

from google.api_core.exceptions import Conflict, Forbidden, NotFound
from google.cloud import bigquery

from src.utils.logger import logger


def get_translations_schema() -> list[bigquery.SchemaField]:
    """BigQuery schema for investment_data.financial_news_translations."""
    return [
        bigquery.SchemaField("news_id", "STRING", mode="REQUIRED", description="Unique article ID (FK logical to financial_news)"),
        bigquery.SchemaField("title_es", "STRING", mode="NULLABLE", description="Spanish translation of title only"),
        bigquery.SchemaField("translation_status", "STRING", mode="REQUIRED", description="pending | translated | skipped | failed"),
        bigquery.SchemaField("translation_provider", "STRING", mode="NULLABLE", description="Translation service identifier"),
        bigquery.SchemaField("source_language", "STRING", mode="NULLABLE", description="Detected or declared source language"),
        bigquery.SchemaField("char_count", "INT64", mode="NULLABLE", description="Characters sent to translation provider"),
        bigquery.SchemaField("billing_period", "STRING", mode="NULLABLE", description="UTC monthly billing period YYYY-MM"),
        bigquery.SchemaField("attempt_count", "INT64", mode="NULLABLE", description="Number of translation attempts"),
        bigquery.SchemaField("translated_at", "TIMESTAMP", mode="NULLABLE", description="UTC timestamp when translation succeeded"),
        bigquery.SchemaField("error_message", "STRING", mode="NULLABLE", description="Last error or skip reason"),
        bigquery.SchemaField("ingested_at", "TIMESTAMP", mode="NULLABLE", description="UTC timestamp of article/record creation"),
        bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED", description="UTC timestamp of last status update"),
    ]


def get_usage_monthly_schema() -> list[bigquery.SchemaField]:
    """Persistent monthly character quota ledger resistant to concurrent runs."""
    return [
        bigquery.SchemaField("billing_period", "STRING", mode="REQUIRED", description="UTC monthly period YYYY-MM"),
        bigquery.SchemaField("provider", "STRING", mode="REQUIRED", description="Translation provider name"),
        bigquery.SchemaField("chars_used", "INT64", mode="REQUIRED", description="Committed characters consumed"),
        bigquery.SchemaField("chars_reserved", "INT64", mode="REQUIRED", description="In-flight reserved characters"),
        bigquery.SchemaField("chars_limit", "INT64", mode="REQUIRED", description="Operational monthly limit"),
        bigquery.SchemaField("requests_count", "INT64", mode="REQUIRED", description="Total API requests issued"),
        bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED", description="UTC timestamp of last ledger update"),
    ]


@dataclass(frozen=True)
class PendingArticle:
    news_id: str
    title: str
    language: Optional[str]
    symbols: list[str]
    ingested_at: Optional[datetime]
    attempt_count: int


@dataclass(frozen=True)
class QuotaSnapshot:
    billing_period: str
    provider: str
    chars_used: int
    chars_reserved: int
    chars_limit: int
    requests_count: int

    @property
    def chars_remaining(self) -> int:
        return max(0, self.chars_limit - (self.chars_used + self.chars_reserved))


class BigQueryTranslationRepository:
    """Repository for pending headlines, translations table, and atomic monthly quota."""

    def __init__(
        self,
        project_id: str,
        dataset_id: str,
        news_table: str = "financial_news",
        translations_table: str = "financial_news_translations",
        usage_table: str = "translation_usage_monthly",
        location: str = "us-central1",
        client: Optional[bigquery.Client] = None,
    ):
        self.project_id = project_id
        self.dataset_name = dataset_id
        self.dataset_id = f"{project_id}.{dataset_id}"
        self.news_table_id = f"{project_id}.{dataset_id}.{news_table}"
        self.translations_table_id = f"{project_id}.{dataset_id}.{translations_table}"
        self.usage_table_id = f"{project_id}.{dataset_id}.{usage_table}"
        self.location = location
        self.client = client or bigquery.Client(project=project_id, location=location)

    def _sync_dataset_location(self) -> None:
        try:
            dataset = self.client.get_dataset(self.dataset_id)
        except Forbidden:
            # Table-level least-privilege SAs may not have bigquery.datasets.get;
            # keep configured location (e.g., us-central1).
            logger.info("Sin permiso datasets.get; usando location configurado: %s", self.location)
            return
        loc = getattr(dataset, "location", None)
        if isinstance(loc, str) and loc and loc.lower() != self.location.lower():
            logger.info("Ajustando location de BigQuery al dataset real: %s -> %s", self.location, loc)
            self.location = loc

    def ensure_tables_exist(self) -> None:
        """Create translations and usage ledger tables if they do not exist."""
        self._sync_dataset_location()

        # 1. financial_news_translations (clustered by translation_status, news_id)
        try:
            self.client.get_table(self.translations_table_id)
        except NotFound:
            table = bigquery.Table(
                self.translations_table_id,
                schema=get_translations_schema(),
            )
            table.clustering_fields = ["translation_status", "news_id"]
            table.description = (
                "Spanish translations of financial_news titles keyed uniquely by news_id."
            )
            self.client.create_table(table)
            logger.info("Tabla creada correctamente: %s", self.translations_table_id)

        # 2. translation_usage_monthly
        try:
            self.client.get_table(self.usage_table_id)
        except NotFound:
            usage_table = bigquery.Table(
                self.usage_table_id,
                schema=get_usage_monthly_schema(),
            )
            usage_table.description = (
                "Persistent monthly character quota ledger for translation cost control."
            )
            self.client.create_table(usage_table)
            logger.info("Tabla creada correctamente: %s", self.usage_table_id)

    def fetch_pending_articles(
        self,
        limit: int = 50,
        max_failed_attempts: int = 3,
    ) -> list[PendingArticle]:
        """
        Return unique news_id articles from financial_news that do not yet have
        a 'translated' or 'skipped' row, and have fewer than max_failed_attempts.
        """
        self.ensure_tables_exist()
        query = f"""
            WITH unique_articles AS (
                SELECT
                    news_id,
                    ANY_VALUE(title) AS title,
                    ANY_VALUE(language) AS language,
                    ARRAY_AGG(DISTINCT symbol ORDER BY symbol) AS symbols,
                    MAX(ingested_at) AS ingested_at,
                    MAX(published_at) AS published_at
                FROM `{self.news_table_id}`
                GROUP BY news_id
            )
            SELECT
                a.news_id,
                a.title,
                a.language,
                a.symbols,
                a.ingested_at,
                COALESCE(t.attempt_count, 0) AS attempt_count
            FROM unique_articles a
            LEFT JOIN `{self.translations_table_id}` t
                ON t.news_id = a.news_id
            WHERE
                t.news_id IS NULL
                OR t.translation_status = 'pending'
                OR (
                    t.translation_status = 'failed'
                    AND COALESCE(t.attempt_count, 0) < @max_failed_attempts
                )
            ORDER BY a.published_at DESC
            LIMIT @limit
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("max_failed_attempts", "INT64", max_failed_attempts),
                bigquery.ScalarQueryParameter("limit", "INT64", limit),
            ]
        )
        rows = list(self.client.query(query, job_config=job_config, location=self.location).result())
        return [
            PendingArticle(
                news_id=row.news_id,
                title=row.title or "",
                language=row.language,
                symbols=list(row.symbols or []),
                ingested_at=row.ingested_at,
                attempt_count=int(row.attempt_count or 0),
            )
            for row in rows
        ]

    def get_usage_snapshot(
        self,
        billing_period: str,
        provider: str,
        chars_limit: int,
    ) -> QuotaSnapshot:
        """Read current persistent monthly usage for (billing_period, provider)."""
        self.ensure_tables_exist()
        query = f"""
            SELECT chars_used, chars_reserved, chars_limit, requests_count
            FROM `{self.usage_table_id}`
            WHERE billing_period = @billing_period
              AND provider = @provider
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("billing_period", "STRING", billing_period),
                bigquery.ScalarQueryParameter("provider", "STRING", provider),
            ]
        )
        rows = list(self.client.query(query, job_config=job_config, location=self.location).result())
        if not rows:
            return QuotaSnapshot(
                billing_period=billing_period,
                provider=provider,
                chars_used=0,
                chars_reserved=0,
                chars_limit=chars_limit,
                requests_count=0,
            )
        r = rows[0]
        return QuotaSnapshot(
            billing_period=billing_period,
            provider=provider,
            chars_used=int(r.chars_used or 0),
            chars_reserved=int(r.chars_reserved or 0),
            chars_limit=min(chars_limit, int(r.chars_limit or chars_limit)),
            requests_count=int(r.requests_count or 0),
        )

    def reserve_chars(
        self,
        billing_period: str,
        provider: str,
        char_count: int,
        chars_limit: int,
        max_conflict_retries: int = 4,
    ) -> bool:
        """
        Atomically reserve `char_count` characters in BigQuery using a transaction.
        Returns True if reservation succeeded, False if it would exceed chars_limit.
        Safe against concurrent Cloud Run Job executions via optimistic locking.
        """
        if char_count <= 0:
            return True

        self.ensure_tables_exist()
        sql = f"""
            DECLARE reserved_rows INT64 DEFAULT 0;

            BEGIN TRANSACTION;

            MERGE `{self.usage_table_id}` T
            USING (
                SELECT @billing_period AS billing_period, @provider AS provider
            ) S
            ON T.billing_period = S.billing_period AND T.provider = S.provider
            WHEN NOT MATCHED THEN
                INSERT (billing_period, provider, chars_used, chars_reserved, chars_limit, requests_count, updated_at)
                VALUES (@billing_period, @provider, 0, 0, @chars_limit, 0, CURRENT_TIMESTAMP());

            UPDATE `{self.usage_table_id}`
            SET
                chars_reserved = chars_reserved + @char_count,
                chars_limit = LEAST(chars_limit, @chars_limit),
                updated_at = CURRENT_TIMESTAMP()
            WHERE billing_period = @billing_period
              AND provider = @provider
              AND (chars_used + chars_reserved + @char_count) <= LEAST(chars_limit, @chars_limit);

            SET reserved_rows = @@row_count;

            COMMIT TRANSACTION;

            SELECT reserved_rows;
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("billing_period", "STRING", billing_period),
                bigquery.ScalarQueryParameter("provider", "STRING", provider),
                bigquery.ScalarQueryParameter("char_count", "INT64", char_count),
                bigquery.ScalarQueryParameter("chars_limit", "INT64", chars_limit),
            ]
        )
        for attempt in range(1, max_conflict_retries + 1):
            try:
                job = self.client.query(sql, job_config=job_config, location=self.location)
                rows = list(job.result())
                # Last statement result before COMMIT exposes reserved_rows
                if rows and hasattr(rows[0], "reserved_rows"):
                    return int(rows[0].reserved_rows) > 0
                return bool(job.num_dml_affected_rows and job.num_dml_affected_rows > 0)
            except Conflict:
                if attempt < max_conflict_retries:
                    time.sleep(0.25 * attempt)
                    continue
                raise
        return False

    def finalize_reservation(
        self,
        billing_period: str,
        provider: str,
        reserved_chars: int,
        billable: bool,
        request_sent: bool,
    ) -> None:
        """
        Release an in-flight character reservation.
        If `billable` is True, move reserved chars to `chars_used`.
        """
        if reserved_chars <= 0:
            return

        used_delta = reserved_chars if billable else 0
        req_delta = 1 if request_sent else 0
        sql = f"""
            UPDATE `{self.usage_table_id}`
            SET
                chars_reserved = GREATEST(0, chars_reserved - @reserved_chars),
                chars_used = chars_used + @used_delta,
                requests_count = requests_count + @req_delta,
                updated_at = CURRENT_TIMESTAMP()
            WHERE billing_period = @billing_period
              AND provider = @provider
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("billing_period", "STRING", billing_period),
                bigquery.ScalarQueryParameter("provider", "STRING", provider),
                bigquery.ScalarQueryParameter("reserved_chars", "INT64", reserved_chars),
                bigquery.ScalarQueryParameter("used_delta", "INT64", used_delta),
                bigquery.ScalarQueryParameter("req_delta", "INT64", req_delta),
            ]
        )
        self.client.query(sql, job_config=job_config, location=self.location).result()

    def upsert_translation(self, record: dict[str, Any]) -> None:
        """Idempotently upsert a single article translation keyed by news_id."""
        now_utc = datetime.now(timezone.utc)
        sql = f"""
            MERGE `{self.translations_table_id}` T
            USING (
                SELECT
                    @news_id AS news_id,
                    @title_es AS title_es,
                    @translation_status AS translation_status,
                    @translation_provider AS translation_provider,
                    @source_language AS source_language,
                    @char_count AS char_count,
                    @billing_period AS billing_period,
                    @attempt_count AS attempt_count,
                    @translated_at AS translated_at,
                    @error_message AS error_message,
                    @ingested_at AS ingested_at,
                    @updated_at AS updated_at
            ) S
            ON T.news_id = S.news_id
            WHEN MATCHED AND T.translation_status != 'translated' THEN
                UPDATE SET
                    title_es = S.title_es,
                    translation_status = S.translation_status,
                    translation_provider = S.translation_provider,
                    source_language = S.source_language,
                    char_count = S.char_count,
                    billing_period = S.billing_period,
                    attempt_count = S.attempt_count,
                    translated_at = S.translated_at,
                    error_message = S.error_message,
                    updated_at = S.updated_at
            WHEN NOT MATCHED THEN
                INSERT (
                    news_id, title_es, translation_status, translation_provider,
                    source_language, char_count, billing_period, attempt_count,
                    translated_at, error_message, ingested_at, updated_at
                )
                VALUES (
                    S.news_id, S.title_es, S.translation_status, S.translation_provider,
                    S.source_language, S.char_count, S.billing_period, S.attempt_count,
                    S.translated_at, S.error_message, S.ingested_at, S.updated_at
                )
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("news_id", "STRING", record["news_id"]),
                bigquery.ScalarQueryParameter("title_es", "STRING", record.get("title_es")),
                bigquery.ScalarQueryParameter(
                    "translation_status", "STRING", record["translation_status"]
                ),
                bigquery.ScalarQueryParameter(
                    "translation_provider", "STRING", record.get("translation_provider")
                ),
                bigquery.ScalarQueryParameter(
                    "source_language", "STRING", record.get("source_language")
                ),
                bigquery.ScalarQueryParameter("char_count", "INT64", record.get("char_count")),
                bigquery.ScalarQueryParameter(
                    "billing_period", "STRING", record.get("billing_period")
                ),
                bigquery.ScalarQueryParameter(
                    "attempt_count", "INT64", int(record.get("attempt_count") or 0)
                ),
                bigquery.ScalarQueryParameter(
                    "translated_at", "TIMESTAMP", record.get("translated_at")
                ),
                bigquery.ScalarQueryParameter(
                    "error_message", "STRING", record.get("error_message")
                ),
                bigquery.ScalarQueryParameter(
                    "ingested_at", "TIMESTAMP", record.get("ingested_at") or now_utc
                ),
                bigquery.ScalarQueryParameter(
                    "updated_at", "TIMESTAMP", record.get("updated_at") or now_utc
                ),
            ]
        )
        self.client.query(sql, job_config=job_config, location=self.location).result()
