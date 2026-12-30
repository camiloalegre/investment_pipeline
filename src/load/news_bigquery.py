from datetime import datetime, timedelta, timezone
from typing import Optional

from google.api_core.exceptions import NotFound
from google.cloud import bigquery
import pandas as pd

from src.utils.logger import logger


def get_financial_news_schema() -> list[bigquery.SchemaField]:
    """BigQuery schema for investment_data.financial_news."""
    return [
        bigquery.SchemaField(
            "news_id",
            "STRING",
            mode="REQUIRED",
            description="Deterministic SHA-256 article identifier",
        ),
        bigquery.SchemaField(
            "provider",
            "STRING",
            mode="REQUIRED",
            description="News data provider name",
        ),
        bigquery.SchemaField(
            "source_article_id",
            "STRING",
            mode="NULLABLE",
            description="Original article identifier from provider (e.g., RSS guid)",
        ),
        bigquery.SchemaField(
            "symbol",
            "STRING",
            mode="REQUIRED",
            description="Associated equity ticker symbol",
        ),
        bigquery.SchemaField(
            "title",
            "STRING",
            mode="REQUIRED",
            description="Normalized article headline",
        ),
        bigquery.SchemaField(
            "summary",
            "STRING",
            mode="NULLABLE",
            description="Short summary snippet when provided and permitted",
        ),
        bigquery.SchemaField(
            "source",
            "STRING",
            mode="NULLABLE",
            description="Publisher name or canonical domain",
        ),
        bigquery.SchemaField(
            "url",
            "STRING",
            mode="REQUIRED",
            description="Canonical article URL without tracking parameters",
        ),
        bigquery.SchemaField(
            "published_at",
            "TIMESTAMP",
            mode="REQUIRED",
            description="Article publication timestamp in UTC",
        ),
        bigquery.SchemaField(
            "category",
            "STRING",
            mode="NULLABLE",
            description="Optional provider category",
        ),
        bigquery.SchemaField(
            "language",
            "STRING",
            mode="NULLABLE",
            description="ISO language code (e.g., en)",
        ),
        bigquery.SchemaField(
            "sentiment",
            "FLOAT64",
            mode="NULLABLE",
            description="Optional sentiment score",
        ),
        bigquery.SchemaField(
            "sentiment_label",
            "STRING",
            mode="NULLABLE",
            description="Optional sentiment classification label",
        ),
        bigquery.SchemaField(
            "ingestion_date",
            "DATE",
            mode="REQUIRED",
            description="UTC date when the record was ingested",
        ),
        bigquery.SchemaField(
            "ingested_at",
            "TIMESTAMP",
            mode="REQUIRED",
            description="UTC timestamp when the record was ingested",
        ),
    ]


class BigQueryNewsRepository:
    """Repository handling schema management, incremental checkpoints, and idempotent MERGE."""

    def __init__(
        self,
        project_id: str,
        dataset_id: str,
        table_name: str,
        location: str = "us-central1",
        client: Optional[bigquery.Client] = None,
    ):
        self.project_id = project_id
        self.dataset_name = dataset_id
        self.table_name = table_name
        self.location = location
        self.dataset_id = f"{project_id}.{dataset_id}"
        self.table_id = f"{project_id}.{dataset_id}.{table_name}"
        self.client = client or bigquery.Client(project=project_id, location=location)

    def ensure_dataset_exists(self) -> None:
        try:
            dataset = self.client.get_dataset(self.dataset_id)
            if dataset.location and dataset.location.lower() != self.location.lower():
                logger.info(
                    "Ajustando location de BigQuery al dataset real: %s -> %s",
                    self.location,
                    dataset.location,
                )
                self.location = dataset.location
        except NotFound:
            logger.info("Creando dataset BigQuery: %s (location=%s)", self.dataset_id, self.location)
            dataset = bigquery.Dataset(self.dataset_id)
            dataset.location = self.location
            self.client.create_dataset(dataset)

    def ensure_table_exists(self) -> None:
        """Create financial_news table with DAY partitioning and clustering if missing."""
        self.ensure_dataset_exists()
        expected_schema = get_financial_news_schema()

        try:
            table = self.client.get_table(self.table_id)
            existing_fields = {f.name: f.field_type for f in table.schema}
            missing = [f.name for f in expected_schema if f.name not in existing_fields]
            if missing:
                raise RuntimeError(
                    f"La tabla {self.table_id} existe pero le faltan columnas: {missing}"
                )
            return
        except NotFound:
            logger.info(
                "Creando tabla %s (DAY partition on published_at, clustered by symbol, provider)...",
                self.table_id,
            )
            table = bigquery.Table(self.table_id, schema=expected_schema)
            table.time_partitioning = bigquery.TimePartitioning(
                type_=bigquery.TimePartitioningType.DAY,
                field="published_at",
            )
            table.clustering_fields = ["symbol", "provider"]
            table.description = (
                "Historical financial news metadata normalized at (news_id, symbol) grain."
            )
            self.client.create_table(table)
            logger.info("Tabla creada correctamente: %s", self.table_id)

    def get_last_published_at(self, symbol: str, provider: str) -> Optional[datetime]:
        """Return MAX(published_at) in UTC for a given symbol and provider."""
        self.ensure_table_exists()
        query = f"""
            SELECT MAX(published_at) AS last_published_at
            FROM `{self.table_id}`
            WHERE symbol = @symbol
              AND provider = @provider
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("symbol", "STRING", symbol.upper()),
                bigquery.ScalarQueryParameter("provider", "STRING", provider.lower()),
            ]
        )
        try:
            rows = list(
                self.client.query(
                    query,
                    job_config=job_config,
                    location=self.location,
                ).result()
            )
            if not rows or rows[0].last_published_at is None:
                return None
            ts = rows[0].last_published_at
            if ts.tzinfo is None:
                return ts.replace(tzinfo=timezone.utc)
            return ts.astimezone(timezone.utc)
        except Exception as exc:
            logger.warning(
                "No se pudo obtener last_published_at para %s/%s: %s",
                symbol,
                provider,
                exc,
            )
            return None

    def upsert_news(self, df: pd.DataFrame, execution_id: str) -> dict[str, int]:
        """
        Idempotently upsert normalized news rows into BigQuery using a temporary
        staging table and SQL MERGE on (news_id, symbol).

        Returns:
            {"inserted": int, "updated": int, "total_affected": int}
        """
        if df.empty:
            return {"inserted": 0, "updated": 0, "total_affected": 0}

        self.ensure_table_exists()
        safe_exec = "".join(ch if ch.isalnum() else "_" for ch in execution_id)[:40]
        staging_table_id = f"{self.project_id}.{self.dataset_name}._staging_news_{safe_exec}"

        load_df = df.copy()
        load_df["published_at"] = pd.to_datetime(load_df["published_at"], utc=True)
        load_df["ingested_at"] = pd.to_datetime(load_df["ingested_at"], utc=True)
        load_df["ingestion_date"] = pd.to_datetime(load_df["ingestion_date"]).dt.date

        schema = get_financial_news_schema()
        load_job_config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )

        try:
            load_job = self.client.load_table_from_dataframe(
                load_df,
                staging_table_id,
                job_config=load_job_config,
                location=self.location,
            )
            load_job.result()

            # Set short TTL in case cleanup is interrupted
            staging_table = self.client.get_table(staging_table_id)
            staging_table.expires = datetime.now(timezone.utc) + timedelta(hours=1)
            self.client.update_table(staging_table, ["expires"])

            # Count how many staging keys already exist to report accurate insert/update breakdown
            counts_query = f"""
                SELECT
                    COUNTIF(T.news_id IS NULL) AS to_insert,
                    COUNTIF(
                        T.news_id IS NOT NULL AND (
                            COALESCE(T.title, '') != COALESCE(S.title, '')
                            OR COALESCE(T.summary, '') != COALESCE(S.summary, '')
                            OR COALESCE(T.source, '') != COALESCE(S.source, '')
                            OR COALESCE(T.url, '') != COALESCE(S.url, '')
                            OR COALESCE(T.category, '') != COALESCE(S.category, '')
                            OR COALESCE(T.language, '') != COALESCE(S.language, '')
                            OR COALESCE(T.sentiment, -999999.0) != COALESCE(S.sentiment, -999999.0)
                            OR COALESCE(T.sentiment_label, '') != COALESCE(S.sentiment_label, '')
                        )
                    ) AS to_update
                FROM `{staging_table_id}` S
                LEFT JOIN `{self.table_id}` T
                    ON T.news_id = S.news_id AND T.symbol = S.symbol
            """
            count_row = list(self.client.query(counts_query, location=self.location).result())[0]
            inserted = int(count_row.to_insert or 0)
            updated = int(count_row.to_update or 0)

            merge_sql = f"""
                MERGE `{self.table_id}` T
                USING `{staging_table_id}` S
                ON T.news_id = S.news_id AND T.symbol = S.symbol
                WHEN MATCHED AND (
                    COALESCE(T.title, '') != COALESCE(S.title, '')
                    OR COALESCE(T.summary, '') != COALESCE(S.summary, '')
                    OR COALESCE(T.source, '') != COALESCE(S.source, '')
                    OR COALESCE(T.url, '') != COALESCE(S.url, '')
                    OR COALESCE(T.category, '') != COALESCE(S.category, '')
                    OR COALESCE(T.language, '') != COALESCE(S.language, '')
                    OR COALESCE(T.sentiment, -999999.0) != COALESCE(S.sentiment, -999999.0)
                    OR COALESCE(T.sentiment_label, '') != COALESCE(S.sentiment_label, '')
                ) THEN
                    UPDATE SET
                        source_article_id = S.source_article_id,
                        title = S.title,
                        summary = S.summary,
                        source = S.source,
                        url = S.url,
                        published_at = S.published_at,
                        category = S.category,
                        language = S.language,
                        sentiment = S.sentiment,
                        sentiment_label = S.sentiment_label,
                        ingestion_date = S.ingestion_date,
                        ingested_at = S.ingested_at
                WHEN NOT MATCHED THEN
                    INSERT (
                        news_id,
                        provider,
                        source_article_id,
                        symbol,
                        title,
                        summary,
                        source,
                        url,
                        published_at,
                        category,
                        language,
                        sentiment,
                        sentiment_label,
                        ingestion_date,
                        ingested_at
                    )
                    VALUES (
                        S.news_id,
                        S.provider,
                        S.source_article_id,
                        S.symbol,
                        S.title,
                        S.summary,
                        S.source,
                        S.url,
                        S.published_at,
                        S.category,
                        S.language,
                        S.sentiment,
                        S.sentiment_label,
                        S.ingestion_date,
                        S.ingested_at
                    )
            """
            merge_job = self.client.query(merge_sql, location=self.location)
            merge_job.result()
            total_affected = int(merge_job.num_dml_affected_rows or (inserted + updated))

            return {
                "inserted": inserted,
                "updated": updated,
                "total_affected": total_affected,
            }
        finally:
            try:
                self.client.delete_table(staging_table_id, not_found_ok=True)
            except Exception as exc:
                logger.warning("No se pudo eliminar tabla temporal %s: %s", staging_table_id, exc)
