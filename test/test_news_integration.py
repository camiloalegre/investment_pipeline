"""
Integration test for the financial news ingestion pipeline against live
Yahoo Finance RSS and BigQuery.

Run explicitly:
    python -m test.test_news_integration
"""
from datetime import datetime, timezone

from google.cloud import bigquery

from src.load.news_bigquery import BigQueryNewsRepository
from src.news_config import NewsConfig
from src.news_main import run_news_ingestion


def main() -> None:
    config = NewsConfig.from_env(load_target_override="bigquery")
    # Limit to 2 symbols during integration check to be fast and polite
    test_config = NewsConfig(
        news_provider=config.news_provider,
        news_symbols=["NVDA", "AAPL"],
        news_lookback_days=7,
        news_overlap_minutes=120,
        news_max_results=10,
        news_batch_size=config.news_batch_size,
        gcp_project_id=config.gcp_project_id,
        bigquery_dataset=config.bigquery_dataset,
        bigquery_news_table=config.bigquery_news_table,
        bq_location=config.bq_location,
        load_target="bigquery",
    )

    repo = BigQueryNewsRepository(
        project_id=test_config.gcp_project_id,
        dataset_id=test_config.bigquery_dataset,
        table_name=test_config.bigquery_news_table,
        location=test_config.bq_location,
    )
    repo.ensure_table_exists()

    # Run 1: Live ingest
    run1 = run_news_ingestion(
        config=test_config,
        repository=repo,
        now_utc=datetime.now(timezone.utc),
    )
    print("RUN 1:", run1)
    assert run1["status"] == "SUCCESS", f"Run 1 failed: {run1}"
    assert run1["fetched"] > 0, "Expected live articles fetched"

    # Run 2: Immediate idempotent rerun
    run2 = run_news_ingestion(
        config=test_config,
        repository=repo,
        now_utc=datetime.now(timezone.utc),
    )
    print("RUN 2 (idempotency check):", run2)
    assert run2["status"] == "SUCCESS", f"Run 2 failed: {run2}"
    assert run2["inserted"] == 0, f"Expected 0 new rows on rerun, got {run2['inserted']}"

    # Verify zero duplicate (news_id, symbol) pairs in BigQuery
    client = bigquery.Client(project=test_config.gcp_project_id, location=repo.location)
    dup_query = f"""
        SELECT COUNT(*) AS dup_groups
        FROM (
            SELECT news_id, symbol, COUNT(*) AS cnt
            FROM `{test_config.full_table_id}`
            GROUP BY news_id, symbol
            HAVING cnt > 1
        )
    """
    dup_groups = list(client.query(dup_query, location=repo.location).result())[0].dup_groups
    print("Duplicate (news_id, symbol) groups in BigQuery:", dup_groups)
    assert dup_groups == 0, f"Found {dup_groups} duplicate groups!"

    count_query = f"SELECT COUNT(*) AS total FROM `{test_config.full_table_id}`"
    total_rows = list(client.query(count_query, location=repo.location).result())[0].total
    print(f"Integration test PASSED. Total rows in {test_config.full_table_id}: {total_rows}")


if __name__ == "__main__":
    main()
