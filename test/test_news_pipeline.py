from datetime import datetime, timezone
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd
import requests

from src.exceptions import RateLimitException
from src.extract.news_client import NewsAPIError, YahooFinanceRSSClient
from src.load.news_bigquery import BigQueryNewsRepository, get_financial_news_schema
from src.news_config import NewsConfig
from src.news_main import run_news_ingestion
from src.transform.news import (
    NEWS_COLUMNS,
    clean_text,
    compute_news_id,
    deduplicate_records,
    extract_source_from_url,
    filter_by_date_window,
    normalize_articles,
    normalize_timestamp_utc,
    normalize_url,
    records_to_dataframe,
    resolve_tickers,
)
from src.validation.news_validator import NewsValidator


SAMPLE_RSS = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Yahoo! Finance: NVDA News</title>
    <language>en-US</language>
    <item>
      <guid isPermaLink="false">guid-111</guid>
      <title>NVDA and MSFT lead AI rally in Q4</title>
      <link>https://www.reuters.com/tech/nvda-msft-ai/?utm_source=rss&amp;.tsrc=rss#top</link>
      <description>&lt;p&gt;Strong demand for GPUs &amp;amp; cloud.&lt;/p&gt;</description>
      <pubDate>Wed, 30 Dec 2026 04:00:00 +0000</pubDate>
      <category>Technology</category>
    </item>
    <item>
      <guid isPermaLink="false">guid-222</guid>
      <title>Broken date item should be dropped</title>
      <link>https://example.com/bad-date</link>
      <description>Invalid pubDate test</description>
      <pubDate>not-a-real-date</pubDate>
    </item>
    <item>
      <title>Fallback ID item without guid</title>
      <link>https://finance.yahoo.com/news/fallback-story.html?.tsrc=rss</link>
      <description>No guid provided</description>
      <pubDate>Tue, 29 Dec 2026 23:30:00 -0500</pubDate>
    </item>
  </channel>
</rss>
"""


class TestNewsParsingAndNormalization(unittest.TestCase):
    def test_parse_rss_xml_extracts_fields(self):
        items = YahooFinanceRSSClient.parse_rss_xml(SAMPLE_RSS, "NVDA")
        self.assertEqual(len(items), 3)
        self.assertEqual(items[0]["source_article_id"], "guid-111")
        self.assertEqual(items[0]["queried_symbol"], "NVDA")
        self.assertEqual(items[0]["provider"], "yahoo_finance_rss")
        self.assertEqual(items[0]["category"], "Technology")
        self.assertIsNone(items[2]["source_article_id"])

    def test_parse_invalid_xml_raises(self):
        with self.assertRaises(NewsAPIError):
            YahooFinanceRSSClient.parse_rss_xml("<rss><broken>", "NVDA")

    def test_clean_text_strips_html_and_entities(self):
        self.assertEqual(clean_text("<p>Hello &amp; <b>World</b></p>"), "Hello & World")
        self.assertIsNone(clean_text("   "))
        self.assertIsNone(clean_text(None))

    def test_normalize_url_removes_tracking_and_fragment(self):
        url = "https://www.reuters.com/tech/article/?utm_source=rss&.tsrc=rss&id=42#section"
        self.assertEqual(
            normalize_url(url),
            "https://www.reuters.com/tech/article/?id=42",
        )
        self.assertIsNone(normalize_url("ftp://invalid.com/a"))
        self.assertIsNone(normalize_url(""))

    def test_extract_source_from_url(self):
        self.assertEqual(
            extract_source_from_url("https://www.fool.com/investing/story", None),
            "fool.com",
        )
        self.assertEqual(
            extract_source_from_url("https://www.fool.com/a", "The Motley Fool"),
            "The Motley Fool",
        )

    def test_timestamp_normalization_utc(self):
        dt1 = normalize_timestamp_utc("Tue, 29 Dec 2026 23:30:00 -0500")
        self.assertEqual(dt1, datetime(2026, 12, 30, 4, 30, 0, tzinfo=timezone.utc))

        dt2 = normalize_timestamp_utc("2026-12-30T05:00:00Z")
        self.assertEqual(dt2, datetime(2026, 12, 30, 5, 0, 0, tzinfo=timezone.utc))

        self.assertIsNone(normalize_timestamp_utc("not-a-date"))
        self.assertIsNone(normalize_timestamp_utc(None))

    def test_deterministic_news_id(self):
        t = datetime(2026, 12, 30, 4, 0, 0, tzinfo=timezone.utc)
        id1 = compute_news_id("yahoo_finance_rss", "guid-123", "https://a.com", "Title", t)
        id2 = compute_news_id("yahoo_finance_rss", "GUID-123", "https://b.com", "Other", t)
        self.assertEqual(id1, id2)

        fb1 = compute_news_id("yahoo_finance_rss", None, "https://a.com/x", "My Title", t)
        fb2 = compute_news_id("yahoo_finance_rss", None, "https://a.com/x", "my title", t)
        fb3 = compute_news_id("yahoo_finance_rss", None, "https://a.com/y", "My Title", t)
        self.assertEqual(fb1, fb2)
        self.assertNotEqual(fb1, fb3)

    def test_multi_ticker_resolution(self):
        tickers = resolve_tickers(
            "NVDA",
            "NVDA and MSFT partner as AAPL watches closely",
            None,
            known_symbols=["AAPL", "MSFT", "NVDA", "META"],
        )
        self.assertEqual(tickers, ["NVDA", "AAPL", "MSFT"])

    def test_normalize_articles_handles_multi_ticker_and_invalid_dates(self):
        raw_items = YahooFinanceRSSClient.parse_rss_xml(SAMPLE_RSS, "NVDA")
        records, dropped = normalize_articles(
            raw_items,
            known_symbols=["NVDA", "MSFT", "AAPL"],
            ingested_at=datetime(2026, 12, 30, 6, 0, 0, tzinfo=timezone.utc),
        )
        # Item 1 -> 2 rows (NVDA, MSFT), Item 2 -> dropped (invalid date), Item 3 -> 1 row (NVDA)
        self.assertEqual(dropped, 1)
        self.assertEqual(len(records), 3)
        pairs = {(r["symbol"], r["source_article_id"]) for r in records}
        self.assertIn(("NVDA", "guid-111"), pairs)
        self.assertIn(("MSFT", "guid-111"), pairs)
        self.assertIn(("NVDA", None), pairs)
        self.assertEqual(records[0]["summary"], "Strong demand for GPUs & cloud.")
        self.assertEqual(records[0]["url"], "https://www.reuters.com/tech/nvda-msft-ai/")


class TestDeduplicationAndValidation(unittest.TestCase):
    def test_deduplicate_keeps_richest_summary(self):
        now = datetime(2026, 12, 30, 5, 0, 0, tzinfo=timezone.utc)
        rows = [
            {
                "news_id": "abc",
                "provider": "yahoo_finance_rss",
                "source_article_id": "g1",
                "symbol": "NVDA",
                "title": "Test",
                "summary": "Short",
                "source": "reuters.com",
                "url": "https://reuters.com/1",
                "published_at": now,
                "category": None,
                "language": "en",
                "sentiment": None,
                "sentiment_label": None,
                "ingestion_date": now.date(),
                "ingested_at": now,
            },
            {
                "news_id": "abc",
                "provider": "yahoo_finance_rss",
                "source_article_id": "g1",
                "symbol": "NVDA",
                "title": "Test",
                "summary": "Much longer and richer summary text",
                "source": "reuters.com",
                "url": "https://reuters.com/1",
                "published_at": now,
                "category": None,
                "language": "en",
                "sentiment": None,
                "sentiment_label": None,
                "ingestion_date": now.date(),
                "ingested_at": now,
            },
        ]
        df = records_to_dataframe(rows)
        deduped, removed = deduplicate_records(df)
        self.assertEqual(removed, 1)
        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped.iloc[0]["summary"], "Much longer and richer summary text")

    def test_filter_by_date_window(self):
        t1 = datetime(2026, 12, 20, 0, 0, 0, tzinfo=timezone.utc)
        t2 = datetime(2026, 12, 28, 12, 0, 0, tzinfo=timezone.utc)
        t3 = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
        df = records_to_dataframe(
            [
                {"news_id": str(i), "provider": "p", "symbol": "NVDA", "title": "T", "url": "https://a.com", "published_at": t, "ingestion_date": t.date(), "ingested_at": t}
                for i, t in enumerate([t1, t2, t3])
            ]
        )
        filtered, dropped = filter_by_date_window(
            df,
            start_utc=datetime(2026, 12, 25, 0, 0, 0, tzinfo=timezone.utc),
            end_utc=datetime(2026, 12, 29, 23, 59, 59, tzinfo=timezone.utc),
        )
        self.assertEqual(dropped, 2)
        self.assertEqual(len(filtered), 1)
        self.assertEqual(filtered.iloc[0]["news_id"], "1")

    def test_validator_splits_valid_and_invalid(self):
        now = datetime(2026, 12, 30, 5, 0, 0, tzinfo=timezone.utc)
        df = records_to_dataframe(
            [
                {
                    "news_id": "ok",
                    "provider": "yahoo_finance_rss",
                    "symbol": "AAPL",
                    "title": "Valid",
                    "url": "https://example.com/ok",
                    "published_at": now,
                    "ingestion_date": now.date(),
                    "ingested_at": now,
                },
                {
                    "news_id": "bad-url",
                    "provider": "yahoo_finance_rss",
                    "symbol": "AAPL",
                    "title": "Bad URL",
                    "url": "not-a-url",
                    "published_at": now,
                    "ingestion_date": now.date(),
                    "ingested_at": now,
                },
                {
                    "news_id": "",
                    "provider": "yahoo_finance_rss",
                    "symbol": "AAPL",
                    "title": "Missing ID",
                    "url": "https://example.com/x",
                    "published_at": now,
                    "ingestion_date": now.date(),
                    "ingested_at": now,
                },
            ]
        )
        validator = NewsValidator()
        valid_df, invalid_df = validator.validate_and_split(df)
        self.assertEqual(len(valid_df), 1)
        self.assertEqual(len(invalid_df), 2)


class TestClientErrorHandling(unittest.TestCase):
    @patch("src.extract.news_client.time.sleep", return_value=None)
    def test_rate_limit_retries_then_raises(self, mock_sleep):
        session = MagicMock()
        resp = MagicMock()
        resp.status_code = 429
        session.get.return_value = resp

        client = YahooFinanceRSSClient(max_retries=2, backoff_seconds=0.1, session=session)
        with self.assertRaises(RateLimitException):
            client.fetch_symbol_news("NVDA")
        self.assertEqual(session.get.call_count, 2)
        mock_sleep.assert_called_once()

    def test_http_404_raises_non_retryable(self):
        session = MagicMock()
        resp = MagicMock()
        resp.status_code = 404
        resp.raise_for_status.side_effect = requests.HTTPError("404 Not Found")
        session.get.return_value = resp

        client = YahooFinanceRSSClient(max_retries=3, session=session)
        with self.assertRaises(NewsAPIError):
            client.fetch_symbol_news("INVALID")
        self.assertEqual(session.get.call_count, 1)


class TestOrchestratorAndBigQueryRepo(unittest.TestCase):
    def test_orchestrator_rerun_idempotency_and_metrics(self):
        config = NewsConfig(
            news_provider="yahoo_finance_rss",
            news_symbols=["NVDA", "MSFT"],
            news_lookback_days=7,
            news_overlap_minutes=120,
            news_rate_limit_delay=0.0,
            gcp_project_id="test-proj",
            bigquery_dataset="investment_data",
            bigquery_news_table="financial_news",
            load_target="bigquery",
        )
        fake_items = YahooFinanceRSSClient.parse_rss_xml(SAMPLE_RSS, "NVDA")
        mock_client = MagicMock()
        mock_client.fetch_symbol_news.side_effect = [fake_items, []]

        mock_repo = MagicMock()
        mock_repo.get_last_published_at.return_value = None
        mock_repo.upsert_news.return_value = {"inserted": 3, "updated": 0, "total_affected": 3}

        summary = run_news_ingestion(
            config=config,
            client=mock_client,
            repository=mock_repo,
            now_utc=datetime(2026, 12, 30, 6, 0, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(summary["status"], "SUCCESS")
        self.assertEqual(summary["fetched"], 3)
        self.assertEqual(summary["rejected"], 1)  # broken date item
        self.assertEqual(summary["valid"], 3)     # guid-111 x2 (NVDA, MSFT) + fallback x1
        self.assertEqual(summary["inserted"], 3)
        self.assertEqual(summary["updated"], 0)
        self.assertEqual(mock_repo.upsert_news.call_count, 1)

        # Rerun simulation: repository reports 0 new inserts, 0 updates
        mock_client.fetch_symbol_news.side_effect = [fake_items, []]
        mock_repo.upsert_news.return_value = {"inserted": 0, "updated": 0, "total_affected": 0}
        summary2 = run_news_ingestion(
            config=config,
            client=mock_client,
            repository=mock_repo,
            now_utc=datetime(2026, 12, 30, 6, 5, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(summary2["status"], "SUCCESS")
        self.assertEqual(summary2["inserted"], 0)
        self.assertEqual(summary2["updated"], 0)

    def test_bigquery_repository_handles_error_and_cleans_staging(self):
        mock_bq = MagicMock()
        mock_bq.get_dataset.return_value = MagicMock()
        schema_fields = [MagicMock(field_type=f.field_type) for f in get_financial_news_schema()]
        for mock_f, real_f in zip(schema_fields, get_financial_news_schema()):
            mock_f.name = real_f.name
        mock_table = MagicMock(schema=schema_fields)
        mock_bq.get_table.return_value = mock_table
        mock_bq.load_table_from_dataframe.side_effect = RuntimeError("BQ load failure")

        repo = BigQueryNewsRepository(
            project_id="test-proj",
            dataset_id="investment_data",
            table_name="financial_news",
            client=mock_bq,
        )
        now = datetime(2026, 12, 30, 5, 0, 0, tzinfo=timezone.utc)
        df = records_to_dataframe(
            [
                {
                    "news_id": "abc",
                    "provider": "yahoo_finance_rss",
                    "symbol": "NVDA",
                    "title": "Test",
                    "url": "https://example.com/1",
                    "published_at": now,
                    "ingestion_date": now.date(),
                    "ingested_at": now,
                }
            ]
        )
        with self.assertRaises(RuntimeError):
            repo.upsert_news(df, "exec123")
        mock_bq.delete_table.assert_called_once()


if __name__ == "__main__":
    unittest.main()
