from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import threading
import unittest
from unittest.mock import MagicMock

from src.extract.translator import (
    GoogleCloudTranslateNMTClient,
    TranslationError,
    TranslationResult,
)
from src.load.translation_bigquery import (
    BigQueryTranslationRepository,
    PendingArticle,
    QuotaSnapshot,
)
from src.translation_config import TranslationConfig
from src.translation_main import run_translation_job
from src.validation.translation_validator import (
    is_likely_spanish,
    validate_translation,
)


class InMemoryTranslationRepo:
    """Thread-safe fake BigQuery repository for testing quota, concurrency, and persistence."""

    def __init__(self, articles: list[PendingArticle]):
        self.lock = threading.Lock()
        self.articles = articles
        self.translations: dict[str, dict] = {}
        self.usage: dict[tuple[str, str], dict] = {}

    def ensure_tables_exist(self):
        return None

    def fetch_pending_articles(self, limit: int = 50, max_failed_attempts: int = 3):
        with self.lock:
            result = []
            for a in self.articles:
                existing = self.translations.get(a.news_id)
                if existing is None:
                    result.append(a)
                elif existing["translation_status"] == "pending":
                    result.append(a)
                elif (
                    existing["translation_status"] == "failed"
                    and existing.get("attempt_count", 0) < max_failed_attempts
                ):
                    result.append(
                        PendingArticle(
                            news_id=a.news_id,
                            title=a.title,
                            language=a.language,
                            symbols=a.symbols,
                            ingested_at=a.ingested_at,
                            attempt_count=existing.get("attempt_count", 0),
                        )
                    )
            return result[:limit]

    def get_usage_snapshot(self, billing_period: str, provider: str, chars_limit: int):
        with self.lock:
            key = (billing_period, provider)
            row = self.usage.get(
                key,
                {"chars_used": 0, "chars_reserved": 0, "chars_limit": chars_limit, "requests_count": 0},
            )
            return QuotaSnapshot(
                billing_period=billing_period,
                provider=provider,
                chars_used=row["chars_used"],
                chars_reserved=row["chars_reserved"],
                chars_limit=min(chars_limit, row["chars_limit"]),
                requests_count=row["requests_count"],
            )

    def reserve_chars(self, billing_period: str, provider: str, char_count: int, chars_limit: int):
        with self.lock:
            key = (billing_period, provider)
            row = self.usage.setdefault(
                key,
                {"chars_used": 0, "chars_reserved": 0, "chars_limit": chars_limit, "requests_count": 0},
            )
            effective_limit = min(chars_limit, row["chars_limit"])
            if row["chars_used"] + row["chars_reserved"] + char_count <= effective_limit:
                row["chars_reserved"] += char_count
                return True
            return False

    def finalize_reservation(
        self, billing_period: str, provider: str, reserved_chars: int, billable: bool, request_sent: bool
    ):
        with self.lock:
            key = (billing_period, provider)
            row = self.usage[key]
            row["chars_reserved"] = max(0, row["chars_reserved"] - reserved_chars)
            if billable:
                row["chars_used"] += reserved_chars
            if request_sent:
                row["requests_count"] += 1

    def upsert_translation(self, record: dict):
        with self.lock:
            existing = self.translations.get(record["news_id"])
            if existing and existing["translation_status"] == "translated":
                return
            self.translations[record["news_id"]] = dict(record)


class TestTranslationValidation(unittest.TestCase):
    def test_detects_spanish_titles(self):
        self.assertTrue(is_likely_spanish("Las acciones de NVDA suben un 5% tras resultados"))
        self.assertTrue(is_likely_spanish("Any title", declared_language="es"))
        self.assertFalse(is_likely_spanish("NVDA stock surges 5% after strong AI earnings"))

    def test_validate_translation_preserves_tickers_and_numbers(self):
        ok = validate_translation(
            "NVDA jumps 12.5% on $40B AI demand",
            "NVDA sube un 12,5% por demanda de IA de $40B",
            expected_tickers=["NVDA"],
        )
        self.assertTrue(ok.is_valid)

        missing_ticker = validate_translation(
            "NVDA jumps 12.5%",
            "Nvidia sube un 12,5%",
            expected_tickers=["NVDA"],
        )
        self.assertFalse(missing_ticker.is_valid)
        self.assertIn("NVDA", missing_ticker.reason)

        missing_num = validate_translation(
            "AAPL rises 8% in Q4",
            "AAPL sube en el trimestre",
            expected_tickers=["AAPL"],
        )
        self.assertFalse(missing_num.is_valid)
        self.assertIn("8%", missing_num.reason)

    def test_validate_rejects_empty_and_html(self):
        self.assertFalse(validate_translation("Hello", "").is_valid)
        self.assertFalse(validate_translation("Hello", "<html>Error</html>").is_valid)


class TestTranslationPipeline(unittest.TestCase):
    def _make_config(self, limit: int = 450_000, enabled: bool = True) -> TranslationConfig:
        return TranslationConfig(
            gcp_project_id="test-project",
            bigquery_dataset="investment_data",
            monthly_char_limit=limit,
            free_tier_char_limit=500_000,
            translation_enabled=enabled,
            retry_backoff_seconds=0.0,
        )

    def test_successful_translation_and_idempotency(self):
        now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
        article = PendingArticle(
            news_id="n1",
            title="NVDA stock rises 5% after earnings",
            language="en",
            symbols=["NVDA"],
            ingested_at=now,
            attempt_count=0,
        )
        repo = InMemoryTranslationRepo([article])
        tx = MagicMock()
        tx.translate_text.return_value = TranslationResult(
            translated_text="Las acciones de NVDA suben 5% tras ganancias",
            detected_source_language="en",
        )

        s1 = run_translation_job(self._make_config(), repository=repo, translator=tx, now_utc=now)
        self.assertEqual(s1["status"], "SUCCESS")
        self.assertEqual(s1["translated"], 1)
        self.assertEqual(s1["chars_sent_this_run"], len(article.title))
        self.assertEqual(tx.translate_text.call_count, 1)

        # Second run: already translated, must NOT call API again
        s2 = run_translation_job(self._make_config(), repository=repo, translator=tx, now_utc=now)
        self.assertEqual(s2["pending_fetched"], 0)
        self.assertEqual(s2["translated"], 0)
        self.assertEqual(tx.translate_text.call_count, 1)

    def test_skips_spanish_and_empty_titles_without_charging(self):
        now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
        articles = [
            PendingArticle("es1", "Las acciones de AAPL caen tras el informe", "es", ["AAPL"], now, 0),
            PendingArticle("empty1", "   ", "en", ["MSFT"], now, 0),
        ]
        repo = InMemoryTranslationRepo(articles)
        tx = MagicMock()

        summary = run_translation_job(self._make_config(), repository=repo, translator=tx, now_utc=now)
        self.assertEqual(summary["skipped"], 2)
        self.assertEqual(summary["translated"], 0)
        self.assertEqual(summary["chars_sent_this_run"], 0)
        tx.translate_text.assert_not_called()

    def test_deduplicates_news_id_within_run(self):
        now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
        dup_articles = [
            PendingArticle("dup1", "MSFT cloud grows 10%", "en", ["MSFT"], now, 0),
            PendingArticle("dup1", "MSFT cloud grows 10%", "en", ["NVDA"], now, 0),
        ]
        repo = InMemoryTranslationRepo(dup_articles)
        tx = MagicMock()
        tx.translate_text.return_value = TranslationResult("La nube de MSFT crece 10%", "en")

        summary = run_translation_job(self._make_config(), repository=repo, translator=tx, now_utc=now)
        self.assertEqual(summary["translated"], 1)
        self.assertEqual(tx.translate_text.call_count, 1)

    def test_provider_error_marks_failed_and_conservative_accounting(self):
        now = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
        articles = [
            PendingArticle("err1", "TSLA beats Q4 estimates", "en", ["TSLA"], now, 0),
            PendingArticle("err2", "AMZN expands delivery", "en", ["AMZN"], now, 0),
        ]
        repo = InMemoryTranslationRepo(articles)
        tx = MagicMock()
        tx.translate_text.side_effect = [
            TranslationError("HTTP 403 API disabled", may_be_billed=False),
            TranslationError("Timeout after send", may_be_billed=True),
        ]

        summary = run_translation_job(self._make_config(), repository=repo, translator=tx, now_utc=now)
        self.assertEqual(summary["failed"], 2)
        self.assertEqual(summary["status"], "FAILED")
        # Only ambiguous timeout is conservatively counted as billed
        self.assertEqual(summary["chars_used_total"], len("AMZN expands delivery"))
        self.assertEqual(repo.translations["err1"]["translation_status"], "failed")
        self.assertEqual(repo.translations["err2"]["translation_status"], "failed")

    def test_quota_limit_stops_and_resumes_next_month(self):
        articles = [
            PendingArticle("q1", "NVDA hits record high", "en", ["NVDA"], None, 0),   # 21 chars
            PendingArticle("q2", "AAPL launches new Mac", "en", ["AAPL"], None, 0),   # 21 chars
        ]
        repo = InMemoryTranslationRepo(articles)
        tx = MagicMock()
        tx.translate_text.side_effect = [
            TranslationResult("NVDA alcanza máximo histórico", "en"),
            TranslationResult("AAPL lanza nuevo Mac", "en"),
        ]

        cfg = self._make_config(limit=30)  # enough for 1 article, NOT 2
        dec = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
        s_dec = run_translation_job(cfg, repository=repo, translator=tx, now_utc=dec)
        self.assertEqual(s_dec["status"], "STOPPED_QUOTA_LIMIT")
        self.assertEqual(s_dec["translated"], 1)
        self.assertEqual(s_dec["chars_used_total"], 21)
        self.assertEqual(tx.translate_text.call_count, 1)

        # Next billing period (2027-01): quota resets, remaining article translates!
        jan = datetime(2027, 1, 2, 12, 0, tzinfo=timezone.utc)
        s_jan = run_translation_job(cfg, repository=repo, translator=tx, now_utc=jan)
        self.assertEqual(s_jan["status"], "SUCCESS")
        self.assertEqual(s_jan["translated"], 1)
        self.assertEqual(s_jan["billing_period"], "2027-01")
        self.assertEqual(s_jan["chars_used_total"], 21)
        self.assertEqual(tx.translate_text.call_count, 2)

    def test_concurrent_quota_reservation_never_overspends(self):
        repo = InMemoryTranslationRepo([])
        limit = 100
        per_call = 40

        def worker(_):
            return repo.reserve_chars("2026-12", "google_cloud_translate_nmt", per_call, limit)

        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(worker, range(6)))

        # With limit=100 and per_call=40, AT MOST 2 reservations can succeed (80 <= 100)
        self.assertEqual(sum(1 for ok in results if ok), 2)
        snap = repo.get_usage_snapshot("2026-12", "google_cloud_translate_nmt", limit)
        self.assertEqual(snap.chars_reserved, 80)

    def test_disabled_mode_never_calls_provider(self):
        articles = [PendingArticle("d1", "GOOGL announces AI chip", "en", ["GOOGL"], None, 0)]
        repo = InMemoryTranslationRepo(articles)
        tx = MagicMock()

        summary = run_translation_job(
            self._make_config(enabled=False),
            repository=repo,
            translator=tx,
        )
        self.assertEqual(summary["status"], "DRY_RUN_DISABLED")
        self.assertEqual(summary["chars_estimated_pending"], len("GOOGL announces AI chip"))
        tx.translate_text.assert_not_called()

    def test_config_rejects_limit_above_free_tier_or_llm(self):
        with self.assertRaises(ValueError):
            TranslationConfig(gcp_project_id="p", monthly_char_limit=600_000).validate()
        with self.assertRaises(ValueError):
            TranslationConfig(gcp_project_id="p", translation_provider="gemini").validate()

    def test_bigquery_upsert_uses_merge_sql(self):
        mock_bq = MagicMock()
        mock_job = MagicMock()
        mock_job.result.return_value = []
        mock_bq.query.return_value = mock_job
        repo = BigQueryTranslationRepository("proj", "investment_data", client=mock_bq)
        repo.upsert_translation(
            {
                "news_id": "abc",
                "title_es": "Hola",
                "translation_status": "translated",
                "translation_provider": "google_cloud_translate_nmt",
                "source_language": "en",
                "char_count": 5,
                "billing_period": "2026-12",
                "attempt_count": 1,
                "translated_at": datetime.now(timezone.utc),
                "error_message": None,
            }
        )
        called_sql = mock_bq.query.call_args[0][0]
        self.assertIn("MERGE `proj.investment_data.financial_news_translations`", called_sql)
        self.assertIn("T.translation_status != 'translated'", called_sql)


class TestGoogleCloudTranslateClient(unittest.TestCase):
    def test_client_calls_v3_nmt_endpoint(self):
        session = MagicMock()
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = {
            "translations": [
                {"translatedText": "NVDA sube 5%", "detectedLanguageCode": "en"}
            ]
        }
        session.post.return_value = resp

        client = GoogleCloudTranslateNMTClient(
            project_id="my-proj",
            session=session,
            token_provider=lambda: "fake-token",
        )
        res = client.translate_text("NVDA rises 5%", target_language="es")
        self.assertEqual(res.translated_text, "NVDA sube 5%")
        self.assertEqual(res.detected_source_language, "en")
        called_url = session.post.call_args[0][0]
        self.assertIn("/v3/projects/my-proj/locations/global:translateText", called_url)


if __name__ == "__main__":
    unittest.main()
