import argparse
from datetime import datetime, timezone
import json
import time
from typing import Any, Optional
import uuid

from src.extract.translator import (
    GoogleCloudTranslateNMTClient,
    TranslationError,
)
from src.load.translation_bigquery import BigQueryTranslationRepository
from src.translation_config import TranslationConfig
from src.utils.logger import logger
from src.validation.translation_validator import (
    is_likely_spanish,
    validate_translation,
)


def _emit_log(event: str, payload: dict[str, Any]) -> None:
    logger.info(json.dumps({"event": event, **payload}, default=str, ensure_ascii=False))


def get_billing_period_utc(now_utc: Optional[datetime] = None) -> str:
    dt = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return dt.strftime("%Y-%m")


def run_translation_job(
    config: TranslationConfig,
    repository: Optional[Any] = None,
    translator: Optional[Any] = None,
    now_utc: Optional[datetime] = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """
    Independent orchestrator that translates unique pending financial_news titles
    to Spanish while enforcing a persistent monthly character quota.
    """
    started = time.monotonic()
    execution_id = uuid.uuid4().hex[:16]
    current_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    billing_period = get_billing_period_utc(current_utc)

    repo = repository or BigQueryTranslationRepository(
        project_id=config.gcp_project_id,
        dataset_id=config.bigquery_dataset,
        news_table=config.news_table,
        translations_table=config.translations_table,
        usage_table=config.usage_table,
        location=config.bq_location,
    )
    repo.ensure_tables_exist()

    usage_before = repo.get_usage_snapshot(
        billing_period=billing_period,
        provider=config.translation_provider,
        chars_limit=config.monthly_char_limit,
    )

    effective_enabled = config.translation_enabled and not dry_run
    tx_client = translator
    if effective_enabled and tx_client is None:
        tx_client = GoogleCloudTranslateNMTClient(
            project_id=config.gcp_project_id,
            location=config.translation_location,
            timeout=config.request_timeout,
            max_retries=config.max_retries,
            backoff_seconds=config.retry_backoff_seconds,
        )

    pending_articles = repo.fetch_pending_articles(
        limit=config.max_articles_per_run,
        max_failed_attempts=config.max_failed_attempts,
    )

    _emit_log(
        "translation_job_started",
        {
            "execution_id": execution_id,
            "provider": config.translation_provider,
            "billing_period": billing_period,
            "translation_enabled": effective_enabled,
            "dry_run": dry_run,
            "pending_count": len(pending_articles),
            "chars_used_before": usage_before.chars_used,
            "chars_reserved_before": usage_before.chars_reserved,
            "chars_limit": config.monthly_char_limit,
            "chars_remaining_before": usage_before.chars_remaining,
        },
    )

    translated_count = 0
    skipped_count = 0
    failed_count = 0
    stopped_by_quota = False
    chars_sent_this_run = 0
    chars_estimated_pending = 0
    errors: list[dict[str, str]] = []

    seen_news_ids: set[str] = set()

    for article in pending_articles:
        # In-run safeguard against duplicate news_id entries
        if article.news_id in seen_news_ids:
            continue
        seen_news_ids.add(article.news_id)

        title = (article.title or "").strip()
        if not title:
            skipped_count += 1
            if not dry_run:
                repo.upsert_translation(
                    {
                        "news_id": article.news_id,
                        "title_es": None,
                        "translation_status": "skipped",
                        "translation_provider": config.translation_provider,
                        "source_language": article.language,
                        "char_count": 0,
                        "billing_period": billing_period,
                        "attempt_count": article.attempt_count,
                        "translated_at": None,
                        "error_message": "Empty title",
                        "ingested_at": article.ingested_at or current_utc,
                        "updated_at": current_utc,
                    }
                )
            continue

        if is_likely_spanish(title, article.language):
            skipped_count += 1
            if not dry_run:
                repo.upsert_translation(
                    {
                        "news_id": article.news_id,
                        "title_es": title,
                        "translation_status": "skipped",
                        "translation_provider": config.translation_provider,
                        "source_language": "es",
                        "char_count": 0,
                        "billing_period": billing_period,
                        "attempt_count": article.attempt_count,
                        "translated_at": None,
                        "error_message": "Already in Spanish",
                        "ingested_at": article.ingested_at or current_utc,
                        "updated_at": current_utc,
                    }
                )
            continue

        char_count = len(title)
        chars_estimated_pending += char_count

        if not effective_enabled:
            # Safe mode: never call external API when TRANSLATION_ENABLED=false or --dry-run
            continue

        # Atomic persistent quota check & reservation before calling the API
        reserved = repo.reserve_chars(
            billing_period=billing_period,
            provider=config.translation_provider,
            char_count=char_count,
            chars_limit=config.monthly_char_limit,
        )
        if not reserved:
            stopped_by_quota = True
            logger.warning(
                "Límite mensual operativo (%s chars) alcanzado en %s. Deteniendo traducciones.",
                config.monthly_char_limit,
                billing_period,
            )
            break

        try:
            result = tx_client.translate_text(
                text=title,
                target_language=config.target_language,
                source_language=article.language,
            )
            # API call succeeded -> commit reserved chars to chars_used
            repo.finalize_reservation(
                billing_period=billing_period,
                provider=config.translation_provider,
                reserved_chars=char_count,
                billable=True,
                request_sent=True,
            )
            chars_sent_this_run += char_count

            outcome = validate_translation(
                original_title=title,
                translated_title=result.translated_text,
                expected_tickers=article.symbols,
            )
            if not outcome.is_valid:
                failed_count += 1
                errors.append({"news_id": article.news_id, "error": outcome.reason or "Validation failed"})
                repo.upsert_translation(
                    {
                        "news_id": article.news_id,
                        "title_es": None,
                        "translation_status": "failed",
                        "translation_provider": result.provider,
                        "source_language": result.detected_source_language or article.language,
                        "char_count": char_count,
                        "billing_period": billing_period,
                        "attempt_count": article.attempt_count + 1,
                        "translated_at": None,
                        "error_message": f"Validation failed: {outcome.reason}",
                        "ingested_at": article.ingested_at or current_utc,
                        "updated_at": current_utc,
                    }
                )
                continue

            translated_count += 1
            repo.upsert_translation(
                {
                    "news_id": article.news_id,
                    "title_es": result.translated_text.strip(),
                    "translation_status": "translated",
                    "translation_provider": result.provider,
                    "source_language": result.detected_source_language or article.language,
                    "char_count": char_count,
                    "billing_period": billing_period,
                    "attempt_count": article.attempt_count + 1,
                    "translated_at": current_utc,
                    "error_message": None,
                    "ingested_at": article.ingested_at or current_utc,
                    "updated_at": current_utc,
                }
            )

        except TranslationError as exc:
            repo.finalize_reservation(
                billing_period=billing_period,
                provider=config.translation_provider,
                reserved_chars=char_count,
                billable=exc.may_be_billed,
                request_sent=True,
            )
            if exc.may_be_billed:
                chars_sent_this_run += char_count
            failed_count += 1
            errors.append({"news_id": article.news_id, "error": str(exc)})
            repo.upsert_translation(
                {
                    "news_id": article.news_id,
                    "title_es": None,
                    "translation_status": "failed",
                    "translation_provider": config.translation_provider,
                    "source_language": article.language,
                    "char_count": char_count if exc.may_be_billed else 0,
                    "billing_period": billing_period,
                    "attempt_count": article.attempt_count + 1,
                    "translated_at": None,
                    "error_message": str(exc)[:500],
                    "ingested_at": article.ingested_at or current_utc,
                    "updated_at": current_utc,
                }
            )
        except Exception as exc:
            # Unknown unexpected error: conservatively account chars
            repo.finalize_reservation(
                billing_period=billing_period,
                provider=config.translation_provider,
                reserved_chars=char_count,
                billable=True,
                request_sent=True,
            )
            chars_sent_this_run += char_count
            failed_count += 1
            errors.append({"news_id": article.news_id, "error": str(exc)})
            repo.upsert_translation(
                {
                    "news_id": article.news_id,
                    "title_es": None,
                    "translation_status": "failed",
                    "translation_provider": config.translation_provider,
                    "source_language": article.language,
                    "char_count": char_count,
                    "billing_period": billing_period,
                    "attempt_count": article.attempt_count + 1,
                    "translated_at": None,
                    "error_message": str(exc)[:500],
                    "ingested_at": article.ingested_at or current_utc,
                    "updated_at": current_utc,
                }
            )

    usage_after = repo.get_usage_snapshot(
        billing_period=billing_period,
        provider=config.translation_provider,
        chars_limit=config.monthly_char_limit,
    )

    if not effective_enabled:
        status = "DRY_RUN_DISABLED"
    elif stopped_by_quota:
        status = "STOPPED_QUOTA_LIMIT"
    elif failed_count > 0 and translated_count == 0 and skipped_count == 0:
        status = "FAILED"
    elif failed_count > 0:
        status = "PARTIAL_SUCCESS"
    else:
        status = "SUCCESS"

    summary = {
        "execution_id": execution_id,
        "provider": config.translation_provider,
        "billing_period": billing_period,
        "translation_enabled": effective_enabled,
        "dry_run": dry_run,
        "pending_fetched": len(pending_articles),
        "translated": translated_count,
        "skipped": skipped_count,
        "failed": failed_count,
        "stopped_by_quota": stopped_by_quota,
        "chars_sent_this_run": chars_sent_this_run,
        "chars_estimated_pending": chars_estimated_pending,
        "chars_used_total": usage_after.chars_used,
        "chars_reserved_total": usage_after.chars_reserved,
        "chars_limit": config.monthly_char_limit,
        "chars_remaining": usage_after.chars_remaining,
        "duration_seconds": round(time.monotonic() - started, 3),
        "errors": errors,
        "status": status,
    }
    _emit_log("translation_job_completed", summary)
    return summary


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Translate unique financial_news titles to Spanish with strict monthly quota."
    )
    parser.add_argument("--dry-run", action="store_true", help="Inspect pending items without calling API.")
    args = parser.parse_args(argv)

    config = TranslationConfig.from_env()
    summary = run_translation_job(config=config, dry_run=args.dry_run)
    return 0 if summary["status"] != "FAILED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
