"""
Opt-in integration test for Google Cloud Translation NMT title translation.

Refuses to run unless ALLOW_LIVE_TRANSLATION_TEST=true is explicitly set,
ensuring no unintended API calls or charges occur.

Usage (after enabling translate.googleapis.com):
    $env:ALLOW_LIVE_TRANSLATION_TEST = "true"
    $env:TRANSLATION_ENABLED = "true"
    .\venv\Scripts\python.exe -m test.test_translation_integration
"""
import os

from src.translation_config import TranslationConfig
from src.translation_main import run_translation_job


def main() -> None:
    if os.getenv("ALLOW_LIVE_TRANSLATION_TEST", "").lower() != "true":
        raise SystemExit(
            "ABORTED: Set ALLOW_LIVE_TRANSLATION_TEST=true to run live translation tests."
        )

    config = TranslationConfig.from_env(enabled_override=True)
    # Cap test run to at most 2 titles to keep quota usage minimal
    capped = TranslationConfig(
        gcp_project_id=config.gcp_project_id,
        bigquery_dataset=config.bigquery_dataset,
        news_table=config.news_table,
        translations_table=config.translations_table,
        usage_table=config.usage_table,
        bq_location=config.bq_location,
        translation_provider=config.translation_provider,
        translation_location=config.translation_location,
        target_language=config.target_language,
        monthly_char_limit=config.monthly_char_limit,
        free_tier_char_limit=config.free_tier_char_limit,
        batch_size=2,
        max_articles_per_run=2,
        translation_enabled=True,
    )
    summary = run_translation_job(config=capped)
    print("LIVE TRANSLATION SUMMARY:", summary)


if __name__ == "__main__":
    main()
