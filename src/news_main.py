import argparse
from datetime import datetime, timedelta, timezone
import json
import os
import time
from typing import Any, Optional
import uuid

import pandas as pd

from src.extract.news_client import create_news_client
from src.load.news_bigquery import BigQueryNewsRepository
from src.news_config import NewsConfig, parse_iso_utc
from src.transform.news import (
    NEWS_COLUMNS,
    deduplicate_records,
    filter_by_date_window,
    normalize_articles,
    records_to_dataframe,
)
from src.utils.logger import logger
from src.validation.news_validator import NewsValidator


def _save_news_csv(df: pd.DataFrame) -> str:
    output_dir = os.path.join("data", "processed")
    os.makedirs(output_dir, exist_ok=True)
    filepath = os.path.join(output_dir, "financial_news.csv")
    df.to_csv(filepath, index=False)
    return filepath


def _emit_structured_log(event: str, payload: dict[str, Any]) -> None:
    record = {"event": event, **payload}
    logger.info(json.dumps(record, default=str, ensure_ascii=False))


def run_news_ingestion(
    config: NewsConfig,
    client: Optional[Any] = None,
    repository: Optional[Any] = None,
    dry_run: bool = False,
    now_utc: Optional[datetime] = None,
) -> dict[str, Any]:
    """Orchestrate end-to-end financial news ingestion with structured logging."""
    started_at = time.monotonic()
    execution_id = uuid.uuid4().hex[:16]
    current_utc = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)

    base_start = (
        parse_iso_utc(config.news_start_date)
        or (current_utc - timedelta(days=config.news_lookback_days))
    )
    end_utc = parse_iso_utc(config.news_end_date) or current_utc

    news_client = client or create_news_client(
        provider=config.news_provider,
        timeout=config.news_request_timeout,
        max_retries=config.news_max_retries,
        backoff_seconds=config.news_retry_backoff_seconds,
    )

    use_bq = (not dry_run) and config.load_target in {"bigquery", "all"}
    bq_repo = repository
    if use_bq and bq_repo is None:
        bq_repo = BigQueryNewsRepository(
            project_id=config.gcp_project_id,
            dataset_id=config.bigquery_dataset,
            table_name=config.bigquery_news_table,
            location=config.bq_location,
        )

    if bq_repo is not None and not dry_run:
        bq_repo.ensure_table_exists()

    validator = NewsValidator()
    all_raw_items: list[dict[str, Any]] = []
    symbol_cutoffs: dict[str, datetime] = {}
    errors: list[dict[str, str]] = []

    fetched_count = 0
    filtered_out_count = 0

    _emit_structured_log(
        "news_ingestion_started",
        {
            "execution_id": execution_id,
            "provider": config.news_provider,
            "symbols": config.news_symbols,
            "window_start": base_start.isoformat(),
            "window_end": end_utc.isoformat(),
            "overlap_minutes": config.news_overlap_minutes,
            "load_target": "dry_run" if dry_run else config.load_target,
        },
    )

    for idx, symbol in enumerate(config.news_symbols):
        try:
            cutoff = base_start
            if bq_repo is not None:
                last_pub = bq_repo.get_last_published_at(symbol, config.news_provider)
                if last_pub is not None:
                    incremental_cutoff = last_pub - timedelta(
                        minutes=config.news_overlap_minutes
                    )
                    # Only advance cutoff when not running an explicit historical backfill
                    if not config.news_start_date and incremental_cutoff > cutoff:
                        cutoff = incremental_cutoff
            symbol_cutoffs[symbol] = cutoff

            raw_items = news_client.fetch_symbol_news(
                symbol=symbol,
                max_results=config.news_max_results,
            )
            fetched_count += len(raw_items)
            all_raw_items.extend(raw_items)

            if config.news_rate_limit_delay > 0 and idx < len(config.news_symbols) - 1:
                time.sleep(config.news_rate_limit_delay)
        except Exception as exc:
            logger.exception("Error obteniendo noticias para %s", symbol)
            errors.append({"symbol": symbol, "stage": "extract", "error": str(exc)})

    normalized_records, unparseable_dropped = normalize_articles(
        all_raw_items,
        known_symbols=config.news_symbols,
        ingested_at=current_utc,
    )
    df = records_to_dataframe(normalized_records)

    # Apply per-symbol incremental/date-window filtering
    if not df.empty:
        kept_frames = []
        for symbol, group_df in df.groupby("symbol"):
            sym_start = symbol_cutoffs.get(symbol, base_start)
            kept, dropped_window = filter_by_date_window(
                group_df,
                start_utc=sym_start,
                end_utc=end_utc,
            )
            filtered_out_count += dropped_window
            if not kept.empty:
                kept_frames.append(kept)
        df = (
            pd.concat(kept_frames, ignore_index=True)
            if kept_frames
            else pd.DataFrame(columns=NEWS_COLUMNS)
        )

    deduped_df, duplicates_removed = deduplicate_records(df)
    valid_df, invalid_df = validator.validate_and_split(deduped_df)
    rejected_count = unparseable_dropped + len(invalid_df)

    inserted = 0
    updated = 0

    if not dry_run and not valid_df.empty:
        if config.load_target in {"csv", "all"}:
            csv_path = _save_news_csv(valid_df)
            logger.info("Noticias guardadas en CSV: %s (%s filas)", csv_path, len(valid_df))

        if use_bq and bq_repo is not None:
            for start_i in range(0, len(valid_df), config.news_batch_size):
                batch = valid_df.iloc[start_i : start_i + config.news_batch_size]
                try:
                    stats = bq_repo.upsert_news(batch, f"{execution_id}_{start_i}")
                    inserted += stats["inserted"]
                    updated += stats["updated"]
                except Exception as exc:
                    logger.exception("Error cargando batch en BigQuery (offset=%s)", start_i)
                    errors.append(
                        {"symbol": "BATCH", "stage": "load_bigquery", "error": str(exc)}
                    )

    duration_seconds = round(time.monotonic() - started_at, 3)
    if errors and inserted == 0 and fetched_count == 0:
        status = "FAILED"
    elif errors:
        status = "PARTIAL_SUCCESS"
    else:
        status = "SUCCESS"

    summary = {
        "execution_id": execution_id,
        "provider": config.news_provider,
        "symbols": config.news_symbols,
        "window_start": base_start.isoformat(),
        "window_end": end_utc.isoformat(),
        "fetched": fetched_count,
        "filtered_out_window": filtered_out_count,
        "valid": len(valid_df),
        "rejected": rejected_count,
        "duplicates": duplicates_removed,
        "inserted": inserted,
        "updated": updated,
        "duration_seconds": duration_seconds,
        "errors": errors,
        "status": status,
    }
    _emit_structured_log("news_ingestion_completed", summary)
    return summary


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Financial news ingestion pipeline to BigQuery."
    )
    parser.add_argument("--symbols", help="Comma-separated list of ticker symbols.")
    parser.add_argument("--start-date", help="ISO start date/datetime (UTC).")
    parser.add_argument("--end-date", help="ISO end date/datetime (UTC).")
    parser.add_argument("--lookback-days", type=int, help="Lookback days override.")
    parser.add_argument("--load-target", help="bigquery | csv | all | none")
    parser.add_argument("--dry-run", action="store_true", help="Fetch and validate without writing.")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.symbols:
        os.environ["NEWS_SYMBOLS"] = args.symbols
    if args.start_date:
        os.environ["NEWS_START_DATE"] = args.start_date
    if args.end_date:
        os.environ["NEWS_END_DATE"] = args.end_date
    if args.lookback_days is not None:
        os.environ["NEWS_LOOKBACK_DAYS"] = str(args.lookback_days)

    config = NewsConfig.from_env(load_target_override=args.load_target)
    summary = run_news_ingestion(config=config, dry_run=args.dry_run)
    return 0 if summary["status"] != "FAILED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
