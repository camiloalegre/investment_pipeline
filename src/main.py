from datetime import datetime, timezone
import time

import pandas as pd

from src.exceptions import RateLimitException
from src.config import SYMBOLS

from src.extract.alpha_vantage import AlphaVantageClient
from src.extract.retry import get_data_with_retry

from src.load.load_manager import load_data
from src.load.raw_loader import save_raw_json

from src.incremental.incremental_loader import IncrementalLoader
from src.load.bigquery_loader import BigQueryLoader

from src.transform.prices import transform_prices
from src.validation.validator import DataValidator
from src.quality.quality_report import QualityReport

from src.utils.logger import logger


def main():

    logger.info("=" * 60)
    logger.info("INICIO DEL PIPELINE")
    logger.info("=" * 60)

    client = AlphaVantageClient()

    bq_loader = BigQueryLoader()
    incremental = IncrementalLoader()
    validator = DataValidator()

    success = 0
    failed = 0

    all_dataframes = []

    for symbol in SYMBOLS:

        try:

            logger.info(f"Procesando {symbol}")

            # ============================
            # EXTRACT
            # ============================

            try:
                raw_data = get_data_with_retry(
                    client,
                    symbol
                )

            except RateLimitException:

                logger.error("Límite de AlphaVantage alcanzado. Finalizando pipeline.")
                break

            except Exception:

                logger.exception(
                    f"Error al procesar {symbol}"
                )

                failed += 1
                continue


            save_raw_json(
                raw_data,
                f"{symbol.lower()}_raw.json"
            )
            
            # ============================
            # TRANSFORM
            # ============================

            df = transform_prices(raw_data,symbol)
            df["ingestion_date"] = datetime.now(timezone.utc)

            # ============================
            # INCREMENTAL LOAD
            # ============================

            last_loaded_date = bq_loader.get_last_loaded_date(symbol)

            if last_loaded_date:

                logger.info(
                    f"Última fecha cargada para {symbol}: {last_loaded_date}"
                )

            else:

                logger.info(
                    f"No existen registros previos para {symbol}."
                )

            logger.info(
                f"Registros obtenidos desde la API: {len(df)}"
            )

            df = incremental.filter_new_records(
                df,
                last_loaded_date
            )

            logger.info(
                f"Registros nuevos para cargar: {len(df)}"
            )

            if df.empty:

                logger.info(
                    f"{symbol}: No existen registros nuevos."
                )

                continue
            # ============================
            # VALIDATION
            # ============================

            validator.validate(df)

            valid_df, rejected_df = (
                validator.split_valid_invalid(df)
            )

            validator.save_quality_files(
                valid_df,
                rejected_df
            )

            all_dataframes.append(valid_df)

            success += 1

            logger.info(
                f"{symbol} procesado correctamente."
            )

            # Respetar el límite de Alpha Vantage
            time.sleep(1)

        except Exception:

            failed += 1
            logger.exception(
                f"Error al procesar {symbol}"
            )

    # ============================
    # CONSOLIDAR
    # ============================

    if all_dataframes:

        logger.info(
            "Consolidando información..."
        )

        final_df = pd.concat(
            all_dataframes,
            ignore_index=True
        )

        report = QualityReport()

        report.save_report(
            total=len(final_df),
            valid=len(final_df),
            rejected=0
        )

        load_data(final_df)

        logger.info(
            f"Total de registros cargados: {len(final_df)}"
        )

    else:

        logger.warning(
            "No existen registros nuevos para cargar."
        )

    logger.info("=" * 60)
    logger.info("PIPELINE FINALIZADO")
    logger.info(f"Empresas procesadas correctamente: {success}")
    logger.info(f"Empresas con error: {failed}")
    logger.info("=" * 60)


if __name__ == "__main__":

    main()