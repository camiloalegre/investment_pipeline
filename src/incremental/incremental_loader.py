import pandas as pd

from src.utils.logger import logger


class IncrementalLoader:

    def filter_new_records(
        self,
        df,
        last_loaded_date,
    ):

        if df.empty:

            logger.info("No existen registros para filtrar.")
            return df

        if last_loaded_date is None:

            logger.info("No existen datos previos.")
            return df

        df = df.copy()

        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        last_loaded_date = pd.Timestamp(last_loaded_date).normalize()

        logger.info(f"Última fecha cargada: {last_loaded_date.date()}")

        filtered = df[df["date"] > last_loaded_date].copy()

        logger.info(f"Registros obtenidos desde la API: {len(df)}")
        logger.info(f"Registros nuevos: {len(filtered)}")
        logger.info(f"Registros descartados: {len(df) - len(filtered)}")

        return filtered