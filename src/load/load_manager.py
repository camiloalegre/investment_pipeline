from src.config import LOAD_TARGET

from src.load.csv_loader import save_processed_csv
from src.load.bigquery_loader import BigQueryLoader

from src.utils.logger import logger

def load_data(df):

    logger.info(f"Destino configurado: {LOAD_TARGET}")

    if df.empty:

        logger.info(
            "No existen registros nuevos para cargar."
        )

        return

    if LOAD_TARGET == "csv":

        save_processed_csv(df)

    elif LOAD_TARGET == "bigquery":

        loader = BigQueryLoader()
        loader.load(df)

    elif LOAD_TARGET == "all":

        save_processed_csv(df)

        loader = BigQueryLoader()
        loader.load(df)

    else:

        raise ValueError(
            f"Destino desconocido: {LOAD_TARGET}"
        )