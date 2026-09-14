import time

from src.exceptions import RateLimitException
from src.utils.logger import logger


def get_data_with_retry(
    client,
    symbol,
    max_retries=3,
    wait_time=2
):
    """
    Obtiene datos desde la API con reintentos automáticos.
    """

    for attempt in range(max_retries):

        try:

            logger.info(
                f"Obteniendo datos de {symbol} "
                f"(Intento {attempt + 1}/{max_retries})"
            )

            return client.get_daily_prices(symbol)

        except RateLimitException:

            logger.warning(
                f"Límite alcanzado para {symbol}. "
                f"Esperando {wait_time} segundos..."
            )

            if attempt < max_retries - 1:

                time.sleep(wait_time)

            else:

                raise