import requests
from src.utils.logger import logger
from src.config import API_KEY, BASE_URL, FUNCTION
from src.exceptions import RateLimitException

from src.config import (
    API_KEY,
    BASE_URL,
    FUNCTION
)

class AlphaVantageClient:

    def get_daily_prices(self,symbol, start_date=None, end_date=None):
        """
        Obtiene precios diarios.

        start_date y end_date se reservan para APIs
        que permitan consultas incrementales.
        Alpha Vantage actualmente no soporta
        estos parámetros.
        """

        params = {
            "function": FUNCTION,
            "symbol": symbol,
            "apikey": API_KEY
        }

        response = requests.get(BASE_URL, params=params)

        response.raise_for_status()

        data = response.json() 
          
        if "Information" in data:
            raise RateLimitException(data["Information"])

        if "Error Message" in data:
            raise Exception(data["Error Message"])

        if "Time Series (Daily)" not in data:
            raise Exception("Respuesta inesperada de la API")

        return data
