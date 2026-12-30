import time
from typing import Any, Optional
import xml.etree.ElementTree as ET

import requests

from src.exceptions import RateLimitException
from src.utils.logger import logger


class NewsAPIError(Exception):
    """Error al consultar o parsear el proveedor de noticias financieras."""


class YahooFinanceRSSClient:
    """
    Cliente para el feed RSS de noticias financieras de Yahoo Finance.

    Endpoint:
        https://finance.yahoo.com/rss/headline?s=<SYMBOL>

    Ventajas:
        - Sin API key ni suscripción de pago.
        - URLs directas al medio de comunicación original.
        - GUID único por artículo y fechas RFC-2822 en UTC.
        - Resumen breve seguro para indexación y RAG.
    """

    BASE_URL = "https://finance.yahoo.com/rss/headline"
    PROVIDER_NAME = "yahoo_finance_rss"
    DEFAULT_HEADERS = {
        "User-Agent": (
            "Mozilla/5.0 (compatible; InvestmentPipeline/1.0; "
            "+https://github.com/investment-pipeline)"
        ),
        "Accept": "application/rss+xml, application/xml, text/xml;q=0.9, */*;q=0.8",
    }

    def __init__(
        self,
        timeout: int = 15,
        max_retries: int = 3,
        backoff_seconds: float = 1.5,
        session: Optional[requests.Session] = None,
    ):
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.session = session or requests.Session()

    def fetch_symbol_news(
        self,
        symbol: str,
        max_results: int = 50,
    ) -> list[dict[str, Any]]:
        """
        Obtiene artículos RSS recientes para un ticker dado con reintentos
        y backoff exponencial ante HTTP 429 y errores transitorios 5xx.
        """
        clean_symbol = symbol.strip().upper()
        if not clean_symbol:
            raise ValueError("El símbolo no puede estar vacío.")

        params = {
            "s": clean_symbol,
            "region": "US",
            "lang": "en-US",
        }

        last_error: Optional[Exception] = None

        for attempt in range(1, self.max_retries + 1):
            try:
                response = self.session.get(
                    self.BASE_URL,
                    params=params,
                    headers=self.DEFAULT_HEADERS,
                    timeout=self.timeout,
                )

                if response.status_code == 429:
                    raise RateLimitException(
                        f"HTTP 429 rate limit recibido para {clean_symbol}"
                    )

                if response.status_code >= 500:
                    raise NewsAPIError(
                        f"HTTP {response.status_code} del proveedor para {clean_symbol}"
                    )

                response.raise_for_status()
                items = self.parse_rss_xml(response.text, clean_symbol)
                return items[:max_results]

            except (RateLimitException, requests.Timeout, requests.ConnectionError, NewsAPIError) as exc:
                last_error = exc
                if attempt < self.max_retries:
                    sleep_time = self.backoff_seconds * (2 ** (attempt - 1))
                    logger.warning(
                        "Reintentando %s (%s/%s) en %.1fs tras error: %s",
                        clean_symbol,
                        attempt,
                        self.max_retries,
                        sleep_time,
                        exc,
                    )
                    time.sleep(sleep_time)
                    continue
                raise

            except requests.HTTPError as exc:
                raise NewsAPIError(
                    f"Error HTTP no recuperable para {clean_symbol}: {exc}"
                ) from exc

        raise NewsAPIError(f"No se pudo obtener noticias para {clean_symbol}: {last_error}")

    @staticmethod
    def parse_rss_xml(xml_text: str, queried_symbol: str) -> list[dict[str, Any]]:
        """Convierte el XML del feed RSS en una lista de diccionarios crudos."""
        if not xml_text or not xml_text.strip():
            return []

        try:
            root = ET.fromstring(xml_text)
        except ET.ParseError as exc:
            raise NewsAPIError(
                f"XML RSS inválido para {queried_symbol}: {exc}"
            ) from exc

        channel_language = root.findtext("./channel/language") or "en"
        results: list[dict[str, Any]] = []

        for item in root.findall(".//item"):
            guid_el = item.find("guid")
            guid_text = guid_el.text.strip() if guid_el is not None and guid_el.text else None
            category_text = item.findtext("category")
            source_el = item.find("source")
            source_name = (
                source_el.text.strip()
                if source_el is not None and source_el.text
                else None
            )

            results.append(
                {
                    "provider": YahooFinanceRSSClient.PROVIDER_NAME,
                    "queried_symbol": queried_symbol,
                    "source_article_id": guid_text,
                    "title": item.findtext("title"),
                    "summary": item.findtext("description"),
                    "url": item.findtext("link"),
                    "published_at_raw": item.findtext("pubDate"),
                    "source": source_name,
                    "category": category_text.strip() if category_text else None,
                    "language": channel_language.strip() if channel_language else "en",
                    "sentiment": None,
                    "sentiment_label": None,
                }
            )

        return results


def create_news_client(
    provider: str,
    timeout: int = 15,
    max_retries: int = 3,
    backoff_seconds: float = 1.5,
) -> YahooFinanceRSSClient:
    """Factory para instanciar el cliente de noticias configurado."""
    normalized = provider.strip().lower()
    if normalized == YahooFinanceRSSClient.PROVIDER_NAME:
        return YahooFinanceRSSClient(
            timeout=timeout,
            max_retries=max_retries,
            backoff_seconds=backoff_seconds,
        )
    raise ValueError(f"Proveedor de noticias no soportado: {provider}")
