from dataclasses import dataclass
import time
from typing import Any, Callable, Optional

import google.auth
from google.auth.transport.requests import Request as GoogleAuthRequest
import requests

from src.utils.logger import logger


class TranslationError(Exception):
    """Error during translation request. `may_be_billed` signals conservative quota accounting."""

    def __init__(self, message: str, may_be_billed: bool = False, retryable: bool = False):
        super().__init__(message)
        self.may_be_billed = may_be_billed
        self.retryable = retryable


class QuotaExceededError(Exception):
    """Raised when the internal monthly character limit would be exceeded."""


@dataclass(frozen=True)
class TranslationResult:
    translated_text: str
    detected_source_language: Optional[str] = None
    provider: str = "google_cloud_translate_nmt"


class GoogleCloudTranslateNMTClient:
    """
    Cliente para Google Cloud Translation Advanced (v3) usando exclusivamente
    el modelo estándar NMT (NO LLM / NO Gemini).

    Endpoint:
        POST https://translation.googleapis.com/v3/projects/{project}/locations/{location}:translateText

    Autenticación:
        Application Default Credentials (OAuth2 Bearer token).
    """

    PROVIDER_NAME = "google_cloud_translate_nmt"
    SCOPES = ("https://www.googleapis.com/auth/cloud-translation",)

    def __init__(
        self,
        project_id: str,
        location: str = "global",
        timeout: int = 15,
        max_retries: int = 3,
        backoff_seconds: float = 1.5,
        session: Optional[requests.Session] = None,
        token_provider: Optional[Callable[[], str]] = None,
    ):
        self.project_id = project_id
        self.location = location
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.session = session or requests.Session()
        self._token_provider = token_provider
        self._credentials: Any = None

    @property
    def endpoint_url(self) -> str:
        return (
            f"https://translation.googleapis.com/v3/projects/{self.project_id}"
            f"/locations/{self.location}:translateText"
        )

    def _get_access_token(self) -> str:
        if self._token_provider is not None:
            return self._token_provider()
        if self._credentials is None:
            self._credentials, _ = google.auth.default(scopes=list(self.SCOPES))
        if not self._credentials.valid:
            self._credentials.refresh(GoogleAuthRequest())
        return str(self._credentials.token)

    def translate_text(
        self,
        text: str,
        target_language: str = "es",
        source_language: Optional[str] = None,
    ) -> TranslationResult:
        """
        Translate a single plain-text headline using Cloud Translation v3 NMT.
        """
        if not text or not text.strip():
            raise TranslationError("Texto vacío no enviado a traducción.", may_be_billed=False)

        payload: dict[str, Any] = {
            "contents": [text],
            "mimeType": "text/plain",
            "targetLanguageCode": target_language,
        }
        if source_language and source_language.strip().lower() not in {"", "auto"}:
            payload["sourceLanguageCode"] = source_language.strip().lower()

        token = self._get_access_token()
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json; charset=utf-8",
        }

        last_error: Optional[TranslationError] = None
        for attempt in range(1, self.max_retries + 1):
            try:
                response = self.session.post(
                    self.endpoint_url,
                    json=payload,
                    headers=headers,
                    timeout=self.timeout,
                )

                if response.status_code == 429 or response.status_code >= 500:
                    raise TranslationError(
                        f"HTTP {response.status_code} transitorio de Cloud Translation",
                        may_be_billed=(response.status_code >= 500),
                        retryable=True,
                    )

                if response.status_code == 403:
                    raise TranslationError(
                        "HTTP 403: acceso denegado o API translate.googleapis.com no habilitada.",
                        may_be_billed=False,
                        retryable=False,
                    )

                if response.status_code >= 400:
                    raise TranslationError(
                        f"HTTP {response.status_code} de Cloud Translation: {response.text[:250]}",
                        may_be_billed=False,
                        retryable=False,
                    )

                data = response.json()
                translations = data.get("translations") or []
                if not translations:
                    raise TranslationError(
                        "Respuesta vacía de Cloud Translation (sin 'translations').",
                        may_be_billed=True,
                        retryable=False,
                    )

                first = translations[0]
                translated_text = first.get("translatedText")
                detected = first.get("detectedLanguageCode") or source_language
                if not isinstance(translated_text, str):
                    raise TranslationError(
                        "Campo 'translatedText' inválido en respuesta del proveedor.",
                        may_be_billed=True,
                        retryable=False,
                    )

                return TranslationResult(
                    translated_text=translated_text,
                    detected_source_language=(str(detected).lower() if detected else None),
                    provider=self.PROVIDER_NAME,
                )

            except (requests.Timeout, requests.ConnectionError) as exc:
                last_error = TranslationError(
                    f"Error de red/timeout hacia Cloud Translation: {exc}",
                    may_be_billed=True,
                    retryable=True,
                )
            except TranslationError as exc:
                last_error = exc
                if not exc.retryable:
                    raise

            if attempt < self.max_retries:
                sleep_time = self.backoff_seconds * (2 ** (attempt - 1))
                logger.warning(
                    "Reintentando Cloud Translation (%s/%s) en %.1fs: %s",
                    attempt,
                    self.max_retries,
                    sleep_time,
                    last_error,
                )
                time.sleep(sleep_time)
            else:
                raise last_error

        raise last_error or TranslationError("Error desconocido en Cloud Translation.")
