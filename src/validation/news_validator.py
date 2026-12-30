import pandas as pd

from src.transform.news import NEWS_COLUMNS


class NewsValidator:
    """Valida registros normalizados de noticias financieras antes de cargarlos."""

    REQUIRED_FIELDS = [
        "news_id",
        "provider",
        "symbol",
        "title",
        "url",
        "published_at",
        "ingestion_date",
        "ingested_at",
    ]

    def validate_and_split(self, df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
        """
        Separa registros válidos y rechazados.

        Reglas:
        - Todas las columnas esperadas deben existir.
        - Campos obligatorios no pueden ser nulos ni cadenas vacías.
        - URL debe iniciar con http:// o https://.
        - published_at e ingested_at deben ser timestamps válidos.
        """
        if df.empty:
            return pd.DataFrame(columns=NEWS_COLUMNS), pd.DataFrame(columns=NEWS_COLUMNS)

        missing_cols = [c for c in NEWS_COLUMNS if c not in df.columns]
        if missing_cols:
            raise ValueError(f"Columnas faltantes en DataFrame de noticias: {missing_cols}")

        work = df[NEWS_COLUMNS].copy()
        valid_mask = pd.Series(True, index=work.index)

        for field in self.REQUIRED_FIELDS:
            series = work[field]
            valid_mask &= series.notna()
            if series.dtype == object or pd.api.types.is_string_dtype(series):
                valid_mask &= series.astype(str).str.strip().ne("")

        url_valid = work["url"].fillna("").astype(str).str.startswith(("http://", "https://"))
        valid_mask &= url_valid

        pub_valid = pd.to_datetime(work["published_at"], utc=True, errors="coerce").notna()
        ing_valid = pd.to_datetime(work["ingested_at"], utc=True, errors="coerce").notna()
        valid_mask &= pub_valid & ing_valid

        valid_df = work.loc[valid_mask].reset_index(drop=True)
        rejected_df = work.loc[~valid_mask].reset_index(drop=True)
        return valid_df, rejected_df
