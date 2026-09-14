import os
import pandas as pd

from src.utils.logger import logger


class DataValidator:

    REQUIRED_COLUMNS = [
        "date",
        "symbol",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "ingestion_date"
    ]

    def validate(self, df):
        """
        Ejecuta todas las validaciones del DataFrame.
        """

        logger.info("=" * 50)
        logger.info("Iniciando validaciones...")
        logger.info("=" * 50)

        self.check_columns(df)
        self.check_nulls(df)
        self.check_duplicates(df)
        self.check_numeric(df)
        self.check_dates(df)

        logger.info("Validaciones completadas.")
        logger.info("=" * 50)

    def check_columns(self, df):
        """
        Verifica que todas las columnas requeridas existan.
        """

        missing = [
            column
            for column in self.REQUIRED_COLUMNS
            if column not in df.columns
        ]

        if missing:
            raise ValueError(
                f"Columnas faltantes: {missing}"
            )

        logger.info("✓ Columnas correctas.")

    def check_nulls(self, df):
        """
        Detecta valores nulos.
        No detiene el pipeline; solamente informa.
        """

        nulls = df[self.REQUIRED_COLUMNS].isnull().sum()
        nulls = nulls[nulls > 0]

        if not nulls.empty:

            logger.warning(
                f"Valores nulos encontrados:\n{nulls}"
            )

        else:

            logger.info("✓ No existen valores nulos.")

    def check_duplicates(self, df):
        """
        Detecta registros duplicados.
        """

        duplicated = df.duplicated().sum()

        if duplicated > 0:

            logger.warning(
                f"{duplicated} registros duplicados encontrados."
            )

        else:

            logger.info("✓ No existen registros duplicados.")

    def check_numeric(self, df):
        """
        Verifica que las columnas numéricas tengan el tipo correcto.
        """

        numeric_columns = [
            "open",
            "high",
            "low",
            "close",
            "volume"
        ]

        for column in numeric_columns:

            if not pd.api.types.is_numeric_dtype(df[column]):

                raise ValueError(
                    f"La columna '{column}' no es numérica."
                )

        logger.info("✓ Columnas numéricas correctas.")

    def check_dates(self, df):
        """
        Verifica que la columna date sea datetime.
        """

        if not pd.api.types.is_datetime64_any_dtype(df["date"]):

            raise ValueError(
                "La columna 'date' no es datetime."
            )

        logger.info("✓ Formato de fechas correcto.")

    def split_valid_invalid(self, df):
        """
        Separa registros válidos e inválidos.
        """

        valid_df = df.dropna(
            subset=self.REQUIRED_COLUMNS
        ).copy()

        rejected_df = df[
            df[self.REQUIRED_COLUMNS]
            .isnull()
            .any(axis=1)
        ].copy()

        return valid_df, rejected_df

    def save_quality_files(
        self,
        valid_df,
        rejected_df
    ):
        """
        Guarda los registros válidos e inválidos.
        """

        output_dir = os.path.join(
            "data",
            "quality"
        )

        os.makedirs(
            output_dir,
            exist_ok=True
        )

        valid_path = os.path.join(
            output_dir,
            "valid_records.csv"
        )

        rejected_path = os.path.join(
            output_dir,
            "rejected_records.csv"
        )

        valid_df.to_csv(
            valid_path,
            index=False
        )

        rejected_df.to_csv(
            rejected_path,
            index=False
        )

        logger.info("=" * 50)
        logger.info("Archivos de calidad generados.")
        logger.info(f"Válidos: {len(valid_df)}")
        logger.info(f"Rechazados: {len(rejected_df)}")
        logger.info(f"Archivo: {valid_path}")
        logger.info(f"Archivo: {rejected_path}")
        logger.info("=" * 50)