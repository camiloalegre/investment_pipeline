from datetime import datetime, timezone

import pandas as pd


def transform_prices(json_data, symbol):
    """
    Transforma la respuesta de Alpha Vantage en un DataFrame listo
    para ser cargado al Data Warehouse.
    """

    prices = json_data["Time Series (Daily)"]

    df = pd.DataFrame(prices).T

    df.reset_index(inplace=True)

    df.rename(columns={"index": "date"}, inplace=True)

    df.columns = [
        "date",
        "open",
        "high",
        "low",
        "close",
        "volume"
    ]

    # Conversión de tipos
    df["date"] = pd.to_datetime(df["date"])

    numeric_columns = [
        "open",
        "high",
        "low",
        "close",
        "volume"
    ]

    df[numeric_columns] = df[numeric_columns].apply(
        pd.to_numeric
    )

    # Metadata
    ingestion_date = datetime.now(timezone.utc)

    df["symbol"] = symbol
    df["ingestion_date"] = ingestion_date

    # Orden de columnas
    df = df[
        [
            "date",
            "symbol",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "ingestion_date"
        ]
    ]

    return df