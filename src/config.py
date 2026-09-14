from dotenv import load_dotenv
import os

load_dotenv()

# API
API_KEY = os.getenv("ALPHA_VANTAGE_API_KEY")
BASE_URL = os.getenv("BASE_URL")
FUNCTION = os.getenv("FUNCTION")

SYMBOLS = [
    symbol.strip().upper()
    for symbol in os.getenv("SYMBOLS", "").split(",")
    if symbol.strip()
]
# Proyecto
PROJECT_NAME = os.getenv("PROJECT_NAME")
ENVIRONMENT = os.getenv("ENVIRONMENT")

LOAD_TARGET = os.getenv("LOAD_TARGET", "csv")

# BigQuery
BQ_LOCATION = os.getenv("BQ_LOCATION", "US")
PROJECT_ID = os.getenv("PROJECT_ID")
DATASET_ID = os.getenv("DATASET_ID")
TABLE_ID = os.getenv("TABLE_ID")

WRITE_DISPOSITION = os.getenv(
    "WRITE_DISPOSITION",
    "WRITE_APPEND"
)

required_vars = {
    "ALPHA_VANTAGE_API_KEY": API_KEY,
    "BASE_URL": BASE_URL,
    "FUNCTION": FUNCTION,
    "SYMBOLS": SYMBOLS,
}

if LOAD_TARGET in {"bigquery", "all"}:
    required_vars.update(
        {
            "PROJECT_ID": PROJECT_ID,
            "DATASET_ID": DATASET_ID,
            "TABLE_ID": TABLE_ID,
        }
    )

missing = [key for key, value in required_vars.items() if not value]

if missing:
    raise EnvironmentError(
        f"Faltan variables en el archivo .env: {', '.join(missing)}"
    )