
import os
from src.utils.logger import logger


def save_processed_csv(df):

    output_dir = os.path.join("data", "processed")

    os.makedirs(output_dir, exist_ok=True)

    filepath = os.path.join(output_dir, "stock_prices.csv")

    df.to_csv(filepath, index=False)

    logger.info(f"CSV guardado en: {filepath}")    