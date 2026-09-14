import json
import os

from src.utils.logger import logger

def save_raw_json(data, filename):

    output_dir = os.path.join("data", "raw")

    os.makedirs(output_dir, exist_ok=True)

    filepath = os.path.join(output_dir, filename)

    with open(filepath, "w", encoding="utf-8") as file:

        json.dump(data, file, indent=4)

    logger.info(f"Raw JSON guardado en: {filepath}")