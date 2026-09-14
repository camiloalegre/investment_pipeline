import json
import os

from datetime import datetime

from src.utils.logger import logger


class QualityReport:

    def __init__(self):

        self.output_dir = os.path.join(
            "data",
            "quality"
        )

        os.makedirs(
            self.output_dir,
            exist_ok=True
        )

    def save_report(
        self,
        total,
        valid,
        rejected
    ):

        report = {

            "execution_time": datetime.utcnow().isoformat(),

            "total_records": total,

            "valid_records": valid,

            "rejected_records": rejected,

            "success_rate": round(
                valid / total * 100,
                2
            )
            if total > 0
            else 0

        }

        path = os.path.join(
            self.output_dir,
            "quality_report.json"
        )

        with open(
            path,
            "w",
            encoding="utf-8"
        ) as f:

            json.dump(
                report,
                f,
                indent=4
            )

        logger.info(
            f"Reporte generado: {path}"
        )