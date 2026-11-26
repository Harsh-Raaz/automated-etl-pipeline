
import logging
from pathlib import Path

from dotenv import load_dotenv

from src.extract import run_extraction
from src.transform import run_transformation
from src.load import load_sales_data

load_dotenv()


def setup_logger():
    Path("logs").mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("etl_pipeline")
    logger.setLevel(logging.INFO)

    if not logger.handlers:
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(message)s"
        )

        file_handler = logging.FileHandler(
            "logs/etl_pipeline.log"
        )
        file_handler.setFormatter(formatter)

        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)

        logger.addHandler(file_handler)
        logger.addHandler(stream_handler)

    return logger


def run_pipeline():
    logger = setup_logger()

    try:
        logger.info("========== ETL PIPELINE STARTED ==========")

        # STEP 1: Extract
        logger.info("STEP 1: Extracting data")

        extracted_data = run_extraction()

        # STEP 2: Transform
        logger.info("STEP 2: Transforming data")

        transformed_data = run_transformation(
            extracted_data
        )

        sales_df = transformed_data["sales_df"]

        # STEP 3: Load
        logger.info("STEP 3: Loading data into PostgreSQL")

        loaded_records = load_sales_data(sales_df)

        logger.info(
            "Successfully loaded %d sales records",
            loaded_records
        )

        logger.info("========== ETL PIPELINE COMPLETED ==========")

        return loaded_records

    except Exception:
        logger.exception("ETL PIPELINE FAILED")
        raise


if __name__ == "__main__":
    total = run_pipeline()
    print(f"\nETL Pipeline completed. Records processed: {total}")
