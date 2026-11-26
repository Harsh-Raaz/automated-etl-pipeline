
import logging
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
import requests
from dotenv import load_dotenv

load_dotenv()


def setup_logger(log_path="logs/etl_pipeline.log"):
    Path(log_path).parent.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("etl_extract")
    logger.setLevel(logging.INFO)

    if not logger.handlers:
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(message)s"
        )

        file_handler = logging.FileHandler(log_path)
        file_handler.setFormatter(formatter)

        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)

        logger.addHandler(file_handler)
        logger.addHandler(stream_handler)

    return logger


def extract_from_csv(csv_path, logger):
    path = Path(csv_path)

    if not path.exists():
        logger.error("CSV file not found: %s", csv_path)
        raise FileNotFoundError(csv_path)

    try:
        df = pd.read_csv(path)
        logger.info("Extracted %d CSV records", len(df))
        return df

    except pd.errors.EmptyDataError:
        logger.warning("CSV file is empty")
        return pd.DataFrame()

    except Exception:
        logger.exception("CSV extraction failed")
        raise


def extract_from_api(api_url, logger, timeout=10):
    if not api_url:
        logger.info("API URL not configured")
        return []

    try:
        response = requests.get(api_url, timeout=timeout)
        response.raise_for_status()

        payload = response.json()

        if isinstance(payload, list):
            logger.info("Extracted %d API records", len(payload))
            return payload

        if isinstance(payload, dict):
            logger.info("Extracted one API record")
            return [payload]

        raise ValueError("Unexpected API response format")

    except (requests.RequestException, ValueError):
        logger.exception("API extraction failed")
        raise


def run_extraction(
    csv_path=None,
    api_url=None,
    log_path=None
):
    csv_path = csv_path or os.getenv(
        "RAW_CSV_PATH", "data/raw/sales.csv"
    )

    api_url = (
        api_url if api_url is not None
        else os.getenv("SALES_API_URL")
    )

    log_path = log_path or os.getenv(
        "LOG_FILE_PATH", "logs/etl_pipeline.log"
    )

    logger = setup_logger(log_path)

    logger.info("Starting extraction stage")

    csv_df = extract_from_csv(csv_path, logger)
    api_records = extract_from_api(api_url, logger)

    logger.info("Extraction stage completed")

    return {
        "csv_df": csv_df,
        "api_records": api_records
    }
def save_extracted_data(extracted_data):
    import json

    intermediate_dir = Path("data/intermediate")
    intermediate_dir.mkdir(parents=True, exist_ok=True)

    # Save extracted CSV data
    extracted_data["csv_df"].to_csv(
        intermediate_dir / "sales_raw.csv",
        index=False
    )

    # Save extracted API data
    with open(
        intermediate_dir / "api_raw.json",
        "w",
        encoding="utf-8"
    ) as file:
        json.dump(extracted_data["api_records"], file, indent=4)

    print("Extracted data saved successfully")

if __name__ == "__main__":
    result = run_extraction()

    print("CSV rows:", len(result["csv_df"]))
    print("API records:", len(result["api_records"]))
