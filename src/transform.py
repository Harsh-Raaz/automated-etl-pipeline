
import logging
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv
import pandas as pd

load_dotenv()


def setup_logger(log_path: str = "logs/etl_pipeline.log") -> logging.Logger:
    Path(log_path).parent.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("etl_transform")
    logger.setLevel(logging.INFO)

    if not logger.handlers:
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
        )

        file_handler = logging.FileHandler(log_path)
        file_handler.setFormatter(formatter)

        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)

        logger.addHandler(file_handler)
        logger.addHandler(stream_handler)

    return logger


def transform_sales_df(
    df: pd.DataFrame, logger: logging.Logger
) -> pd.DataFrame:

    if df.empty:
        logger.warning("Received empty sales DataFrame")
        return pd.DataFrame(
            columns=[
                "order_id", "customer", "product",
                "quantity", "price", "order_date", "total_sales"
            ]
        )

    cleaned = df.copy()
    initial_count = len(cleaned)

    # Normalize column names
    cleaned.columns = [col.strip().lower() for col in cleaned.columns]

    # Validate required columns
    required_columns = {
        "order_id", "customer", "product",
        "quantity", "price", "order_date"
    }

    missing_columns = required_columns - set(cleaned.columns)

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # Convert order_id to numeric
    cleaned["order_id"] = pd.to_numeric(
        cleaned["order_id"], errors="coerce"
    )

    cleaned = cleaned.dropna(subset=["order_id"])
    cleaned["order_id"] = cleaned["order_id"].astype(int)

    # Remove duplicate orders
    cleaned = cleaned.drop_duplicates(
        subset=["order_id"], keep="first"
    )

    # Convert quantity and price to numeric
    cleaned["quantity"] = pd.to_numeric(
        cleaned["quantity"], errors="coerce"
    )

    cleaned["price"] = pd.to_numeric(
        cleaned["price"], errors="coerce"
    )

    # Remove missing and invalid values
    valid_mask = (
        cleaned["quantity"].notna()
        & cleaned["price"].notna()
        & (cleaned["quantity"] > 0)
        & (cleaned["price"] > 0)
    )

    cleaned = cleaned[valid_mask].copy()

    cleaned["quantity"] = cleaned["quantity"].astype(int)

    # Clean string fields
    for col in ["customer", "product"]:
        cleaned[col] = cleaned[col].astype(str).str.strip()

    # Normalize mixed date formats
    parsed_dates = pd.to_datetime(
        cleaned["order_date"],
        format="mixed",
        dayfirst=True,
        errors="coerce"
    )

    cleaned["order_date"] = parsed_dates.dt.strftime("%Y-%m-%d")

    cleaned = cleaned.dropna(subset=["order_date"])

    # Calculate total sales
    cleaned["total_sales"] = (
        cleaned["quantity"] * cleaned["price"]
    )

    logger.info(
        "Transformed sales records: %d initial -> %d valid records",
        initial_count,
        len(cleaned)
    )

    return cleaned.reset_index(drop=True)


def transform_api_records(
    records: List[Dict[str, Any]],
    logger: logging.Logger
) -> pd.DataFrame:

    if not records:
        logger.info("No API records to transform")
        return pd.DataFrame(
            columns=["id", "user_id", "title", "body"]
        )

    df = pd.DataFrame(records)

    df.columns = [col.strip().lower() for col in df.columns]

    if "userid" in df.columns and "user_id" not in df.columns:
        df = df.rename(columns={"userid": "user_id"})

    if "id" in df.columns:
        df = df.drop_duplicates(subset=["id"], keep="first")

    logger.info(
        "Transformed %d API records into separate schema",
        len(df)
    )

    return df.reset_index(drop=True)


def run_transformation(
    extracted_data: Dict[str, Any],
    log_path: Optional[str] = None,
    save_processed_csv: bool = True
) -> Dict[str, pd.DataFrame]:

    resolved_log = log_path or os.getenv(
        "LOG_FILE_PATH", "logs/etl_pipeline.log"
    )

    logger = setup_logger(resolved_log)

    logger.info("Starting transformation stage")

    sales_df = transform_sales_df(
        extracted_data.get("csv_df", pd.DataFrame()),
        logger
    )

    api_df = transform_api_records(
        extracted_data.get("api_records", []),
        logger
    )

    if save_processed_csv:
        processed_path = Path(
            os.getenv(
                "PROCESSED_CSV_PATH",
                "data/processed/sales_cleaned.csv"
            )
        )

        processed_path.parent.mkdir(
            parents=True, exist_ok=True
        )

        sales_df.to_csv(processed_path, index=False)

        logger.info(
            "Saved cleaned sales CSV to %s",
            processed_path
        )

    logger.info("Transformation stage completed")

    return {
        "sales_df": sales_df,
        "api_df": api_df
    }

def transform_intermediate_data():
    import json

    intermediate_dir = Path("data/intermediate")
    processed_dir = Path("data/processed")

    processed_dir.mkdir(parents=True, exist_ok=True)

    logger = setup_logger()

    # Read extracted CSV
    sales_df = pd.read_csv(
        intermediate_dir / "sales_raw.csv"
    )

    # Read extracted API JSON
    with open(
        intermediate_dir / "api_raw.json",
        "r",
        encoding="utf-8"
    ) as file:
        api_records = json.load(file)

    # Transform both datasets
    transformed_sales = transform_sales_df(
        sales_df, logger
    )

    transformed_api = transform_api_records(
        api_records, logger
    )

    # Save transformed datasets
    transformed_sales.to_csv(
        processed_dir / "sales_cleaned.csv",
        index=False
    )

    transformed_api.to_json(
        processed_dir / "api_cleaned.json",
        orient="records",
        indent=4
    )

    logger.info("Transformation task completed")

    print("Sales records:", len(transformed_sales))
    print("API records:", len(transformed_api))
if __name__ == "__main__":
    from src.extract import run_extraction

    raw = run_extraction()
    transformed = run_transformation(raw)

    print("\nCleaned Sales DataFrame:")
    print(transformed["sales_df"].to_string(index=False))

    print(
        f"\nCleaned API rows: {len(transformed['api_df'])}"
    )
