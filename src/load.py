
import logging
import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import SQLAlchemyError

load_dotenv()


def setup_logger(log_path="logs/etl_pipeline.log"):
    Path(log_path).parent.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("etl_load")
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


def get_database_engine():
    required_vars = [
        "DB_HOST",
        "DB_PORT",
        "DB_NAME",
        "DB_USER",
        "DB_PASSWORD"
    ]

    missing = [var for var in required_vars if not os.getenv(var)]

    if missing:
        raise ValueError(f"Missing database configuration: {missing}")

    database_url = URL.create(
        drivername="postgresql+psycopg2",
        username=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT")),
        database=os.getenv("DB_NAME")
    )

    return create_engine(database_url, pool_pre_ping=True)


def create_sales_table(engine):
    query = """
    CREATE TABLE IF NOT EXISTS sales (
        order_id INTEGER PRIMARY KEY,
        customer VARCHAR(100) NOT NULL,
        product VARCHAR(100) NOT NULL,
        quantity INTEGER NOT NULL,
        price NUMERIC(12, 2) NOT NULL,
        order_date DATE NOT NULL,
        total_sales NUMERIC(14, 2) NOT NULL
    );
    """

    with engine.begin() as connection:
        connection.execute(text(query))


def load_sales_data(df, log_path=None):
    logger = setup_logger(
        log_path or os.getenv(
            "LOG_FILE_PATH", "logs/etl_pipeline.log"
        )
    )

    if df.empty:
        logger.warning("No sales records available for loading")
        return 0

    required_columns = [
        "order_id",
        "customer",
        "product",
        "quantity",
        "price",
        "order_date",
        "total_sales"
    ]

    missing = set(required_columns) - set(df.columns)

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    engine = get_database_engine()

    try:
        logger.info("Starting database loading stage")

        create_sales_table(engine)

        records_df = df[required_columns].copy()

        records_df["order_date"] = pd.to_datetime(
            records_df["order_date"],
            errors="raise"
        ).dt.date

        records = records_df.to_dict(orient="records")

        insert_query = text("""
            INSERT INTO sales (
                order_id,
                customer,
                product,
                quantity,
                price,
                order_date,
                total_sales
            )
            VALUES (
                :order_id,
                :customer,
                :product,
                :quantity,
                :price,
                :order_date,
                :total_sales
            )
            ON CONFLICT (order_id)
            DO UPDATE SET
                customer = EXCLUDED.customer,
                product = EXCLUDED.product,
                quantity = EXCLUDED.quantity,
                price = EXCLUDED.price,
                order_date = EXCLUDED.order_date,
                total_sales = EXCLUDED.total_sales;
        """)

        with engine.begin() as connection:
            connection.execute(insert_query, records)

        logger.info(
            "Successfully loaded %d sales records",
            len(records)
        )

        return len(records)

    except SQLAlchemyError:
        logger.exception("Database loading failed")
        raise

    except Exception:
        logger.exception("Unexpected loading error")
        raise

    finally:
        engine.dispose()

def load_intermediate_data():
    processed_dir = Path("data/processed")

    sales_file = processed_dir / "sales_cleaned.csv"

    if not sales_file.exists():
        raise FileNotFoundError(sales_file)

    sales_df = pd.read_csv(sales_file)

    loaded_count = load_sales_data(sales_df)

    print(f"Sales records loaded: {loaded_count}")
if __name__ == "__main__":
    processed_path = os.getenv(
        "PROCESSED_CSV_PATH",
        "data/processed/sales_cleaned.csv"
    )

    if not Path(processed_path).exists():
        raise FileNotFoundError(
            f"Processed CSV not found: {processed_path}"
        )

    sales_df = pd.read_csv(processed_path)

    loaded_count = load_sales_data(sales_df)

    print(f"\nRecords loaded: {loaded_count}")
