
import logging

import pandas as pd
import pytest

from src.transform import (
    transform_sales_df,
    transform_api_records,
)


@pytest.fixture
def logger():
    return logging.getLogger("test_etl")


def test_sales_transformation_removes_invalid_and_duplicate_rows(logger):
    df = pd.DataFrame([
        {
            "order_id": 1001,
            "customer": " Rahul ",
            "product": " Laptop ",
            "quantity": 2,
            "price": 45000,
            "order_date": "2026-11-20",
        },
        {
            "order_id": 1001,
            "customer": "Rahul",
            "product": "Laptop",
            "quantity": 2,
            "price": 45000,
            "order_date": "2026-11-20",
        },
        {
            "order_id": 1002,
            "customer": "Amit",
            "product": "Mouse",
            "quantity": -1,
            "price": 500,
            "order_date": "2026-11-20",
        },
        {
            "order_id": 1003,
            "customer": "Priya",
            "product": "Keyboard",
            "quantity": 1,
            "price": 1200,
            "order_date": "20-11-2026",
        },
    ])

    result = transform_sales_df(df, logger)

    assert len(result) == 2
    assert result["order_id"].tolist() == [1001, 1003]
    assert result.iloc[0]["customer"] == "Rahul"
    assert result.iloc[0]["total_sales"] == 90000
    assert result.iloc[1]["order_date"] == "2026-11-20"


def test_sales_transformation_handles_empty_dataframe(logger):
    result = transform_sales_df(pd.DataFrame(), logger)

    assert result.empty
    assert "total_sales" in result.columns


def test_sales_transformation_rejects_missing_columns(logger):
    df = pd.DataFrame({
        "order_id": [1001],
        "customer": ["Rahul"],
    })

    with pytest.raises(ValueError, match="Missing required columns"):
        transform_sales_df(df, logger)


def test_api_transformation_removes_duplicates(logger):
    records = [
        {"userId": 1, "id": 1, "title": "Post 1", "body": "Content"},
        {"userId": 1, "id": 1, "title": "Post 1", "body": "Content"},
        {"userId": 2, "id": 2, "title": "Post 2", "body": "Content"},
    ]

    result = transform_api_records(records, logger)

    assert len(result) == 2
    assert "user_id" in result.columns
    assert result["id"].tolist() == [1, 2]


def test_api_transformation_handles_empty_records(logger):
    result = transform_api_records([], logger)

    assert result.empty
    assert list(result.columns) == ["id", "user_id", "title", "body"]
