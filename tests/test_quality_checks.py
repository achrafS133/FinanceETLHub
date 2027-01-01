import pandas as pd
import pytest

from src.quality.checks import QualityChecks


REQUIRED_COLUMNS = (
    "InvoiceNo",
    "CustomerID",
    "StockCode",
    "Quantity",
    "Total_GBP",
    "InvoiceDate",
)


@pytest.fixture
def valid_data():
    return pd.DataFrame(
        {
            "InvoiceNo": ["INV-001"],
            "CustomerID": ["1001"],
            "StockCode": ["SKU-1"],
            "Quantity": [2],
            "Total_GBP": [10.0],
            "InvoiceDate": [pd.Timestamp("2024-01-01")],
        }
    )


def test_run_checks_passes_with_required_columns(valid_data):
    assert QualityChecks(valid_data).run_checks() is True


@pytest.mark.parametrize("missing_column", REQUIRED_COLUMNS)
def test_run_checks_returns_false_when_required_column_is_missing(
    valid_data, missing_column
):
    incomplete_data = valid_data.drop(columns=[missing_column])

    assert QualityChecks(incomplete_data).run_checks() is False


@pytest.mark.parametrize("null_column", REQUIRED_COLUMNS)
def test_run_checks_returns_false_when_required_column_contains_null(
    valid_data, null_column
):
    invalid_data = valid_data.copy()
    invalid_data.loc[0, null_column] = None

    assert QualityChecks(invalid_data).run_checks() is False


def test_total_usd_is_optional(valid_data):
    assert "Total_USD" not in valid_data.columns
    assert QualityChecks(valid_data).run_checks() is True
