from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from financial_risk.acquire_transactions import PARQUET_SCHEMA, convert_pickles


def daily_transactions(day: str, fraud: int) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "TRANSACTION_ID": [5],
            "TX_DATETIME": pd.to_datetime([f"{day} 12:34:56.123456"]),
            "CUSTOMER_ID": pd.Series([2**40], dtype=object),
            "TERMINAL_ID": pd.Series([8], dtype=object),
            "TX_AMOUNT": [12.34],
            "TX_TIME_SECONDS": pd.Series([45296], dtype=object),
            "TX_TIME_DAYS": pd.Series([0], dtype=object),
            "TX_FRAUD": [fraud],
            "TX_FRAUD_SCENARIO": [fraud],
        }
    )


def test_conversion_preserves_rows_order_and_types(tmp_path: Path) -> None:
    first = daily_transactions("2018-04-01", fraud=0)
    second = daily_transactions("2018-04-02", fraud=1)
    second.to_pickle(tmp_path / "2018-04-02.pkl")
    pd.concat([first, first]).to_pickle(tmp_path / "2018-04-01.pkl")
    output = tmp_path / "bronze" / "transactions.parquet"

    report = convert_pickles(tmp_path, output)
    parquet = pq.read_table(output)

    expected = pa.Table.from_pandas(
        pd.concat([first, first, second]), preserve_index=False
    ).cast(PARQUET_SCHEMA)
    assert parquet.equals(expected, check_metadata=True)
    assert report["source_file_count"] == 2
    assert report["source_row_count"] == report["parquet_row_count"] == 3
    assert report["fraud_label_counts"] == {0: 2, 1: 1}
    assert report["distinct_transaction_ids"] == 1
    assert report["source_dtypes"]["CUSTOMER_ID"] == "object"
    assert report["parquet_dtypes"]["CUSTOMER_ID"] == "int64"
    assert report["output_bytes"] == output.stat().st_size

    assert convert_pickles(tmp_path, output)["parquet_row_count"] == 3
    assert pq.read_table(output).equals(expected)


@pytest.mark.parametrize("invalid_column", ["UNEXPECTED_COLUMN", "CUSTOMER_ID"])
def test_conversion_rejects_unexpected_schema(
    tmp_path: Path, invalid_column: str
) -> None:
    frame = daily_transactions("2018-04-01", fraud=0)
    frame[invalid_column] = "text"
    frame.to_pickle(tmp_path / "2018-04-01.pkl")
    output = tmp_path / "transactions.parquet"

    with pytest.raises(ValueError, match="Unexpected transaction schema"):
        convert_pickles(tmp_path, output)
    assert not output.exists()


def test_conversion_rejects_timestamp_precision_loss(tmp_path: Path) -> None:
    frame = daily_transactions("2018-04-01", fraud=0)
    source = tmp_path / "2018-04-01.pkl"
    frame.to_pickle(source)
    output = tmp_path / "transactions.parquet"
    convert_pickles(tmp_path, output)
    original = output.read_bytes()

    frame["TX_DATETIME"] += pd.Timedelta(1, unit="ns")
    frame.to_pickle(source)
    with pytest.raises(pa.ArrowInvalid, match="lose data"):
        convert_pickles(tmp_path, output)
    assert output.read_bytes() == original


def test_conversion_requires_daily_pickles(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="No daily pickle files"):
        convert_pickles(tmp_path, tmp_path / "transactions.parquet")
