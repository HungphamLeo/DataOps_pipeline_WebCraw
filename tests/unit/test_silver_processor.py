from unittest.mock import MagicMock

import polars as pl

from flows.cophieu68_deploy_full_pipeline.silver import SilverProcessor


def test_read_bronze_uses_date_folder_written_by_bronze():
    processor = SilverProcessor.__new__(SilverProcessor)
    processor.base = "s3://lakehouse"
    processor.polars = MagicMock()
    processor.logger = MagicMock()
    processor.polars.read_parquet.return_value = pl.DataFrame({"symbol": ["FPT"]})

    result = processor._read_bronze("stock_prices", "2026-11-27")

    assert result.height == 1
    processor.polars.read_parquet.assert_called_once_with(
        "s3://lakehouse/bronze/stock_prices/2026-11-27/*.parquet"
    )
    processor.logger.warning.assert_not_called()


def test_read_bronze_fallback_keeps_recursive_layout():
    processor = SilverProcessor.__new__(SilverProcessor)
    processor.base = "s3://lakehouse"
    processor.polars = MagicMock()
    processor.logger = MagicMock()
    processor.polars.read_parquet.side_effect = [
        FileNotFoundError("no date partition"),
        pl.DataFrame({"symbol": ["FPT"]}),
    ]

    result = processor._read_bronze("stock_prices", "2026-11-27")

    assert result.height == 1
    assert [call.args[0] for call in processor.polars.read_parquet.call_args_list] == [
        "s3://lakehouse/bronze/stock_prices/2026-11-27/*.parquet",
        "s3://lakehouse/bronze/stock_prices/**/*.parquet",
    ]
    processor.logger.warning.assert_called_once()


def test_read_bronze_allows_missing_columns_for_financial_report_schema_upgrade():
    processor = SilverProcessor.__new__(SilverProcessor)
    processor.base = "s3://lakehouse"
    processor.polars = MagicMock()
    processor.logger = MagicMock()
    processor.polars.read_parquet.return_value = pl.DataFrame({
        "symbol": ["HPG"],
        "data_json": [None],
    })

    processor._read_bronze("financial_report_summary", "2026-11-27")

    processor.polars.read_parquet.assert_called_once_with(
        "s3://lakehouse/bronze/financial_report_summary/2026-11-27/*.parquet",
        allow_missing_columns=True,
    )


def test_financial_statement_transform_keeps_metrics_and_unmapped_rows(monkeypatch):
    processor = SilverProcessor.__new__(SilverProcessor)
    processor.logger = MagicMock()
    processor.polars = MagicMock()
    source_rows = {
        "income_statement_quarter": pl.DataFrame({
            "symbol": ["ACB", "ACB", "ACB"],
            "report_type": ["quarter", "quarter", "quarter"],
            "period": ["Quý 3 2026"] * 3,
            "indicator": [
                "Thu nhập lãi thuần",
                "Lợi nhuận trước thuế ngoài mapping",
                "Doanh thu thuần",
            ],
            "value": ["1,200", "50", "not numeric"],
        }),
        "income_statement_year": None,
    }
    monkeypatch.setattr(
        processor,
        "_read_bronze",
        lambda table, *_args, **_kwargs: source_rows[table],
    )
    monkeypatch.setattr(processor, "_dedup", lambda df, **_kwargs: df)
    monkeypatch.setattr(processor, "_add_audit", lambda df, _run_id: df)
    written = {}
    monkeypatch.setattr(
        processor,
        "_write_silver",
        lambda df, table, **_kwargs: written.update(df=df, table=table) or "silver-path",
    )

    result = processor.transform_income_statement("2026-11-27", "run-1")

    assert result["rows_in"] == result["rows_out"] == 3
    assert written["table"] == "fact_income_statement"
    records = written["df"].to_dicts()
    assert len({record["metric_key"] for record in records}) == 3
    mapped = next(row for row in records if row["source_indicator"] == "Thu nhập lãi thuần")
    assert mapped["metric_code"] == "NET_INTEREST_INCOME"
    assert mapped["metric_value"] == 1200
    unknown = next(row for row in records if row["source_indicator"] == "Doanh thu thuần")
    assert unknown["metric_code"] is None
    assert unknown["source_value"] == "not numeric"
    assert unknown["metric_value"] is None


def test_balance_sheet_transform_handles_late_mapped_metric(monkeypatch):
    processor = SilverProcessor.__new__(SilverProcessor)
    processor.logger = MagicMock()
    processor.polars = MagicMock()
    records = [
        {
            "symbol": "ACB",
            "report_type": "quarter",
            "period": "Quý 3 2026",
            "indicator": f"Chỉ tiêu chưa map {index}",
            "value": "1",
        }
        for index in range(110)
    ]
    records.append({
        "symbol": "ACB",
        "report_type": "quarter",
        "period": "Quý 3 2026",
        "indicator": "1. Chứng khoán kinh doanh",
        "value": "2",
    })
    source_rows = {
        "balance_sheet_quarter": pl.DataFrame(records),
        "balance_sheet_year": None,
    }
    monkeypatch.setattr(
        processor,
        "_read_bronze",
        lambda table, *_args, **_kwargs: source_rows[table],
    )
    monkeypatch.setattr(processor, "_dedup", lambda df, **_kwargs: df)
    monkeypatch.setattr(processor, "_add_audit", lambda df, _run_id: df)
    written = {}
    monkeypatch.setattr(
        processor,
        "_write_silver",
        lambda df, table, **_kwargs: written.update(df=df, table=table) or "silver-path",
    )

    result = processor.transform_balance_sheet("2026-12-03", "run-1")

    assert result["rows_in"] == result["rows_out"] == 111
    assert written["table"] == "fact_balance_sheet"
    assert written["df"].schema["metric_code"] == pl.String
    assert written["df"].schema["year"] == pl.Int32
    assert written["df"].tail(1).to_dicts()[0]["metric_code"] == "TRADING_SECURITIES_GROSS"
