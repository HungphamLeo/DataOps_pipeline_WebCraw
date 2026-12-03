import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import polars as pl
import pytest

from flows.cophieu68_deploy_full_pipeline.bronze import BronzeExecutor
from flows.cophieu68_deploy_full_pipeline.data_contract.contracts import (
    FinancialReportSummaryContract,
    IncomeStatementContract,
)
from flows.cophieu68_deploy_full_pipeline.ingestion.dto.extract_models import (
    StockFinancialReportSummary,
)
from flows.cophieu68_deploy_full_pipeline.serving import ServingProcessor
from flows.cophieu68_deploy_full_pipeline.silver import SilverProcessor
from flows.cophieu68_deploy_full_pipeline.schema.schema_registry import (
    get_bronze_table,
    get_silver_table,
)


def _summary_payload():
    summary = StockFinancialReportSummary(
        revenue_sales_goods_services={"Qúy 3 2026": "62669083"},
    )
    return json.dumps(summary.__dict__, ensure_ascii=False, separators=(",", ":"))


def test_financial_report_contract_accepts_structured_dynamic_period_payload():
    report = FinancialReportSummaryContract(
        symbol="HPG",
        report_type="financial_brief",
        data_json=_summary_payload(),
    )

    assert report.symbol == "HPG"


@pytest.mark.parametrize(
    "payload",
    [
        "not-json",
        "[]",
        json.dumps({
            "revenue_sales_goods_services": {"Năm 2025": 100},
        }),
    ],
)
def test_financial_report_contract_rejects_malformed_payload(payload):
    with pytest.raises(ValueError):
        FinancialReportSummaryContract(
            symbol="HPG",
            report_type="financial_brief",
            data_json=payload,
        )


def test_income_statement_raw_contract_preserves_unparseable_source_values():
    record = IncomeStatementContract(
        symbol="FPT",
        report_type="year",
        period="Năm 2025",
        indicator="Doanh thu thuần",
        value="not numeric",
    )

    assert record.value == "not numeric"


def test_bronze_writes_one_structured_record_per_extracted_report():
    executor = BronzeExecutor.__new__(BronzeExecutor)
    executor.context = SimpleNamespace(run_id="run-1")
    executor._gate = MagicMock()
    extractor = MagicMock()
    report = SimpleNamespace(
        report_type="brief",
        data=StockFinancialReportSummary(
            revenue_sales_goods_services={"Năm 2025": "158332318"},
        ),
    )
    extractor.crawl_financial_report_summary.return_value = {"financial_brief": report}
    ingester = MagicMock()
    ingester.ingest.return_value = {"rows": 1}
    result = {"rows_ingested": 0}

    executor._step_financial_report_summary(
        extractor, ingester, "hpg", "batch-1", result
    )

    ingested_records = ingester.ingest.call_args.args[1]
    assert len(ingested_records) == 1
    assert ingested_records[0]["symbol"] == "HPG"
    assert ingested_records[0]["report_type"] == "financial_brief"
    assert json.loads(ingested_records[0]["data_json"])[
        "revenue_sales_goods_services"
    ] == {"Năm 2025": "158332318"}
    assert result["rows_ingested"] == 1


def test_silver_preserves_structured_payload_and_rejects_missing_payload(monkeypatch):
    processor = SilverProcessor.__new__(SilverProcessor)
    processor.logger = MagicMock()
    processor.polars = MagicMock()
    payload = _summary_payload()
    monkeypatch.setattr(
        processor,
        "_read_bronze",
        lambda *_args, **_kwargs: pl.DataFrame({
            "symbol": ["HPG"],
            "report_type": ["financial_brief"],
            "data_json": [payload],
            "_ingest_timestamp": ["2026-11-27T00:00:00Z"],
        }),
    )
    written = {}
    monkeypatch.setattr(
        processor,
        "_write_silver",
        lambda df, table, **_kwargs: written.update(df=df, table=table) or "silver-path",
    )

    result = processor.transform_financial_report("2026-11-27", "run-1")

    assert result["rows_in"] == result["rows_out"] == 1
    assert written["table"] == "fact_financial_report"
    assert json.loads(written["df"]["data_json"][0]) == json.loads(payload)

    monkeypatch.setattr(
        processor,
        "_read_bronze",
        lambda *_args, **_kwargs: pl.DataFrame({
            "symbol": ["HPG"],
            "report_type": ["financial_brief"],
        }),
    )
    with pytest.raises(ValueError, match="missing data_json"):
        processor.transform_financial_report("2026-11-27", "run-2")


def test_silver_skips_legacy_rows_without_payload_but_keeps_new_payload(monkeypatch):
    processor = SilverProcessor.__new__(SilverProcessor)
    processor.logger = MagicMock()
    processor.polars = MagicMock()
    payload = _summary_payload()
    monkeypatch.setattr(
        processor,
        "_read_bronze",
        lambda *_args, **_kwargs: pl.DataFrame({
            "symbol": ["HPG", "HPG"],
            "report_type": ["financial_brief", "financial_brief"],
            "data_json": [None, payload],
            "_ingest_timestamp": ["2026-11-26T00:00:00Z", "2026-11-27T00:00:00Z"],
        }),
    )
    written = {}
    monkeypatch.setattr(
        processor,
        "_write_silver",
        lambda df, table, **_kwargs: written.update(df=df, table=table) or "silver-path",
    )

    result = processor.transform_financial_report("2026-11-27", "run-1")

    assert result["rows_in"] == 2
    assert result["rows_out"] == 1
    assert json.loads(written["df"]["data_json"][0]) == json.loads(payload)
    processor.logger.warning.assert_called_once()


def test_serving_loads_json_payload_and_casts_to_jsonb():
    serving = ServingProcessor.__new__(ServingProcessor)
    serving.logger = MagicMock()
    payload = json.loads(_summary_payload())
    serving._read_silver = MagicMock(return_value=[{
        "symbol": "HPG",
        "report_type": "financial_brief",
        "data_json": json.dumps(payload, ensure_ascii=False),
        "_run_id": "run-1",
        "_ingest_timestamp": "2026-11-27T00:00:00Z",
    }])
    serving._load_staging = MagicMock(return_value=1)
    serving._execute_or_raise = MagicMock()
    serving._count_run = MagicMock(return_value=1)

    result = serving.sync_fact_financial_report("run-1")

    staged = serving._load_staging.call_args.args[1][0]
    assert json.loads(staged["data_json"]) == payload
    sync_sql = serving._execute_or_raise.call_args.args[0]
    assert "data_json::JSONB" in sync_sql
    assert result["rows_in"] == result["rows_out"] == 1


def test_financial_report_schema_and_migration_define_json_payload():
    bronze_schema = get_bronze_table("financial_report_summary").to_polars_schema()
    silver_schema = get_silver_table("fact_financial_report").to_polars_schema()
    create_migration = open(
        "flows/sql/migrations/V3__create_normalized_tables.sql",
        encoding="utf-8",
    ).read()
    upgrade_migration = open(
        "flows/sql/migrations/V6__financial_report_payload_jsonb.sql",
        encoding="utf-8",
    ).read()

    assert "data_json" in bronze_schema
    assert "data_json" in silver_schema
    assert "data_json            JSONB" in create_migration
    assert "jsonb_typeof(data_json) = 'object'" in create_migration
    assert "ALTER COLUMN data_json TYPE JSONB" in upgrade_migration
