from pathlib import Path
import re
from unittest.mock import MagicMock

import pytest

from flows.cophieu68_deploy_full_pipeline.serving import (
    ServingExecutor,
    ServingProcessor,
)
from flows.cophieu68_deploy_full_pipeline.schema.schema_registry import get_gold_table
import polars as pl


@pytest.fixture
def processor():
    instance = ServingProcessor.__new__(ServingProcessor)
    instance.pg = MagicMock()
    instance.logger = MagicMock()
    return instance


def test_apply_migrations_executes_version_order_and_preserves_full_sql(
    processor, tmp_path, monkeypatch
):
    migrations = {
        "V10__later.sql": "SELECT 10;\nDO $$ BEGIN PERFORM 1; END $$;",
        "V2__middle.sql": "SELECT 2;",
        "V1__first.sql": "SELECT 1;",
    }
    for filename, sql in migrations.items():
        (tmp_path / filename).write_text(sql, encoding="utf-8")
    monkeypatch.setattr(ServingProcessor, "MIGRATIONS_DIR", tmp_path)
    processor.pg.execute.return_value = {"ok": True}

    applied = processor.apply_migrations()

    assert applied == ["V1__first.sql", "V2__middle.sql", "V10__later.sql"]
    assert [call.args[0] for call in processor.pg.execute.call_args_list] == [
        "SELECT 1;",
        "SELECT 2;",
        "SELECT 10;\nDO $$ BEGIN PERFORM 1; END $$;",
    ]


def test_apply_migrations_stops_after_failure(processor, tmp_path, monkeypatch):
    for filename in ("V1__first.sql", "V2__broken.sql", "V3__later.sql"):
        (tmp_path / filename).write_text("SELECT 1;", encoding="utf-8")
    monkeypatch.setattr(ServingProcessor, "MIGRATIONS_DIR", tmp_path)
    processor.pg.execute.side_effect = [
        {"ok": True},
        {"ok": False, "error": "migration error"},
    ]

    with pytest.raises(RuntimeError, match="V2__broken.sql.*migration error"):
        processor.apply_migrations()

    assert processor.pg.execute.call_count == 2


def test_run_all_applies_migrations_before_table_sync(processor, monkeypatch):
    events = []
    monkeypatch.setattr(
        processor,
        "apply_migrations",
        lambda: events.append("migrations") or ["V1__create_schemas.sql"],
    )
    sync_methods = (
        "sync_fact_stock_price",
        "sync_dim_company",
        "sync_fact_financial_metrics",
        "sync_fact_business_plan",
        "sync_dim_industry",
        "sync_dim_market_type",
        "sync_fact_financial_report",
    )
    for name in sync_methods:
        monkeypatch.setattr(
            processor,
            name,
            lambda run_id, name=name: events.append(name)
            or {"rows_in": 0, "rows_out": 0},
        )

    processor.run_all("run-1")

    assert events[0] == "migrations"


def test_load_staging_projects_only_declared_columns(processor):
    processor.pg.execute.return_value = {"ok": True}
    processor.pg.bulk_insert.return_value = {"ok": True, "inserted_count": 1}
    record = {
        "company_key": "key-1",
        "symbol": "FPT",
        "full_name": "Company",
        "current_price": "100",
        "ingest_date": "2026-11-27",
    }

    inserted = processor._load_staging("dim_company", [record])

    assert inserted == 1
    processor.pg.execute.assert_called_once_with(
        "TRUNCATE TABLE staging.dim_company", None
    )
    processor.pg.bulk_insert.assert_called_once_with(
        "staging.dim_company",
        [{"company_key": "key-1", "symbol": "FPT", "full_name": "Company"}],
    )
    processor.logger.info.assert_any_call(
        "[Serving] Ignoring Silver columns not consumed by staging.%s: %s",
        "dim_company",
        ["current_price", "ingest_date"],
    )


@pytest.mark.parametrize(
    ("table", "record", "expected"),
    [
        (
            "fact_financial_metrics",
            {"financial_ratio_key": "key-1", "symbol": "FPT", "eps_power": "4"},
            {"financial_ratio_key": "key-1", "symbol": "FPT"},
        ),
        (
            "dim_industry",
            {"industry_sk": "industry-1", "industry_code": "01", "symbol": "FPT"},
            {"industry_sk": "industry-1", "industry_code": "01"},
        ),
        (
            "dim_market_type",
            {"market_key": "market-1", "market_type_code": "HOSE", "symbol": "FPT"},
            {"market_key": "market-1", "market_type_code": "HOSE"},
        ),
    ],
)
def test_load_staging_drops_silver_fields_not_in_staging_contract(
    processor, table, record, expected
):
    processor.pg.execute.return_value = {"ok": True}
    processor.pg.bulk_insert.return_value = {"ok": True, "inserted_count": 1}

    processor._load_staging(table, [record])

    processor.pg.bulk_insert.assert_called_once_with(
        f"staging.{table}",
        [expected],
    )


def test_staging_column_contract_matches_migration_ddl(processor):
    migration = Path("flows/sql/migrations/V2__create_staging_tables.sql").read_text(
        encoding="utf-8"
    )

    for table, allowed_columns in processor._STAGING_COLUMNS.items():
        match = re.search(
            rf"CREATE TABLE IF NOT EXISTS staging\.{re.escape(table)}\s*\((.*?)\n\);",
            migration,
            re.DOTALL,
        )
        assert match is not None, f"staging.{table} missing from V2 migration"
        ddl_columns = set(
            re.findall(r"^\s*([a-z0-9_]+)\s+\w", match.group(1), re.MULTILINE)
        )
        assert set(allowed_columns) <= ddl_columns


@pytest.mark.parametrize("table", ["fact_income_statement", "fact_balance_sheet"])
def test_financial_statement_gold_schema_matches_standard_metric_migration(table):
    migration = Path(
        "flows/sql/migrations/V7__standard_financial_statement_metrics.sql"
    ).read_text(encoding="utf-8")
    match = re.search(
        rf"CREATE TABLE IF NOT EXISTS normalized\.{re.escape(table)}\s*\((.*?)\n\);",
        migration,
        re.DOTALL,
    )
    assert match is not None
    migration_columns = set(
        re.findall(r"^\s*([a-z0-9_]+)\s+\w", match.group(1), re.MULTILINE)
    )
    gold_columns = {column.name for column in get_gold_table(table).columns}

    assert migration_columns == gold_columns


def test_load_staging_raises_when_truncate_fails(processor):
    processor.pg.execute.return_value = {"ok": False, "error": "table missing"}

    with pytest.raises(RuntimeError, match="Truncate staging.dim_company.*table missing"):
        processor._load_staging("dim_company", [{"symbol": "FPT"}])

    processor.pg.bulk_insert.assert_not_called()


def test_load_staging_raises_when_insert_fails(processor):
    processor.pg.execute.return_value = {"ok": True}
    processor.pg.bulk_insert.return_value = {
        "ok": False,
        "inserted_count": 0,
        "error": "column current_price does not exist",
    }

    with pytest.raises(
        RuntimeError,
        match="Insert into staging.dim_company failed.*current_price",
    ):
        processor._load_staging(
            "dim_company",
            [{"symbol": "FPT", "current_price": "100"}],
        )


def test_load_staging_rejects_partial_insert_count(processor):
    processor.pg.execute.return_value = {"ok": True}
    processor.pg.bulk_insert.return_value = {"ok": True, "inserted_count": 0}

    with pytest.raises(RuntimeError, match="reported 0 rows; expected 1"):
        processor._load_staging("dim_company", [{"symbol": "FPT"}])


def test_execute_or_raise_surfaces_postgres_errors(processor):
    processor.pg.execute.return_value = {"ok": False, "error": "relation missing"}

    with pytest.raises(RuntimeError, match="Sync normalized.dim_company.*relation missing"):
        processor._execute_or_raise(
            "INSERT INTO normalized.dim_company ...",
            {"run_id": "run-1"},
            "Sync normalized.dim_company",
        )


def test_serving_executor_propagates_table_errors(monkeypatch):
    context = MagicMock()
    context.run_id = "run-1"
    config = MagicMock()
    config.pg_conn_params = {}
    config.polars_build_params = {}
    config.lakehouse_base = "s3://lakehouse"
    pg_writer = MagicMock()
    monkeypatch.setattr(
        "flows.cophieu68_deploy_full_pipeline.serving.build_pg_writer",
        lambda **kwargs: pg_writer,
    )
    monkeypatch.setattr(
        "flows.cophieu68_deploy_full_pipeline.serving.build_polars_engine",
        lambda **kwargs: MagicMock(),
    )
    monkeypatch.setattr(
        ServingProcessor,
        "run_all",
        lambda self, run_id: {
            "tables": {"dim_company": {"error": "insert failed"}},
            "total_rows_out": 0,
            "errors": 1,
        },
    )

    executor = ServingExecutor(context, config)

    with pytest.raises(RuntimeError, match="Serving sync failed for 1 table.*dim_company"):
        executor.execute()

    pg_writer.close.assert_called_once()
    context.error_log.add.assert_called_once()


def test_count_run_returns_count(processor):
    processor.pg.query.return_value = {"ok": True, "results": [{"n": 3}]}

    assert processor._count_run("normalized.dim_industry", "run-1") == 3


@pytest.mark.parametrize(
    ("method_name", "table"),
    [
        ("sync_fact_income_statement", "fact_income_statement"),
        ("sync_fact_balance_sheet", "fact_balance_sheet"),
    ],
)
def test_financial_statement_serving_upserts_metric_rows(processor, method_name, table):
    processor._read_silver = MagicMock(return_value=[{
        "metric_key": "metric-hash",
        "symbol": "ACB",
        "report_type": "quarter",
        "year": "2026",
        "period": "Q3",
        "source_indicator": "Chỉ tiêu ngoài mapping",
        "source_value": "raw-value",
        "metric_value": None,
    }])
    processor._load_staging = MagicMock(return_value=1)
    processor._execute_or_raise = MagicMock()
    processor._count_run = MagicMock(return_value=1)

    result = getattr(processor, method_name)("run-1")

    sql = processor._execute_or_raise.call_args.args[0]
    assert "metric_key" in sql
    assert "source_indicator" in sql
    assert "source_value" in sql
    assert "metric_value" in sql
    assert "ON CONFLICT (metric_key)" in sql
    assert "ON CONFLICT (symbol, report_type, period)" not in sql
    assert "revenue" not in processor._STAGING_COLUMNS[table]
    assert result["rows_in"] == result["rows_out"] == 1


def test_count_run_surfaces_query_error(processor):
    processor.pg.query.return_value = {
        "ok": False,
        "error": 'relation "normalized.dim_industry" does not exist',
        "results": [],
    }

    with pytest.raises(RuntimeError, match="relation"):
        processor._count_run("normalized.dim_industry", "run-1")


def test_count_run_rejects_empty_results(processor):
    processor.pg.query.return_value = {"ok": True, "results": []}

    with pytest.raises(RuntimeError, match="returned no rows"):
        processor._count_run("normalized.dim_industry", "run-1")


def test_read_silver_filters_out_rows_from_previous_runs(processor):
    processor.base = "s3://lakehouse"
    processor.polars = MagicMock()
    processor.polars.read_parquet.return_value = pl.DataFrame({
        "symbol": ["FPT", "HPG"],
        "report_type": ["financial_brief", "financial_brief"],
        "data_json": [None, '{"equity":{"Năm 2025":"1"}}'],
        "_pipeline_run_id": ["run-old", "run-current"],
    })

    records = processor._read_silver("fact_financial_report", "run-current")

    assert records is not None
    assert len(records) == 1
    assert records[0]["symbol"] == "HPG"
    assert records[0]["_pipeline_run_id"] == "run-current"
    processor.polars.read_parquet.assert_called_once_with(
        "s3://lakehouse/silver/fact_financial_report/**/*.parquet",
        allow_missing_columns=True,
    )


def test_read_silver_returns_none_if_only_stale_run_exists(processor):
    processor.base = "s3://lakehouse"
    processor.polars = MagicMock()
    processor.polars.read_parquet.return_value = pl.DataFrame({
        "symbol": ["FPT"],
        "_pipeline_run_id": ["run-old"],
    })

    assert processor._read_silver("dim_company", "run-current") is None


def test_read_silver_treats_empty_parquet_glob_as_no_data(processor):
    processor.base = "s3://lakehouse"
    processor.polars = MagicMock()
    processor.polars.read_parquet.side_effect = pl.exceptions.ComputeError(
        "expected at least 1 source"
    )

    assert processor._read_silver("fact_business_plan", "run-current") is None
    processor.logger.info.assert_called_once_with(
        "[Serving] Skip silver/%s: no Parquet files found",
        "fact_business_plan",
    )
    processor.logger.warning.assert_not_called()


def test_read_silver_surfaces_parquet_read_errors(processor):
    processor.base = "s3://lakehouse"
    processor.polars = MagicMock()
    processor.polars.read_parquet.side_effect = pl.exceptions.ComputeError(
        "invalid Parquet footer"
    )

    with pytest.raises(
        RuntimeError,
        match="Could not read silver/fact_business_plan.*invalid Parquet footer",
    ):
        processor._read_silver("fact_business_plan", "run-current")
