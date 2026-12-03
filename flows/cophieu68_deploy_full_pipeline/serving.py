"""
serving.py — Serving Phase
===========================
Silver Parquet (MinIO) → staging PostgreSQL → normalized PostgreSQL.

Luồng mỗi bảng:
  1. PolarsEngine.read_parquet() → list of dicts (all str)
  2. TRUNCATE + bulk INSERT vào staging.<table>
  3. SQL upsert staging → normalized.<table>
"""
from __future__ import annotations
import json
from pathlib import Path
import polars as pl
from typing import Any, Dict, List, Optional

from platforms.factory.client_factory import build_polars_engine, build_pg_writer
from shared.logger.logger_setup import logger_manager
from shared.telemetry import RECORDS_PROCESSED, span

from flows.common.base_config import BasePipelineConfig, BaseExecutor
from flows.common.context import ExecutionContext
from flows.cophieu68_deploy_full_pipeline.ingestion.dto.extract_models import (
    norm_numeric,
    norm_date,
)


class ServingProcessor:
    """Silver Parquet (MinIO) → upsert PostgreSQL normalized tables."""

    STAGING    = "staging"
    NORMALIZED = "normalized"
    MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "sql" / "migrations"
    _STAGING_COLUMNS: Dict[str, tuple[str, ...]] = {
        "fact_stock_price": (
            "trade_key", "symbol", "date", "close_price", "open_price",
            "high_price", "low_price", "volume", "foreign_buy", "foreign_sell",
            "foreign_value", "year", "month", "_ingested_at",
            "_pipeline_run_id", "_ingest_timestamp", "_batch_id", "_run_id",
            "_dq_status", "_dq_errors",
        ),
        "dim_company": (
            "company_key", "symbol", "full_name", "english_name", "short_name",
            "address", "phone_number", "fax", "website", "email_address",
            "established_date", "listed_date", "listed_volume_initial",
            "listed_volume", "circulating_volume", "market_capitalization",
            "foreign_buy", "foreign_ownership", "effective_date", "_row_hash",
            "_ingested_at", "_pipeline_run_id", "_ingest_timestamp",
            "_batch_id", "_run_id",
        ),
        "fact_financial_metrics": (
            "financial_ratio_key", "symbol", "reference_price", "open_price",
            "high_price", "low_price", "volume", "book_value", "eps", "pe",
            "pb", "roe", "roa", "beta", "market_cap", "listed_volume",
            "avg_volume_52w", "debt", "equity",
            "debt_to_equity", "equity_to_assets", "cash", "_ingested_at",
            "_pipeline_run_id", "_ingest_timestamp", "_batch_id", "_run_id",
        ),
        "fact_business_plan": (
            "plan_key", "symbol", "year", "plan_revenue", "pass_revenue",
            "plan_profit", "pass_profit", "_ingested_at", "_pipeline_run_id",
            "_ingest_timestamp", "_batch_id", "_run_id",
        ),
        "fact_income_statement": (
            "metric_key", "symbol", "report_type", "year", "period",
            "time_report_type", "source_period", "source_indicator",
            "source_value", "metric_code", "metric_name_en", "metric_group",
            "metric_value", "currency", "unit", "_ingested_at",
            "_pipeline_run_id", "_ingest_timestamp", "_batch_id", "_run_id",
        ),
        "fact_balance_sheet": (
            "metric_key", "symbol", "report_type", "year", "period",
            "time_report_type", "source_period", "source_indicator",
            "source_value", "metric_code", "metric_name_en", "metric_group",
            "metric_value", "currency", "unit", "_ingested_at",
            "_pipeline_run_id", "_ingest_timestamp", "_batch_id", "_run_id",
        ),
        "dim_industry": (
            "industry_sk", "industry_code", "industry_name", "effective_date",
            "_row_hash", "_ingested_at", "_pipeline_run_id",
            "_ingest_timestamp", "_batch_id", "_run_id",
        ),
        "dim_market_type": (
            "market_key", "market_type_code", "market_type_name",
            "_ingested_at", "_pipeline_run_id", "_ingest_timestamp",
            "_batch_id", "_run_id",
        ),
        "financial_report_summary": (
            "_batch_id", "_run_id", "_ingest_timestamp", "ingest_date",
            "symbol", "report_type", "data_json", "_dq_status", "_dq_errors",
            "_loaded_at",
        ),
    }

    # Cột số cần normalize trước khi load staging (per table)
    _NUMERIC_COLS: Dict[str, List[str]] = {
        "fact_stock_price":       ["close_price", "open_price", "high_price", "low_price",
                                   "volume", "foreign_buy", "foreign_sell", "foreign_value"],
        "fact_financial_metrics": ["reference_price", "open_price", "high_price", "low_price",
                                   "volume", "book_value", "eps", "pe", "pb", "roe", "roa",
                                   "beta", "market_cap", "listed_volume", "avg_volume_52w",
                                   "debt", "equity", "debt_to_equity", "equity_to_assets", "cash"],
        "fact_business_plan":     ["plan_revenue", "pass_revenue", "plan_profit", "pass_profit"],
        "fact_income_statement":  ["metric_value"],
        "fact_balance_sheet":     ["metric_value"],
        "dim_company":            ["listed_volume_initial", "listed_volume",
                                   "circulating_volume", "market_capitalization"],
    }

    # Cột ngày cần normalize về ISO YYYY-MM-DD (per table)
    _DATE_COLS: Dict[str, List[str]] = {
        "fact_stock_price":  ["date"],
        "dim_company":       ["established_date", "listed_date", "effective_date"],
        "dim_industry":      ["effective_date"],
    }

    def __init__(
        self,
        pg_writer,
        polars_engine,
        lakehouse_base: str = "s3://lakehouse",
        logger=None,
    ) -> None:
        self.pg     = pg_writer
        self.polars = polars_engine
        self.base   = lakehouse_base.rstrip("/")
        self.logger = logger or logger_manager.get_logger(__name__)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _stg(self, name: str) -> str:
        return f"{self.STAGING}.{name}"

    def _norm(self, name: str) -> str:
        return f"{self.NORMALIZED}.{name}"

    def _execute_or_raise(
        self,
        sql: str,
        params: Optional[Dict[str, Any]],
        operation: str,
    ) -> None:
        result = self.pg.execute(sql, params)
        if not result.get("ok"):
            raise RuntimeError(
                f"{operation} failed: "
                f"{result.get('error', 'unknown PostgreSQL error')}"
            )

    def read_migrations(self) -> List[tuple[str, str]]:
        """Read versioned SQL migration files in ascending order."""
        migration_files = sorted(
            self.MIGRATIONS_DIR.glob("V*__*.sql"),
            key=lambda path: int(path.name[1:path.name.index("__")]),
        )
        if not migration_files:
            raise FileNotFoundError(
                f"No SQL migrations found in {self.MIGRATIONS_DIR}"
            )

        migrations: List[tuple[str, str]] = []
        for migration_path in migration_files:
            try:
                sql = migration_path.read_text(encoding="utf-8")
            except OSError as exc:
                raise RuntimeError(
                    f"Could not read SQL migration {migration_path}"
                ) from exc
            if not sql.strip():
                raise RuntimeError(f"SQL migration {migration_path.name} is empty")
            migrations.append((migration_path.name, sql))

        return migrations

    def apply_migrations(self) -> List[str]:
        """Execute all loaded migration scripts in order, failing fast."""
        applied: List[str] = []
        for migration_name, sql in self.read_migrations():
            result = self.pg.execute(sql)
            if not result.get("ok"):
                raise RuntimeError(
                    f"SQL migration {migration_name} failed: "
                    f"{result.get('error', 'unknown PostgreSQL error')}"
                )
            applied.append(migration_name)
            self.logger.info("[Serving] Applied SQL migration %s", migration_name)

        return applied

    def _read_silver(
        self,
        silver_table: str,
        run_id: str,
    ) -> Optional[List[Dict[str, Any]]]:
        """Đọc silver/<table>/**/*.parquet → list of dicts (all str), normalize số + ngày."""


        path = f"{self.base}/silver/{silver_table}/**/*.parquet"
        try:
            df = self.polars.read_parquet(
                path,
                allow_missing_columns=silver_table == "fact_financial_report",
            )
            if df.is_empty():
                return None
            if "_pipeline_run_id" not in df.columns:
                self.logger.warning(
                    "[Serving] Skip silver/%s: missing _pipeline_run_id",
                    silver_table,
                )
                return None
            df = df.filter(pl.col("_pipeline_run_id").cast(pl.Utf8) == run_id)
            if df.is_empty():
                self.logger.info(
                    "[Serving] Skip silver/%s: no rows for run_id=%s",
                    silver_table,
                    run_id,
                )
                return None
            str_exprs = [pl.col(c).cast(pl.Utf8, strict=False).alias(c) for c in df.columns]
            df = df.with_columns(str_exprs)
            records = df.to_pandas().where(lambda x: x.notna(), None).to_dict("records")
        except FileNotFoundError:
            self.logger.info(
                "[Serving] Skip silver/%s: no Parquet files found",
                silver_table,
            )
            return None
        except pl.exceptions.ComputeError as exc:
            if "expected at least 1 source" in str(exc).casefold():
                self.logger.info(
                    "[Serving] Skip silver/%s: no Parquet files found",
                    silver_table,
                )
                return None
            raise RuntimeError(
                f"Could not read silver/{silver_table} from {path}: {exc}"
            ) from exc
        except Exception as exc:
            raise RuntimeError(
                f"Could not read silver/{silver_table} from {path}: {exc}"
            ) from exc

        # Normalize số và ngày ngay tại đây (dùng helpers từ dto layer)
        num_cols = set(self._NUMERIC_COLS.get(silver_table, []))
        date_cols = set(self._DATE_COLS.get(silver_table, []))
        if not num_cols and not date_cols:
            return records

        cleaned = []
        for rec in records:
            r = dict(rec)
            for col in num_cols.intersection(r):
                r[col] = norm_numeric(r[col])
            for col in date_cols.intersection(r):
                r[col] = norm_date(r[col])
            cleaned.append(r)
        return cleaned

    def _load_staging(self, table: str, records: List[Dict[str, Any]]) -> int:
        """TRUNCATE + bulk INSERT records vào staging.{table}."""
        allowed_columns = self._STAGING_COLUMNS.get(table)
        if allowed_columns is None:
            raise ValueError(f"No staging column contract configured for {table}")

        provided_columns = set().union(*(record.keys() for record in records))
        insert_columns = [
            column for column in allowed_columns if column in provided_columns
        ]
        if not insert_columns:
            raise ValueError(f"No recognized columns provided for staging.{table}")

        ignored_columns = provided_columns.difference(allowed_columns)
        if ignored_columns:
            self.logger.info(
                "[Serving] Ignoring Silver columns not consumed by staging.%s: %s",
                table,
                sorted(ignored_columns),
            )
        staging_records = [
            {column: record.get(column) for column in insert_columns}
            for record in records
        ]

        truncate_sql = f"TRUNCATE TABLE {self._stg(table)}"
        self._execute_or_raise(
            truncate_sql,
            None,
            f"Truncate staging.{table}",
        )
        res = self.pg.bulk_insert(self._stg(table), staging_records)
        if not res.get("ok"):
            raise RuntimeError(
                f"Insert into staging.{table} failed: "
                f"{res.get('error', 'unknown PostgreSQL error')}"
            )
        count = res.get("inserted_count")
        if count != len(staging_records):
            raise RuntimeError(
                f"Insert into staging.{table} reported {count} rows; "
                f"expected {len(staging_records)}"
            )
        self.logger.info("[Serving] Loaded %d rows → staging.%s", count, table)
        return count

    # ------------------------------------------------------------------
    # Per-table: staging → normalized
    # ------------------------------------------------------------------

    def sync_fact_stock_price(self, run_id: str) -> Dict[str, Any]:
        """
        Sync fact_stock_price từ staging sang normalized (Partitioned Table).
        
        [ST07 Optimization]:
        ON CONFLICT sử dụng Composite Key (trade_key, trade_date) đúng theo
        ràng buộc Declarative Range Partitioning của PostgreSQL V4 migration.
        """
        records = self._read_silver("fact_stock_price", run_id)
        if not records:
            return {"rows_in": 0, "rows_out": 0, "table": "fact_stock_price"}
        rows_in = self._load_staging("fact_stock_price", records)
        
        sql = f"""
        INSERT INTO {self._norm("fact_stock_price")}
            (trade_key, symbol, trade_date, close_price, open_price,
             high_price, low_price, volume, foreign_buy, foreign_sell,
             foreign_net_value, year, month, _ingested_at, _pipeline_run_id)
        SELECT DISTINCT ON (trade_key, NULLIF("date",'None')::DATE)
            trade_key,
            UPPER(symbol),
            NULLIF("date",'None')::DATE,
            NULLIF(close_price,'None')::NUMERIC(15,2),
            NULLIF(open_price,'None')::NUMERIC(15,2),
            NULLIF(high_price,'None')::NUMERIC(15,2),
            NULLIF(low_price,'None')::NUMERIC(15,2),
            NULLIF(volume,'None')::BIGINT,
            NULLIF(foreign_buy,'None')::BIGINT,
            NULLIF(foreign_sell,'None')::BIGINT,
            NULLIF(foreign_value,'None')::NUMERIC(20,2),
            EXTRACT(YEAR  FROM NULLIF("date",'None')::DATE)::SMALLINT,
            EXTRACT(MONTH FROM NULLIF("date",'None')::DATE)::SMALLINT,
            NOW(), %(run_id)s
        FROM {self._stg("fact_stock_price")}
        WHERE symbol    IS NOT NULL AND symbol    != 'None'
          AND "date"    IS NOT NULL AND "date"    != 'None'
          AND trade_key IS NOT NULL AND trade_key != 'None'
          AND NULLIF(close_price,'None')::NUMERIC > 0
        ORDER BY trade_key, NULLIF("date",'None')::DATE, _ingest_timestamp DESC NULLS LAST
        -- [ST07 Partition Conflict Resolution]:
        ON CONFLICT (trade_key, trade_date) DO UPDATE SET
            close_price=EXCLUDED.close_price, open_price=EXCLUDED.open_price,
            high_price=EXCLUDED.high_price,   low_price=EXCLUDED.low_price,
            volume=EXCLUDED.volume,           _ingested_at=EXCLUDED._ingested_at,
            _pipeline_run_id=EXCLUDED._pipeline_run_id
        """
        self._execute_or_raise(
            sql, {"run_id": run_id}, "Sync normalized.fact_stock_price"
        )
        rows_out = self._count_run(self._norm("fact_stock_price"), run_id)
        return {"rows_in": rows_in, "rows_out": rows_out, "table": "fact_stock_price"}

    def sync_dim_company(self, run_id: str) -> Dict[str, Any]:
        """
        Sync dim_company từ staging sang normalized qua SCD Type 2 Procedure.
        
        [ST07 Optimization]:
        Gọi Stored Procedure sp_merge_dim_company_scd2 để xử lý atomic merge,
        bảo toàn lịch sử thay đổi và tối ưu round-trip DB.
        """
        records = self._read_silver("dim_company", run_id)
        if not records:
            return {"rows_in": 0, "rows_out": 0, "table": "dim_company"}
        rows_in = self._load_staging("dim_company", records)
        
        # Thực thi Stored Procedure SCD2
        call_sql = "CALL normalized.sp_merge_dim_company_scd2(%(run_id)s);"
        self._execute_or_raise(
            call_sql, {"run_id": run_id}, "Run dim_company SCD2 procedure"
        )
            
        rows_out = self._count_run(self._norm("dim_company"), run_id)
        return {"rows_in": rows_in, "rows_out": rows_out, "table": "dim_company"}

    def sync_fact_financial_metrics(self, run_id: str) -> Dict[str, Any]:
        records = self._read_silver("fact_financial_metrics", run_id)
        if not records:
            return {"rows_in": 0, "rows_out": 0, "table": "fact_financial_metrics"}
        rows_in = self._load_staging("fact_financial_metrics", records)
        sql = f"""
        INSERT INTO {self._norm("fact_financial_metrics")}
            (financial_ratio_key, symbol, reference_price, open_price,
             high_price, low_price, volume, book_value, eps, pe, pb,
             roe, roa, beta, market_cap, listed_volume, avg_volume_52w,
             debt, equity, debt_to_equity, equity_to_assets, cash,
             update_time, _ingested_at, _pipeline_run_id)
        SELECT DISTINCT ON (financial_ratio_key)
            financial_ratio_key, UPPER(symbol),
            NULLIF(reference_price,'None')::NUMERIC(15,2),
            NULLIF(open_price,'None')::NUMERIC(15,2),
            NULLIF(high_price,'None')::NUMERIC(15,2),
            NULLIF(low_price,'None')::NUMERIC(15,2),
            NULLIF(volume,'None')::BIGINT,
            NULLIF(book_value,'None')::NUMERIC(15,2),
            NULLIF(eps,'None')::NUMERIC(15,4),
            NULLIF(pe,'None')::NUMERIC(10,2),
            NULLIF(pb,'None')::NUMERIC(10,2),
            NULLIF(roe,'None')::NUMERIC(10,4),
            NULLIF(roa,'None')::NUMERIC(10,4),
            NULLIF(beta,'None')::NUMERIC(10,4),
            NULLIF(market_cap,'None')::NUMERIC(25,2),
            NULLIF(listed_volume,'None')::BIGINT,
            NULLIF(avg_volume_52w,'None')::BIGINT,
            NULLIF(debt,'None')::NUMERIC(20,2),
            NULLIF(equity,'None')::NUMERIC(20,2),
            NULLIF(debt_to_equity,'None')::NUMERIC(10,4),
            NULLIF(equity_to_assets,'None')::NUMERIC(10,4),
            NULLIF(cash,'None')::NUMERIC(20,2),
            NOW(), NOW(), %(run_id)s
        FROM {self._stg("fact_financial_metrics")}
        WHERE symbol IS NOT NULL AND symbol != 'None'
          AND financial_ratio_key IS NOT NULL AND financial_ratio_key != 'None'
        ORDER BY financial_ratio_key, _ingest_timestamp DESC NULLS LAST
        ON CONFLICT (financial_ratio_key) DO UPDATE SET
            eps=EXCLUDED.eps, pe=EXCLUDED.pe, pb=EXCLUDED.pb,
            roe=EXCLUDED.roe, roa=EXCLUDED.roa, market_cap=EXCLUDED.market_cap,
            _ingested_at=EXCLUDED._ingested_at, _pipeline_run_id=EXCLUDED._pipeline_run_id
        """
        self._execute_or_raise(
            sql, {"run_id": run_id}, "Sync normalized.fact_financial_metrics"
        )
        rows_out = self._count_run(self._norm("fact_financial_metrics"), run_id)
        return {"rows_in": rows_in, "rows_out": rows_out, "table": "fact_financial_metrics"}

    def sync_fact_business_plan(self, run_id: str) -> Dict[str, Any]:
        records = self._read_silver("fact_business_plan", run_id)
        if not records:
            return {"rows_in": 0, "rows_out": 0, "table": "fact_business_plan"}
        rows_in = self._load_staging("fact_business_plan", records)
        sql = f"""
        INSERT INTO {self._norm("fact_business_plan")}
            (plan_key, symbol, year, plan_revenue, pass_revenue,
             plan_profit, pass_profit,
             revenue_completion_rate, profit_completion_rate,
             update_time, _ingested_at, _pipeline_run_id)
        SELECT DISTINCT ON (plan_key)
            plan_key, UPPER(symbol),
            NULLIF(year,'None')::SMALLINT,
            NULLIF(plan_revenue,'None')::NUMERIC(20,2),
            NULLIF(pass_revenue,'None')::NUMERIC(20,2),
            NULLIF(plan_profit,'None')::NUMERIC(20,2),
            NULLIF(pass_profit,'None')::NUMERIC(20,2),
            CASE WHEN NULLIF(plan_revenue,'None')::NUMERIC > 0
                 THEN ROUND(NULLIF(pass_revenue,'None')::NUMERIC /
                            NULLIF(plan_revenue,'None')::NUMERIC, 4) END,
            CASE WHEN NULLIF(plan_profit,'None')::NUMERIC > 0
                 THEN ROUND(NULLIF(pass_profit,'None')::NUMERIC /
                            NULLIF(plan_profit,'None')::NUMERIC, 4) END,
            NOW(), NOW(), %(run_id)s
        FROM {self._stg("fact_business_plan")}
        WHERE symbol IS NOT NULL AND symbol != 'None'
          AND plan_key IS NOT NULL AND plan_key != 'None'
          AND NULLIF(year,'None') IS NOT NULL
        ORDER BY plan_key, _ingest_timestamp DESC NULLS LAST
        ON CONFLICT (plan_key) DO UPDATE SET
            plan_revenue=EXCLUDED.plan_revenue, pass_revenue=EXCLUDED.pass_revenue,
            plan_profit=EXCLUDED.plan_profit,   pass_profit=EXCLUDED.pass_profit,
            revenue_completion_rate=EXCLUDED.revenue_completion_rate,
            profit_completion_rate=EXCLUDED.profit_completion_rate,
            update_time=EXCLUDED.update_time,
            _ingested_at=EXCLUDED._ingested_at, _pipeline_run_id=EXCLUDED._pipeline_run_id
        """
        self._execute_or_raise(
            sql, {"run_id": run_id}, "Sync normalized.fact_business_plan"
        )
        rows_out = self._count_run(self._norm("fact_business_plan"), run_id)
        return {"rows_in": rows_in, "rows_out": rows_out, "table": "fact_business_plan"}

    def sync_fact_income_statement(self, run_id: str) -> Dict[str, Any]:
        records = self._read_silver("fact_income_statement", run_id)
        if not records:
            return {"rows_in": 0, "rows_out": 0, "table": "fact_income_statement"}
        rows_in = self._load_staging("fact_income_statement", records)
        sql = f"""
        INSERT INTO {self._norm("fact_income_statement")}
            (metric_key, symbol, report_type, year, period, time_report_type,
             source_period, source_indicator, source_value, metric_code,
             metric_name_en, metric_group, metric_value, currency, unit,
             _ingested_at, _pipeline_run_id)
        SELECT DISTINCT ON (metric_key)
            metric_key, UPPER(symbol), report_type,
            NULLIF(year, 'None')::INTEGER, period, time_report_type,
            source_period, source_indicator, source_value, metric_code,
            metric_name_en, metric_group,
            NULLIF(metric_value, 'None')::NUMERIC(24,6),
            currency, unit,
            NOW(), %(run_id)s
        FROM {self._stg("fact_income_statement")}
        WHERE symbol IS NOT NULL AND symbol NOT IN ('', 'None')
          AND report_type IS NOT NULL AND report_type NOT IN ('', 'None')
          AND period IS NOT NULL AND period NOT IN ('', 'None')
          AND source_indicator IS NOT NULL AND source_indicator NOT IN ('', 'None')
          AND metric_key IS NOT NULL AND metric_key NOT IN ('', 'None')
        ORDER BY metric_key,
                 _ingest_timestamp DESC NULLS LAST
        ON CONFLICT (metric_key) DO UPDATE SET
            symbol=EXCLUDED.symbol, report_type=EXCLUDED.report_type,
            year=EXCLUDED.year, period=EXCLUDED.period,
            time_report_type=EXCLUDED.time_report_type,
            source_period=EXCLUDED.source_period,
            source_indicator=EXCLUDED.source_indicator,
            source_value=EXCLUDED.source_value, metric_code=EXCLUDED.metric_code,
            metric_name_en=EXCLUDED.metric_name_en,
            metric_group=EXCLUDED.metric_group,
            metric_value=EXCLUDED.metric_value, currency=EXCLUDED.currency,
            unit=EXCLUDED.unit,
            _ingested_at=EXCLUDED._ingested_at,
            _pipeline_run_id=EXCLUDED._pipeline_run_id
        """
        self._execute_or_raise(
            sql, {"run_id": run_id}, "Sync normalized.fact_income_statement"
        )
        rows_out = self._count_run(self._norm("fact_income_statement"), run_id)
        return {"rows_in": rows_in, "rows_out": rows_out, "table": "fact_income_statement"}

    def sync_fact_balance_sheet(self, run_id: str) -> Dict[str, Any]:
        records = self._read_silver("fact_balance_sheet", run_id)
        if not records:
            return {"rows_in": 0, "rows_out": 0, "table": "fact_balance_sheet"}
        rows_in = self._load_staging("fact_balance_sheet", records)
        sql = f"""
        INSERT INTO {self._norm("fact_balance_sheet")}
            (metric_key, symbol, report_type, year, period, time_report_type,
             source_period, source_indicator, source_value, metric_code,
             metric_name_en, metric_group, metric_value, currency, unit,
             _ingested_at, _pipeline_run_id)
        SELECT DISTINCT ON (metric_key)
            metric_key, UPPER(symbol), report_type,
            NULLIF(year, 'None')::INTEGER, period, time_report_type,
            source_period, source_indicator, source_value, metric_code,
            metric_name_en, metric_group,
            NULLIF(metric_value, 'None')::NUMERIC(24,6),
            currency, unit,
            NOW(), %(run_id)s
        FROM {self._stg("fact_balance_sheet")}
        WHERE symbol IS NOT NULL AND symbol NOT IN ('', 'None')
          AND report_type IS NOT NULL AND report_type NOT IN ('', 'None')
          AND period IS NOT NULL AND period NOT IN ('', 'None')
          AND source_indicator IS NOT NULL AND source_indicator NOT IN ('', 'None')
          AND metric_key IS NOT NULL AND metric_key NOT IN ('', 'None')
        ORDER BY metric_key,
                 _ingest_timestamp DESC NULLS LAST
        ON CONFLICT (metric_key) DO UPDATE SET
            symbol=EXCLUDED.symbol, report_type=EXCLUDED.report_type,
            year=EXCLUDED.year, period=EXCLUDED.period,
            time_report_type=EXCLUDED.time_report_type,
            source_period=EXCLUDED.source_period,
            source_indicator=EXCLUDED.source_indicator,
            source_value=EXCLUDED.source_value, metric_code=EXCLUDED.metric_code,
            metric_name_en=EXCLUDED.metric_name_en,
            metric_group=EXCLUDED.metric_group,
            metric_value=EXCLUDED.metric_value, currency=EXCLUDED.currency,
            unit=EXCLUDED.unit,
            _ingested_at=EXCLUDED._ingested_at,
            _pipeline_run_id=EXCLUDED._pipeline_run_id
        """
        self._execute_or_raise(
            sql, {"run_id": run_id}, "Sync normalized.fact_balance_sheet"
        )
        rows_out = self._count_run(self._norm("fact_balance_sheet"), run_id)
        return {"rows_in": rows_in, "rows_out": rows_out, "table": "fact_balance_sheet"}

    def sync_fact_financial_report(self, run_id: str) -> Dict[str, Any]:
        """Sync Silver fact_financial_report through staging to normalized."""
        records = self._read_silver("fact_financial_report", run_id)
        if not records:
            return {
                "rows_in": 0,
                "rows_out": 0,
                "table": "fact_financial_report",
            }

        staging_records: List[Dict[str, Any]] = []

        for record in records:
            symbol = record.get("symbol")
            report_type = record.get("report_type")
            if symbol in (None, "", "None") or report_type in (None, "", "None"):
                self.logger.warning(
                    "[Serving] Skip invalid financial report row: symbol=%s report_type=%s",
                    symbol,
                    report_type,
                )
                continue

            raw_payload = record.get("data_json")
            if raw_payload in (None, "", "None"):
                raise ValueError(
                    "Silver financial report row is missing data_json; "
                    f"symbol={symbol} report_type={report_type}"
                )
            try:
                payload = (
                    json.loads(raw_payload)
                    if isinstance(raw_payload, str)
                    else raw_payload
                )
            except json.JSONDecodeError as exc:
                raise ValueError(
                    "Silver financial report data_json is invalid JSON; "
                    f"symbol={symbol} report_type={report_type}"
                ) from exc
            if not isinstance(payload, dict) or not any(
                isinstance(period_values, dict) and period_values
                for period_values in payload.values()
            ):
                raise ValueError(
                    "Silver financial report data_json must contain period values; "
                    f"symbol={symbol} report_type={report_type}"
                )
            staging_records.append({
                "_batch_id": record.get("_batch_id"),
                "_run_id": record.get("_run_id") or run_id,
                "_ingest_timestamp": (
                    record.get("_ingest_timestamp")
                    or record.get("_ingested_at")
                ),
                "ingest_date": record.get("ingest_date"),
                "symbol": str(symbol).upper(),
                "report_type": str(report_type),
                "data_json": json.dumps(
                    payload,
                    ensure_ascii=False,
                    default=str,
                ),
                "_dq_status": record.get("_dq_status"),
                "_dq_errors": record.get("_dq_errors"),
            })

        if not staging_records:
            return {
                "rows_in": len(records),
                "rows_out": 0,
                "table": "fact_financial_report",
            }

        rows_in = self._load_staging(
            "financial_report_summary",
            staging_records,
        )

        sql = f"""
        INSERT INTO {self._norm("fact_financial_report")}
            (symbol, report_type, data_json, ingest_date,
             _ingested_at, _pipeline_run_id)
        SELECT DISTINCT ON (UPPER(symbol), report_type)
            UPPER(symbol),
            report_type,
            data_json::JSONB,
            CASE WHEN ingest_date ~ '^\\d{{4}}-\\d{{2}}-\\d{{2}}$'
                 THEN ingest_date::DATE ELSE NULL END,
            NOW(),
            %(run_id)s
        FROM {self._stg("financial_report_summary")}
        WHERE symbol IS NOT NULL AND symbol != 'None'
          AND report_type IS NOT NULL AND report_type != 'None'
          AND data_json IS NOT NULL
        ORDER BY UPPER(symbol), report_type, _ingest_timestamp DESC NULLS LAST
        ON CONFLICT (symbol, report_type) DO UPDATE SET
            data_json=EXCLUDED.data_json,
            ingest_date=EXCLUDED.ingest_date,
            _ingested_at=EXCLUDED._ingested_at,
            _pipeline_run_id=EXCLUDED._pipeline_run_id
        """
        self._execute_or_raise(
            sql, {"run_id": run_id}, "Sync normalized.fact_financial_report"
        )

        rows_out = self._count_run(
            self._norm("fact_financial_report"),
            run_id,
        )
        return {
            "rows_in": rows_in,
            "rows_out": rows_out,
            "table": "fact_financial_report",
        }

    def sync_dim_industry(self, run_id: str) -> Dict[str, Any]:
        records = self._read_silver("dim_industry", run_id)
        if not records:
            return {"rows_in": 0, "rows_out": 0, "table": "dim_industry"}
        rows_in = self._load_staging("dim_industry", records)
        sql = (
            f"INSERT INTO {self._norm('dim_industry')}"
            r"""
            (industry_sk, industry_code, industry_name,
             effective_date, end_date, is_current, _row_hash,
             _ingested_at, _pipeline_run_id)
        SELECT DISTINCT ON (industry_sk)
            industry_sk,
            NULLIF(industry_code,'None'), NULLIF(industry_name,'None'),
            CASE WHEN effective_date ~ '^\d{4}-\d{2}-\d{2}$'
                 THEN effective_date::DATE ELSE CURRENT_DATE END,
            NULL::DATE, TRUE,
            NULLIF(_row_hash,'None'),
            NOW(), %(run_id)s"""
            + f" FROM {self._stg('dim_industry')}"
            + r"""
        WHERE industry_code IS NOT NULL AND industry_code != 'None'
          AND industry_sk IS NOT NULL AND industry_sk != 'None'
        ORDER BY industry_sk, _ingest_timestamp DESC NULLS LAST
        ON CONFLICT (industry_sk) DO UPDATE SET
            industry_name=EXCLUDED.industry_name,
            _ingested_at=EXCLUDED._ingested_at, _pipeline_run_id=EXCLUDED._pipeline_run_id
        """
        )
        self._execute_or_raise(
            sql, {"run_id": run_id}, "Sync normalized.dim_industry"
        )
        rows_out = self._count_run(self._norm("dim_industry"), run_id)
        return {"rows_in": rows_in, "rows_out": rows_out, "table": "dim_industry"}

    def sync_dim_market_type(self, run_id: str) -> Dict[str, Any]:
        records = self._read_silver("dim_market_type", run_id)
        if not records:
            return {"rows_in": 0, "rows_out": 0, "table": "dim_market_type"}
        rows_in = self._load_staging("dim_market_type", records)
        sql = f"""
        INSERT INTO {self._norm("dim_market_type")}
            (market_key, market_type, market_name, update_time, _ingested_at)
        SELECT DISTINCT ON (market_key)
            market_key,
            NULLIF(market_type_code,'None'), NULLIF(market_type_name,'None'),
            NOW(), NOW()
        FROM {self._stg("dim_market_type")}
        WHERE market_key IS NOT NULL AND market_key != 'None'
        ORDER BY market_key, _ingest_timestamp DESC NULLS LAST
        ON CONFLICT (market_key) DO UPDATE SET
            market_name=EXCLUDED.market_name, update_time=EXCLUDED.update_time
        """
        self._execute_or_raise(
            sql, {"run_id": run_id}, "Sync normalized.dim_market_type"
        )
        rows_out = self._count_run(self._norm("dim_market_type"), None)
        return {"rows_in": rows_in, "rows_out": rows_out, "table": "dim_market_type"}

    def _count_run(self, table: str, run_id: Optional[str]) -> int:
        if run_id:
            res = self.pg.query(
                f"SELECT COUNT(*) AS n FROM {table} WHERE _pipeline_run_id = %(r)s",
                {"r": run_id},
            )
        else:
            res = self.pg.query(f"SELECT COUNT(*) AS n FROM {table}", None)
        if not res.get("ok"):
            raise RuntimeError(
                f"PostgreSQL count query failed for {table}: "
                f"{res.get('error', 'unknown PostgreSQL error')}"
            )
        rows = res.get("results")
        if not rows:
            raise RuntimeError(f"PostgreSQL count query returned no rows for {table}")
        return rows[0]["n"]

    # ------------------------------------------------------------------
    # Run all
    # ------------------------------------------------------------------

    def run_all(self, run_id: str) -> Dict[str, Any]:
        migrations = self.apply_migrations()
        self.logger.info(
            "[Serving] Applied %d SQL migrations before table sync",
            len(migrations),
        )
        syncs = [
            ("fact_stock_price",       lambda: self.sync_fact_stock_price(run_id)),
            ("dim_company",            lambda: self.sync_dim_company(run_id)),
            ("fact_financial_metrics", lambda: self.sync_fact_financial_metrics(run_id)),
            ("fact_business_plan",     lambda: self.sync_fact_business_plan(run_id)),
            ("fact_income_statement",  lambda: self.sync_fact_income_statement(run_id)),
            ("fact_balance_sheet",     lambda: self.sync_fact_balance_sheet(run_id)),
            ("dim_industry",           lambda: self.sync_dim_industry(run_id)),
            ("dim_market_type",        lambda: self.sync_dim_market_type(run_id)),
            ("fact_financial_report",  lambda: self.sync_fact_financial_report(run_id)),
        ]
        results: Dict[str, Any] = {
            "run_id": run_id, "tables": {},
            "total_rows_in": 0, "total_rows_out": 0, "errors": 0,
        }
        for name, fn in syncs:
            try:
                with span("serving.sync", table=name):
                    res = fn()
                RECORDS_PROCESSED.labels("serving", name).inc(res.get("rows_out", 0))
                results["tables"][name]      = res
                results["total_rows_in"]    += res.get("rows_in",  0)
                results["total_rows_out"]   += res.get("rows_out", 0)
                self.logger.info(
                    "[Serving] %s: in=%d out=%d", name,
                    res.get("rows_in", 0), res.get("rows_out", 0),
                )
            except Exception as exc:
                self.logger.error("[Serving] %s failed: %s", name, exc)
                results["tables"][name] = {"error": str(exc)}
                results["errors"] += 1
        return results


# ---------------------------------------------------------------------------
# ServingExecutor — orchestrate silver → PG
# ---------------------------------------------------------------------------

class ServingExecutor(BaseExecutor):
    """Silver → PostgreSQL sync executor."""

    def __init__(self, context: ExecutionContext, config: BasePipelineConfig) -> None:
        self.context = context
        self.config  = config
        self.logger  = context.logger

    def execute(self) -> Dict[str, Any]:
        from platforms.processing.base_processing_subsystem import ErrorLevel

        self.logger.info("[ServingExecutor] Starting serving phase")
        result = {"phase": "serving", "tables_synced": 0, "errors": 0, "details": {}}

        pg = build_pg_writer(**self.config.pg_conn_params)
        if pg is None:
            self.logger.warning("[ServingExecutor] No PG credentials — skipping")
            return {**result, "skipped": True, "reason": "missing_pg_credentials"}

        try:
            polars_engine = build_polars_engine(**self.config.polars_build_params)
            proc = ServingProcessor(
                pg_writer=pg,
                polars_engine=polars_engine,
                lakehouse_base=self.config.lakehouse_base,
                logger=self.logger,
            )
            sync_result = proc.run_all(run_id=self.context.run_id)
            result["details"]      = sync_result["tables"]
            result["tables_synced"] = sync_result["total_rows_out"]
            result["errors"]       += sync_result["errors"]
            if sync_result["errors"]:
                failed_tables = [
                    name
                    for name, details in sync_result["tables"].items()
                    if "error" in details
                ]
                raise RuntimeError(
                    f"Serving sync failed for {sync_result['errors']} table(s): "
                    f"{', '.join(failed_tables) or 'see per-table errors in logs'}"
                )
        except Exception as exc:
            self.logger.error("[ServingExecutor] Error: %s", exc)
            self.context.error_log.add(ErrorLevel.ERROR, f"Serving sync failed: {exc}")
            raise
        finally:
            pg.close()

        self.logger.info("[ServingExecutor] Done tables_synced=%d errors=%d",
                         result["tables_synced"], result["errors"])
        return result
