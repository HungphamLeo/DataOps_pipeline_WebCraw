"""
silver.py — Silver Phase Module
================================
Bronze Parquet (MinIO) → Polars transform → Silver Parquet (MinIO).

Luồng:
  1. PolarsEngine.read_parquet()  đọc bronze/**/*.parquet từ S3
  2. Polars transform             deduplicate, type-cast, tạo surrogate keys
  3. PolarsEngine.write_parquet() ghi silver/**/*.parquet lên S3

Dùng:
  - platforms/processing/polars/  → đọc/ghi Parquet S3

Không chứa:
  - DuckDB engine (đã bỏ — PolarsEngine đọc S3 Parquet trực tiếp)
  - SQLMesh engine (gold.py không còn dùng)
  - Crawl web (bronze.py)
  - PostgreSQL sync (serving.py)
"""
from __future__ import annotations

import json
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import polars as pl

from platforms.factory.client_factory import build_polars_engine
from platforms.processing.base_processing_subsystem import ErrorLevel

from flows.common.base_config import BasePipelineConfig, BaseExecutor
from flows.common.context import ExecutionContext
from flows.cophieu68_deploy_full_pipeline.data_contract.contract_gate import check_batch
from flows.cophieu68_deploy_full_pipeline.data_contract.contracts import (
    FinancialStatementMetricContract,
)
from flows.cophieu68_deploy_full_pipeline.ingestion.dto.extract_models import (
    financial_statement_models,
)
from shared.logger.logger_setup import logger_manager


def _financial_statement_row(model: Any) -> Dict[str, Any]:
    row = asdict(model)
    row.pop("financial_report_name", None)
    row.pop("financial_report_type", None)
    row.pop("update_time", None)
    return row


def _financial_statement_frame(rows: List[Dict[str, Any]]) -> Any:
    return pl.DataFrame(
        rows,
        schema_overrides={
            "metric_key": pl.String,
            "symbol": pl.String,
            "report_type": pl.String,
            "year": pl.Int32,
            "period": pl.String,
            "time_report_type": pl.String,
            "source_period": pl.String,
            "source_indicator": pl.String,
            "source_value": pl.String,
            "metric_code": pl.String,
            "metric_name_en": pl.String,
            "metric_group": pl.String,
            "metric_value": pl.Float64,
            "currency": pl.String,
            "unit": pl.String,
        },
    )


class SilverProcessor:
    """
    Đọc Bronze Parquet → chạy dbt transform → ghi Silver Parquet.

    Mỗi transform_* method = 1 bảng, độc lập nhau.
    """

    def __init__(
        self,
        polars_engine,
        base_path: str = "s3://lakehouse",
        logger=None,
    ) -> None:
        self.polars  = polars_engine
        self.base    = base_path
        self.logger  = logger or getattr(polars_engine, "logger", None) or logger_manager.get_logger(__name__)

        from platforms.processing.base_processing_subsystem import SurrogateKeyGenerator
        self.sk_gen = SurrogateKeyGenerator(prefix="STK_", key_length=32)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _read_bronze(
        self,
        table_name: str,
        target_date: str,
        allow_fallback: bool = True,
    ) -> Optional[Any]:
        """
        Đọc bronze/<table_name>/ qua PolarsEngine (S3/MinIO).
        Ưu tiên partition ngày theo layout <table>/<YYYY-MM-DD>/ do Bronze ghi,
        fallback full scan khi được cho phép.
        """
        exact    = f"{self.base}/bronze/{table_name}/{target_date}/*.parquet"
        fallback = f"{self.base}/bronze/{table_name}/**/*.parquet"

        paths = [(exact, "exact")]
        if allow_fallback:
            paths.append((fallback, "fallback"))
        for path, label in paths:
            try:
                read_options = (
                    {"allow_missing_columns": True}
                    if table_name == "financial_report_summary"
                    else {}
                )
                df = self.polars.read_parquet(path, **read_options)
                if not df.is_empty():
                    if label == "fallback":
                        self.logger.warning(
                            "[Silver] bronze/%s — no data for %s, used fallback (%d rows)",
                            table_name, target_date, len(df),
                        )
                    return self._cast_non_numeric(df)
            except Exception as exc:
                self.logger.debug("[Silver] read %s (%s) failed: %s", table_name, label, exc)

        if allow_fallback:
            self.logger.warning("[Silver] bronze/%s is empty — skipping", table_name)
        else:
            self.logger.warning(
                "[Silver] bronze/%s has no partition for %s — skipping stale fallback",
                table_name, target_date,
            )
        return None

    def _cast_non_numeric(self, df: Any) -> Any:
        """Cast non-numeric columns sang Utf8 để tránh schema conflicts."""
        NUMERIC = (
            pl.Int8, pl.Int16, pl.Int32, pl.Int64,
            pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64,
            pl.Float32, pl.Float64,
        )
        exprs = [
            pl.col(c).cast(pl.Utf8, strict=False).alias(c)
            for c, dt in zip(df.columns, df.dtypes)
            if not isinstance(dt, NUMERIC) and dt not in (pl.Utf8, pl.String)
        ]
        return df.with_columns(exprs) if exprs else df

    def _write_silver(
        self,
        df: Any,
        silver_table: str,
        partition_by: Optional[List[str]] = None,
    ) -> str:
        path = f"{self.base}/silver/{silver_table}/"
        self.polars.write_parquet(df=df, target_path=path, partition_by=partition_by)
        self.logger.info("[Silver] Wrote %d rows → %s", len(df), path)
        return path

    def _add_audit(self, df: Any, run_id: str) -> Any:
        return df.with_columns([
            pl.lit(datetime.now(timezone.utc).isoformat()).alias("_ingested_at"),
            pl.lit(run_id).alias("_pipeline_run_id"),
        ])

    def _dedup(self, df: Any, keys: List[str], run_id: str, source: str) -> Any:
        """Dedup qua DeduplicationEngine (pandas bridge)."""
        from platforms.processing.base_processing_subsystem import (
            DeduplicationEngine,
            DeduplicationStrategy,
        )
        df_pd = df.to_pandas()
        valid_keys = [k for k in keys if k in df_pd.columns]
        if not valid_keys:
            self.logger.warning("[Silver] Dedup(%s): keys %s not found", source, keys)
            return df
        engine = DeduplicationEngine(
            keys=valid_keys,
            strategy=DeduplicationStrategy.KEEP_LAST,
            tiebreaker_col="_ingest_timestamp",
        )
        deduped, stats = engine.deduplicate_dataframe(df=df_pd, source=source, run_id=run_id)
        self.logger.info("[Silver] Dedup(%s): %s", source, stats)
        return pl.from_pandas(deduped)

    def _safe_cast(self, df: Any, col: str, dtype: Any) -> Any:
        if col not in df.columns:
            return df
        return df.with_columns(pl.col(col).cast(dtype, strict=False).alias(col))

    # ------------------------------------------------------------------
    # Per-table Polars transforms
    # ------------------------------------------------------------------

    def transform_stock_prices(self, target_date: str, run_id: str) -> Dict[str, Any]:
        """bronze/stock_prices → silver/fact_stock_price"""
        df = self._read_bronze("stock_prices", target_date)
        if df is None:
            return {"rows_in": 0, "rows_out": 0, "silver_path": None}
        rows_in = len(df)
        df = self._dedup(df, keys=["symbol", "date"], run_id=run_id,
                         source="bronze.stock_prices")
        df = df.with_columns(
            pl.concat_str([pl.col("symbol"), pl.col("date")], separator="|")
            .map_elements(lambda s: self.sk_gen.hash_key(s), return_dtype=pl.Utf8)
            .alias("trade_key")
        )
        if "ingest_date" in df.columns:
            df = df.with_columns([
                pl.col("ingest_date").str.slice(0, 4).cast(pl.Int32).alias("year"),
                pl.col("ingest_date").str.slice(5, 2).cast(pl.Int32).alias("month"),
            ])
        df = self._add_audit(df, run_id)
        parts = ["year", "month"] if "year" in df.columns and "month" in df.columns else []
        path = self._write_silver(df, "fact_stock_price", partition_by=parts)
        return {"rows_in": rows_in, "rows_out": len(df), "silver_path": path}

    def transform_company_profile(self, target_date: str, run_id: str) -> Dict[str, Any]:
        """bronze/company_profile → silver/dim_company"""
        df = self._read_bronze("company_profile", target_date)
        if df is None:
            return {"rows_in": 0, "rows_out": 0, "silver_path": None}
        rows_in = len(df)
        df = self._dedup(df, keys=["symbol"], run_id=run_id, source="bronze.company_profile")
        df = df.with_columns(
            pl.col("symbol").map_elements(self.sk_gen.hash_key, return_dtype=pl.Utf8)
            .alias("company_key")
        )
        df = self._add_audit(df, run_id)
        path = self._write_silver(df, "dim_company")
        return {"rows_in": rows_in, "rows_out": len(df), "silver_path": path}

    def transform_financial_ratios(self, target_date: str, run_id: str) -> Dict[str, Any]:
        """bronze/financial_ratios → silver/fact_financial_metrics"""
        df = self._read_bronze("financial_ratios", target_date)
        if df is None:
            return {"rows_in": 0, "rows_out": 0, "silver_path": None}
        rows_in = len(df)
        df = self._dedup(df, keys=["symbol"], run_id=run_id, source="bronze.financial_ratios")
        df = df.with_columns(
            pl.concat_str([pl.col("symbol"), pl.lit(target_date)], separator="|")
            .map_elements(self.sk_gen.hash_key, return_dtype=pl.Utf8)
            .alias("financial_ratio_key")
        )
        df = self._add_audit(df, run_id)
        path = self._write_silver(df, "fact_financial_metrics")
        return {"rows_in": rows_in, "rows_out": len(df), "silver_path": path}

    def transform_financial_report(self, target_date: str, run_id: str) -> Dict[str, Any]:
        """bronze/financial_report_summary → silver/fact_financial_report"""
        df = self._read_bronze("financial_report_summary", target_date)
        if df is None:
            return {"rows_in": 0, "rows_out": 0, "silver_path": None}
        rows_in = len(df)
        if "data_json" not in df.columns:
            raise ValueError(
                "bronze.financial_report_summary is missing data_json; "
                "re-run extraction to produce structured financial indicators"
            )
        usable_payload = (
            pl.col("data_json").is_not_null()
            & ~pl.col("data_json").is_in(["", "None"])
        )
        legacy_rows = rows_in - df.filter(usable_payload).height
        if legacy_rows:
            self.logger.warning(
                "[Silver] financial_report_summary ignored %d legacy rows without "
                "data_json; rerun Bronze to refresh them",
                legacy_rows,
            )
        df = df.filter(usable_payload)
        if df.is_empty():
            raise ValueError(
                "bronze.financial_report_summary has no structured data_json payloads; "
                "rerun extraction before serving"
            )
        for payload in df.get_column("data_json").to_list():
            try:
                parsed_payload = json.loads(payload)
            except (TypeError, json.JSONDecodeError) as exc:
                raise ValueError(
                    "bronze.financial_report_summary contains invalid data_json"
                ) from exc
            if not isinstance(parsed_payload, dict) or not any(
                isinstance(period_values, dict) and period_values
                for period_values in parsed_payload.values()
            ):
                raise ValueError(
                    "bronze.financial_report_summary contains an empty data_json payload"
                )
        df = self._dedup(df, keys=["symbol", "report_type"], run_id=run_id,
                         source="bronze.financial_report_summary")
        df = self._add_audit(df, run_id)
        path = self._write_silver(df, "fact_financial_report")
        return {"rows_in": rows_in, "rows_out": len(df), "silver_path": path}

    def transform_business_plan(self, target_date: str, run_id: str) -> Dict[str, Any]:
        """bronze/business_plan → silver/fact_business_plan"""
        df = self._read_bronze("business_plan", target_date)
        if df is None:
            return {"rows_in": 0, "rows_out": 0, "silver_path": None}
        rows_in = len(df)
        rename_map = {
            source: target
            for source, target in {
                "Year": "year",
                "Plan_revenue": "plan_revenue",
                "Pass_revenue": "pass_revenue",
                "Plan_profit": "plan_profit",
                "Pass_profit": "pass_profit",
            }.items()
            if source in df.columns and target not in df.columns
        }
        if rename_map:
            df = df.rename(rename_map)
        df = self._dedup(df, keys=["symbol", "year"], run_id=run_id, source="bronze.business_plan")
        df = df.with_columns(
            pl.concat_str([pl.col("symbol"), pl.col("year")], separator="|")
            .map_elements(self.sk_gen.hash_key, return_dtype=pl.Utf8)
            .alias("plan_key")
        )
        df = self._add_audit(df, run_id)
        path = self._write_silver(df, "fact_business_plan")
        return {"rows_in": rows_in, "rows_out": len(df), "silver_path": path}

    def transform_income_statement(self, target_date: str, run_id: str) -> Dict[str, Any]:
        """Map source income statement rows to one standardized metric per row."""
        records = []
        for rtype in ("quarter", "year"):
            df = self._read_bronze(f"income_statement_{rtype}", target_date)
            if df is not None:
                records.extend(df.to_dicts())
        if not records:
            return {"rows_in": 0, "rows_out": 0, "silver_path": None}
        rows_in = len(records)
        mapped = financial_statement_models(
            records, symbol=None, report_type="quarter", statement_type="income_statement"
        )
        mapped_rows = [_financial_statement_row(record) for record in mapped]
        check_batch(
            FinancialStatementMetricContract,
            mapped_rows,
            name="silver.fact_income_statement",
            logger=self.logger,
            context={"run_id": run_id},
            mode="fail",
        )
        df = _financial_statement_frame(mapped_rows)
        df = self._dedup(
            df, keys=["metric_key"], run_id=run_id,
            source="bronze.income_statement",
        )
        df = self._add_audit(df, run_id)
        path = self._write_silver(df, "fact_income_statement")
        return {"rows_in": rows_in, "rows_out": len(df), "silver_path": path}

    def transform_balance_sheet(self, target_date: str, run_id: str) -> Dict[str, Any]:
        """Map source balance sheet rows to one standardized metric per row."""
        records = []
        for rtype in ("quarter", "year"):
            df = self._read_bronze(f"balance_sheet_{rtype}", target_date)
            if df is not None:
                records.extend(df.to_dicts())
        if not records:
            return {"rows_in": 0, "rows_out": 0, "silver_path": None}
        rows_in = len(records)
        mapped = financial_statement_models(
            records, symbol=None, report_type="quarter", statement_type="balance_sheet"
        )
        mapped_rows = [_financial_statement_row(record) for record in mapped]
        check_batch(
            FinancialStatementMetricContract,
            mapped_rows,
            name="silver.fact_balance_sheet",
            logger=self.logger,
            context={"run_id": run_id},
            mode="fail",
        )
        df = _financial_statement_frame(mapped_rows)
        df = self._dedup(
            df, keys=["metric_key"], run_id=run_id,
            source="bronze.balance_sheet",
        )
        df = self._add_audit(df, run_id)
        path = self._write_silver(df, "fact_balance_sheet")
        return {"rows_in": rows_in, "rows_out": len(df), "silver_path": path}

    def transform_industry_sectors(self, target_date: str, run_id: str) -> Dict[str, Any]:
        """bronze/industry_sectors → silver/dim_industry"""
        df = self._read_bronze("industry_sectors", target_date)
        if df is None:
            return {"rows_in": 0, "rows_out": 0, "silver_path": None}
        rows_in = len(df)
        df = self._dedup(df, keys=["industry_code"], run_id=run_id, source="bronze.industry_sectors")
        df = df.with_columns(
            pl.col("industry_code")
            .map_elements(self.sk_gen.hash_key, return_dtype=pl.Utf8)
            .alias("industry_sk")
        )
        df = self._add_audit(df, run_id)
        path = self._write_silver(df, "dim_industry")
        return {"rows_in": rows_in, "rows_out": len(df), "silver_path": path}

    def transform_market_type_sectors(self, target_date: str, run_id: str) -> Dict[str, Any]:
        """bronze/market_type_sectors → silver/dim_market_type"""
        df = self._read_bronze("market_type_sectors", target_date)
        if df is None:
            return {"rows_in": 0, "rows_out": 0, "silver_path": None}
        rows_in = len(df)
        df = self._dedup(df, keys=["market_type_code"], run_id=run_id,
                         source="bronze.market_type_sectors")
        df = df.with_columns(
            pl.col("market_type_code")
            .map_elements(self.sk_gen.hash_key, return_dtype=pl.Utf8)
            .alias("market_key")
        )
        df = self._add_audit(df, run_id)
        path = self._write_silver(df, "dim_market_type")
        return {"rows_in": rows_in, "rows_out": len(df), "silver_path": path}

    def transform_industry_info(self, target_date: str, run_id: str) -> Dict[str, Any]:
        """bronze/industry_info_* → silver/fact_industry_summary"""
        dfs = []
        for kind in ("summary_info", "financial_info", "fund_info"):
            df = self._read_bronze(
                f"industry_info_{kind}",
                target_date,
                allow_fallback=False,
            )
            if df is not None:
                dfs.append(df)
        if not dfs:
            return {"rows_in": 0, "rows_out": 0, "silver_path": None}
        df = pl.concat(dfs, how="diagonal")
        rows_in = len(df)
        df = self._dedup(df, keys=["_industry_key"], run_id=run_id,
                         source="bronze.industry_info")
        df = self._add_audit(df, run_id)
        path = self._write_silver(df, "fact_industry_summary")
        return {"rows_in": rows_in, "rows_out": len(df), "silver_path": path}


# ---------------------------------------------------------------------------
# SilverExecutor — orchestrate silver phase
# ---------------------------------------------------------------------------

class SilverExecutor(BaseExecutor):
    """
    Orchestrate Silver phase: bronze → silver.

    Silver được materialize trực tiếp bằng các transform Polars theo từng bảng.
    """

    def __init__(
        self,
        context: ExecutionContext,
        config: BasePipelineConfig,
    ) -> None:
        self.context = context
        self.config  = config
        self.logger  = context.logger or logger_manager.get_logger(__name__)

    def execute(self) -> Dict[str, Any]:
        self.logger.info(
            "[SilverExecutor] Starting silver phase date=%s", self.context.target_date
        )
        result: Dict[str, Any] = {
            "phase": "silver", "rows_in": 0, "rows_out": 0, "errors": 0
        }

        polars_engine = build_polars_engine(**self.config.polars_build_params)
        proc = SilverProcessor(
            polars_engine=polars_engine,
            base_path=self.config.lakehouse_base,
            logger=self.logger,
        )

        transforms = [
            ("stock_prices",        "fact_stock_price",        lambda: proc.transform_stock_prices(self.context.target_date, self.context.run_id)),
            ("company_profile",     "dim_company",             lambda: proc.transform_company_profile(self.context.target_date, self.context.run_id)),
            ("financial_ratios",    "fact_financial_metrics",  lambda: proc.transform_financial_ratios(self.context.target_date, self.context.run_id)),
            ("financial_report",    "fact_financial_report",   lambda: proc.transform_financial_report(self.context.target_date, self.context.run_id)),
            ("business_plan",       "fact_business_plan",      lambda: proc.transform_business_plan(self.context.target_date, self.context.run_id)),
            ("income_statement",    "fact_income_statement",   lambda: proc.transform_income_statement(self.context.target_date, self.context.run_id)),
            ("balance_sheet",       "fact_balance_sheet",      lambda: proc.transform_balance_sheet(self.context.target_date, self.context.run_id)),
            ("industry_sectors",    "dim_industry",            lambda: proc.transform_industry_sectors(self.context.target_date, self.context.run_id)),
            ("market_type_sectors", "dim_market_type",         lambda: proc.transform_market_type_sectors(self.context.target_date, self.context.run_id)),
            ("industry_info",       "fact_industry_summary",   lambda: proc.transform_industry_info(self.context.target_date, self.context.run_id)),
        ]

        for bronze_src, silver_tgt, fn in transforms:
            try:
                res = fn()
                result["rows_in"]  += res.get("rows_in",  0)
                result["rows_out"] += res.get("rows_out", 0)
                if res.get("rows_out", 0) > 0:
                    self.context.metadata_repo.log_lineage(
                        run_id=self.context.run_id,
                        source_layer="bronze", source_table=f"bronze_{bronze_src}",
                        target_layer="silver", target_table=f"silver_{silver_tgt}",
                        operation="MERGE", rows_affected=res["rows_out"],
                    )
                self.logger.info(
                    "[Silver] %s → %s: in=%d out=%d",
                    bronze_src, silver_tgt,
                    res.get("rows_in", 0), res.get("rows_out", 0),
                )
            except Exception as exc:
                self.logger.error("[Silver] %s failed: %s", bronze_src, exc)
                self.context.error_log.add(
                    ErrorLevel.ERROR,
                    f"Silver {bronze_src} → {silver_tgt} failed: {exc}",
                )
                result["errors"] += 1

        self.logger.info(
            "[SilverExecutor] Done rows_out=%d errors=%d",
            result["rows_out"], result["errors"],
        )
        if result["errors"]:
            raise RuntimeError(
                f"Silver phase failed for {result['errors']} transform(s); "
                "Serving must not consume stale Silver data"
            )
        return result
