import json
from typing import Annotated, Any, Literal
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator, model_validator
from flows.cophieu68_deploy_full_pipeline.ingestion.dto.extract_models import (
    _NULL_SENTINELS, norm_date, norm_numeric,
)

class StockPriceContract(BaseModel):
    """bronze.stock_prices: giao dịch theo ngày của một mã cổ phiếu (nguồn cophieu68.vn)."""
    model_config = ConfigDict(extra="allow")   # bronze additive: cột thừa không lỗi

    symbol: str = Field(
        pattern=r"^[A-Z0-9]{2,10}$",
        description="Mã cổ phiếu niêm yết, viết hoa. Ví dụ: HPG, VNM.")
    date: str = Field(
        description="Ngày giao dịch. Chấp nhận YYYY-MM-DD, DD/MM/YYYY, DD-MM-YYYY, YYYY/MM/DD.")
    close_price: float = Field(
        gt=0, description="Giá đóng cửa của phiên (nghìn VND, theo nguồn). Phải > 0.")
    open_price: float = Field(ge=0, description="Giá mở cửa của phiên.")
    high_price: float = Field(ge=0, description="Giá cao nhất trong phiên.")
    low_price: float = Field(ge=0, description="Giá thấp nhất trong phiên.")
    volume: int = Field(ge=0, description="Tổng khối lượng khớp trong phiên (cổ phiếu).")
    foreign_buy: int = Field(ge=0, description="Khối lượng khối ngoại mua.")
    foreign_sell: int = Field(ge=0, description="Khối lượng khối ngoại bán.")
    foreign_value: float = Field(description="Giá trị giao dịch khối ngoại.")

    @field_validator("date")
    @classmethod
    def _date_parsable(cls, v: str) -> str:
        if norm_date(v) is None:
            raise ValueError(f"unparsable date: {v!r}")
        return v

# ── Validators dùng chung ────────────────────────────────────────────────────
# Giá trị rỗng/"-"/"None" được coi là null hợp lệ (nguồn là HTML scrape).
# Chỉ báo lỗi khi có giá trị thật nhưng không parse được.

def _numeric_or_null(v: Any) -> Any:
    if v is None or (isinstance(v, (int, float)) and not isinstance(v, bool)):
        return v
    text = str(v).strip().replace("\u00a0", "")
    if text in _NULL_SENTINELS:
        return v
    if norm_numeric(text) is None:
        raise ValueError(f"not numeric: {v!r}")
    return v


def _date_or_null(v: Any) -> Any:
    if v is None or str(v).strip() in _NULL_SENTINELS:
        return v
    if norm_date(v) is None:
        raise ValueError(f"unparsable date: {v!r}")
    return v


NumLike = Annotated[Any, AfterValidator(_numeric_or_null)]
DateLike = Annotated[Any, AfterValidator(_date_or_null)]

_SYMBOL_PATTERN = r"^[A-Z0-9]{2,10}$"


class _BronzeContract(BaseModel):
    """Bronze additive: cột thừa không lỗi."""
    model_config = ConfigDict(extra="allow")


# ── Per-symbol contracts ─────────────────────────────────────────────────────

class CompanyProfileContract(_BronzeContract):
    """bronze.company_profile → staging.company_profile → normalized.dim_company."""
    symbol: str = Field(pattern=_SYMBOL_PATTERN)
    current_price: NumLike = None
    established_date: DateLike = None
    listed_date: DateLike = None
    listed_volume_initial: NumLike = None
    listed_volume: NumLike = None
    circulating_volume: NumLike = None
    market_capitalization: NumLike = None


class FinancialRatiosContract(_BronzeContract):
    """bronze.financial_ratios → staging.financial_ratios."""
    symbol: str = Field(pattern=_SYMBOL_PATTERN)
    reference_price: NumLike = None
    open_price: NumLike = None
    high_price: NumLike = None
    low_price: NumLike = None
    volume: NumLike = None
    book_value: NumLike = None
    eps: NumLike = None
    pe: NumLike = None
    pb: NumLike = None
    roe: NumLike = None
    roa: NumLike = None
    beta: NumLike = None
    market_cap: NumLike = None
    listed_volume: NumLike = None
    avg_volume_52w: NumLike = None
    high_low_52w: str | None = None
    debt: NumLike = None
    equity: NumLike = None
    debt_to_equity: NumLike = None
    equity_to_assets: NumLike = None
    cash: NumLike = None
    eps_power: str | None = None
    roe_power: str | None = None
    invest_efficiency: str | None = None
    pb_power: str | None = None
    price_growth_power: str | None = None

    @model_validator(mode="after")
    def _has_extracted_values(self):
        metric_fields = (
            "reference_price", "open_price", "high_price", "low_price", "volume",
            "book_value", "eps", "pe", "pb", "roe", "roa", "beta",
            "market_cap", "listed_volume", "avg_volume_52w", "high_low_52w",
            "debt", "equity", "debt_to_equity", "equity_to_assets", "cash",
            "eps_power", "roe_power", "invest_efficiency", "pb_power",
            "price_growth_power",
        )
        if not any(getattr(self, name) not in (None, "") for name in metric_fields):
            raise ValueError("financial ratios extraction returned no metric values")
        return self


class BusinessPlanContract(_BronzeContract):
    """bronze.business_plan. `symbol` do BronzeExecutor inject trước khi gate."""
    symbol: str = Field(pattern=_SYMBOL_PATTERN)
    Year: str = Field(pattern=r"^\d{4}")
    Plan_revenue: NumLike = None
    Pass_revenue: NumLike = None
    Plan_profit: NumLike = None
    Pass_profit: NumLike = None


class IncomeStatementContract(_BronzeContract):
    """Raw long-form row; keep source values even when they are not numeric."""
    symbol: str = Field(pattern=_SYMBOL_PATTERN)
    report_type: Literal["quarter", "year"]
    period: str = Field(min_length=1)
    indicator: str = Field(min_length=1)
    value: str | None


class BalanceSheetContract(IncomeStatementContract):
    """Long-form row for one balance sheet indicator and reporting period."""


class FinancialStatementMetricContract(_BronzeContract):
    """Standardized Silver/Serving row for one financial statement metric."""
    metric_key: str = Field(min_length=1)
    symbol: str = Field(pattern=_SYMBOL_PATTERN)
    report_type: Literal["quarter", "year"]
    year: int | None = None
    period: str = Field(min_length=1)
    time_report_type: str | None = None
    source_period: str | None = None
    source_indicator: str = Field(min_length=1)
    source_value: str | None = None
    metric_code: str | None = None
    metric_name_en: str | None = None
    metric_group: str | None = None
    metric_value: NumLike = None
    currency: str | None = None
    unit: str | None = None


class FinancialReportSummaryContract(_BronzeContract):
    """bronze.financial_report_summary stores one structured payload per report table."""
    symbol: str = Field(pattern=_SYMBOL_PATTERN)
    report_type: Literal["financial_brief", "financial_indexes"]
    data_json: str

    @field_validator("data_json")
    @classmethod
    def _valid_summary_payload(cls, value: str) -> str:
        try:
            payload = json.loads(value)
        except json.JSONDecodeError as exc:
            raise ValueError("data_json must contain a JSON object") from exc

        expected_fields = {
            "revenue_sales_goods_services",
            "profit_before_tax",
            "profit_after_tax",
            "parent_profit_after_tax",
            "total_assets",
            "total_debt",
            "equity",
            "other_indicators",
        }
        if not isinstance(payload, dict) or set(payload) != expected_fields:
            raise ValueError("data_json must contain the financial summary fields")

        populated = False
        for field_name, period_values in payload.items():
            if not isinstance(period_values, dict):
                raise ValueError(f"{field_name} must be a period-to-value object")
            for period, period_value in period_values.items():
                if not isinstance(period, str) or not period.strip():
                    raise ValueError(f"{field_name} contains an empty reporting period")
                if period_value is not None and not isinstance(period_value, str):
                    raise ValueError(f"{field_name}.{period} must be a string or null")
                populated = True
        if not populated:
            raise ValueError("data_json must contain at least one financial indicator")
        return value


# ── Global (reference) contracts ─────────────────────────────────────────────

class IndustrySectorContract(_BronzeContract):
    """bronze.industry_sectors."""
    industry_code: str = Field(min_length=1)
    industry_name: str = Field(min_length=1)
    symbol: str = Field(pattern=_SYMBOL_PATTERN)
    close_price: NumLike = None
    Increase_decrease: NumLike = None
    volumn24h: NumLike = None
    volumn52w: NumLike = None
    listed_volumn: NumLike = None
    market_capitalization: NumLike = None


class MarketTypeContract(_BronzeContract):
    """bronze.market_type_sectors."""
    market_type_code: str = Field(min_length=1)
    market_type_name: str = Field(min_length=1)
    symbol: str = Field(pattern=_SYMBOL_PATTERN)
    close_price: NumLike = None
    Increase_decrease: NumLike = None
    volumn24h: NumLike = None
    volumn52w: NumLike = None
    listed_volumn: NumLike = None
    market_capitalization: NumLike = None
