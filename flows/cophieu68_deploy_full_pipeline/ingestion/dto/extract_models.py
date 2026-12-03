"""
ingestion/dto/extract_models.py
================================
Data models + value normalizers cho ingestion layer.

Normalizers (_norm_numeric, _norm_date) được dùng ngay tại nguồn để đảm bảo
giá trị đã sạch trước khi đưa vào DQ / Parquet / PostgreSQL.
"""
from __future__ import annotations

import re
import unicodedata
import hashlib
import json
from dataclasses import asdict, dataclass, field
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Mapping, Optional

import pandas as pd

_NULL_SENTINELS = {"", "None", "none", "NULL", "null", "-", "--", "N/A", "n/a"}

_SUFFIX_MAP = {
    "K": Decimal("1e3"),
    "M": Decimal("1e6"),
    "MI": Decimal("1e6"),
    "B": Decimal("1e9"),
    "BI": Decimal("1e9"),
    "T": Decimal("1e12"),
}

_DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d")


def norm_numeric(value) -> Optional[str]:
    """Chuẩn hoá giá trị số về string thập phân. Trả None nếu không parse được.

    Hỗ trợ: dấu phẩy nghìn, ký hiệu đơn vị K/M/B/T/MI/BI, khoảng trắng NBSP,
    cặp số phân cách '#' (lấy trung bình), hậu tố 'x'.
    """
    if value is None:
        return None
    text = str(value).strip().replace("\u00a0", "")
    if text in _NULL_SENTINELS:
        return None
    text = text.replace(",", "").replace("%", "").strip()

    # Financial statements commonly render negative numbers in parentheses and
    # put a space before their unit suffix (for example "(12,345)" or "24.2 K").
    if text.startswith("(") and text.endswith(")"):
        text = "-" + text[1:-1].strip()
    text = re.sub(r"\s+", "", text)

    # Cặp "a#b" → trung bình
    if "#" in text:
        parts = [p.strip() for p in text.split("#") if p.strip()]
        if len(parts) == 2:
            a, b = norm_numeric(parts[0]), norm_numeric(parts[1])
            if a is not None and b is not None:
                return format((Decimal(a) + Decimal(b)) / 2, "f")
        text = text.split("#", 1)[0].strip()

    text = re.sub(r"[xX]$", "", text).strip()
    multiplier = Decimal("1")
    m = re.search(r"(MI|BI|K|M|B|T)$", text, re.IGNORECASE)
    if m:
        multiplier = _SUFFIX_MAP[m.group(1).upper()]
        text = text[: -len(m.group(1))].strip()

    if not re.fullmatch(r"[+-]?\d+(?:\.\d+)?", text):
        return None
    try:
        return format(Decimal(text) * multiplier, "f")
    except InvalidOperation:
        return None


def norm_date(value) -> Optional[str]:
    """Chuẩn hoá giá trị ngày về ISO string YYYY-MM-DD. Trả None nếu không parse được."""
    if value is None:
        return None
    text = str(value).strip()
    if text in _NULL_SENTINELS:
        return None
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue
    return None



# ============================================================
# 📌 DATA MODELS
# ============================================================

@dataclass
class StockFinancialReport:
    """Báo cáo tài chính cổ phiếu"""
    symbol: str
    report_type: str
    table_index: int
    data: pd.DataFrame | StockFinancialReportSummary


FinancialReportPeriodValues = Dict[str, Optional[str]]

_FINANCIAL_REPORT_INDICATORS = {
    "revenue_sales_goods_services": {
        "doanh thu bán hàng và ccdv",
        "doanh thu ban hang va ccdv",
    },
    "profit_before_tax": {
        "tổng lợi nhuận trước thuế",
        "tong loi nhuan truoc thue",
    },
    "profit_after_tax": {
        "lợi nhuận sau thuế",
        "loi nhuan sau thue",
    },
    "parent_profit_after_tax": {
        "lợi nhuận sau thuế của công ty mẹ",
        "loi nhuan sau thue cua cong ty me",
    },
    "total_assets": {"tổng tài sản", "tong tai san"},
    "total_debt": {"tổng nợ", "tong no"},
    "equity": {"vốn chủ sở hữu", "von chu so huu"},
}


def _normalize_financial_indicator(value: object) -> str:
    normalized = unicodedata.normalize("NFKD", str(value))
    normalized = "".join(
        char for char in normalized if not unicodedata.combining(char)
    )
    return " ".join(normalized.casefold().split())


def _financial_header(value: object) -> str:
    """Flatten HTML/Pandas header values to a stable period label."""
    parts = value if isinstance(value, tuple) else (value,)
    labels = []
    for part in parts:
        if pd.isna(part):
            continue
        label = " ".join(str(part).split())
        if not label or label.casefold().startswith("unnamed:"):
            continue
        labels.append(label)
    return " ".join(labels)


def financial_statement_records(dataframe: pd.DataFrame) -> list[dict[str, str]]:
    """Convert a source statement matrix into one record per indicator/period.

    The source changes indicator rows and reporting-period columns over time.
    Keeping those labels as data avoids silently losing new source fields when
    the PostgreSQL schema does not have a dedicated column for each indicator.
    """
    if dataframe.empty or dataframe.shape[1] < 2:
        return []

    rows = iter(dataframe.itertuples(index=False, name=None))
    first_row = next(rows, None)
    if first_row is None:
        return []

    if all(isinstance(column, int) for column in dataframe.columns):
        periods = [_financial_header(value) for value in first_row[1:]]
    else:
        periods = [_financial_header(value) for value in dataframe.columns[1:]]
        rows = iter(dataframe.itertuples(index=False, name=None))

    records: list[dict[str, str]] = []
    for row in rows:
        if len(row) < 2 or pd.isna(row[0]):
            continue
        indicator = " ".join(str(row[0]).split())
        if not indicator or indicator.casefold() in {"nan", "none", "chỉ tiêu", "chi tieu"}:
            continue
        for period, value in zip(periods, row[1:]):
            if not period:
                continue
            if pd.isna(value):
                text = None
            else:
                text = " ".join(str(value).split())
                if text.casefold() in _NULL_SENTINELS:
                    text = None
            records.append({"indicator": indicator, "period": period, "value": text})
    return records


@dataclass
class StockFinancialReportSummary:
    """Financial report indicators mapped to dynamic source reporting periods."""

    revenue_sales_goods_services: FinancialReportPeriodValues = field(default_factory=dict)
    profit_before_tax: FinancialReportPeriodValues = field(default_factory=dict)
    profit_after_tax: FinancialReportPeriodValues = field(default_factory=dict)
    parent_profit_after_tax: FinancialReportPeriodValues = field(default_factory=dict)
    total_assets: FinancialReportPeriodValues = field(default_factory=dict)
    total_debt: FinancialReportPeriodValues = field(default_factory=dict)
    equity: FinancialReportPeriodValues = field(default_factory=dict)
    other_indicators: Dict[str, FinancialReportPeriodValues] = field(default_factory=dict)

    @classmethod
    def from_dataframe(cls, dataframe: pd.DataFrame) -> "StockFinancialReportSummary":
        """Parse the source table's first-column labels and dynamic period headers."""
        summary = cls()
        if dataframe.empty or dataframe.shape[1] < 2:
            return summary

        rows = dataframe.itertuples(index=False, name=None)
        first_row = next(rows, None)
        if first_row is None:
            return summary

        if all(isinstance(column, int) for column in dataframe.columns):
            periods = [str(value).strip() for value in first_row[1:]]
            data_rows = rows
        else:
            periods = [str(column).strip() for column in dataframe.columns[1:]]
            data_rows = iter(dataframe.itertuples(index=False, name=None))

        known_indicators = {
            alias: field_name
            for field_name, aliases in _FINANCIAL_REPORT_INDICATORS.items()
            for alias in aliases
        }

        for row in data_rows:
            if not row:
                continue
            label = str(row[0]).strip()
            if not label or label.casefold() in {"nan", "none"}:
                continue

            values = {}
            for period, value in zip(periods, row[1:]):
                if not period or period.casefold() in {"nan", "none"}:
                    continue
                values[period] = (
                    None if pd.isna(value) else str(value).strip()
                )

            normalized_label = _normalize_financial_indicator(label)
            field_name = known_indicators.get(normalized_label)
            if field_name is None:
                summary.other_indicators[label] = values
            else:
                getattr(summary, field_name).update(values)

        return summary


@dataclass
class IndustrySummaryInfo:
    index: Optional[str] = None
    change: Optional[str] = None
    liquidity: Optional[str] = None
    capital: Optional[str] = None


@dataclass
class IndustryFinancialInfo:
    avg_price: Optional[str] = None
    book_value: Optional[str] = None
    eps: Optional[str] = None
    pe: Optional[str] = None
    roa: Optional[str] = None
    roe: Optional[str] = None


@dataclass
class IndustryCapitalInfo:
    supply_volumn: Optional[str] = None
    total_asset: Optional[str] = None
    total_equity: Optional[str] = None
    total_liabilities: Optional[str] = None
    percentage_debt_on_equity: Optional[str] = None
    percentage_equity_on_assets: Optional[str] = None
    revenue: Optional[str] = None
    profit_before_tax: Optional[str] = None

@dataclass
class BalanceSheet:
    """Bảng cân đối kế toán, one record per source indicator and period."""
    symbol: str
    report_type: str
    data: list[dict[str, str]]


@dataclass
class IncomeStatement:
    """Báo cáo kết quả kinh doanh, one record per source indicator and period."""
    symbol: str
    report_type: str
    data: list[dict[str, str]]

@dataclass
class StockBasicInfo:
    """Thông tin cơ bản cổ phiếu"""
    symbol: str
    company_name: str = ""
    current_price: Optional[float] = None
    price_change: Optional[float] = None
    percent_change: Optional[float] = None
    reference_price: Optional[float] = None
    open_price: Optional[float] = None
    high_price: Optional[float] = None
    low_price: Optional[float] = None
    volume: Optional[int] = None
    timestamp: str = ""


@dataclass
class StockFinancialRatios:
    """Chỉ tiêu tóm tắt đầu trang"""
    symbol: str
    reference_price: Optional[float] = None
    open_price: Optional[float] = None
    high_price: Optional[float] = None
    low_price: Optional[float] = None
    volume: Optional[int] = None
    book_value: Optional[str] = None
    eps: Optional[str] = None
    pe: Optional[str] = None
    pb: Optional[str] = None
    roe: Optional[str] = None
    roa: Optional[str] = None
    beta: Optional[float] = None
    market_cap: Optional[str] = None
    listed_volume: Optional[str] = None
    avg_volume_52w: Optional[str] = None
    high_low_52w: Optional[str] = None
    debt: Optional[str] = None
    equity: Optional[str] = None
    debt_to_equity: Optional[str] = None
    equity_to_assets: Optional[str] = None
    cash: Optional[str] = None
    eps_power: Optional[str] = None
    roe_power: Optional[str] = None
    invest_efficiency: Optional[str] = None
    pb_power: Optional[str] = None
    price_growth_power: Optional[str] = None

    def to_df(self) -> pd.DataFrame:
        return pd.DataFrame([asdict(self)])


@dataclass
class DetailsMatchRow:
    """Dòng dữ liệu khớp lệnh"""
    Time_match: str
    Price_match: float
    Increase_decrease: str
    Volume: int
    Accum_volume: int


@dataclass
class DetailsMatchReport:
    """Chi tiết khớp lệnh"""
    symbol: str
    data: list


@dataclass
class BusinessPlanRow:
    """Dòng kế hoạch kinh doanh"""
    Year: str
    Plan_revenue: float
    Pass_revenue: float
    Plan_profit: float
    Pass_profit: float


@dataclass
class BusinessPlanReport:
    """Kế hoạch kinh doanh"""
    symbol: str
    data: pd.DataFrame


@dataclass
class FinancialStatementReport:
    """Báo cáo tài chính (bảng HTML)"""
    symbol: str
    report_type: str
    data: pd.DataFrame


@dataclass
class CompanyProfile:
    """Thông tin công ty"""
    symbol: str
    current_price: str = ""
    full_name: str = ""
    english_name: str = ""
    short_name: str = ""
    address: str = ""
    phone_number: str = ""
    fax: str = ""
    website: str = ""
    email_address: str = ""
    established_date: str = ""
    listed_date: str = ""
    listed_volume_initial: str = ""
    listed_volume: str =""
    circulating_volume: str = ""
    market_capitalization: str = ""
    foreign_buy: str = ""
    foreign_ownership: str = ""


@dataclass
class TradingRecord:
    """Dòng giao dịch"""
    date: str
    close_price: float
    volume: int
    open_price: float
    high_price: float
    low_price: float
    foreign_buy: int
    foreign_sell: int
    foreign_value: float


@dataclass
class TradingData:
    """Dữ liệu giao dịch"""
    symbol: str
    records: List[TradingRecord] = field(default_factory=list)

    def to_json(self) -> str:
        return json.dumps({
            "symbol": self.symbol,
            "records": [asdict(r) for r in self.records]
        }, ensure_ascii=False, indent=2)


@dataclass
class CompanyBelongToIndustrySector:
    """Ngành nghề công ty"""
    industry_code: str
    industry_name: str
    symbol: str
    company_name:str
    close_price: Optional[float] = None
    Increase_decrease: Optional[float] = None
    volumn24h: Optional[float] = None
    volumn52w: Optional[float] = None
    listed_volumn: Optional[float] = None
    market_capitalization: Optional[float] = None

@dataclass
class CompanyBelongToMarketType:
    """Công ty thuộc loại thị trường"""
    market_type_code: str
    market_type_name: str
    symbol: str
    company_name:str
    close_price: Optional[float] = None
    Increase_decrease: Optional[float] = None
    volumn24h: Optional[float] = None
    volumn52w: Optional[float] = None
    listed_volumn: Optional[float] = None
    market_capitalization: Optional[float] = None


INDUSTRIAL_INFO_TYPE = {"summary_info": 0, "financial_info": 2, "fund_info": 3}

CRAWL_COMPANY_PROFILE_CONFIG = {
    "field_map": {
        "Mã CK" : "symbol",
        "Giá hiện tại" : "current_price",
        "Tên công ty": "full_name",
        "Tên giao dịch": "english_name",
        "tên viết tắt": "short_name",
        "Địa chỉ": "address",
        "Điện thoại": "phone_number",
        "Fax": "fax",
        "Website": "website",
        "Email": "email_address",
        "Ngày thành lập": "established_date",
        "Ngày niêm yết": "listed_date",
        "KL niêm yết lần đầu": "listed_volume_initial",
        "KL niêm yết": "listed_volume",
        "KL lưu hành": "circulating_volume",
        "Vốn thị trường": "market_capitalization",
        "NN mua": "foreign_buy",
        "NN sở hữu": "foreign_ownership"
    }
}
CRAWL_MARKET_LIST_CONFIG = { "VNINDEX" : "vnindex", 
                            "HNX": "hastc", 
                            "UPCOM": "upcom", 
                            "VN30": "vn30" }

MAPPING_INDUSTRY_CODE = {
    "Bán buôn": "^bb",
    "Bất động sản": "^bds",
    "Bảo hiểm": "^bh",
    "Bán lẻ": "^bl",
    "Chế biến Thủy sản": "^cbts",
    "Chứng khoán": "^ck",
    "Công nghệ và Thông tin": "^cntt",
    "Chăm sóc sức khỏe": "^cssk",
    "Dịch vụ lưu trú, ăn uống, giải trí": "^dvltaugt",
    "Dịch vụ tư vấn, hỗ trợ": "^dvtvht",
    "Khai khoáng": "^kk",
    "Ngân hàng": "^nh",
    "Nông - Lâm - Ngư nghiệp": "^nln",
    "Sản phẩm cao su": "^spcs",
    "Sản xuất Hàng gia dụng": "^sxhgd",
    "Sản xuất Nhựa - Hóa chất": "^sxnhc",
    "Sản xuất Phụ trợ": "^sxpt",
    "Sản xuất Thiết bị, máy móc": "^sxtbmm",
    "Thiết bị điện": "^tbd",
    "Tài chính khác": "^tck",
    "Tiện ích": "^ti",
    "Thực phẩm - Đồ uống": "^tpdu",
    "Vật liệu xây dựng": "^vlxd",
    "Vận tải - kho bãi": "^vtkb",
    "Xây dựng": "^xd",
    "Cao su": "^caosu",
    "Nhóm Dầu khí": "^daukhi",
    "Dược phẩm / Y tế / Hóa chất": "^duocpham",
    "Giáo dục": "^giaoduc",
    "Hàng không": "^hk",
    "Năng lượng (Điện/Khí/...)": "^nangluong",
    "Nhựa - Bao bì": "^nhua",
    "Phân bón": "^phanbon",
    "Ngành Thép": "^thep",
}


def _df_to_records(obj: Any) -> List[Dict[str, Any]]:
    """Convert pd.DataFrame / list / dict / scalar -> list[dict] safe for JSON storage."""
    if obj is None:
        return []
    if isinstance(obj, pd.DataFrame):
        df = obj.copy()
        df = df.where(pd.notnull(df), None)
        return df.to_dict(orient="records")
    if isinstance(obj, list):
        out = []
        for it in obj:
            if isinstance(it, pd.DataFrame):
                out.extend(_df_to_records(it))
            elif isinstance(it, dict):
                out.append({k: (None if v is pd.NA else v) for k, v in it.items()})
            else:
                out.append({"value": it})
        return out
    if isinstance(obj, dict):
        return [obj]
    return [{"value": obj}]


@dataclass
class BaseDoc:
    symbol: Optional[str] = None
    data: List[Dict[str, Any]] = field(default_factory=list)
    report_type: Optional[str] = None
    update_time: Optional[str] = None

    def to_mongo_dict(self) -> Dict[str, Any]:
        d = {"symbol": self.symbol, "data": self.data}
        if self.report_type:
            d["report_type"] = self.report_type
        d["update_time"] = self.update_time or datetime.utcnow().isoformat()
        return d

    @classmethod
    def from_extract(cls, payload: Any) -> "BaseDoc":
        # payload may be dataclass from extract_models or raw dict
        if payload is None:
            return cls()
        if hasattr(payload, "__dict__"):
            src = payload.__dict__
        elif isinstance(payload, dict):
            src = payload
        else:
            return cls()
        symbol = src.get("symbol")
        report_type = src.get("report_type")
        data = src.get("data") or src.get("records") or src.get("metrics") or src.get("table") or []
        normalized = _df_to_records(data)
        return cls(symbol=symbol, data=normalized, report_type=report_type)


@dataclass
class TradingDataDoc(BaseDoc):
    def to_fact_rows(self) -> List[Dict[str, Any]]:
        rows = []
        for r in self.data:
            rows.append({
                "trade_datetime": r.get("date") or r.get("datetime") or r.get("trade_datetime"),
                "close_price": r.get("close_price") or r.get("close") or r.get("price"),
                "volume": r.get("volume"),
                "open_price": r.get("open_price"),
                "high_price": r.get("high_price"),
                "low_price": r.get("low_price"),
                "foreign_buy": r.get("foreign_buy"),
                "foreign_sell": r.get("foreign_sell"),
                "foreign_net_value": r.get("foreign_value")
            })
        return rows


@dataclass
class FinancialInfoDoc(BaseDoc):
    def to_fact_rows(self) -> List[Dict[str, Any]]:
        rows = []
        for r in self.data:
            rows.append({
                "symbol": r.get("symbol"),
                "reference_price": r.get("reference_price"),
                "open_price": r.get("open_price"),
                "high_price": r.get("high_price"),
                "low_price": r.get("low_price"),
                "volume": r.get("volume"),
                "book_value": r.get("book_value"),
                "pe": r.get("pe") or r.get("pe_ratio"),
                "pb": r.get("pb"),
                "roe": r.get("roe"),
                "roa": r.get("roa"),
                "beta": r.get("beta"),
                "market_cap": r.get("market_cap") or r.get("market_cap"),
                "listed_volume": r.get("listed_volume") or r.get("listed_volume"),
                "avg_volume_52w": r.get("avg_volume_52w"),
                "high_low_52w": r.get("high_low_52w"),
                "debt": r.get("debt"),
                "equity": r.get("equity"),
                "debt_to_equity": r.get("debt_to_equity"),
                "equity_to_assets": r.get("equity_to_assets"),
                "cash": r.get("cash"),
                "eps_power": r.get("eps_power"),
                "roe_power": r.get("roe_power"),
                "invest_efficiency": r.get("invest_efficiency"),
                "pb_power": r.get("pb_power"),
                "price_growth_power": r.get("price_growth_power")
               
            })
        return rows


@dataclass
class IncomeStatementDoc(BaseDoc):
    def to_fact_rows(self) -> List[Dict[str, Any]]:
        rows = []
        for r in self.data:
            rows.append({
                "period": r.get("period") or r.get("report_date"),
                "revenue": r.get("revenue") or r.get("total_revenue"),
                "operating_profit": r.get("operating_profit"),
                "net_income": r.get("net_income") or r.get("netprofit"),
                "eps": r.get("eps"),
                "source_json": r
            })
        return rows


@dataclass
class BalanceSheetDoc(BaseDoc):
    def to_fact_rows(self) -> List[Dict[str, Any]]:
        rows = []
        for r in self.data:
            rows.append({
                "period": r.get("period") or r.get("report_date"),
                "total_assets": r.get("total_assets") or r.get("assets"),
                "total_liabilities": r.get("total_liabilities") or r.get("liabilities"),
                "shareholder_equity": r.get("shareholder_equity") or r.get("equity"),
                "cash": r.get("cash"),
                "inventory": r.get("inventory"),
                "source_json": r
            })
        return rows


@dataclass
class MatchDetailsDoc(BaseDoc):
    def to_fact_rows(self) -> List[Dict[str, Any]]:
        rows = []
        for r in self.data:
            rows.append({
                "match_datetime": r.get("Time_match") or r.get("time") or r.get("match_datetime"),
                "price": r.get("Price_match") or r.get("price"),
                "volume": r.get("Volume") or r.get("volume"),
                "fluctuation_range": r.get("Increase_decrease") or r.get("fluctuate_range"),
                "accum_volume": r.get("Accum_volume") or r.get("accum_volume")
                
            })
        return rows


@dataclass
class BusinessPlanDoc(BaseDoc):
    def to_fact_rows(self) -> List[Dict[str, Any]]:
        rows = []
        for r in self.data:
            rows.append({
                "year": r.get("Year") or r.get("year") or r.get("period"),
                "target_revenue": r.get("Plan_revenue") or r.get("target_revenue"),
                "target_profit": r.get("Plan_profit") or r.get("target_profit"),
                "capex_plan": r.get("Capex") or r.get("capex_plan"),
                "source_json": r
            })
        return rows

@dataclass
class IndustrialDoc(BaseDoc):
    def to_fact_rows(self) -> List[Dict[str, Any]]:
        rows = []
        
        for r in self.data:
            rows.append({
                "year": r.get("Year") or r.get("year") or r.get("period"),
                "target_revenue": r.get("Plan_revenue") or r.get("target_revenue"),
                "target_profit": r.get("Plan_profit") or r.get("target_profit"),
                "capex_plan": r.get("Capex") or r.get("capex_plan"),
                "source_json": r
            })
        return rows
# helpers for factory selection
_DOC_TYPE_MAP = {
    "trading": TradingDataDoc,
    "financial_info": FinancialInfoDoc,
    "income_statement": IncomeStatementDoc,
    "balance_sheet": BalanceSheetDoc,
    "match_details": MatchDetailsDoc,
    "business_plan": BusinessPlanDoc,
    "default": BaseDoc
}

index_information = {
    "VNINDEX": "VNINDEX là chỉ số phản ánh biến động giá của toàn bộ cổ phiếu niêm yết trên Sở Giao dịch Chứng khoán TP. Hồ Chí Minh (HOSE), ngoại trừ các cổ phiếu thuộc diện bị hạn chế giao dịch.",
    "HNX":"HNX Index là chỉ số phản ánh biến động giá của toàn bộ cổ phiếu niêm yết trên Sở Giao dịch Chứng khoán Hà Nội (HNX), ngoại trừ các cổ phiếu thuộc diện bị hạn chế giao dịch.",
    "UPCOM":"UPCOM Index là chỉ số phản ánh biến động giá của các cổ phiếu đăng ký giao dịch trên thị trường UPCOM do Sở Giao dịch Chứng khoán Hà Nội quản lý.Bao gồm nhiều doanh nghiệp nhà nước cổ phần hóa, doanh nghiệp quy mô nhỏ hoặc đang trong giai đoạn chuyển tiếp",
    "VN30":"VN30 Index là chỉ số phản ánh biến động giá của 30 cổ phiếu có giá trị vốn hóa lớn nhất và thanh khoản cao nhất trên Sở Giao dịch Chứng khoán TP. Hồ Chí Minh (HOSE)."
}
def doc_from_extract(kind: str, payload: Any) -> BaseDoc:
    cls = _DOC_TYPE_MAP.get(kind, BaseDoc)
    return cls.from_extract(payload)

@dataclass
class Unit_And_Currency:
    currency:Optional[str] = "VND"
    unit:Optional[str] = "billions"




#dataclass này để lưu thông tin Balance Sheet
@dataclass
class Pattern_BalanceSheetStandardLoadToDW():
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None    
    report_type: Optional[str] = None
    year:Optional[str] = None
    period:Optional[str] = None
    source_period: Optional[str] = None
    source_indicator: Optional[str] = None
    source_value: Optional[str] = None
    metric_code:Optional[str] = None
    metric_name_en:Optional[str] = None
    metric_group:Optional[str] = None
    metric_value:Optional[float] = None
    currency:Optional[str] = "VND"
    unit:Optional[str] = "millions_vnd"
    metric_key: Optional[str] = None
    update_time:Optional[str] = None





    METRIC_MAPPING = {

    # ======================
    # ASSETS (TÀI SẢN)
    # ======================
    "I. Tiền mặt chứng từ có giá trị ngoại tệ kim loại quý đá quý": {
        "metric_code": "CASH_AND_VALUABLES",
        "metric_name_en": "Cash and Valuables",
        "metric_group": "ASSETS",
    },
    "II. Tiền gửi tại NHNN": {
        "metric_code": "DEPOSITS_WITH_CENTRAL_BANK",
        "metric_name_en": "Deposits with the Central Bank",
        "metric_group": "ASSETS",
    },
    "III. Tín phiếu kho bạc và các giấy tờ có giá ngắn hạn đủ tiêu chuẩn khác": {
        "metric_code": "T_BILLS_AND_ELIGIBLE_SHORT_TERM_SECURITIES",
        "metric_name_en": "Treasury Bills and Other Eligible Short-term Securities",
        "metric_group": "ASSETS",
    },
    "IV. Tiền vàng gửi tại các TCTD khác và cho vay các TCTD khác": {
        "metric_code": "INTERBANK_PLACEMENTS_AND_LOANS",
        "metric_name_en": "Placements and Loans to Other Credit Institutions",
        "metric_group": "ASSETS",
    },
    "1. Tiền Vàng gửi tại các TCTD khác": {
        "metric_code": "PLACEMENTS_WITH_CREDIT_INSTITUTIONS",
        "metric_name_en": "Placements with Credit Institutions",
        "metric_group": "ASSETS",
    },
    "2. Cho vay các TCTD khác": {
        "metric_code": "LOANS_TO_CREDIT_INSTITUTIONS",
        "metric_name_en": "Loans to Credit Institutions",
        "metric_group": "ASSETS",
    },
    "3. Dự phòng rủi ro cho vay các TCTD khác": {
        "metric_code": "ECL_ALLOWANCE_LOANS_TO_CREDIT_INSTITUTIONS",
        "metric_name_en": "Allowance for Loans to Credit Institutions",
        "metric_group": "ASSETS",
    },

    "V. Chứng khoán kinh doanh": {
        "metric_code": "TRADING_SECURITIES_NET",
        "metric_name_en": "Trading Securities (Net)",
        "metric_group": "ASSETS",
    },
    "1. Chứng khoán kinh doanh": {
        "metric_code": "TRADING_SECURITIES_GROSS",
        "metric_name_en": "Trading Securities (Gross)",
        "metric_group": "ASSETS",
    },
    "2. Dự phòng giảm giá chứng khoán kinh doanh": {
        "metric_code": "ALLOWANCE_TRADING_SECURITIES",
        "metric_name_en": "Allowance for Trading Securities",
        "metric_group": "ASSETS",
    },

    "VI. Các công cụ tài chính phái sinh và các tài sản tài chính khác": {
        "metric_code": "DERIVATIVES_AND_OTHER_FINANCIAL_ASSETS",
        "metric_name_en": "Derivatives and Other Financial Assets",
        "metric_group": "ASSETS",
    },

    "VII. Cho vay khách hàng": {
        "metric_code": "LOANS_TO_CUSTOMERS_NET",
        "metric_name_en": "Loans to Customers (Net)",
        "metric_group": "ASSETS",
    },
    "1. Cho vay khách hàng": {
        "metric_code": "LOANS_TO_CUSTOMERS_GROSS",
        "metric_name_en": "Loans to Customers (Gross)",
        "metric_group": "ASSETS",
    },
    "2. Dự phòng rủi ro cho vay khách hàng": {
        "metric_code": "ECL_ALLOWANCE_LOANS_TO_CUSTOMERS",
        "metric_name_en": "Allowance for Loans to Customers",
        "metric_group": "ASSETS",
    },

    "VIII. Chứng khoán đầu tư": {
        "metric_code": "INVESTMENT_SECURITIES_NET",
        "metric_name_en": "Investment Securities (Net)",
        "metric_group": "ASSETS",
    },
    "1. Chứng khoán đầu tư sẵn sàng để bán": {
        "metric_code": "AFS_SECURITIES",
        "metric_name_en": "Available-for-Sale Securities",
        "metric_group": "ASSETS",
    },
    "2. Chứng khoán đầu tư giữ đến ngày đáo hạn": {
        "metric_code": "HTM_SECURITIES",
        "metric_name_en": "Held-to-Maturity Securities",
        "metric_group": "ASSETS",
    },
    "3. Dự phòng giảm giá chứng khoán đầu tư": {
        "metric_code": "ALLOWANCE_INVESTMENT_SECURITIES",
        "metric_name_en": "Allowance for Investment Securities",
        "metric_group": "ASSETS",
    },

    "IX. Góp vốn đầu tư dài hạn": {
        "metric_code": "LONG_TERM_INVESTMENTS_NET",
        "metric_name_en": "Long-term Investments (Net)",
        "metric_group": "ASSETS",
    },
    "1. Đầu tư vào công ty con": {
        "metric_code": "INVESTMENTS_IN_SUBSIDIARIES",
        "metric_name_en": "Investments in Subsidiaries",
        "metric_group": "ASSETS",
    },
    "2. Góp vốn liên doanh": {
        "metric_code": "JOINT_VENTURES",
        "metric_name_en": "Joint Ventures",
        "metric_group": "ASSETS",
    },
    "3. Đầu tư vào công ty liên kết": {
        "metric_code": "ASSOCIATES",
        "metric_name_en": "Investments in Associates",
        "metric_group": "ASSETS",
    },
    "4. Đầu tư dài hạn khác": {
        "metric_code": "OTHER_LONG_TERM_INVESTMENTS",
        "metric_name_en": "Other Long-term Investments",
        "metric_group": "ASSETS",
    },
    "5. Dự phòng giảm giá đầu tư dài hạn": {
        "metric_code": "ALLOWANCE_LONG_TERM_INVESTMENTS",
        "metric_name_en": "Allowance for Long-term Investments",
        "metric_group": "ASSETS",
    },

    "X. Tài sản cố định": {
        "metric_code": "FIXED_ASSETS_NET",
        "metric_name_en": "Fixed Assets (Net)",
        "metric_group": "ASSETS",
    },
    "1. Tài sản cố định hữu hình": {
        "metric_code": "TANGIBLE_FIXED_ASSETS_NET",
        "metric_name_en": "Tangible Fixed Assets (Net)",
        "metric_group": "ASSETS",
    },
    "- Nguyên giá": {
        "metric_code": "FIXED_ASSETS_COST",
        "metric_name_en": "Cost",
        "metric_group": "ASSETS",
    },
    "- Giá trị hao mòn lũy kế": {
        "metric_code": "ACCUMULATED_DEPRECIATION",
        "metric_name_en": "Accumulated Depreciation",
        "metric_group": "ASSETS",
    },
    "2. Tài sản cố định thuê tài chính": {
        "metric_code": "FINANCE_LEASE_FIXED_ASSETS_NET",
        "metric_name_en": "Finance Lease Fixed Assets (Net)",
        "metric_group": "ASSETS",
    },
    "3. Tài sản cố định vô hình": {
        "metric_code": "INTANGIBLE_ASSETS_NET",
        "metric_name_en": "Intangible Assets (Net)",
        "metric_group": "ASSETS",
    },
    "5. Chi phí XDCB dở dang": {
        "metric_code": "CIP_CONSTRUCTION_IN_PROGRESS",
        "metric_name_en": "Construction in Progress",
        "metric_group": "ASSETS",
    },

    "XI. Bất động sản đầu tư": {
        "metric_code": "INVESTMENT_PROPERTIES_NET",
        "metric_name_en": "Investment Properties (Net)",
        "metric_group": "ASSETS",
    },

    "XII. Tài sản có khác": {
        "metric_code": "OTHER_ASSETS_NET",
        "metric_name_en": "Other Assets (Net)",
        "metric_group": "ASSETS",
    },
    "1. Các khoản phải thu": {
        "metric_code": "RECEIVABLES",
        "metric_name_en": "Receivables",
        "metric_group": "ASSETS",
    },
    "2. Các khoản lãi phí phải thu": {
        "metric_code": "ACCRUED_INTEREST_AND_FEES_RECEIVABLE",
        "metric_name_en": "Accrued Interest and Fees Receivable",
        "metric_group": "ASSETS",
    },
    "3. Tài sản thuế TNDN hoãn lại": {
        "metric_code": "DEFERRED_TAX_ASSETS",
        "metric_name_en": "Deferred Tax Assets",
        "metric_group": "ASSETS",
    },
    "4. Tài sản có khác": {
        "metric_code": "OTHER_ASSETS_GROSS",
        "metric_name_en": "Other Assets (Gross)",
        "metric_group": "ASSETS",
    },
    "- Trong đó: Lợi thế thương mại": {
        "metric_code": "GOODWILL",
        "metric_name_en": "Goodwill",
        "metric_group": "ASSETS",
    },
    "5. Các khoản dự phòng rủi ro cho các tài sản có nội bảng khác": {
        "metric_code": "ALLOWANCE_OTHER_ON_BALANCE_ASSETS",
        "metric_name_en": "Allowance for Other On-balance Sheet Assets",
        "metric_group": "ASSETS",
    },

    "TỔNG CỘNG TÀI SẢN": {
        "metric_code": "TOTAL_ASSETS",
        "metric_name_en": "Total Assets",
        "metric_group": "ASSETS",
    },

    # ======================
    # LIABILITIES (NỢ PHẢI TRẢ)
    # ======================
    "I. Các khoản nợ chính phủ và NHNN": {
        "metric_code": "DUE_TO_GOVERNMENT_AND_CENTRAL_BANK",
        "metric_name_en": "Due to Government and the Central Bank",
        "metric_group": "LIABILITIES",
    },
    "II. Tiền gửi và cho vay các TCTD khác": {
        "metric_code": "DUE_TO_CREDIT_INSTITUTIONS",
        "metric_name_en": "Due to Other Credit Institutions",
        "metric_group": "LIABILITIES",
    },
    "1. Tiền gửi các tổ chức tín dụng khác": {
        "metric_code": "DEPOSITS_FROM_CREDIT_INSTITUTIONS",
        "metric_name_en": "Deposits from Credit Institutions",
        "metric_group": "LIABILITIES",
    },
    "2. Vay các TCTD khác": {
        "metric_code": "BORROWINGS_FROM_CREDIT_INSTITUTIONS",
        "metric_name_en": "Borrowings from Credit Institutions",
        "metric_group": "LIABILITIES",
    },
    "III. Tiền gửi khách hàng": {
        "metric_code": "CUSTOMER_DEPOSITS",
        "metric_name_en": "Customer Deposits",
        "metric_group": "LIABILITIES",
    },
    "IV. Các công cụ tài chính phái sinh và các khoản nợ tài chính khác": {
        "metric_code": "DERIVATIVES_AND_OTHER_FINANCIAL_LIABILITIES",
        "metric_name_en": "Derivatives and Other Financial Liabilities",
        "metric_group": "LIABILITIES",
    },
    "V. Vốn tài trợ, uỷ thác đầu tư mà ngân hàng chịu rủi ro": {
        "metric_code": "TRUST_AND_INVESTMENT_FUNDS_BANK_BEARING_RISK",
        "metric_name_en": "Trust and Investment Funds (Bank Bearing Risk)",
        "metric_group": "LIABILITIES",
    },
    "VI. Phát hành giấy tờ có giá": {
        "metric_code": "DEBT_SECURITIES_ISSUED",
        "metric_name_en": "Debt Securities Issued",
        "metric_group": "LIABILITIES",
    },
    "VII. Các khoản nợ khác": {
        "metric_code": "OTHER_LIABILITIES",
        "metric_name_en": "Other Liabilities",
        "metric_group": "LIABILITIES",
    },
    "1. Các khoản lãi phí phải trả": {
        "metric_code": "ACCRUED_INTEREST_AND_FEES_PAYABLE",
        "metric_name_en": "Accrued Interest and Fees Payable",
        "metric_group": "LIABILITIES",
    },
    "2. Thuế TNDN hoãn lại phải trả": {
        "metric_code": "DEFERRED_TAX_LIABILITIES",
        "metric_name_en": "Deferred Tax Liabilities",
        "metric_group": "LIABILITIES",
    },
    "3. Các khoản phải trả và công nợ khác": {
        "metric_code": "PAYABLES_AND_OTHER_LIABILITIES",
        "metric_name_en": "Payables and Other Liabilities",
        "metric_group": "LIABILITIES",
    },
    "4. Dự phòng rủi ro khác": {
        "metric_code": "OTHER_PROVISIONS",
        "metric_name_en": "Other Provisions",
        "metric_group": "LIABILITIES",
    },

    # ======================
    # EQUITY (VỐN CHỦ SỞ HỮU)
    # ======================
    "VIII. Vốn chủ sở hữu": {
        "metric_code": "TOTAL_EQUITY",
        "metric_name_en": "Total Equity",
        "metric_group": "EQUITY",
    },
    "1. Vốn của Tổ chức tín dụng": {
        "metric_code": "OWNERS_EQUITY_BANK",
        "metric_name_en": "Owner's Equity (Bank)",
        "metric_group": "EQUITY",
    },
    "- Vốn điều lệ": {
        "metric_code": "PAID_IN_CAPITAL",
        "metric_name_en": "Paid-in Capital",
        "metric_group": "EQUITY",
    },
    "- Vốn đầu tư XDCB": {
        "metric_code": "CAPITAL_FOR_CONSTRUCTION",
        "metric_name_en": "Capital for Construction",
        "metric_group": "EQUITY",
    },
    "- Thặng dư vốn cổ phần": {
        "metric_code": "SHARE_PREMIUM",
        "metric_name_en": "Share Premium",
        "metric_group": "EQUITY",
    },
    "- Cổ phiếu quỹ": {
        "metric_code": "TREASURY_SHARES",
        "metric_name_en": "Treasury Shares",
        "metric_group": "EQUITY",
    },
    "- Cổ phiếu ưu đãi": {
        "metric_code": "PREFERRED_SHARES",
        "metric_name_en": "Preferred Shares",
        "metric_group": "EQUITY",
    },
    "- Vốn khác": {
        "metric_code": "OTHER_CAPITAL",
        "metric_name_en": "Other Capital",
        "metric_group": "EQUITY",
    },
    "2. Quỹ của TCTD": {
        "metric_code": "BANK_FUNDS",
        "metric_name_en": "Bank Funds",
        "metric_group": "EQUITY",
    },
    "3. Chênh lệch tỷ giá hối đoái": {
        "metric_code": "FX_TRANSLATION_DIFFERENCES",
        "metric_name_en": "Foreign Exchange Translation Differences",
        "metric_group": "EQUITY",
    },
    "4. Chênh lệch đánh giá lại tài sản": {
        "metric_code": "ASSET_REVALUATION_DIFFERENCES",
        "metric_name_en": "Asset Revaluation Differences",
        "metric_group": "EQUITY",
    },
    "5. Lợi nhuận chưa phân phối/Lỗ lũy kế": {
        "metric_code": "RETAINED_EARNINGS_ACCUMULATED_LOSSES",
        "metric_name_en": "Retained Earnings / Accumulated Losses",
        "metric_group": "EQUITY",
    },
    "6. Nguồn kinh phí và quỹ khác": {
        "metric_code": "OTHER_FUNDS",
        "metric_name_en": "Other Funds",
        "metric_group": "EQUITY",
    },
    "IX. Lợi ích của cổ đông không kiểm soát": {
        "metric_code": "NON_CONTROLLING_INTERESTS",
        "metric_name_en": "Non-controlling Interests",
        "metric_group": "EQUITY",
    },

    "TỔNG NỢ PHẢI TRẢ VÀ VỐN CHỦ SỞ HỮU": {
        "metric_code": "TOTAL_LIABILITIES_AND_EQUITY",
        "metric_name_en": "Total Liabilities and Equity",
        "metric_group": "LIABILITIES_EQUITY",
    },
}

# -dataclass này để lưu thông tin Income Statement

@dataclass
class Pattern_IncomeStatementStandardLoadToDW():
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_name: Optional[str] = None
    report_type: Optional[str] = None
    year:Optional[str] = None
    period:Optional[str] = None
    source_period: Optional[str] = None
    source_indicator: Optional[str] = None
    source_value: Optional[str] = None
    metric_code:Optional[str] = None
    metric_name_en:Optional[str] = None
    metric_group:Optional[str] = None
    metric_value:Optional[float] = None
    currency:Optional[str] = "VND"
    unit:Optional[str] = "millions_vnd"
    metric_key: Optional[str] = None
    update_time:Optional[str] = None

    METRIC_MAPPING = {

    # timeline
    "Quý":{
        "Q1": "Quarter_1",
        "Q2": "Quarter_2",
        "Q3": "Quarter_3",
        "Q4": "Quarter_4"
    },
    # --- Core Income & Expense ---
    "Thu nhập lãi thuần": {
        "metric_code": "NET_INTEREST_INCOME",
        "metric_name_en": "Net Interest Income",
        "metric_group": "CORE_INCOME_EXPENSE"
    },
    "Thu nhập từ lãi và các khoản thu nhập tương tự": {
        "metric_code": "INTEREST_AND_SIMILAR_INCOME",
        "metric_name_en": "Interest and Similar Income",
        "metric_group": "CORE_INCOME_EXPENSE"
    },
    "Chi phí lãi và các chi phí tương tự": {
        "metric_code": "INTEREST_AND_SIMILAR_EXPENSES",
        "metric_name_en": "Interest and Similar Expenses",
        "metric_group": "CORE_INCOME_EXPENSE"
    },
    "Lãi/Lỗ thuần từ hoạt động dịch vụ": {
        "metric_code": "NET_FEE_COMMISSION_INCOME",
        "metric_name_en": "Net Fee and Commission Income",
        "metric_group": "CORE_INCOME_EXPENSE"
    },
    "Thu nhập từ hoạt động dịch vụ": {
        "metric_code": "FEE_COMMISSION_INCOME",
        "metric_name_en": "Fee and Commission Income",
        "metric_group": "CORE_INCOME_EXPENSE"
    },
    "Chi phí hoạt động dịch vụ": {
        "metric_code": "FEE_COMMISSION_EXPENSES",
        "metric_name_en": "Fee and Commission Expenses",
        "metric_group": "CORE_INCOME_EXPENSE"
    },

    # --- Financial Trading ---
    "Lãi/Lỗ thuần từ hoạt động kinh doanh ngoại hối": {
        "metric_code": "NET_FX_TRADING_INCOME",
        "metric_name_en": "Net Foreign Exchange Trading Income",
        "metric_group": "FINANCIAL_TRADING"
    },
    "Lãi/Lỗ thuần từ mua bán chứng khoán kinh doanh": {
        "metric_code": "NET_TRADING_SECURITIES_INCOME",
        "metric_name_en": "Net Trading Securities Income",
        "metric_group": "FINANCIAL_TRADING"
    },
    "Lãi/Lỗ thuần từ mua bán chứng khoán đầu tư": {
        "metric_code": "NET_INVESTMENT_SECURITIES_INCOME",
        "metric_name_en": "Net Investment Securities Income",
        "metric_group": "FINANCIAL_TRADING"
    },

    # --- Other Operating Activities ---
    "Lãi/Lỗ thuần từ hoạt động khác": {
        "metric_code": "NET_OTHER_OPERATING_INCOME",
        "metric_name_en": "Net Other Operating Income",
        "metric_group": "OTHER_OPERATING"
    },
    "Thu nhập từ hoạt động khác": {
        "metric_code": "OTHER_OPERATING_INCOME",
        "metric_name_en": "Other Operating Income",
        "metric_group": "OTHER_OPERATING"
    },
    "Chi phí hoạt động khác": {
        "metric_code": "OTHER_OPERATING_EXPENSES",
        "metric_name_en": "Other Operating Expenses",
        "metric_group": "OTHER_OPERATING"
    },
    "Thu nhập từ hoạt động góp vốn mua cổ phần": {
        "metric_code": "INCOME_FROM_EQUITY_INVESTMENTS",
        "metric_name_en": "Income from Equity Investments",
        "metric_group": "OTHER_OPERATING"
    },

    # --- Expenses & Profit ---
    "Chi phí hoạt động": {
        "metric_code": "OPERATING_EXPENSES",
        "metric_name_en": "Operating Expenses",
        "metric_group": "EXPENSES_PROFIT"
    },
    "Lợi nhuận từ HĐKD trước chi phí dự phòng rủi ro tín dụng": {
        "metric_code": "OPERATING_PROFIT_BEFORE_CREDIT_PROVISION",
        "metric_name_en": "Operating Profit before Credit Risk Provision",
        "metric_group": "EXPENSES_PROFIT"
    },
    "Chi phí dự phòng rủi ro tín dụng": {
        "metric_code": "CREDIT_RISK_PROVISION_EXPENSES",
        "metric_name_en": "Credit Risk Provision Expenses",
        "metric_group": "EXPENSES_PROFIT"
    },
    "Tổng lợi nhuận trước thuế": {
        "metric_code": "PROFIT_BEFORE_TAX",
        "metric_name_en": "Profit before Tax",
        "metric_group": "EXPENSES_PROFIT"
    },
    "Chi phí thuế TNDN": {
        "metric_code": "CORPORATE_INCOME_TAX_EXPENSE",
        "metric_name_en": "Corporate Income Tax Expense",
        "metric_group": "EXPENSES_PROFIT"
    },
    "Chi phí thuế thu nhập hiện hành": {
        "metric_code": "CURRENT_INCOME_TAX_EXPENSE",
        "metric_name_en": "Current Income Tax Expense",
        "metric_group": "EXPENSES_PROFIT"
    },
    "Chi phí thuế TNDN hoãn lại": {
        "metric_code": "DEFERRED_INCOME_TAX_EXPENSE",
        "metric_name_en": "Deferred Income Tax Expense",
        "metric_group": "EXPENSES_PROFIT"
    },
    "Lợi nhuận sau thuế thu nhập doanh nghiệp": {
        "metric_code": "PROFIT_AFTER_TAX",
        "metric_name_en": "Profit after Tax",
        "metric_group": "EXPENSES_PROFIT"
    },
    "Lợi ích của cổ đông thiểu số và cổ tức ưu đãi": {
        "metric_code": "MINORITY_INTERESTS_AND_PREFERRED_DIVIDENDS",
        "metric_name_en": "Minority Interests and Preferred Dividends",
        "metric_group": "EXPENSES_PROFIT"
    },
    "LNST sau khi điều chỉnh lợi ích của CĐTS và cổ tức ưu đãi": {
        "metric_code": "NET_PROFIT_ATTRIBUTABLE_TO_PARENT",
        "metric_name_en": "Net Profit Attributable to Parent Shareholders",
        "metric_group": "EXPENSES_PROFIT"
    }
}


def _normalize_metric_label(value: object) -> str:
    normalized = _normalize_financial_indicator(value)
    return "".join(char for char in normalized if char.isalnum())


def _parse_financial_period(value: object, report_type: str) -> tuple[Optional[str], str, str]:
    source_period = " ".join(str(value).split())
    normalized = _normalize_financial_indicator(source_period)

    quarter = re.search(r"\b(?:quy|q|quarter)\s*([1-4])\D*(20\d{2})\b", normalized)
    if quarter is None:
        quarter = re.search(r"\b(20\d{2})\D*(?:quy|q|quarter)\s*([1-4])\b", normalized)
        if quarter:
            year, quarter_number = quarter.groups()
        else:
            year = None
            quarter_number = None
    else:
        quarter_number, year = quarter.groups()

    if quarter_number:
        return year, f"Q{quarter_number}", f"Quarter_{quarter_number}"

    year_match = re.search(r"\b(?:nam|year|fy)\D*(20\d{2})\b", normalized)
    if year_match is None:
        year_match = re.search(r"\b(20\d{2})\b", normalized)
    year = year_match.group(1) if year_match else None
    if year:
        return year, "FY", "Year"
    return None, source_period, report_type.title() if report_type else "Unknown"


def financial_statement_models(
    records: list[Mapping[str, Any]],
    symbol: Optional[str],
    report_type: str,
    statement_type: str,
    *,
    currency: str = "VND",
    unit: str = "millions_vnd",
) -> list[Pattern_BalanceSheetStandardLoadToDW | Pattern_IncomeStatementStandardLoadToDW]:
    """Map extracted long-form rows without discarding unmapped source values."""
    statement = statement_type.casefold().replace("-", "_").replace(" ", "_")
    if statement in {"balance", "balance_sheet"}:
        model_type = Pattern_BalanceSheetStandardLoadToDW
        mapping = model_type.METRIC_MAPPING
        report_name = "balance_sheet"
    elif statement in {"income", "income_statement"}:
        model_type = Pattern_IncomeStatementStandardLoadToDW
        mapping = model_type.METRIC_MAPPING
        report_name = "income_statement"
    else:
        raise ValueError(f"Unsupported financial statement type: {statement_type!r}")

    normalized_mapping = {
        _normalize_metric_label(label): definition
        for label, definition in mapping.items()
        if isinstance(definition, dict)
    }
    mapped_records = []
    for record in records:
        source_symbol = str(record.get("symbol") or symbol or "").strip().upper()
        if not source_symbol:
            raise ValueError("Financial statement row is missing symbol")
        source_report_type = str(record.get("report_type") or report_type).casefold()
        source_indicator = " ".join(str(record.get("indicator", "")).split())
        source_period = record.get("period", "")
        source_value = record.get("value")
        metric = normalized_mapping.get(_normalize_metric_label(source_indicator))
        year, period, time_report_type = _parse_financial_period(
            source_period, source_report_type
        )
        normalized_value = norm_numeric(source_value)
        metric_value = float(normalized_value) if normalized_value is not None else None
        key_payload = [
            source_symbol,
            source_report_type,
            year,
            period,
            metric.get("metric_code") if metric else None,
            _normalize_metric_label(source_indicator),
        ]
        metric_key = hashlib.sha256(
            json.dumps(key_payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

        common = {
            "symbol": source_symbol,
            "time_report_type": time_report_type,
            "report_type": source_report_type,
            "year": year,
            "period": period,
            "source_period": str(source_period),
            "source_indicator": source_indicator,
            "source_value": None if source_value is None else str(source_value),
            "metric_code": metric.get("metric_code") if metric else None,
            "metric_name_en": metric.get("metric_name_en") if metric else None,
            "metric_group": metric.get("metric_group") if metric else None,
            "metric_value": metric_value,
            "currency": currency,
            "unit": unit,
            "metric_key": metric_key,
        }
        if model_type is Pattern_BalanceSheetStandardLoadToDW:
            mapped_records.append(
                model_type(financial_report_type=report_name, **common)
            )
        else:
            mapped_records.append(
                model_type(financial_report_name=report_name, **common)
            )
    return mapped_records


#  silver
@dataclass
class BalanceSheetAsset:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    CASH_AND_VALUABLES: Optional[float] = None
    DEPOSITS_WITH_CENTRAL_BANK: Optional[float] = None
    T_BILLS_AND_ELIGIBLE_SHORT_TERM_SECURITIES: Optional[float] = None
    INTERBANK_PLACEMENTS_AND_LOANS: Optional[float] = None
    TRADING_SECURITIES_NET: Optional[float] = None
    DERIVATIVES_AND_OTHER_FINANCIAL_ASSETS: Optional[float] = None
    LOANS_TO_CUSTOMERS_NET: Optional[float] = None
    INVESTMENT_SECURITIES_NET: Optional[float] = None
    LONG_TERM_INVESTMENTS_NET: Optional[float] = None
    FIXED_ASSETS_NET: Optional[float] = None
    INVESTMENT_PROPERTIES_NET: Optional[float] = None
    OTHER_ASSETS_NET: Optional[float] = None
    TOTAL_ASSETS: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class InterbankPlacementsAndLoansDetails:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    PLACEMENTS_WITH_CREDIT_INSTITUTIONS: Optional[float] = None
    LOANS_TO_CREDIT_INSTITUTIONS: Optional[float] = None
    ECL_ALLOWANCE_LOANS_TO_CREDIT_INSTITUTIONS: Optional[float] = None
    INTERBANK_PLACEMENTS_AND_LOANS: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class TradingSecuritiesNetDetails:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    TRADING_SECURITIES_GROSS: Optional[float] = None
    ALLOWANCE_TRADING_SECURITIES: Optional[float] = None
    TRADING_SECURITIES_NET: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class LoanToCustomersNetDetails:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    LOANS_TO_CUSTOMERS_GROSS: Optional[float] = None
    ECL_ALLOWANCE_LOANS_TO_CUSTOMERS: Optional[float] = None
    LOANS_TO_CUSTOMERS_NET: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class InvesmentSecuritiesNetDetails:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    AFS_SECURITIES: Optional[float] = None
    HTM_SECURITIES: Optional[float] = None
    ALLOWANCE_INVESTMENT_SECURITIES: Optional[float] = None
    INVESTMENT_SECURITIES_NET: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class FixedAssetsNetDetails:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    TANGIBLE_FIXED_ASSETS_NET: Optional[float] = None
    FIXED_ASSETS_COST: Optional[float] = None
    ACCUMULATED_DEPRECIATION: Optional[float] = None
    HIERACHY_OF_FIXED_ASSETS_COST: Optional[float] = None
    HIERACHY_OF_ACCUMULATED_DEPRECIATION: Optional[float] = None
    PARENT_OF_ACCUMULATED_DEPRECIATION: Optional[float] = None
    PARENT_OF_FIXED_ASSETS_COST: Optional[float] = None
    FINANCE_LEASE_FIXED_ASSETS_NET: Optional[float] = None
    INTANGIBLE_ASSETS_NET: Optional[float] = None
    CIP_CONSTRUCTION_IN_PROGRESS: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class OtherAssetsNet:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    RECEIVABLES_NET: Optional[float] = None
    ACCRUED_INTEREST_AND_FEES_RECEIVABLE: Optional[float] = None
    DEFERRED_TAX_ASSETS: Optional[float] = None
    OTHER_ASSETS_GROSS: Optional[float] = None
    GOODWILL: Optional[float] = None
    ALLOWANCE_OTHER_ON_BALANCE_ASSETS: Optional[float] = None
    HIERACHY_OF_ALLOWANCE_OTHER_ON_BALANCE_ASSETS: Optional[float] = None
    HIERACHY_OF_GOODWILL: Optional[float] = None
    PARENT_OF_GOODWILL: Optional[float] = None
    PARENT_OF_ALLOWANCE_OTHER_ON_BALANCE_ASSETS: Optional[float] = None
    OTHER_ASSETS_NET: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class BalanceSheetLiabilities:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    DUE_TO_GOVERNMENT_AND_CENTRAL_BANK: Optional[float] = None
    DUE_TO_CREDIT_INSTITUTIONS: Optional[float] = None
    DEPOSITS_FROM_CREDIT_INSTITUTIONS: Optional[float] = None
    BORROWINGS_FROM_CREDIT_INSTITUTIONS: Optional[float] = None
    HIERACHY_OF_DEPOSITS_FROM_CREDIT_INSTITUTIONS: Optional[float] = None
    HIERACHY_OF_BORROWINGS_FROM_CREDIT_INSTITUTIONS: Optional[float] = None
    PARENT_OF_DEPOSITS_FROM_CREDIT_INSTITUTIONS: Optional[float] = None
    PARENT_OF_BORROWINGS_FROM_CREDIT_INSTITUTIONS: Optional[float] = None
    CUSTOMER_DEPOSITS: Optional[float] = None
    DERIVATIVES_AND_OTHER_FINANCIAL_LIABILITIES: Optional[float] = None
    TRUST_AND_INVESTMENT_FUNDS_BANK_BEARING_RISK: Optional[float] = None
    DEBT_SECURITIES_ISSUED: Optional[float] = None
    OTHER_LIABILITIES: Optional[float] = None
    ACCRUED_INTEREST_AND_FEES_PAYABLE: Optional[float] = None
    DEFERRED_TAX_LIABILITIES: Optional[float] = None
    PAYABLES_AND_OTHER_LIABILITIES: Optional[float] = None
    OTHER_PROVISIONS: Optional[float] = None
    HIERACHY_OF_ACCRUED_INTEREST_AND_FEES_PAYABLE: Optional[float] = None
    HIERACHY_OF_DEFERRED_TAX_LIABILITIES: Optional[float] = None
    HIERACHY_OF_PAYABLES_AND_OTHER_LIABILITIES: Optional[float] = None
    HIERACHY_OF_OTHER_PROVISIONS: Optional[float] = None
    PARENT_OF_ACCRUED_INTEREST_AND_FEES_PAYABLE: Optional[float] = None
    PARENT_OF_DEFERRED_TAX_LIABILITIES: Optional[float] = None
    PARENT_OF_PAYABLES_AND_OTHER_LIABILITIES: Optional[float] = None
    PARENT_OF_OTHER_PROVISIONS: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class BalanceSheetTotalEquity:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    OWNERS_EQUITY_BANK: Optional[float] = None
    BANK_FUNDS: Optional[float] = None
    FX_TRANSLATION_DIFFERENCES: Optional[float] = None
    ASSET_REVALUATION_DIFFERENCES: Optional[float] = None
    RETAINED_EARNINGS_ACCUMULATED_LOSSES: Optional[float] = None
    OTHER_FUNDS: Optional[float] = None
    NON_CONTROLLING_INTERESTS: Optional[float] = None
    TOTAL_EQUITY: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class BalanceSheetOwnersEquityBank:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    PAID_IN_CAPITAL: Optional[float] = None
    CAPITAL_FOR_CONSTRUCTION: Optional[float] = None
    SHARE_PREMIUM: Optional[float] = None
    TREASURY_SHARES: Optional[float] = None
    PREFERRED_SHARES: Optional[float] = None
    OTHER_CAPITAL: Optional[float] = None
    update_time: Optional[str] = None


@dataclass
class  IncomeStatementCoreIncomeAndExpense:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    NET_INTEREST_INCOME: Optional[float] = None
    INTEREST_AND_SIMILAR_INCOME: Optional[float] = None
    INTEREST_AND_SIMILAR_EXPENSES: Optional[float] = None
    NET_FEE_COMMISSION_INCOME: Optional[float] = None
    FEE_COMMISSION_INCOME: Optional[float] = None
    NET_FEE_AND_COMMISSION_INCOME: Optional[float] = None
    FEE_COMMISSION_EXPENSES: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class IncomeStatementFinancialTrading:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    NET_FX_TRADING_INCOME: Optional[float] = None
    NET_TRADING_SECURITIES_INCOME: Optional[float] = None
    NET_INVESTMENT_SECURITIES_INCOME: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class IncomeStatementOtherOperationActivities:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    NET_OTHER_OPERATIONAL_INCOME: Optional[float] = None
    OTHER_OPERATING_INCOME: Optional[float] = None
    OTHER_OPERATING_EXPENSES: Optional[float] = None
    INCOME_FROM_EQUITY_INVESTMENTS: Optional[float] = None
    update_time: Optional[str] = None

@dataclass
class IncomeStatementExpenseAndProfit:
    symbol: str
    time_report_type:Optional[str] = None
    financial_report_type: Optional[str] = None
    year: Optional[str] = None
    period: Optional[str] = None
    OPERATING_EXPENSES: Optional[float] = None
    OPERATING_PROFIT_BEFORE_CREDIT_PROVISION: Optional[float] = None
    CREDIT_RISK_PROVISION_EXPENSES: Optional[float] = None
    PROFIT_BEFORE_TAX: Optional[float] = None
    CORPORATE_INCOME_TAX_EXPENSE: Optional[float] = None
    CURRENT_INCOME_TAX_EXPENSE: Optional[float] = None
    DEFERRED_INCOME_TAX_EXPENSE: Optional[float] = None
    PROFIT_AFTER_TAX: Optional[float] = None
    MINORITY_INTERESTS_AND_PREFERRED_DIVIDENDS: Optional[float] = None
    NET_PROFIT_ATTRIBUTABLE_TO_PARENT: Optional[float] = None
    update_time: Optional[str] = None