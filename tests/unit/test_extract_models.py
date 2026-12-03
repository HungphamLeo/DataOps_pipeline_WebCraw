from dataclasses import fields

import pandas as pd

from flows.cophieu68_deploy_full_pipeline.ingestion.dto.extract_models import (
    BalanceSheetLiabilities,
    IncomeStatementExpenseAndProfit,
    financial_statement_models,
    financial_statement_records,
    StockFinancialReportSummary,
)


def test_financial_report_summary_models_observed_indicators_and_dynamic_periods():
    summary = StockFinancialReportSummary(
        revenue_sales_goods_services={"Qúy 3 2026": "62669083"},
        profit_before_tax={"Qúy 3 2026": "9108749"},
        profit_after_tax={"Qúy 3 2026": "8265460"},
        parent_profit_after_tax={"Qúy 3 2026": "8217340"},
        total_assets={"Qúy 3 2026": "100000"},
        total_debt={"Qúy 3 2026": "40000"},
        equity={"Qúy 3 2026": "60000"},
    )

    assert summary.revenue_sales_goods_services["Qúy 3 2026"] == "62669083"
    assert [field.name for field in fields(summary)] == [
        "revenue_sales_goods_services",
        "profit_before_tax",
        "profit_after_tax",
        "parent_profit_after_tax",
        "total_assets",
        "total_debt",
        "equity",
        "other_indicators",
    ]


def test_financial_report_summary_period_values_have_independent_defaults():
    first = StockFinancialReportSummary()
    second = StockFinancialReportSummary()

    first.total_assets["Năm 2025"] = "123"

    assert second.total_assets == {}


def test_financial_report_summary_parses_integer_columns_and_period_header_row():
    dataframe = pd.DataFrame([
        ["Chỉ tiêu", "Qúy 3 2026", "Năm 2025"],
        ["Doanh thu bán hàng và CCDV", "62669083", "158332318"],
        ["Tổng lợi nhuận trước thuế", "9108749", "18040592"],
        ["Chỉ tiêu mới", "10", None],
    ])

    summary = StockFinancialReportSummary.from_dataframe(dataframe)

    assert summary.revenue_sales_goods_services == {
        "Qúy 3 2026": "62669083",
        "Năm 2025": "158332318",
    }
    assert summary.profit_before_tax == {
        "Qúy 3 2026": "9108749",
        "Năm 2025": "18040592",
    }
    assert summary.other_indicators == {
        "Chỉ tiêu mới": {"Qúy 3 2026": "10", "Năm 2025": None},
    }


def test_financial_statement_mapping_normalizes_labels_periods_and_values():
    rows = financial_statement_models(
        [{
            "symbol": "hpg",
            "report_type": "quarter",
            "indicator": "Tổng cộng tài sản",
            "period": "Qúy 3 2026",
            "value": "(1,234.5)",
        }],
        symbol=None,
        report_type="quarter",
        statement_type="balance_sheet",
    )

    record = rows[0]
    assert record.metric_code == "TOTAL_ASSETS"
    assert record.metric_value == -1234.5
    assert record.source_indicator == "Tổng cộng tài sản"
    assert record.source_value == "(1,234.5)"
    assert (record.year, record.period, record.time_report_type) == (
        "2026",
        "Q3",
        "Quarter_3",
    )
    assert record.metric_key


def test_financial_statement_mapping_retains_unmapped_non_bank_metrics():
    record = financial_statement_models(
        [{
            "symbol": "FPT",
            "report_type": "year",
            "indicator": "Doanh thu thuần",
            "period": "Năm 2025",
            "value": "not available",
        }],
        symbol=None,
        report_type="year",
        statement_type="income_statement",
    )[0]

    assert record.metric_code is None
    assert record.metric_name_en is None
    assert record.metric_value is None
    assert record.source_indicator == "Doanh thu thuần"
    assert record.source_value == "not available"
    assert (record.year, record.period, record.time_report_type) == (
        "2025",
        "FY",
        "Year",
    )


def test_financial_statement_mapping_keeps_numbered_aggregate_and_detail_distinct():
    rows = financial_statement_models(
        [
            {
                "symbol": "ACB",
                "report_type": "quarter",
                "indicator": "V. Chứng khoán kinh doanh",
                "period": "Quý 1 2026",
                "value": "100",
            },
            {
                "symbol": "ACB",
                "report_type": "quarter",
                "indicator": "1. Chứng khoán kinh doanh",
                "period": "Quý 1 2026",
                "value": "90",
            },
        ],
        symbol=None,
        report_type="quarter",
        statement_type="balance_sheet",
    )

    assert [row.metric_code for row in rows] == [
        "TRADING_SECURITIES_NET",
        "TRADING_SECURITIES_GROSS",
    ]


def test_financial_statement_detail_dataclasses_have_valid_defaults():
    assert BalanceSheetLiabilities(symbol="ACB").PARENT_OF_BORROWINGS_FROM_CREDIT_INSTITUTIONS is None
    assert IncomeStatementExpenseAndProfit(symbol="ACB").NET_PROFIT_ATTRIBUTABLE_TO_PARENT is None


def test_financial_statement_records_keep_null_values_for_indicator_lineage():
    dataframe = pd.DataFrame([
        ["Chỉ tiêu", "Quý 3 2026"],
        ["Tổng tài sản", "100"],
        ["Chỉ tiêu chưa công bố", "-"],
        ["Chỉ tiêu mới", None],
    ])

    records = financial_statement_records(dataframe)

    assert records == [
        {"indicator": "Tổng tài sản", "period": "Quý 3 2026", "value": "100"},
        {"indicator": "Chỉ tiêu chưa công bố", "period": "Quý 3 2026", "value": None},
        {"indicator": "Chỉ tiêu mới", "period": "Quý 3 2026", "value": None},
    ]
