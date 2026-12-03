-- =============================================================================
-- V2__create_staging_tables.sql
-- Staging tables: tất cả cột là TEXT để load raw từ Parquet
-- Không có PK constraint — chỉ là buffer trung gian trước khi process
-- =============================================================================

-- staging.fact_stock_price
CREATE TABLE IF NOT EXISTS staging.fact_stock_price (
    trade_key            TEXT,
    symbol               TEXT,
    date                 TEXT,
    close_price          TEXT,
    open_price           TEXT,
    high_price           TEXT,
    low_price            TEXT,
    volume               TEXT,
    foreign_buy          TEXT,
    foreign_sell         TEXT,
    foreign_value        TEXT,
    year                 TEXT,
    month                TEXT,
    _ingested_at         TEXT,
    _pipeline_run_id     TEXT,
    _ingest_timestamp    TEXT,
    _batch_id            TEXT,
    _run_id              TEXT,
    _dq_status           TEXT,
    _dq_errors           TEXT
);

-- staging.dim_company (Silver dim_company → normalized.dim_company)
CREATE TABLE IF NOT EXISTS staging.dim_company (
    company_key              TEXT,
    symbol                   TEXT,
    full_name                TEXT,
    english_name             TEXT,
    short_name               TEXT,
    address                  TEXT,
    phone_number             TEXT,
    fax                      TEXT,
    website                  TEXT,
    email_address            TEXT,
    established_date         TEXT,
    listed_date              TEXT,
    listed_volume_initial    TEXT,
    listed_volume            TEXT,
    circulating_volume       TEXT,
    market_capitalization    TEXT,
    foreign_buy              TEXT,
    foreign_ownership        TEXT,
    effective_date           TEXT,
    _row_hash                TEXT,
    _ingested_at             TEXT,
    _pipeline_run_id         TEXT,
    _ingest_timestamp        TEXT,
    _batch_id                TEXT,
    _run_id                  TEXT
);

-- staging.fact_financial_metrics (Silver fact_financial_metrics → normalized.fact_financial_metrics)
CREATE TABLE IF NOT EXISTS staging.fact_financial_metrics (
    financial_ratio_key  TEXT,
    symbol               TEXT,
    reference_price      TEXT,
    open_price           TEXT,
    high_price           TEXT,
    low_price            TEXT,
    volume               TEXT,
    book_value           TEXT,
    eps                  TEXT,
    pe                   TEXT,
    pb                   TEXT,
    roe                  TEXT,
    roa                  TEXT,
    beta                 TEXT,
    market_cap           TEXT,
    listed_volume        TEXT,
    avg_volume_52w       TEXT,
    high_low_52w         TEXT,
    debt                 TEXT,
    equity               TEXT,
    debt_to_equity       TEXT,
    equity_to_assets     TEXT,
    cash                 TEXT,
    _ingested_at         TEXT,
    _pipeline_run_id     TEXT,
    _ingest_timestamp    TEXT,
    _batch_id            TEXT,
    _run_id              TEXT
);

-- staging.fact_business_plan (Silver fact_business_plan → normalized.fact_business_plan)
CREATE TABLE IF NOT EXISTS staging.fact_business_plan (
    plan_key             TEXT,
    symbol               TEXT,
    year                 TEXT,
    plan_revenue         TEXT,
    pass_revenue         TEXT,
    plan_profit          TEXT,
    pass_profit          TEXT,
    _ingested_at         TEXT,
    _pipeline_run_id     TEXT,
    _ingest_timestamp    TEXT,
    _batch_id            TEXT,
    _run_id              TEXT
);

-- staging.dim_industry (Silver dim_industry → normalized.dim_industry)
CREATE TABLE IF NOT EXISTS staging.dim_industry (
    industry_sk          TEXT,
    industry_code        TEXT,
    industry_name        TEXT,
    effective_date       TEXT,
    _row_hash            TEXT,
    _ingested_at         TEXT,
    _pipeline_run_id     TEXT,
    _ingest_timestamp    TEXT,
    _batch_id            TEXT,
    _run_id              TEXT
);

-- staging.dim_market_type (Silver dim_market_type → normalized.dim_market_type)
CREATE TABLE IF NOT EXISTS staging.dim_market_type (
    market_key           TEXT,
    market_type_code     TEXT,
    market_type_name     TEXT,
    _ingested_at         TEXT,
    _pipeline_run_id     TEXT,
    _ingest_timestamp    TEXT,
    _batch_id            TEXT,
    _run_id              TEXT
);

-- staging.fact_income_statement
CREATE TABLE IF NOT EXISTS staging.fact_income_statement (
    metric_key           TEXT,
    symbol               TEXT,
    report_type          TEXT,
    year                 TEXT,
    period               TEXT,
    time_report_type     TEXT,
    source_period        TEXT,
    source_indicator     TEXT,
    source_value         TEXT,
    metric_code          TEXT,
    metric_name_en       TEXT,
    metric_group         TEXT,
    metric_value         TEXT,
    currency             TEXT,
    unit                 TEXT,
    _ingested_at         TEXT,
    _pipeline_run_id     TEXT,
    _ingest_timestamp    TEXT,
    _batch_id            TEXT,
    _run_id              TEXT
);

-- staging.fact_balance_sheet
CREATE TABLE IF NOT EXISTS staging.fact_balance_sheet (
    metric_key           TEXT,
    symbol               TEXT,
    report_type          TEXT,
    year                 TEXT,
    period               TEXT,
    time_report_type     TEXT,
    source_period        TEXT,
    source_indicator     TEXT,
    source_value         TEXT,
    metric_code          TEXT,
    metric_name_en       TEXT,
    metric_group         TEXT,
    metric_value         TEXT,
    currency             TEXT,
    unit                 TEXT,
    _ingested_at         TEXT,
    _pipeline_run_id     TEXT,
    _ingest_timestamp    TEXT,
    _batch_id            TEXT,
    _run_id              TEXT
);

-- staging.financial_report_summary
CREATE TABLE IF NOT EXISTS staging.financial_report_summary (
    _batch_id            TEXT,
    _run_id              TEXT,
    _ingest_timestamp    TEXT,
    ingest_date          TEXT,
    symbol               TEXT,
    report_type          TEXT,
    data_json            TEXT,
    _dq_status           TEXT,
    _dq_errors           TEXT,
    _loaded_at           TIMESTAMPTZ DEFAULT NOW()
);
