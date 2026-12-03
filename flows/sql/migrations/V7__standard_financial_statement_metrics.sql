-- Preserve the previous fixed-column tables while moving the active serving
-- contract to one row per source financial metric.
DO $$
BEGIN
    IF to_regclass('staging.fact_income_statement_legacy') IS NULL
       AND to_regclass('staging.fact_income_statement') IS NOT NULL THEN
        ALTER TABLE staging.fact_income_statement
            RENAME TO fact_income_statement_legacy;
    END IF;
    IF to_regclass('staging.fact_balance_sheet_legacy') IS NULL
       AND to_regclass('staging.fact_balance_sheet') IS NOT NULL THEN
        ALTER TABLE staging.fact_balance_sheet
            RENAME TO fact_balance_sheet_legacy;
    END IF;
    IF to_regclass('normalized.fact_income_statement_legacy') IS NULL
       AND to_regclass('normalized.fact_income_statement') IS NOT NULL THEN
        ALTER TABLE normalized.fact_income_statement
            RENAME TO fact_income_statement_legacy;
    END IF;
    IF to_regclass('normalized.fact_balance_sheet_legacy') IS NULL
       AND to_regclass('normalized.fact_balance_sheet') IS NOT NULL THEN
        ALTER TABLE normalized.fact_balance_sheet
            RENAME TO fact_balance_sheet_legacy;
    END IF;
END
$$;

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

CREATE TABLE IF NOT EXISTS normalized.fact_income_statement (
    metric_key           TEXT             NOT NULL PRIMARY KEY,
    symbol               TEXT             NOT NULL,
    report_type          TEXT             NOT NULL,
    year                 INTEGER,
    period               TEXT             NOT NULL,
    time_report_type     TEXT,
    source_period        TEXT,
    source_indicator     TEXT             NOT NULL,
    source_value         TEXT,
    metric_code          TEXT,
    metric_name_en       TEXT,
    metric_group         TEXT,
    metric_value         NUMERIC(24,6),
    currency             TEXT,
    unit                 TEXT,
    _ingested_at         TIMESTAMPTZ      DEFAULT NOW(),
    _pipeline_run_id     TEXT
);

CREATE INDEX IF NOT EXISTS idx_fact_income_statement_metric_lookup
    ON normalized.fact_income_statement (symbol, report_type, year, period, metric_code);

CREATE TABLE IF NOT EXISTS normalized.fact_balance_sheet (
    metric_key           TEXT             NOT NULL PRIMARY KEY,
    symbol               TEXT             NOT NULL,
    report_type          TEXT             NOT NULL,
    year                 INTEGER,
    period               TEXT             NOT NULL,
    time_report_type     TEXT,
    source_period        TEXT,
    source_indicator     TEXT             NOT NULL,
    source_value         TEXT,
    metric_code          TEXT,
    metric_name_en       TEXT,
    metric_group         TEXT,
    metric_value         NUMERIC(24,6),
    currency             TEXT,
    unit                 TEXT,
    _ingested_at         TIMESTAMPTZ      DEFAULT NOW(),
    _pipeline_run_id     TEXT
);

CREATE INDEX IF NOT EXISTS idx_fact_balance_sheet_metric_lookup
    ON normalized.fact_balance_sheet (symbol, report_type, year, period, metric_code);
