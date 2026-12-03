-- Store each report's period-value payload as JSONB. Existing TEXT payloads
-- are migrated in place so upgrades preserve current normalized rows.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'normalized'
          AND table_name = 'fact_financial_report'
          AND column_name = 'data_json'
          AND data_type <> 'jsonb'
    ) THEN
        ALTER TABLE normalized.fact_financial_report
            ALTER COLUMN data_json TYPE JSONB
            USING NULLIF(data_json, '')::JSONB;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'normalized.fact_financial_report'::regclass
          AND conname = 'ck_fact_financial_report_data_object'
    ) THEN
        ALTER TABLE normalized.fact_financial_report
            ADD CONSTRAINT ck_fact_financial_report_data_object
            CHECK (data_json IS NULL OR jsonb_typeof(data_json) = 'object');
    END IF;
END
$$;
