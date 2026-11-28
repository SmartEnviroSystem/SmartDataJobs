-- Apply to the SmartData database. An update to "definition" replaces the entire graph atomically.
BEGIN;
CREATE SCHEMA IF NOT EXISTS smartmonitoring;
CREATE TABLE IF NOT EXISTS smartmonitoring.datapipelines (
    id bigserial PRIMARY KEY,
    name varchar NOT NULL,
    "desc" varchar,
    definition jsonb NOT NULL
);
ALTER TABLE smartmonitoring.datapipelines ADD COLUMN IF NOT EXISTS definition jsonb;

-- Older installations describe a fixed input, worker and output. Keep those rows and
-- their foreign keys. Require their original mandatory fields only for legacy records.
DO $migration$
DECLARE
    legacy_column text;
BEGIN
    FOR legacy_column IN
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = 'smartmonitoring' AND table_name = 'datapipelines'
          AND is_nullable = 'NO'
          AND column_name IN ('desc', 'input_ooid', 'input_filter', 'worker_ooid', 'worker_confset', 'output_ooid')
    LOOP
        EXECUTE format(
            'ALTER TABLE smartmonitoring.datapipelines ALTER COLUMN %1$I DROP NOT NULL,
             ADD CHECK (definition IS NOT NULL OR %1$I IS NOT NULL)', legacy_column);
    END LOOP;
END
$migration$;
COMMIT;
