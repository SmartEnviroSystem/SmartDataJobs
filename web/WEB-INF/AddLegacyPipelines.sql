-- Schema upgrade for the admin pipeline migration. The caller owns the transaction.
CREATE TABLE IF NOT EXISTS smartmonitoring.datajobs_pipelines (
    id          bigserial PRIMARY KEY,
    name        varchar NOT NULL,
    "desc"      varchar,
    timerenabled bool,
    timerstart  timestamp,
    timerstop   timestamp,
    timerrepeatsecs int4,
    priority    int4,
    startjob_id int8 NOT NULL REFERENCES smartmonitoring.datajobs (id)
                ON DELETE CASCADE ON UPDATE CASCADE
);

ALTER TABLE IF EXISTS smartmonitoring.datajobs_chain RENAME TO datajobs_edges;

ALTER TABLE smartmonitoring.datajobs_edges ADD COLUMN IF NOT EXISTS chainid bigint;
ALTER TABLE smartmonitoring.datajobs_log ADD COLUMN IF NOT EXISTS chainid bigint;

DO $migration$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'smartmonitoring' AND table_name = 'datajobs_edges'
          AND column_name = 'chainid' AND data_type <> 'bigint'
    ) THEN
        ALTER TABLE smartmonitoring.datajobs_edges ALTER COLUMN chainid TYPE bigint;
    END IF;
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'smartmonitoring' AND table_name = 'datajobs_log'
          AND column_name = 'chainid' AND data_type <> 'bigint'
    ) THEN
        ALTER TABLE smartmonitoring.datajobs_log ALTER COLUMN chainid TYPE bigint;
    END IF;

    -- Older edges can already have a chainid. Check future writes immediately
    -- and validate the existing rows after Java has created their pipelines.
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint AS fk
        JOIN pg_attribute AS col
          ON col.attrelid = fk.conrelid AND fk.conkey = ARRAY[col.attnum]
        WHERE fk.contype = 'f' AND col.attname = 'chainid'
          AND fk.conrelid = 'smartmonitoring.datajobs_edges'::regclass
          AND fk.confrelid = 'smartmonitoring.datajobs_pipelines'::regclass
    ) THEN
        ALTER TABLE smartmonitoring.datajobs_edges
            ADD CONSTRAINT datajobs_edges_datajobs_pipelines_fk
            FOREIGN KEY (chainid) REFERENCES smartmonitoring.datajobs_pipelines (id)
            ON DELETE CASCADE ON UPDATE CASCADE NOT VALID;
    END IF;
END;
$migration$;
