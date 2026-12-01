BEGIN;

DO $$
BEGIN
    IF current_database() <> 'procurethread' THEN
        RAISE EXCEPTION 'Target database must be procurethread, got %', current_database();
    END IF;
END
$$;

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS reporting;

CREATE TABLE IF NOT EXISTS raw.purchase_cases (
    case_key BIGINT PRIMARY KEY,
    attributes JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.purchase_events (
    event_key BIGINT PRIMARY KEY,
    case_key BIGINT NOT NULL REFERENCES raw.purchase_cases (case_key),
    source_position INTEGER NOT NULL,
    attributes JSONB NOT NULL,
    CONSTRAINT uq_purchase_events_case_position UNIQUE (case_key, source_position)
);

CREATE TABLE IF NOT EXISTS core.activity_mapping (
    activity_name TEXT PRIMARY KEY,
    activity_group TEXT NOT NULL,
    activity_class TEXT NOT NULL
);

DO $$
BEGIN
    IF to_regprocedure('core.attr_value(jsonb,text)') IS NULL THEN
        EXECUTE $fn$
            CREATE FUNCTION core.attr_value(payload jsonb, attr_key text)
            RETURNS text
            LANGUAGE sql
            IMMUTABLE
            STRICT
            AS $body$
                SELECT CASE
                    WHEN jsonb_typeof(payload) <> 'array' THEN NULL
                    WHEN count(*) = 1 THEN max(
                        CASE
                            WHEN jsonb_array_length(COALESCE(elem -> 'children', '[]'::jsonb)) = 0
                            THEN elem -> 'xml_attributes' ->> 'value'
                            ELSE NULL
                        END
                    )
                    ELSE NULL
                END
                FROM jsonb_array_elements(
                    CASE
                        WHEN jsonb_typeof(payload) = 'array' THEN payload
                        ELSE '[]'::jsonb
                    END
                ) AS elem
                WHERE elem -> 'xml_attributes' ->> 'key' = attr_key;
            $body$;
        $fn$;
    END IF;
END
$$;

COMMIT;
