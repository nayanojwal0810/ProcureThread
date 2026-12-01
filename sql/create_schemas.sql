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

CREATE OR REPLACE FUNCTION core.attr_value(payload jsonb, attr_key text)
RETURNS text
LANGUAGE sql
IMMUTABLE
STRICT
AS $$
    SELECT CASE
        WHEN jsonb_typeof(payload) <> 'array' THEN NULL
        WHEN count(*) = 1 THEN max(
            CASE
                WHEN elem ->> 'type' IN ('list', 'container') THEN NULL
                WHEN NOT ((elem -> 'xml_attributes') ? 'value') THEN NULL
                ELSE elem -> 'xml_attributes' ->> 'value'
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
$$;

CREATE OR REPLACE FUNCTION core.extract_attributes(payload jsonb, requested_keys text[])
RETURNS TABLE (attr_values jsonb, attr_issues jsonb)
LANGUAGE sql
IMMUTABLE
AS $$
    WITH requested AS (
        SELECT DISTINCT k
        FROM unnest(COALESCE(requested_keys, ARRAY[]::text[])) AS k
    ),
    exploded AS (
        SELECT
            elem -> 'xml_attributes' ->> 'key' AS k,
            (
                (elem ->> 'type' IN ('list', 'container'))
                OR NOT ((elem -> 'xml_attributes') ? 'value')
            ) AS is_non_scalar,
            elem -> 'xml_attributes' ->> 'value' AS val
        FROM jsonb_array_elements(
            CASE
                WHEN jsonb_typeof(payload) = 'array' THEN payload
                ELSE '[]'::jsonb
            END
        ) AS elem
        WHERE (elem -> 'xml_attributes' ->> 'key') = ANY(COALESCE(requested_keys, ARRAY[]::text[]))
    ),
    grouped AS (
        SELECT
            r.k,
            COUNT(e.k) AS cnt,
            COUNT(*) FILTER (WHERE e.is_non_scalar) AS non_scalar_cnt,
            MAX(e.val) FILTER (WHERE NOT e.is_non_scalar) AS scalar_val
        FROM requested AS r
        LEFT JOIN exploded AS e ON e.k = r.k
        GROUP BY r.k
    )
    SELECT
        COALESCE(
            jsonb_object_agg(k, to_jsonb(scalar_val)) FILTER (
                WHERE cnt = 1 AND non_scalar_cnt = 0 AND NULLIF(btrim(scalar_val), '') IS NOT NULL
            ),
            '{}'::jsonb
        ) AS attr_values,
        COALESCE(
            jsonb_object_agg(
                k,
                CASE
                    WHEN cnt = 0 THEN 'missing_attribute'
                    WHEN cnt > 1 THEN 'duplicate_attribute'
                    WHEN non_scalar_cnt > 0 THEN 'non_scalar_attribute'
                    ELSE 'blank_value'
                END
            ) FILTER (
                WHERE cnt <> 1 OR non_scalar_cnt > 0 OR NULLIF(btrim(scalar_val), '') IS NULL
            ),
            '{}'::jsonb
        ) AS attr_issues
    FROM grouped;
$$;

COMMIT;
