\set ON_ERROR_STOP on

BEGIN;

SET LOCAL TIME ZONE 'UTC';

DO $$
BEGIN
    IF current_database() <> 'procurethread' THEN
        RAISE EXCEPTION 'Target database must be procurethread, got %', current_database();
    END IF;
END
$$;

CREATE TEMP TABLE tmp_activity_mapping (
    activity_name TEXT,
    activity_group TEXT,
    activity_class TEXT
) ON COMMIT DROP;

\copy tmp_activity_mapping (activity_name, activity_group, activity_class) FROM 'config/activity_mapping.csv' WITH (FORMAT csv, HEADER true)

DO $$
DECLARE
    total_rows INTEGER;
    unique_rows INTEGER;
    blank_rows INTEGER;
BEGIN
    SELECT
        COUNT(*),
        COUNT(DISTINCT activity_name),
        COUNT(*) FILTER (
            WHERE NULLIF(btrim(activity_name), '') IS NULL
               OR NULLIF(btrim(activity_group), '') IS NULL
               OR NULLIF(btrim(activity_class), '') IS NULL
        )
    INTO total_rows, unique_rows, blank_rows
    FROM tmp_activity_mapping;

    IF total_rows <> 42 OR unique_rows <> 42 OR blank_rows <> 0 THEN
        RAISE EXCEPTION 'Invalid activity mapping CSV: total=%, unique=%, blank=%',
            total_rows, unique_rows, blank_rows;
    END IF;
END
$$;

DELETE FROM core.activity_mapping;

INSERT INTO core.activity_mapping (activity_name, activity_group, activity_class)
SELECT activity_name, activity_group, activity_class
FROM tmp_activity_mapping;

-- Replace derived core tables without DROP CASCADE.
DROP TABLE IF EXISTS core.purchase_events;
DROP TABLE IF EXISTS core.purchase_cases;

CREATE TABLE core.purchase_cases (
    case_key BIGINT PRIMARY KEY,
    source_case_id TEXT,
    document_id TEXT,
    item_id TEXT,
    item_type TEXT,
    gr_based_verification BOOLEAN,
    goods_receipt_required BOOLEAN,
    source_system TEXT,
    document_category TEXT,
    company_id TEXT,
    spend_classification TEXT,
    spend_area TEXT,
    sub_spend_area TEXT,
    supplier_id TEXT,
    supplier_name TEXT,
    document_type TEXT,
    source_category TEXT,
    category_code TEXT NOT NULL,
    category_status TEXT NOT NULL,
    attribute_issues JSONB NOT NULL
);

WITH category_rules (source_category, category_code, expected_gr, expected_gr_inv, allowed_item_types) AS (
    VALUES
        ('3-way match, invoice before GR', 'three_way_before_gr', TRUE,  FALSE, ARRAY['Standard', 'Third-party', 'Subcontracting']),
        ('3-way match, invoice after GR',  'three_way_after_gr',  TRUE,  TRUE,  ARRAY['Standard', 'Service', 'Subcontracting', 'Third-party']),
        ('2-way match',                    'two_way',             FALSE, FALSE, ARRAY['Limit']),
        ('Consignment',                    'consignment',         TRUE,  FALSE, ARRAY['Consignment'])
),
extracted_cases AS (
    SELECT
        rc.case_key,
        ext.attr_values AS v,
        ext.attr_issues AS base_issues,
        CASE
            WHEN lower(btrim(ext.attr_values ->> 'GR-Based Inv. Verif.')) = 'true' THEN TRUE
            WHEN lower(btrim(ext.attr_values ->> 'GR-Based Inv. Verif.')) = 'false' THEN FALSE
            ELSE NULL
        END AS gr_based_verification,
        CASE
            WHEN lower(btrim(ext.attr_values ->> 'Goods Receipt')) = 'true' THEN TRUE
            WHEN lower(btrim(ext.attr_values ->> 'Goods Receipt')) = 'false' THEN FALSE
            ELSE NULL
        END AS goods_receipt_required
    FROM raw.purchase_cases AS rc
    CROSS JOIN LATERAL core.extract_attributes(
        rc.attributes,
        ARRAY[
            'concept:name', 'Purchasing Document', 'Item', 'Item Type',
            'GR-Based Inv. Verif.', 'Goods Receipt', 'Source',
            'Purch. Doc. Category name', 'Company', 'Spend classification text',
            'Spend area text', 'Sub spend area text', 'Vendor', 'Name',
            'Document Type', 'Item Category'
        ]
    ) AS ext
),
classified_cases AS (
    SELECT
        ec.*,
        cr.category_code AS rule_category_code,
        CASE
            WHEN (ec.base_issues ->> 'Item Category') IN ('duplicate_attribute', 'non_scalar_attribute')
              OR (ec.base_issues ->> 'Goods Receipt') IN ('duplicate_attribute', 'non_scalar_attribute')
              OR (ec.base_issues ->> 'GR-Based Inv. Verif.') IN ('duplicate_attribute', 'non_scalar_attribute')
              OR (ec.base_issues ->> 'Item Type') IN ('duplicate_attribute', 'non_scalar_attribute')
                THEN 'ambiguous_attribute'
            WHEN (ec.v ->> 'Item Category') IS NULL THEN 'missing_category'
            WHEN cr.category_code IS NULL THEN 'unknown_category'
            WHEN (ec.base_issues ->> 'Goods Receipt') IN ('missing_attribute', 'blank_value')
              OR (ec.base_issues ->> 'GR-Based Inv. Verif.') IN ('missing_attribute', 'blank_value')
                THEN 'missing_flags'
            WHEN ec.goods_receipt_required IS NULL OR ec.gr_based_verification IS NULL
                THEN 'invalid_flags'
            WHEN ec.goods_receipt_required <> cr.expected_gr
              OR ec.gr_based_verification <> cr.expected_gr_inv
                THEN 'flag_mismatch'
            WHEN (ec.v ->> 'Item Type') IS NULL THEN 'missing_item_type'
            WHEN NOT ((ec.v ->> 'Item Type') = ANY(cr.allowed_item_types))
                THEN 'item_type_mismatch'
            ELSE 'resolved'
        END AS category_status
    FROM extracted_cases AS ec
    LEFT JOIN category_rules AS cr
        ON (ec.v ->> 'Item Category') = cr.source_category
)
INSERT INTO core.purchase_cases (
    case_key, source_case_id, document_id, item_id, item_type,
    gr_based_verification, goods_receipt_required, source_system,
    document_category, company_id, spend_classification, spend_area,
    sub_spend_area, supplier_id, supplier_name, document_type,
    source_category, category_code, category_status, attribute_issues
)
SELECT
    case_key,
    v ->> 'concept:name',
    v ->> 'Purchasing Document',
    v ->> 'Item',
    v ->> 'Item Type',
    gr_based_verification,
    goods_receipt_required,
    v ->> 'Source',
    v ->> 'Purch. Doc. Category name',
    v ->> 'Company',
    v ->> 'Spend classification text',
    v ->> 'Spend area text',
    v ->> 'Sub spend area text',
    v ->> 'Vendor',
    v ->> 'Name',
    v ->> 'Document Type',
    v ->> 'Item Category',
    CASE WHEN category_status = 'resolved' THEN rule_category_code ELSE 'unresolved' END,
    category_status,
    base_issues || jsonb_strip_nulls(
        jsonb_build_object(
            'GR-Based Inv. Verif.', CASE WHEN (v ? 'GR-Based Inv. Verif.') AND gr_based_verification IS NULL THEN 'invalid_boolean' END,
            'Goods Receipt', CASE WHEN (v ? 'Goods Receipt') AND goods_receipt_required IS NULL THEN 'invalid_boolean' END
        )
    )
FROM classified_cases;

CREATE TABLE core.purchase_events (
    event_key BIGINT PRIMARY KEY,
    case_key BIGINT NOT NULL REFERENCES core.purchase_cases (case_key),
    source_position INTEGER NOT NULL,
    activity_name TEXT,
    activity_group TEXT NOT NULL,
    activity_class TEXT NOT NULL,
    timestamp_raw TEXT,
    event_timestamp TIMESTAMPTZ,
    timestamp_status TEXT NOT NULL,
    user_id TEXT,
    resource_id TEXT,
    resource_class TEXT NOT NULL,
    value_raw TEXT,
    recorded_value NUMERIC,
    value_status TEXT NOT NULL,
    attribute_issues JSONB NOT NULL,
    CONSTRAINT uq_core_purchase_events_case_position UNIQUE (case_key, source_position)
);

WITH extracted_events AS (
    SELECT
        re.event_key,
        re.case_key,
        re.source_position,
        ext.attr_values AS v,
        ext.attr_issues AS base_issues,
        ext.attr_values ->> 'time:timestamp' AS ts_raw,
        ext.attr_values ->> 'Cumulative net worth (EUR)' AS val_raw
    FROM raw.purchase_events AS re
    CROSS JOIN LATERAL core.extract_attributes(
        re.attributes,
        ARRAY['concept:name', 'time:timestamp', 'User', 'org:resource', 'Cumulative net worth (EUR)']
    ) AS ext
),
validated_events AS (
    SELECT
        ee.*,
        CASE ee.base_issues ->> 'time:timestamp'
            WHEN 'duplicate_attribute' THEN 'ambiguous'
            WHEN 'non_scalar_attribute' THEN 'invalid_attribute'
            WHEN 'missing_attribute' THEN 'missing'
            WHEN 'blank_value' THEN 'missing'
            ELSE CASE
                WHEN btrim(ee.ts_raw) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?([Zz]|[+-][0-9]{2}(:?[0-9]{2})?)$'
                     AND pg_input_is_valid(btrim(ee.ts_raw), 'timestamptz') THEN 'parsed'
                WHEN btrim(ee.ts_raw) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}([T ][0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?)?$'
                     AND pg_input_is_valid(btrim(ee.ts_raw), 'timestamp') THEN 'no_offset'
                ELSE 'unparseable'
            END
        END AS timestamp_status,
        CASE ee.base_issues ->> 'Cumulative net worth (EUR)'
            WHEN 'duplicate_attribute' THEN 'ambiguous'
            WHEN 'non_scalar_attribute' THEN 'invalid_attribute'
            WHEN 'missing_attribute' THEN 'missing'
            WHEN 'blank_value' THEN 'missing'
            ELSE CASE
                WHEN pg_input_is_valid(btrim(ee.val_raw), 'numeric')
                     AND lower(btrim(ee.val_raw)) NOT IN ('nan', 'infinity', '+infinity', '-infinity', 'inf', '+inf', '-inf')
                THEN 'parsed'
                ELSE 'unparseable'
            END
        END AS value_status
    FROM extracted_events AS ee
)
INSERT INTO core.purchase_events (
    event_key, case_key, source_position, activity_name, activity_group,
    activity_class, timestamp_raw, event_timestamp, timestamp_status,
    user_id, resource_id, resource_class, value_raw, recorded_value,
    value_status, attribute_issues
)
SELECT
    ve.event_key,
    ve.case_key,
    ve.source_position,
    ve.v ->> 'concept:name' AS activity_name,
    COALESCE(am.activity_group, 'unknown') AS activity_group,
    COALESCE(am.activity_class, 'unknown') AS activity_class,
    ve.ts_raw AS timestamp_raw,
    CASE WHEN ve.timestamp_status = 'parsed' THEN btrim(ve.ts_raw)::timestamptz ELSE NULL END,
    ve.timestamp_status,
    NULLIF(ve.v ->> 'User', 'NONE') AS user_id,
    NULLIF(ve.v ->> 'org:resource', 'NONE') AS resource_id,
    'unknown' AS resource_class,
    ve.val_raw AS value_raw,
    CASE WHEN ve.value_status = 'parsed' THEN btrim(ve.val_raw)::numeric ELSE NULL END,
    ve.value_status,
    ve.base_issues || jsonb_strip_nulls(
        jsonb_build_object(
            'time:timestamp', CASE ve.timestamp_status
                WHEN 'no_offset' THEN 'missing_timezone_offset'
                WHEN 'unparseable' THEN 'invalid_timestamp'
            END,
            'Cumulative net worth (EUR)', CASE ve.value_status
                WHEN 'unparseable' THEN 'invalid_numeric'
            END
        )
    )
FROM validated_events AS ve
LEFT JOIN core.activity_mapping AS am
    ON (ve.v ->> 'concept:name') = am.activity_name;

CREATE INDEX idx_core_purchase_events_case_ts_pos
    ON core.purchase_events (case_key, event_timestamp, source_position);

ANALYZE core.purchase_cases;
ANALYZE core.purchase_events;

DO $$
DECLARE
    raw_cases_cnt BIGINT;
    raw_events_cnt BIGINT;
    core_cases_cnt BIGINT;
    core_events_cnt BIGINT;
    mapping_cnt BIGINT;
    missing_activities BIGINT;
    unknown_mappings BIGINT;
    unmapped_cnt BIGINT;
    extra_map_cnt BIGINT;
    key_diff_cnt BIGINT;
    modified_pos_cnt BIGINT;
    status_mismatch_cnt BIGINT;
BEGIN
    SELECT COUNT(*) INTO raw_cases_cnt FROM raw.purchase_cases;
    SELECT COUNT(*) INTO raw_events_cnt FROM raw.purchase_events;
    SELECT COUNT(*) INTO core_cases_cnt FROM core.purchase_cases;
    SELECT COUNT(*) INTO core_events_cnt FROM core.purchase_events;
    SELECT COUNT(*) INTO mapping_cnt FROM core.activity_mapping;

    IF raw_cases_cnt <> 251734 OR raw_events_cnt <> 1595923
       OR core_cases_cnt <> raw_cases_cnt OR core_events_cnt <> raw_events_cnt
       OR mapping_cnt <> 42 THEN
        RAISE EXCEPTION 'Count check failed: raw=(%,%), core=(%,%), map=%',
            raw_cases_cnt, raw_events_cnt, core_cases_cnt, core_events_cnt, mapping_cnt;
    END IF;

    SELECT
        COUNT(*) FILTER (WHERE activity_name IS NULL),
        COUNT(*) FILTER (WHERE activity_group = 'unknown' OR activity_class = 'unknown')
    INTO missing_activities, unknown_mappings
    FROM core.purchase_events;

    SELECT COUNT(*) INTO unmapped_cnt
    FROM (
        SELECT DISTINCT activity_name FROM core.purchase_events WHERE activity_name IS NOT NULL
        EXCEPT
        SELECT activity_name FROM core.activity_mapping
    ) AS missing_map;

    SELECT COUNT(*) INTO extra_map_cnt
    FROM (
        SELECT activity_name FROM core.activity_mapping
        EXCEPT
        SELECT DISTINCT activity_name FROM core.purchase_events WHERE activity_name IS NOT NULL
    ) AS extra_map;

    IF missing_activities <> 0 OR unknown_mappings <> 0 OR unmapped_cnt <> 0 OR extra_map_cnt <> 0 THEN
        RAISE EXCEPTION 'Activity mapping validation failed: missing=%, unknown=%, unmapped=%, extra=%',
            missing_activities, unknown_mappings, unmapped_cnt, extra_map_cnt;
    END IF;

    SELECT COUNT(*) INTO key_diff_cnt
    FROM (
        SELECT case_key FROM raw.purchase_cases
        EXCEPT ALL
        SELECT case_key FROM core.purchase_cases
    ) AS c_diff;

    SELECT COUNT(*) INTO modified_pos_cnt
    FROM raw.purchase_events AS re
    FULL OUTER JOIN core.purchase_events AS ce ON re.event_key = ce.event_key
    WHERE re.event_key IS NULL
       OR ce.event_key IS NULL
       OR re.case_key <> ce.case_key
       OR re.source_position <> ce.source_position;

    SELECT COUNT(*) INTO status_mismatch_cnt
    FROM core.purchase_events
    WHERE (timestamp_status = 'parsed') <> (event_timestamp IS NOT NULL)
       OR (value_status = 'parsed') <> (recorded_value IS NOT NULL);

    IF key_diff_cnt <> 0 OR modified_pos_cnt <> 0 OR status_mismatch_cnt <> 0 THEN
        RAISE EXCEPTION 'Integrity check failed: key_diff=%, pos_diff=%, status_mismatch=%',
            key_diff_cnt, modified_pos_cnt, status_mismatch_cnt;
    END IF;
END
$$;

COMMIT;
