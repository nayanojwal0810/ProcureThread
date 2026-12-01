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

-- Capture temporary snapshots of existing core tables before rebuilding.
CREATE TEMP TABLE tmp_snapshot_state (
    has_prev_core BOOLEAN NOT NULL
) ON COMMIT DROP;

DO $$
DECLARE
    prev_exists BOOLEAN;
BEGIN
    prev_exists := (
        to_regclass('core.purchase_cases') IS NOT NULL
        AND to_regclass('core.purchase_events') IS NOT NULL
    );
    INSERT INTO tmp_snapshot_state (has_prev_core) VALUES (prev_exists);

    IF prev_exists THEN
        CREATE TEMP TABLE tmp_prev_activity_mapping ON COMMIT DROP AS
        SELECT activity_name, activity_group, activity_class
        FROM core.activity_mapping;

        CREATE TEMP TABLE tmp_prev_purchase_cases ON COMMIT DROP AS
        SELECT
            case_key, source_case_id, document_id, item_id, item_type,
            gr_based_verification, goods_receipt_required, source_system,
            document_category, company_id, spend_classification, spend_area,
            sub_spend_area, supplier_id, supplier_name, document_type,
            source_category, category_code, category_status, attribute_issues
        FROM core.purchase_cases;

        CREATE TEMP TABLE tmp_prev_purchase_events ON COMMIT DROP AS
        SELECT
            event_key, case_key, source_position, activity_name,
            activity_group, activity_class, timestamp_raw, event_timestamp,
            timestamp_status, user_id, resource_id, resource_class,
            value_raw, recorded_value, value_status, attribute_issues
        FROM core.purchase_events;
    END IF;
END
$$;

-- Stage and validate activity_mapping CSV before replacing core.activity_mapping.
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
            WHERE activity_name IS NULL OR btrim(activity_name) = ''
               OR activity_group IS NULL OR btrim(activity_group) = ''
               OR activity_class IS NULL OR btrim(activity_class) = ''
        )
    INTO total_rows, unique_rows, blank_rows
    FROM tmp_activity_mapping;

    IF total_rows <> 42 OR unique_rows <> 42 OR blank_rows <> 0 THEN
        RAISE EXCEPTION
            'Invalid activity mapping CSV: total_rows=%, unique_rows=%, blank_rows=%',
            total_rows, unique_rows, blank_rows;
    END IF;
END
$$;

DELETE FROM core.activity_mapping;

INSERT INTO core.activity_mapping (activity_name, activity_group, activity_class)
SELECT activity_name, activity_group, activity_class
FROM tmp_activity_mapping;

-- Safely replace derived core tables without DROP CASCADE or modifying raw tables.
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

WITH extracted_cases AS (
    SELECT
        rc.case_key,
        attrs.*
    FROM raw.purchase_cases AS rc
    CROSS JOIN LATERAL (
        SELECT
            COUNT(*) FILTER (WHERE k = 'concept:name') AS source_case_id_cnt,
            COUNT(*) FILTER (WHERE k = 'concept:name' AND is_non_scalar) AS source_case_id_ns,
            MAX(v) FILTER (WHERE k = 'concept:name' AND NOT is_non_scalar) AS source_case_id_val,

            COUNT(*) FILTER (WHERE k = 'Purchasing Document') AS document_id_cnt,
            COUNT(*) FILTER (WHERE k = 'Purchasing Document' AND is_non_scalar) AS document_id_ns,
            MAX(v) FILTER (WHERE k = 'Purchasing Document' AND NOT is_non_scalar) AS document_id_val,

            COUNT(*) FILTER (WHERE k = 'Item') AS item_id_cnt,
            COUNT(*) FILTER (WHERE k = 'Item' AND is_non_scalar) AS item_id_ns,
            MAX(v) FILTER (WHERE k = 'Item' AND NOT is_non_scalar) AS item_id_val,

            COUNT(*) FILTER (WHERE k = 'Item Type') AS item_type_cnt,
            COUNT(*) FILTER (WHERE k = 'Item Type' AND is_non_scalar) AS item_type_ns,
            MAX(v) FILTER (WHERE k = 'Item Type' AND NOT is_non_scalar) AS item_type_val,

            COUNT(*) FILTER (WHERE k = 'GR-Based Inv. Verif.') AS gr_inv_cnt,
            COUNT(*) FILTER (WHERE k = 'GR-Based Inv. Verif.' AND is_non_scalar) AS gr_inv_ns,
            MAX(v) FILTER (WHERE k = 'GR-Based Inv. Verif.' AND NOT is_non_scalar) AS gr_inv_val,

            COUNT(*) FILTER (WHERE k = 'Goods Receipt') AS gr_req_cnt,
            COUNT(*) FILTER (WHERE k = 'Goods Receipt' AND is_non_scalar) AS gr_req_ns,
            MAX(v) FILTER (WHERE k = 'Goods Receipt' AND NOT is_non_scalar) AS gr_req_val,

            COUNT(*) FILTER (WHERE k = 'Source') AS source_system_cnt,
            COUNT(*) FILTER (WHERE k = 'Source' AND is_non_scalar) AS source_system_ns,
            MAX(v) FILTER (WHERE k = 'Source' AND NOT is_non_scalar) AS source_system_val,

            COUNT(*) FILTER (WHERE k = 'Purch. Doc. Category name') AS document_category_cnt,
            COUNT(*) FILTER (WHERE k = 'Purch. Doc. Category name' AND is_non_scalar) AS document_category_ns,
            MAX(v) FILTER (WHERE k = 'Purch. Doc. Category name' AND NOT is_non_scalar) AS document_category_val,

            COUNT(*) FILTER (WHERE k = 'Company') AS company_id_cnt,
            COUNT(*) FILTER (WHERE k = 'Company' AND is_non_scalar) AS company_id_ns,
            MAX(v) FILTER (WHERE k = 'Company' AND NOT is_non_scalar) AS company_id_val,

            COUNT(*) FILTER (WHERE k = 'Spend classification text') AS spend_class_cnt,
            COUNT(*) FILTER (WHERE k = 'Spend classification text' AND is_non_scalar) AS spend_class_ns,
            MAX(v) FILTER (WHERE k = 'Spend classification text' AND NOT is_non_scalar) AS spend_class_val,

            COUNT(*) FILTER (WHERE k = 'Spend area text') AS spend_area_cnt,
            COUNT(*) FILTER (WHERE k = 'Spend area text' AND is_non_scalar) AS spend_area_ns,
            MAX(v) FILTER (WHERE k = 'Spend area text' AND NOT is_non_scalar) AS spend_area_val,

            COUNT(*) FILTER (WHERE k = 'Sub spend area text') AS sub_spend_area_cnt,
            COUNT(*) FILTER (WHERE k = 'Sub spend area text' AND is_non_scalar) AS sub_spend_area_ns,
            MAX(v) FILTER (WHERE k = 'Sub spend area text' AND NOT is_non_scalar) AS sub_spend_area_val,

            COUNT(*) FILTER (WHERE k = 'Vendor') AS supplier_id_cnt,
            COUNT(*) FILTER (WHERE k = 'Vendor' AND is_non_scalar) AS supplier_id_ns,
            MAX(v) FILTER (WHERE k = 'Vendor' AND NOT is_non_scalar) AS supplier_id_val,

            COUNT(*) FILTER (WHERE k = 'Name') AS supplier_name_cnt,
            COUNT(*) FILTER (WHERE k = 'Name' AND is_non_scalar) AS supplier_name_ns,
            MAX(v) FILTER (WHERE k = 'Name' AND NOT is_non_scalar) AS supplier_name_val,

            COUNT(*) FILTER (WHERE k = 'Document Type') AS document_type_cnt,
            COUNT(*) FILTER (WHERE k = 'Document Type' AND is_non_scalar) AS document_type_ns,
            MAX(v) FILTER (WHERE k = 'Document Type' AND NOT is_non_scalar) AS document_type_val,

            COUNT(*) FILTER (WHERE k = 'Item Category') AS source_category_cnt,
            COUNT(*) FILTER (WHERE k = 'Item Category' AND is_non_scalar) AS source_category_ns,
            MAX(v) FILTER (WHERE k = 'Item Category' AND NOT is_non_scalar) AS source_category_val
        FROM (
            SELECT
                elem -> 'xml_attributes' ->> 'key' AS k,
                (
                    (elem ->> 'type' IN ('list', 'container'))
                    OR NOT ((elem -> 'xml_attributes') ? 'value')
                ) AS is_non_scalar,
                elem -> 'xml_attributes' ->> 'value' AS v
            FROM jsonb_array_elements(
                CASE
                    WHEN jsonb_typeof(rc.attributes) = 'array' THEN rc.attributes
                    ELSE '[]'::jsonb
                END
            ) AS elem
        ) AS exploded
    ) AS attrs
),
normalized_cases AS (
    SELECT
        case_key,
        CASE WHEN source_case_id_cnt = 1 AND source_case_id_ns = 0 AND NULLIF(btrim(source_case_id_val), '') IS NOT NULL THEN source_case_id_val ELSE NULL END AS source_case_id,
        CASE WHEN document_id_cnt = 1 AND document_id_ns = 0 AND NULLIF(btrim(document_id_val), '') IS NOT NULL THEN document_id_val ELSE NULL END AS document_id,
        CASE WHEN item_id_cnt = 1 AND item_id_ns = 0 AND NULLIF(btrim(item_id_val), '') IS NOT NULL THEN item_id_val ELSE NULL END AS item_id,
        CASE WHEN item_type_cnt = 1 AND item_type_ns = 0 AND NULLIF(btrim(item_type_val), '') IS NOT NULL THEN item_type_val ELSE NULL END AS item_type,
        CASE
            WHEN gr_inv_cnt = 1 AND gr_inv_ns = 0 AND lower(btrim(gr_inv_val)) = 'true' THEN TRUE
            WHEN gr_inv_cnt = 1 AND gr_inv_ns = 0 AND lower(btrim(gr_inv_val)) = 'false' THEN FALSE
            ELSE NULL
        END AS gr_based_verification,
        CASE
            WHEN gr_req_cnt = 1 AND gr_req_ns = 0 AND lower(btrim(gr_req_val)) = 'true' THEN TRUE
            WHEN gr_req_cnt = 1 AND gr_req_ns = 0 AND lower(btrim(gr_req_val)) = 'false' THEN FALSE
            ELSE NULL
        END AS goods_receipt_required,
        CASE WHEN source_system_cnt = 1 AND source_system_ns = 0 AND NULLIF(btrim(source_system_val), '') IS NOT NULL THEN source_system_val ELSE NULL END AS source_system,
        CASE WHEN document_category_cnt = 1 AND document_category_ns = 0 AND NULLIF(btrim(document_category_val), '') IS NOT NULL THEN document_category_val ELSE NULL END AS document_category,
        CASE WHEN company_id_cnt = 1 AND company_id_ns = 0 AND NULLIF(btrim(company_id_val), '') IS NOT NULL THEN company_id_val ELSE NULL END AS company_id,
        CASE WHEN spend_class_cnt = 1 AND spend_class_ns = 0 AND NULLIF(btrim(spend_class_val), '') IS NOT NULL THEN spend_class_val ELSE NULL END AS spend_classification,
        CASE WHEN spend_area_cnt = 1 AND spend_area_ns = 0 AND NULLIF(btrim(spend_area_val), '') IS NOT NULL THEN spend_area_val ELSE NULL END AS spend_area,
        CASE WHEN sub_spend_area_cnt = 1 AND sub_spend_area_ns = 0 AND NULLIF(btrim(sub_spend_area_val), '') IS NOT NULL THEN sub_spend_area_val ELSE NULL END AS sub_spend_area,
        CASE WHEN supplier_id_cnt = 1 AND supplier_id_ns = 0 AND NULLIF(btrim(supplier_id_val), '') IS NOT NULL THEN supplier_id_val ELSE NULL END AS supplier_id,
        CASE WHEN supplier_name_cnt = 1 AND supplier_name_ns = 0 AND NULLIF(btrim(supplier_name_val), '') IS NOT NULL THEN supplier_name_val ELSE NULL END AS supplier_name,
        CASE WHEN document_type_cnt = 1 AND document_type_ns = 0 AND NULLIF(btrim(document_type_val), '') IS NOT NULL THEN document_type_val ELSE NULL END AS document_type,
        CASE WHEN source_category_cnt = 1 AND source_category_ns = 0 AND NULLIF(btrim(source_category_val), '') IS NOT NULL THEN source_category_val ELSE NULL END AS source_category,
        (
            source_category_cnt > 1 OR (source_category_cnt = 1 AND source_category_ns > 0)
            OR gr_req_cnt > 1 OR (gr_req_cnt = 1 AND gr_req_ns > 0)
            OR gr_inv_cnt > 1 OR (gr_inv_cnt = 1 AND gr_inv_ns > 0)
            OR item_type_cnt > 1 OR (item_type_cnt = 1 AND item_type_ns > 0)
        ) AS has_ambiguous_cat_attr,
        (
            gr_req_cnt = 1 AND gr_req_ns = 0 AND NULLIF(btrim(gr_req_val), '') IS NOT NULL
        ) AS has_gr_req_scalar,
        (
            gr_inv_cnt = 1 AND gr_inv_ns = 0 AND NULLIF(btrim(gr_inv_val), '') IS NOT NULL
        ) AS has_gr_inv_scalar,
        jsonb_strip_nulls(
            jsonb_build_object(
                'concept:name', CASE
                    WHEN source_case_id_cnt = 0 THEN 'missing_attribute'
                    WHEN source_case_id_cnt > 1 THEN 'duplicate_attribute'
                    WHEN source_case_id_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(source_case_id_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Purchasing Document', CASE
                    WHEN document_id_cnt = 0 THEN 'missing_attribute'
                    WHEN document_id_cnt > 1 THEN 'duplicate_attribute'
                    WHEN document_id_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(document_id_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Item', CASE
                    WHEN item_id_cnt = 0 THEN 'missing_attribute'
                    WHEN item_id_cnt > 1 THEN 'duplicate_attribute'
                    WHEN item_id_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(item_id_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Item Type', CASE
                    WHEN item_type_cnt = 0 THEN 'missing_attribute'
                    WHEN item_type_cnt > 1 THEN 'duplicate_attribute'
                    WHEN item_type_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(item_type_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'GR-Based Inv. Verif.', CASE
                    WHEN gr_inv_cnt = 0 THEN 'missing_attribute'
                    WHEN gr_inv_cnt > 1 THEN 'duplicate_attribute'
                    WHEN gr_inv_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(gr_inv_val), '') IS NULL THEN 'blank_value'
                    WHEN lower(btrim(gr_inv_val)) NOT IN ('true', 'false') THEN 'invalid_boolean'
                    ELSE NULL
                END,
                'Goods Receipt', CASE
                    WHEN gr_req_cnt = 0 THEN 'missing_attribute'
                    WHEN gr_req_cnt > 1 THEN 'duplicate_attribute'
                    WHEN gr_req_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(gr_req_val), '') IS NULL THEN 'blank_value'
                    WHEN lower(btrim(gr_req_val)) NOT IN ('true', 'false') THEN 'invalid_boolean'
                    ELSE NULL
                END,
                'Source', CASE
                    WHEN source_system_cnt = 0 THEN 'missing_attribute'
                    WHEN source_system_cnt > 1 THEN 'duplicate_attribute'
                    WHEN source_system_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(source_system_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Purch. Doc. Category name', CASE
                    WHEN document_category_cnt = 0 THEN 'missing_attribute'
                    WHEN document_category_cnt > 1 THEN 'duplicate_attribute'
                    WHEN document_category_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(document_category_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Company', CASE
                    WHEN company_id_cnt = 0 THEN 'missing_attribute'
                    WHEN company_id_cnt > 1 THEN 'duplicate_attribute'
                    WHEN company_id_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(company_id_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Spend classification text', CASE
                    WHEN spend_class_cnt = 0 THEN 'missing_attribute'
                    WHEN spend_class_cnt > 1 THEN 'duplicate_attribute'
                    WHEN spend_class_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(spend_class_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Spend area text', CASE
                    WHEN spend_area_cnt = 0 THEN 'missing_attribute'
                    WHEN spend_area_cnt > 1 THEN 'duplicate_attribute'
                    WHEN spend_area_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(spend_area_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Sub spend area text', CASE
                    WHEN sub_spend_area_cnt = 0 THEN 'missing_attribute'
                    WHEN sub_spend_area_cnt > 1 THEN 'duplicate_attribute'
                    WHEN sub_spend_area_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(sub_spend_area_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Vendor', CASE
                    WHEN supplier_id_cnt = 0 THEN 'missing_attribute'
                    WHEN supplier_id_cnt > 1 THEN 'duplicate_attribute'
                    WHEN supplier_id_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(supplier_id_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Name', CASE
                    WHEN supplier_name_cnt = 0 THEN 'missing_attribute'
                    WHEN supplier_name_cnt > 1 THEN 'duplicate_attribute'
                    WHEN supplier_name_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(supplier_name_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Document Type', CASE
                    WHEN document_type_cnt = 0 THEN 'missing_attribute'
                    WHEN document_type_cnt > 1 THEN 'duplicate_attribute'
                    WHEN document_type_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(document_type_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Item Category', CASE
                    WHEN source_category_cnt = 0 THEN 'missing_attribute'
                    WHEN source_category_cnt > 1 THEN 'duplicate_attribute'
                    WHEN source_category_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(source_category_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END
            )
        ) AS attribute_issues
    FROM extracted_cases
),
classified_cases AS (
    SELECT
        nc.*,
        CASE
            WHEN nc.has_ambiguous_cat_attr THEN 'ambiguous_attribute'
            WHEN nc.source_category IS NULL THEN 'missing_category'
            WHEN nc.source_category NOT IN (
                '3-way match, invoice before GR',
                '3-way match, invoice after GR',
                '2-way match',
                'Consignment'
            ) THEN 'unknown_category'
            WHEN NOT (nc.has_gr_req_scalar AND nc.has_gr_inv_scalar) THEN 'missing_flags'
            WHEN nc.goods_receipt_required IS NULL OR nc.gr_based_verification IS NULL THEN 'invalid_flags'
            WHEN NOT (
                (nc.source_category = '3-way match, invoice before GR' AND nc.goods_receipt_required IS TRUE AND nc.gr_based_verification IS FALSE)
                OR (nc.source_category = '3-way match, invoice after GR' AND nc.goods_receipt_required IS TRUE AND nc.gr_based_verification IS TRUE)
                OR (nc.source_category = '2-way match' AND nc.goods_receipt_required IS FALSE AND nc.gr_based_verification IS FALSE)
                OR (nc.source_category = 'Consignment' AND nc.goods_receipt_required IS TRUE AND nc.gr_based_verification IS FALSE)
            ) THEN 'flag_mismatch'
            WHEN nc.item_type IS NULL THEN 'missing_item_type'
            WHEN NOT (
                (nc.source_category = '3-way match, invoice before GR' AND nc.item_type IN ('Standard', 'Third-party', 'Subcontracting'))
                OR (nc.source_category = '3-way match, invoice after GR' AND nc.item_type IN ('Standard', 'Service', 'Subcontracting', 'Third-party'))
                OR (nc.source_category = '2-way match' AND nc.item_type = 'Limit')
                OR (nc.source_category = 'Consignment' AND nc.item_type = 'Consignment')
            ) THEN 'item_type_mismatch'
            ELSE 'resolved'
        END AS category_status
    FROM normalized_cases AS nc
)
INSERT INTO core.purchase_cases (
    case_key,
    source_case_id,
    document_id,
    item_id,
    item_type,
    gr_based_verification,
    goods_receipt_required,
    source_system,
    document_category,
    company_id,
    spend_classification,
    spend_area,
    sub_spend_area,
    supplier_id,
    supplier_name,
    document_type,
    source_category,
    category_code,
    category_status,
    attribute_issues
)
SELECT
    case_key,
    source_case_id,
    document_id,
    item_id,
    item_type,
    gr_based_verification,
    goods_receipt_required,
    source_system,
    document_category,
    company_id,
    spend_classification,
    spend_area,
    sub_spend_area,
    supplier_id,
    supplier_name,
    document_type,
    source_category,
    CASE
        WHEN category_status = 'resolved' AND source_category = '3-way match, invoice before GR' THEN 'three_way_before_gr'
        WHEN category_status = 'resolved' AND source_category = '3-way match, invoice after GR' THEN 'three_way_after_gr'
        WHEN category_status = 'resolved' AND source_category = '2-way match' THEN 'two_way'
        WHEN category_status = 'resolved' AND source_category = 'Consignment' THEN 'consignment'
        ELSE 'unresolved'
    END AS category_code,
    category_status,
    attribute_issues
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
        attrs.*
    FROM raw.purchase_events AS re
    CROSS JOIN LATERAL (
        SELECT
            COUNT(*) FILTER (WHERE k = 'concept:name') AS activity_cnt,
            COUNT(*) FILTER (WHERE k = 'concept:name' AND is_non_scalar) AS activity_ns,
            MAX(v) FILTER (WHERE k = 'concept:name' AND NOT is_non_scalar) AS activity_val,

            COUNT(*) FILTER (WHERE k = 'time:timestamp') AS ts_cnt,
            COUNT(*) FILTER (WHERE k = 'time:timestamp' AND is_non_scalar) AS ts_ns,
            MAX(v) FILTER (WHERE k = 'time:timestamp' AND NOT is_non_scalar) AS ts_val,

            COUNT(*) FILTER (WHERE k = 'User') AS user_cnt,
            COUNT(*) FILTER (WHERE k = 'User' AND is_non_scalar) AS user_ns,
            MAX(v) FILTER (WHERE k = 'User' AND NOT is_non_scalar) AS user_val,

            COUNT(*) FILTER (WHERE k = 'org:resource') AS resource_cnt,
            COUNT(*) FILTER (WHERE k = 'org:resource' AND is_non_scalar) AS resource_ns,
            MAX(v) FILTER (WHERE k = 'org:resource' AND NOT is_non_scalar) AS resource_val,

            COUNT(*) FILTER (WHERE k = 'Cumulative net worth (EUR)') AS value_cnt,
            COUNT(*) FILTER (WHERE k = 'Cumulative net worth (EUR)' AND is_non_scalar) AS value_ns,
            MAX(v) FILTER (WHERE k = 'Cumulative net worth (EUR)' AND NOT is_non_scalar) AS value_val
        FROM (
            SELECT
                elem -> 'xml_attributes' ->> 'key' AS k,
                (
                    (elem ->> 'type' IN ('list', 'container'))
                    OR NOT ((elem -> 'xml_attributes') ? 'value')
                ) AS is_non_scalar,
                elem -> 'xml_attributes' ->> 'value' AS v
            FROM jsonb_array_elements(
                CASE
                    WHEN jsonb_typeof(re.attributes) = 'array' THEN re.attributes
                    ELSE '[]'::jsonb
                END
            ) AS elem
        ) AS exploded
    ) AS attrs
),
validated_events AS (
    SELECT
        ee.event_key,
        ee.case_key,
        ee.source_position,
        ee.activity_cnt,
        ee.activity_ns,
        ee.activity_val,
        ee.ts_cnt,
        ee.ts_ns,
        ee.ts_val,
        ee.user_cnt,
        ee.user_ns,
        ee.user_val,
        ee.resource_cnt,
        ee.resource_ns,
        ee.resource_val,
        ee.value_cnt,
        ee.value_ns,
        ee.value_val,
        CASE
            WHEN ee.ts_cnt = 1 AND ee.ts_ns = 0 AND NULLIF(btrim(ee.ts_val), '') IS NOT NULL
            THEN ee.ts_val
            ELSE NULL
        END AS timestamp_raw,
        CASE
            WHEN ee.ts_cnt > 1 THEN 'ambiguous'
            WHEN ee.ts_cnt = 1 AND ee.ts_ns > 0 THEN 'invalid_attribute'
            WHEN ee.ts_cnt = 0 OR NULLIF(btrim(ee.ts_val), '') IS NULL THEN 'missing'
            WHEN btrim(ee.ts_val) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?([Zz]|[+-][0-9]{2}(:?[0-9]{2})?)$'
                 AND pg_input_is_valid(btrim(ee.ts_val), 'timestamptz') THEN 'parsed'
            WHEN btrim(ee.ts_val) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}([T ][0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?)?$'
                 AND pg_input_is_valid(btrim(ee.ts_val), 'timestamp') THEN 'no_offset'
            ELSE 'unparseable'
        END AS timestamp_status,
        CASE
            WHEN ee.value_cnt = 1 AND ee.value_ns = 0 AND NULLIF(btrim(ee.value_val), '') IS NOT NULL
            THEN ee.value_val
            ELSE NULL
        END AS value_raw,
        CASE
            WHEN ee.value_cnt > 1 THEN 'ambiguous'
            WHEN ee.value_cnt = 1 AND ee.value_ns > 0 THEN 'invalid_attribute'
            WHEN ee.value_cnt = 0 OR NULLIF(btrim(ee.value_val), '') IS NULL THEN 'missing'
            WHEN pg_input_is_valid(btrim(ee.value_val), 'numeric')
                 AND lower(btrim(ee.value_val)) NOT IN ('nan', 'infinity', '+infinity', '-infinity', 'inf', '+inf', '-inf')
            THEN 'parsed'
            ELSE 'unparseable'
        END AS value_status
    FROM extracted_events AS ee
),
typed_events AS (
    SELECT
        ve.event_key,
        ve.case_key,
        ve.source_position,
        CASE
            WHEN ve.activity_cnt = 1 AND ve.activity_ns = 0 AND NULLIF(btrim(ve.activity_val), '') IS NOT NULL
            THEN ve.activity_val
            ELSE NULL
        END AS activity_name,
        ve.timestamp_raw,
        ve.timestamp_status,
        CASE
            WHEN ve.timestamp_status = 'parsed' THEN btrim(ve.timestamp_raw)::timestamptz
            ELSE NULL
        END AS event_timestamp,
        CASE
            WHEN ve.user_cnt = 1 AND ve.user_ns = 0 AND NULLIF(btrim(ve.user_val), '') IS NOT NULL AND ve.user_val <> 'NONE'
            THEN ve.user_val
            ELSE NULL
        END AS user_id,
        CASE
            WHEN ve.resource_cnt = 1 AND ve.resource_ns = 0 AND NULLIF(btrim(ve.resource_val), '') IS NOT NULL AND ve.resource_val <> 'NONE'
            THEN ve.resource_val
            ELSE NULL
        END AS resource_id,
        'unknown'::TEXT AS resource_class,
        ve.value_raw,
        ve.value_status,
        CASE
            WHEN ve.value_status = 'parsed' THEN btrim(ve.value_raw)::numeric
            ELSE NULL
        END AS recorded_value,
        jsonb_strip_nulls(
            jsonb_build_object(
                'concept:name', CASE
                    WHEN ve.activity_cnt = 0 THEN 'missing_attribute'
                    WHEN ve.activity_cnt > 1 THEN 'duplicate_attribute'
                    WHEN ve.activity_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(ve.activity_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'time:timestamp', CASE ve.timestamp_status
                    WHEN 'parsed' THEN NULL
                    WHEN 'ambiguous' THEN 'duplicate_attribute'
                    WHEN 'invalid_attribute' THEN 'non_scalar_attribute'
                    WHEN 'missing' THEN CASE WHEN ve.ts_cnt = 0 THEN 'missing_attribute' ELSE 'blank_value' END
                    WHEN 'no_offset' THEN 'missing_timezone_offset'
                    ELSE 'invalid_timestamp'
                END,
                'User', CASE
                    WHEN ve.user_cnt = 0 THEN 'missing_attribute'
                    WHEN ve.user_cnt > 1 THEN 'duplicate_attribute'
                    WHEN ve.user_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(ve.user_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'org:resource', CASE
                    WHEN ve.resource_cnt = 0 THEN 'missing_attribute'
                    WHEN ve.resource_cnt > 1 THEN 'duplicate_attribute'
                    WHEN ve.resource_ns > 0 THEN 'non_scalar_attribute'
                    WHEN NULLIF(btrim(ve.resource_val), '') IS NULL THEN 'blank_value'
                    ELSE NULL
                END,
                'Cumulative net worth (EUR)', CASE ve.value_status
                    WHEN 'parsed' THEN NULL
                    WHEN 'ambiguous' THEN 'duplicate_attribute'
                    WHEN 'invalid_attribute' THEN 'non_scalar_attribute'
                    WHEN 'missing' THEN CASE WHEN ve.value_cnt = 0 THEN 'missing_attribute' ELSE 'blank_value' END
                    ELSE 'invalid_numeric'
                END
            )
        ) AS attribute_issues
    FROM validated_events AS ve
)
INSERT INTO core.purchase_events (
    event_key,
    case_key,
    source_position,
    activity_name,
    activity_group,
    activity_class,
    timestamp_raw,
    event_timestamp,
    timestamp_status,
    user_id,
    resource_id,
    resource_class,
    value_raw,
    recorded_value,
    value_status,
    attribute_issues
)
SELECT
    te.event_key,
    te.case_key,
    te.source_position,
    te.activity_name,
    COALESCE(am.activity_group, 'unknown') AS activity_group,
    COALESCE(am.activity_class, 'unknown') AS activity_class,
    te.timestamp_raw,
    te.event_timestamp,
    te.timestamp_status,
    te.user_id,
    te.resource_id,
    te.resource_class,
    te.value_raw,
    te.recorded_value,
    te.value_status,
    te.attribute_issues
FROM typed_events AS te
LEFT JOIN core.activity_mapping AS am
    ON te.activity_name = am.activity_name;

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
    missing_activity_names BIGINT;
    unknown_activity_mappings BIGINT;
    unmapped_raw_activities BIGINT;
    unused_mapping_activities BIGINT;
    dup_case_keys BIGINT;
    dup_event_keys BIGINT;
    dup_event_positions BIGINT;
    orphan_events BIGINT;
    missing_or_extra_case_keys BIGINT;
    missing_or_extra_event_keys BIGINT;
    modified_source_positions BIGINT;
    ts_status_mismatch BIGINT;
    val_status_mismatch BIGINT;
    missing_source_case_ids BIGINT;
    dup_source_case_id_groups BIGINT;
    missing_doc_or_item_ids BIGINT;
    dup_doc_item_groups BIGINT;
    dup_company_doc_item_groups BIGINT;
    prev_exists BOOLEAN;
    case_row_diffs BIGINT := 0;
    event_row_diffs BIGINT := 0;
    mapping_row_diffs BIGINT := 0;
BEGIN
    SELECT COUNT(*) INTO raw_cases_cnt FROM raw.purchase_cases;
    SELECT COUNT(*) INTO raw_events_cnt FROM raw.purchase_events;
    SELECT COUNT(*) INTO core_cases_cnt FROM core.purchase_cases;
    SELECT COUNT(*) INTO core_events_cnt FROM core.purchase_events;
    SELECT COUNT(*) INTO mapping_cnt FROM core.activity_mapping;

    IF raw_cases_cnt <> 251734 OR raw_events_cnt <> 1595923 THEN
        RAISE EXCEPTION 'Unexpected raw counts: cases=%, events=%', raw_cases_cnt, raw_events_cnt;
    END IF;

    IF core_cases_cnt <> 251734 OR core_events_cnt <> 1595923 THEN
        RAISE EXCEPTION 'Unexpected core counts: cases=%, events=%', core_cases_cnt, core_events_cnt;
    END IF;

    IF mapping_cnt <> 42 THEN
        RAISE EXCEPTION 'Expected 42 activity_mapping rows, got %', mapping_cnt;
    END IF;

    SELECT
        COUNT(*) FILTER (WHERE activity_name IS NULL),
        COUNT(*) FILTER (WHERE activity_group = 'unknown' OR activity_class = 'unknown')
    INTO missing_activity_names, unknown_activity_mappings
    FROM core.purchase_events;

    SELECT COUNT(*) INTO unmapped_raw_activities
    FROM (
        SELECT DISTINCT activity_name
        FROM core.purchase_events
        WHERE activity_name IS NOT NULL
        EXCEPT
        SELECT activity_name
        FROM core.activity_mapping
    ) AS missing_map;

    SELECT COUNT(*) INTO unused_mapping_activities
    FROM (
        SELECT activity_name
        FROM core.activity_mapping
        EXCEPT
        SELECT DISTINCT activity_name
        FROM core.purchase_events
        WHERE activity_name IS NOT NULL
    ) AS extra_map;

    IF missing_activity_names <> 0
       OR unknown_activity_mappings <> 0
       OR unmapped_raw_activities <> 0
       OR unused_mapping_activities <> 0 THEN
        RAISE EXCEPTION
            'Activity mapping validation failed: missing_names=%, unknown_mappings=%, unmapped=%, extra=%',
            missing_activity_names, unknown_activity_mappings,
            unmapped_raw_activities, unused_mapping_activities;
    END IF;

    SELECT COUNT(*) - COUNT(DISTINCT case_key) INTO dup_case_keys FROM core.purchase_cases;
    SELECT COUNT(*) - COUNT(DISTINCT event_key) INTO dup_event_keys FROM core.purchase_events;

    SELECT COUNT(*) INTO dup_event_positions
    FROM (
        SELECT 1
        FROM core.purchase_events
        GROUP BY case_key, source_position
        HAVING COUNT(*) > 1
    ) AS dups;

    SELECT COUNT(*) INTO orphan_events
    FROM core.purchase_events AS ce
    LEFT JOIN core.purchase_cases AS cc ON ce.case_key = cc.case_key
    WHERE cc.case_key IS NULL;

    SELECT COUNT(*) INTO missing_or_extra_case_keys
    FROM raw.purchase_cases AS rc
    FULL OUTER JOIN core.purchase_cases AS cc ON rc.case_key = cc.case_key
    WHERE rc.case_key IS NULL OR cc.case_key IS NULL;

    SELECT COUNT(*) INTO missing_or_extra_event_keys
    FROM raw.purchase_events AS re
    FULL OUTER JOIN core.purchase_events AS ce ON re.event_key = ce.event_key
    WHERE re.event_key IS NULL OR ce.event_key IS NULL;

    SELECT COUNT(*) INTO modified_source_positions
    FROM raw.purchase_events AS re
    JOIN core.purchase_events AS ce ON re.event_key = ce.event_key
    WHERE re.case_key <> ce.case_key OR re.source_position <> ce.source_position;

    SELECT COUNT(*) INTO ts_status_mismatch
    FROM core.purchase_events
    WHERE (timestamp_status = 'parsed') <> (event_timestamp IS NOT NULL);

    SELECT COUNT(*) INTO val_status_mismatch
    FROM core.purchase_events
    WHERE (value_status = 'parsed') <> (recorded_value IS NOT NULL);

    IF dup_case_keys <> 0
       OR dup_event_keys <> 0
       OR dup_event_positions <> 0
       OR orphan_events <> 0
       OR missing_or_extra_case_keys <> 0
       OR missing_or_extra_event_keys <> 0
       OR modified_source_positions <> 0
       OR ts_status_mismatch <> 0
       OR val_status_mismatch <> 0 THEN
        RAISE EXCEPTION
            'Core integrity check failed: dup_case_keys=%, dup_event_keys=%, dup_positions=%, orphan_events=%, case_key_diff=%, event_key_diff=%, modified_positions=%, ts_mismatch=%, val_mismatch=%',
            dup_case_keys, dup_event_keys, dup_event_positions, orphan_events,
            missing_or_extra_case_keys, missing_or_extra_event_keys, modified_source_positions,
            ts_status_mismatch, val_status_mismatch;
    END IF;

    -- Investigative business identifier quality checks (do not alter cases).
    SELECT
        COUNT(*) FILTER (WHERE source_case_id IS NULL),
        COUNT(*) FILTER (WHERE document_id IS NULL OR item_id IS NULL)
    INTO missing_source_case_ids, missing_doc_or_item_ids
    FROM core.purchase_cases;

    SELECT COUNT(*) INTO dup_source_case_id_groups
    FROM (
        SELECT 1
        FROM core.purchase_cases
        WHERE source_case_id IS NOT NULL
        GROUP BY source_case_id
        HAVING COUNT(*) > 1
    ) AS dup_sc;

    SELECT COUNT(*) INTO dup_doc_item_groups
    FROM (
        SELECT 1
        FROM core.purchase_cases
        WHERE document_id IS NOT NULL AND item_id IS NOT NULL
        GROUP BY document_id, item_id
        HAVING COUNT(*) > 1
    ) AS dup_di;

    SELECT COUNT(*) INTO dup_company_doc_item_groups
    FROM (
        SELECT 1
        FROM core.purchase_cases
        WHERE company_id IS NOT NULL AND document_id IS NOT NULL AND item_id IS NOT NULL
        GROUP BY company_id, document_id, item_id
        HAVING COUNT(*) > 1
    ) AS dup_cdi;

    RAISE NOTICE 'BUSINESS_ID_CHECKS: missing_source_case_id=%, duplicate_source_case_id_groups=%, missing_document_or_item_id=%, duplicate_doc_item_groups=%, duplicate_company_doc_item_groups=%',
        missing_source_case_ids, dup_source_case_id_groups, missing_doc_or_item_ids,
        dup_doc_item_groups, dup_company_doc_item_groups;

    -- Exact bidirectional row-level repeatability comparison against snapshots.
    SELECT has_prev_core INTO prev_exists FROM tmp_snapshot_state;
    IF prev_exists THEN
        SELECT COUNT(*) INTO mapping_row_diffs
        FROM (
            (
                SELECT activity_name, activity_group, activity_class FROM tmp_prev_activity_mapping
                EXCEPT ALL
                SELECT activity_name, activity_group, activity_class FROM core.activity_mapping
            )
            UNION ALL
            (
                SELECT activity_name, activity_group, activity_class FROM core.activity_mapping
                EXCEPT ALL
                SELECT activity_name, activity_group, activity_class FROM tmp_prev_activity_mapping
            )
        ) AS m_diffs;

        SELECT COUNT(*) INTO case_row_diffs
        FROM (
            (
                SELECT
                    case_key, source_case_id, document_id, item_id, item_type,
                    gr_based_verification, goods_receipt_required, source_system,
                    document_category, company_id, spend_classification, spend_area,
                    sub_spend_area, supplier_id, supplier_name, document_type,
                    source_category, category_code, category_status, attribute_issues
                FROM tmp_prev_purchase_cases
                EXCEPT ALL
                SELECT
                    case_key, source_case_id, document_id, item_id, item_type,
                    gr_based_verification, goods_receipt_required, source_system,
                    document_category, company_id, spend_classification, spend_area,
                    sub_spend_area, supplier_id, supplier_name, document_type,
                    source_category, category_code, category_status, attribute_issues
                FROM core.purchase_cases
            )
            UNION ALL
            (
                SELECT
                    case_key, source_case_id, document_id, item_id, item_type,
                    gr_based_verification, goods_receipt_required, source_system,
                    document_category, company_id, spend_classification, spend_area,
                    sub_spend_area, supplier_id, supplier_name, document_type,
                    source_category, category_code, category_status, attribute_issues
                FROM core.purchase_cases
                EXCEPT ALL
                SELECT
                    case_key, source_case_id, document_id, item_id, item_type,
                    gr_based_verification, goods_receipt_required, source_system,
                    document_category, company_id, spend_classification, spend_area,
                    sub_spend_area, supplier_id, supplier_name, document_type,
                    source_category, category_code, category_status, attribute_issues
                FROM tmp_prev_purchase_cases
            )
        ) AS c_diffs;

        SELECT COUNT(*) INTO event_row_diffs
        FROM (
            (
                SELECT
                    event_key, case_key, source_position, activity_name,
                    activity_group, activity_class, timestamp_raw, event_timestamp,
                    timestamp_status, user_id, resource_id, resource_class,
                    value_raw, recorded_value, value_status, attribute_issues
                FROM tmp_prev_purchase_events
                EXCEPT ALL
                SELECT
                    event_key, case_key, source_position, activity_name,
                    activity_group, activity_class, timestamp_raw, event_timestamp,
                    timestamp_status, user_id, resource_id, resource_class,
                    value_raw, recorded_value, value_status, attribute_issues
                FROM core.purchase_events
            )
            UNION ALL
            (
                SELECT
                    event_key, case_key, source_position, activity_name,
                    activity_group, activity_class, timestamp_raw, event_timestamp,
                    timestamp_status, user_id, resource_id, resource_class,
                    value_raw, recorded_value, value_status, attribute_issues
                FROM core.purchase_events
                EXCEPT ALL
                SELECT
                    event_key, case_key, source_position, activity_name,
                    activity_group, activity_class, timestamp_raw, event_timestamp,
                    timestamp_status, user_id, resource_id, resource_class,
                    value_raw, recorded_value, value_status, attribute_issues
                FROM tmp_prev_purchase_events
            )
        ) AS e_diffs;

        IF mapping_row_diffs <> 0 OR case_row_diffs <> 0 OR event_row_diffs <> 0 THEN
            RAISE EXCEPTION
                'Repeatability snapshot comparison failed: mapping_diffs=%, case_diffs=%, event_diffs=%',
                mapping_row_diffs, case_row_diffs, event_row_diffs;
        END IF;

        RAISE NOTICE 'REPEATABILITY_DIFFS: case_row_diffs=%, event_row_diffs=%, mapping_row_diffs=%',
            case_row_diffs, event_row_diffs, mapping_row_diffs;
    END IF;
END
$$;

COMMIT;
