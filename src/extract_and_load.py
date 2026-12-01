from __future__ import annotations

import os
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

REPO_ROOT = Path(__file__).resolve().parent.parent
BATCH_SIZE = 1000
EXPECTED_CASE_COUNT = 251734
EXPECTED_EVENT_COUNT = 1595923
INGESTION_LOCK_KEY = 2019081001
REQUIRED_ENV_VARS = (
    "PGHOST",
    "PGPORT",
    "PGDATABASE",
    "PGUSER",
    "PGPASSWORD",
    "XES_PATH",
)
XES_ATTRIBUTE_TAGS = frozenset(
    {"string", "date", "int", "float", "boolean", "id", "list", "container"}
)


def strip_namespace(tag: str) -> str:
    """Return the local XML tag name without its namespace URI."""
    if "}" in tag:
        return tag.rsplit("}", 1)[1]
    return tag


def serialize_attribute_element(element: ET.Element) -> dict[str, Any]:
    """Convert an XES attribute XML element into a JSON-serializable dict."""
    return {
        "type": strip_namespace(element.tag),
        "xml_attributes": dict(element.attrib),
        "children": [serialize_attribute_element(child) for child in element],
    }


def parse_trace_element(
    trace_element: ET.Element,
    case_key: int,
    starting_event_key: int,
) -> tuple[list[dict[str, Any]], list[tuple[int, int, int, list[dict[str, Any]]]], int]:
    """Extract case-level attributes and ordered events from one XES trace."""
    case_attributes: list[dict[str, Any]] = []
    event_rows: list[tuple[int, int, int, list[dict[str, Any]]]] = []
    next_event_key = starting_event_key
    source_position = 0

    for child in trace_element:
        local_tag = strip_namespace(child.tag)
        if local_tag == "event":
            source_position += 1
            event_attributes: list[dict[str, Any]] = []
            for event_child in child:
                event_child_tag = strip_namespace(event_child.tag)
                if event_child_tag not in XES_ATTRIBUTE_TAGS:
                    raise ValueError(
                        f"Unexpected element <{event_child_tag}> inside <event> "
                        f"at case_key={case_key}, source_position={source_position}."
                    )
                if "key" not in event_child.attrib:
                    raise ValueError(
                        f"Missing 'key' attribute on <{event_child_tag}> inside <event> "
                        f"at case_key={case_key}, source_position={source_position}."
                    )
                event_attributes.append(serialize_attribute_element(event_child))

            event_rows.append(
                (next_event_key, case_key, source_position, event_attributes)
            )
            next_event_key += 1
        elif local_tag in XES_ATTRIBUTE_TAGS:
            if "key" not in child.attrib:
                raise ValueError(
                    f"Missing 'key' attribute on trace attribute <{local_tag}> "
                    f"at case_key={case_key}."
                )
            case_attributes.append(serialize_attribute_element(child))
        else:
            raise ValueError(
                f"Unexpected element <{local_tag}> inside <trace> at case_key={case_key}."
            )

    return case_attributes, event_rows, next_event_key


def load_configuration() -> tuple[dict[str, str], Path]:
    """Read and validate standard PostgreSQL and XES_PATH environment variables."""
    missing = [name for name in REQUIRED_ENV_VARS if not os.environ.get(name)]
    if missing:
        raise RuntimeError(
            f"Missing required environment variables: {', '.join(missing)}"
        )

    config = {name: os.environ[name] for name in REQUIRED_ENV_VARS}
    if config["PGDATABASE"] != "procurethread":
        raise RuntimeError(
            f"PGDATABASE must be 'procurethread', got '{config['PGDATABASE']}'."
        )

    raw_xes_path = Path(config["XES_PATH"])
    xes_path = (
        raw_xes_path
        if raw_xes_path.is_absolute()
        else (REPO_ROOT / raw_xes_path).resolve()
    )
    if not xes_path.is_file():
        raise FileNotFoundError(f"XES file not found at: {xes_path}")

    return config, xes_path


def verify_database_ready(cursor: psycopg.Cursor) -> None:
    """Confirm target database, acquire advisory lock, and verify raw tables are empty."""
    cursor.execute("SELECT current_database()")
    current_db = cursor.fetchone()[0]
    if current_db != "procurethread":
        raise RuntimeError(
            f"Connected database must be 'procurethread', got '{current_db}'."
        )

    cursor.execute("SELECT pg_try_advisory_xact_lock(%s)", (INGESTION_LOCK_KEY,))
    lock_acquired = cursor.fetchone()[0]
    if not lock_acquired:
        raise RuntimeError(
            "Concurrent ingestion rejected: could not acquire advisory lock "
            f"{INGESTION_LOCK_KEY}."
        )

    cursor.execute(
        """
        SELECT
            EXISTS (SELECT 1 FROM raw.purchase_cases),
            EXISTS (SELECT 1 FROM raw.purchase_events)
        """
    )
    has_cases, has_events = cursor.fetchone()
    if has_cases or has_events:
        raise RuntimeError(
            "Ingestion rejected: raw.purchase_cases or raw.purchase_events "
            "already contains records."
        )


def copy_batch(
    cursor: psycopg.Cursor,
    case_batch: list[tuple[int, list[dict[str, Any]]]],
    event_batch: list[tuple[int, int, int, list[dict[str, Any]]]],
) -> None:
    """Load one batch of cases followed by their events via Psycopg 3 COPY."""
    if case_batch:
        with cursor.copy(
            "COPY raw.purchase_cases (case_key, attributes) FROM STDIN"
        ) as copy:
            for case_key, attributes in case_batch:
                copy.write_row((case_key, Jsonb(attributes)))

    if event_batch:
        with cursor.copy(
            "COPY raw.purchase_events "
            "(event_key, case_key, source_position, attributes) FROM STDIN"
        ) as copy:
            for event_key, case_key, source_position, attributes in event_batch:
                copy.write_row((event_key, case_key, source_position, Jsonb(attributes)))


def stream_and_load_xes(
    cursor: psycopg.Cursor,
    xes_path: Path,
) -> tuple[int, int]:
    """Stream the XES file with iterparse and copy batches of 1,000 traces."""
    root: ET.Element | None = None
    trace_depth = 0
    next_case_key = 1
    next_event_key = 1
    case_batch: list[tuple[int, list[dict[str, Any]]]] = []
    event_batch: list[tuple[int, int, int, list[dict[str, Any]]]] = []

    context = ET.iterparse(xes_path, events=("start", "end"))
    for xml_event, elem in context:
        local_tag = strip_namespace(elem.tag)

        if xml_event == "start":
            if root is None:
                if local_tag != "log":
                    raise ValueError(
                        f"Expected root XML element <log>, found <{local_tag}>."
                    )
                root = elem
            elif local_tag == "trace":
                trace_depth += 1
                if trace_depth != 1:
                    raise ValueError("Nested <trace> elements are not supported.")
            elif local_tag == "event" and trace_depth == 0:
                raise ValueError("Malformed XES: <event> found outside <trace>.")
            continue

        if local_tag == "trace":
            case_attributes, event_rows, next_event_key = parse_trace_element(
                elem,
                case_key=next_case_key,
                starting_event_key=next_event_key,
            )
            case_batch.append((next_case_key, case_attributes))
            event_batch.extend(event_rows)
            next_case_key += 1
            trace_depth -= 1

            if root is not None:
                root.remove(elem)
            elem.clear()

            if len(case_batch) >= BATCH_SIZE:
                copy_batch(cursor, case_batch, event_batch)
                case_batch.clear()
                event_batch.clear()

    if case_batch or event_batch:
        copy_batch(cursor, case_batch, event_batch)
        case_batch.clear()
        event_batch.clear()

    extracted_cases = next_case_key - 1
    extracted_events = next_event_key - 1
    return extracted_cases, extracted_events


def verify_ingestion_integrity(
    cursor: psycopg.Cursor,
    extracted_cases: int,
    extracted_events: int,
) -> dict[str, int]:
    """Verify database counts and relational integrity before committing."""
    cursor.execute("SELECT COUNT(*) FROM raw.purchase_cases")
    db_cases = cursor.fetchone()[0]

    cursor.execute("SELECT COUNT(*) FROM raw.purchase_events")
    db_events = cursor.fetchone()[0]

    if extracted_cases != db_cases or extracted_events != db_events:
        raise RuntimeError(
            "Count mismatch between extracted and database records: "
            f"extracted=({extracted_cases}, {extracted_events}), "
            f"database=({db_cases}, {db_events})."
        )

    if (
        extracted_cases != EXPECTED_CASE_COUNT
        or extracted_events != EXPECTED_EVENT_COUNT
    ):
        raise RuntimeError(
            "Count discrepancy against expected publisher counts: "
            f"expected=({EXPECTED_CASE_COUNT}, {EXPECTED_EVENT_COUNT}), "
            f"extracted=({extracted_cases}, {extracted_events}), "
            f"database=({db_cases}, {db_events})."
        )

    cursor.execute(
        """
        SELECT
            (SELECT COUNT(*) - COUNT(DISTINCT case_key) FROM raw.purchase_cases),
            (SELECT COUNT(*) - COUNT(DISTINCT event_key) FROM raw.purchase_events),
            (
                SELECT COUNT(*)
                FROM raw.purchase_events AS e
                LEFT JOIN raw.purchase_cases AS c
                    ON e.case_key = c.case_key
                WHERE c.case_key IS NULL
            ),
            (
                SELECT COUNT(*)
                FROM (
                    SELECT 1
                    FROM raw.purchase_events
                    GROUP BY case_key, source_position
                    HAVING COUNT(*) > 1
                ) AS duplicate_positions
            ),
            (
                SELECT COUNT(*)
                FROM (
                    SELECT case_key
                    FROM raw.purchase_events
                    GROUP BY case_key
                    HAVING MIN(source_position) <> 1
                        OR MAX(source_position) <> COUNT(*)
                        OR COUNT(*) <> COUNT(DISTINCT source_position)
                ) AS non_consecutive_positions
            )
        """
    )
    (
        dup_case_keys,
        dup_event_keys,
        orphan_events,
        dup_positions,
        non_consecutive_positions,
    ) = cursor.fetchone()

    if (
        dup_case_keys
        or dup_event_keys
        or orphan_events
        or dup_positions
        or non_consecutive_positions
    ):
        raise RuntimeError(
            "Integrity check failed: "
            f"dup_case_keys={dup_case_keys}, "
            f"dup_event_keys={dup_event_keys}, "
            f"orphan_events={orphan_events}, "
            f"dup_positions={dup_positions}, "
            f"non_consecutive_positions={non_consecutive_positions}."
        )

    return {
        "extracted_cases": extracted_cases,
        "extracted_events": extracted_events,
        "db_cases": db_cases,
        "db_events": db_events,
        "dup_case_keys": dup_case_keys,
        "dup_event_keys": dup_event_keys,
        "orphan_events": orphan_events,
        "dup_positions": dup_positions,
        "non_consecutive_positions": non_consecutive_positions,
    }


def main() -> int:
    """Run full XES extraction, loading, and pre-commit integrity verification."""
    config, xes_path = load_configuration()

    with psycopg.connect(
        host=config["PGHOST"],
        port=config["PGPORT"],
        dbname=config["PGDATABASE"],
        user=config["PGUSER"],
        password=config["PGPASSWORD"],
    ) as conn:
        with conn.transaction():
            with conn.cursor() as cursor:
                verify_database_ready(cursor)
                extracted_cases, extracted_events = stream_and_load_xes(
                    cursor, xes_path
                )
                summary = verify_ingestion_integrity(
                    cursor, extracted_cases, extracted_events
                )

    for key, value in summary.items():
        print(f"{key}={value}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
