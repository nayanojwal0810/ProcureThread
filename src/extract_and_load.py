import os
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

REPO_ROOT = Path(__file__).resolve().parent.parent
BATCH_SIZE = 1000
EXPECTED_CASES = 251734
EXPECTED_EVENTS = 1595923
INGESTION_LOCK_KEY = 2019081001
ENV_VARS = ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "XES_PATH")
ATTR_TAGS = {"string", "date", "int", "float", "boolean", "id", "list", "container"}


def local_tag(tag):
    """Strip XML namespace URI if present."""
    return tag.rsplit("}", 1)[1] if "}" in tag else tag


def extract_attribute(element):
    """Convert an XML attribute element and its children into JSON-ready dict."""
    return {
        "type": local_tag(element.tag),
        "xml_attributes": dict(element.attrib),
        "children": [extract_attribute(child) for child in element],
    }


def parse_trace(trace_elem, case_key, start_event_key):
    """Parse one <trace> element into case attributes and ordered event rows."""
    case_attrs = []
    events = []
    event_key = start_event_key
    position = 0

    for child in trace_elem:
        tag = local_tag(child.tag)
        if tag == "event":
            position += 1
            event_attrs = []
            for attr_elem in child:
                attr_tag = local_tag(attr_elem.tag)
                if attr_tag not in ATTR_TAGS or "key" not in attr_elem.attrib:
                    raise ValueError(f"Malformed event attribute at case {case_key}, pos {position}")
                event_attrs.append(extract_attribute(attr_elem))
            events.append((event_key, case_key, position, event_attrs))
            event_key += 1
        elif tag in ATTR_TAGS:
            if "key" not in child.attrib:
                raise ValueError(f"Missing attribute key in trace {case_key}")
            case_attrs.append(extract_attribute(child))
        else:
            raise ValueError(f"Unexpected element <{tag}> in trace {case_key}")

    return case_attrs, events, event_key


def read_config():
    """Read PostgreSQL settings and resolve XES_PATH relative to repo root."""
    missing = [name for name in ENV_VARS if not os.environ.get(name)]
    if missing:
        raise RuntimeError(f"Missing environment variables: {', '.join(missing)}")

    config = {name: os.environ[name] for name in ENV_VARS}
    if config["PGDATABASE"] != "procurethread":
        raise RuntimeError(f"Expected database procurethread, got {config['PGDATABASE']}")

    xes_path = Path(config["XES_PATH"])
    if not xes_path.is_absolute():
        xes_path = (REPO_ROOT / xes_path).resolve()
    if not xes_path.is_file():
        raise FileNotFoundError(f"XES file not found: {xes_path}")
    return config, xes_path


def load_batch(cursor, case_batch, event_batch):
    """Copy a batch of cases followed by their events into PostgreSQL."""
    if case_batch:
        with cursor.copy("COPY raw.purchase_cases (case_key, attributes) FROM STDIN") as copy:
            for case_key, attrs in case_batch:
                copy.write_row((case_key, Jsonb(attrs)))

    if event_batch:
        with cursor.copy(
            "COPY raw.purchase_events (event_key, case_key, source_position, attributes) FROM STDIN"
        ) as copy:
            for event_key, case_key, position, attrs in event_batch:
                copy.write_row((event_key, case_key, position, Jsonb(attrs)))


def stream_xes_batches(xes_path):
    """Incrementally parse XES traces and yield (case_batch, event_batch) pairs."""
    root = None
    in_trace = False
    case_key = 1
    event_key = 1
    case_batch = []
    event_batch = []

    for xml_event, elem in ET.iterparse(xes_path, events=("start", "end")):
        tag = local_tag(elem.tag)
        if xml_event == "start":
            if root is None:
                if tag != "log":
                    raise ValueError(f"Expected <log> root element, got <{tag}>")
                root = elem
            elif tag == "trace":
                if in_trace:
                    raise ValueError("Nested <trace> elements are not supported")
                in_trace = True
            elif tag == "event" and not in_trace:
                raise ValueError("Found <event> outside <trace>")
        elif tag == "trace":
            case_attrs, events, event_key = parse_trace(elem, case_key, event_key)
            case_batch.append((case_key, case_attrs))
            event_batch.extend(events)
            case_key += 1
            in_trace = False

            # Detach and clear completed trace to keep memory usage bounded.
            if root is not None:
                root.remove(elem)
            elem.clear()

            if len(case_batch) >= BATCH_SIZE:
                yield case_batch, event_batch
                case_batch = []
                event_batch = []

    if case_batch or event_batch:
        yield case_batch, event_batch


def validate_ingestion(cursor, extracted_cases, extracted_events):
    """Verify exact counts and consecutive positive event positions before commit."""
    cursor.execute("SELECT COUNT(*) FROM raw.purchase_cases")
    db_cases = cursor.fetchone()[0]
    cursor.execute("SELECT COUNT(*) FROM raw.purchase_events")
    db_events = cursor.fetchone()[0]

    if (extracted_cases, extracted_events) != (db_cases, db_events):
        raise RuntimeError(f"Count mismatch: extracted=({extracted_cases}, {extracted_events}), db=({db_cases}, {db_events})")
    if (db_cases, db_events) != (EXPECTED_CASES, EXPECTED_EVENTS):
        raise RuntimeError(f"Unexpected counts: got ({db_cases}, {db_events}), expected ({EXPECTED_CASES}, {EXPECTED_EVENTS})")

    cursor.execute("""
        SELECT COUNT(*) FROM (
            SELECT case_key FROM raw.purchase_events
            GROUP BY case_key
            HAVING MIN(source_position) <> 1 OR MAX(source_position) <> COUNT(*)
        ) AS bad_positions
    """)
    if cursor.fetchone()[0]:
        raise RuntimeError("Found cases with non-consecutive event positions")
    return db_cases, db_events


def main():
    """Run full XES ingestion inside one advisory-locked transaction."""
    config, xes_path = read_config()
    with psycopg.connect(
        host=config["PGHOST"], port=config["PGPORT"],
        dbname=config["PGDATABASE"], user=config["PGUSER"], password=config["PGPASSWORD"],
    ) as conn:
        with conn.transaction(), conn.cursor() as cursor:
            cursor.execute("SELECT current_database()")
            if cursor.fetchone()[0] != "procurethread":
                raise RuntimeError("Connected database is not procurethread")
            cursor.execute("SELECT pg_try_advisory_xact_lock(%s)", (INGESTION_LOCK_KEY,))
            if not cursor.fetchone()[0]:
                raise RuntimeError(f"Concurrent ingestion rejected (lock {INGESTION_LOCK_KEY})")
            cursor.execute("SELECT EXISTS (SELECT 1 FROM raw.purchase_cases), EXISTS (SELECT 1 FROM raw.purchase_events)")
            if any(cursor.fetchone()):
                raise RuntimeError("Ingestion rejected: raw tables already contain records")

            extracted_cases = 0
            extracted_events = 0
            for case_batch, event_batch in stream_xes_batches(xes_path):
                load_batch(cursor, case_batch, event_batch)
                extracted_cases += len(case_batch)
                extracted_events += len(event_batch)

            db_cases, db_events = validate_ingestion(cursor, extracted_cases, extracted_events)

    print(f"Loaded {db_cases} cases and {db_events} events")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
