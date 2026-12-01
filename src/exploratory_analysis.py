import os
import shutil
import sys
import tempfile
import time
from decimal import Decimal
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import pandas as pd
import psycopg
from PIL import Image

REPO_ROOT = Path(__file__).resolve().parent.parent
CHARTS_DIR = REPO_ROOT / "outputs" / "charts"
ENV_VARS = ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD")
EXPECTED = {"cases": 251734, "events": 1595923, "documents": 76349, "activities": 42}

CATEGORY_LABELS = {
    "three_way_before_gr": "Three-way: invoice before GR",
    "three_way_after_gr": "Three-way: invoice after GR",
    "consignment": "Consignment",
    "two_way": "Two-way matching",
    "unresolved": "Unresolved",
}
CATEGORY_COLORS = {
    "three_way_before_gr": "#1f4e79",
    "three_way_after_gr": "#2e8b57",
    "consignment": "#d97706",
    "two_way": "#7c3aed",
    "unresolved": "#6b7280",
}

plt.rcParams.update({"font.family": "DejaVu Sans", "axes.edgecolor": "#374151", "axes.linewidth": 0.9})


def query_df(cursor, sql):
    """Execute SQL query and return results as a pandas DataFrame."""
    cursor.execute(sql)
    return pd.DataFrame(cursor.fetchall(), columns=[d.name for d in cursor.description])


def connect_db():
    """Connect to procurethread using standard PostgreSQL environment variables."""
    missing = [v for v in ENV_VARS if not os.environ.get(v)]
    if missing:
        raise RuntimeError(f"Missing environment variables: {', '.join(missing)}")
    if os.environ["PGDATABASE"] != "procurethread":
        raise RuntimeError(f"Expected procurethread database, got {os.environ['PGDATABASE']}")
    return psycopg.connect(
        host=os.environ["PGHOST"], port=os.environ["PGPORT"],
        dbname=os.environ["PGDATABASE"], user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"],
    )


def summarize_groups(df, value_col, metrics):
    """Compute overall and per-category descriptive statistics using pandas."""
    rows = []
    scopes = [("overall", df[value_col])]
    order = df.groupby("category_code")["case_key"].count().sort_values(ascending=False).index
    for cat in order:
        scopes.append((cat, df.loc[df["category_code"] == cat, value_col]))

    for scope, s in scopes:
        row = {"scope": scope, "count": int(len(s))}
        if "min" in metrics:
            row["min"] = float(s.min())
        if "mean" in metrics:
            row["mean"] = float(s.mean())
        if "median" in metrics:
            row["median"] = float(s.quantile(0.50, interpolation="linear"))
        if "p75" in metrics:
            row["p75"] = float(s.quantile(0.75, interpolation="linear"))
        if "p90" in metrics:
            row["p90"] = float(s.quantile(0.90, interpolation="linear"))
        if "p95" in metrics:
            row["p95"] = float(s.quantile(0.95, interpolation="linear"))
        if "max" in metrics:
            row["max"] = float(s.max())
        rows.append(row)
    return pd.DataFrame(rows)


def decimal_quantile(sorted_vals, q):
    """Compute linear-interpolated quantile with exact Decimal arithmetic."""
    n = len(sorted_vals)
    pos = q * Decimal(n - 1)
    lo = int(pos)
    hi = min(lo + 1, n - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (pos - Decimal(lo))


def decimal_summary(series):
    """Compute min, median, p90, and max over Decimal values without float conversion."""
    vals = sorted(v if isinstance(v, Decimal) else Decimal(str(v)) for v in series.dropna())
    return {
        "count": len(vals),
        "all_decimal": all(isinstance(v, Decimal) for v in series.dropna()),
        "min": vals[0],
        "median": decimal_quantile(vals, Decimal("0.50")),
        "p90": decimal_quantile(vals, Decimal("0.90")),
        "max": vals[-1],
    }


def fetch_all_data(cursor):
    """Verify read-only snapshot state and retrieve all EDA datasets."""
    cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    cursor.execute("SET LOCAL TIME ZONE 'UTC'")
    cursor.execute("SELECT current_database(), current_setting('transaction_isolation'), current_setting('transaction_read_only'), current_setting('TIMEZONE')")
    db, iso, ro, tz = cursor.fetchone()
    if db != "procurethread" or iso != "repeatable read" or ro != "on" or tz != "UTC":
        raise RuntimeError(f"Unexpected DB state: db={db}, iso={iso}, ro={ro}, tz={tz}")

    pop = query_df(cursor, """
        SELECT COUNT(*) AS total_cases, COUNT(DISTINCT document_id) AS distinct_documents,
               COUNT(DISTINCT supplier_id) AS distinct_suppliers, COUNT(DISTINCT company_id) AS distinct_companies
        FROM core.purchase_cases
    """).iloc[0].to_dict()

    groups = {
        "supplier": query_df(cursor, "SELECT COALESCE(supplier_id, '<MISSING>') AS supplier_id, COALESCE(supplier_name, '<MISSING>') AS supplier_name, COUNT(*) AS case_count FROM core.purchase_cases GROUP BY 1, 2 ORDER BY case_count DESC, 1, 2"),
        "company": query_df(cursor, "SELECT COALESCE(company_id, '<MISSING>') AS company_id, COUNT(*) AS case_count FROM core.purchase_cases GROUP BY 1 ORDER BY case_count DESC, 1"),
        "spend_classification": query_df(cursor, "SELECT COALESCE(spend_classification, '<MISSING>') AS spend_classification, COUNT(*) AS case_count FROM core.purchase_cases GROUP BY 1 ORDER BY case_count DESC, 1"),
        "spend_area": query_df(cursor, "SELECT COALESCE(spend_area, '<MISSING>') AS spend_area, COUNT(*) AS case_count FROM core.purchase_cases GROUP BY 1 ORDER BY case_count DESC, 1"),
        "sub_spend_area": query_df(cursor, "SELECT COALESCE(sub_spend_area, '<MISSING>') AS sub_spend_area, COUNT(*) AS case_count FROM core.purchase_cases GROUP BY 1 ORDER BY case_count DESC, 1"),
    }

    activities = query_df(cursor, """
        SELECT activity_name, activity_group, activity_class, COUNT(*) AS event_count, COUNT(DISTINCT case_key) AS affected_case_count
        FROM core.purchase_events GROUP BY 1, 2, 3 ORDER BY event_count DESC, activity_name NULLS LAST
    """)
    missing_act = query_df(cursor, "SELECT COUNT(*) AS missing_events, COUNT(DISTINCT case_key) AS missing_cases FROM core.purchase_events WHERE activity_name IS NULL").iloc[0].to_dict()
    cat_activities = query_df(cursor, """
        SELECT c.category_code, COALESCE(e.activity_name, '<MISSING>') AS activity_name, e.activity_group, e.activity_class,
               COUNT(*) AS event_count, COUNT(DISTINCT e.case_key) AS affected_case_count
        FROM core.purchase_events e JOIN core.purchase_cases c ON e.case_key = c.case_key
        GROUP BY 1, 2, 3, 4 ORDER BY 1, event_count DESC, 2
    """)
    pre_2017_act = query_df(cursor, """
        SELECT COALESCE(activity_name, '<MISSING>') AS activity_name, COUNT(*) AS event_count, COUNT(DISTINCT case_key) AS affected_case_count
        FROM core.purchase_events WHERE event_timestamp < TIMESTAMPTZ '2017-01-01 00:00:00+00'
        GROUP BY 1 ORDER BY event_count DESC, 1
    """)

    ts_status = query_df(cursor, "SELECT timestamp_status, COUNT(*) AS event_count FROM core.purchase_events GROUP BY 1 ORDER BY 2 DESC, 1")
    ts_years = query_df(cursor, "SELECT EXTRACT(YEAR FROM event_timestamp AT TIME ZONE 'UTC')::INT AS utc_year, COUNT(*) AS event_count FROM core.purchase_events WHERE event_timestamp IS NOT NULL GROUP BY 1 ORDER BY 1")
    ts_bounds = query_df(cursor, """
        SELECT MIN(event_timestamp) AS earliest_timestamp, MAX(event_timestamp) AS latest_timestamp,
               COUNT(*) FILTER (WHERE event_timestamp < TIMESTAMPTZ '2017-01-01 00:00:00+00') AS events_before_2017,
               COUNT(DISTINCT case_key) FILTER (WHERE event_timestamp < TIMESTAMPTZ '2017-01-01 00:00:00+00') AS cases_before_2017,
               COUNT(*) FILTER (WHERE event_timestamp < TIMESTAMPTZ '2018-01-01 00:00:00+00') AS events_before_2018,
               COUNT(DISTINCT case_key) FILTER (WHERE event_timestamp < TIMESTAMPTZ '2018-01-01 00:00:00+00') AS cases_before_2018
        FROM core.purchase_events
    """).iloc[0].to_dict()

    value_status = query_df(cursor, """
        SELECT value_status, COUNT(*) AS event_count,
               COUNT(*) FILTER (WHERE recorded_value > 0) AS positive_count,
               COUNT(*) FILTER (WHERE recorded_value < 0) AS negative_count,
               COUNT(*) FILTER (WHERE recorded_value = 0) AS zero_count,
               COUNT(*) FILTER (WHERE recorded_value IS NULL) AS missing_or_invalid_count
        FROM core.purchase_events GROUP BY 1 ORDER BY 2 DESC, 1
    """)

    resources = query_df(cursor, """
        SELECT COUNT(*) AS total_events,
               COUNT(*) FILTER (WHERE user_id IS NOT NULL) AS non_null_user_count,
               COUNT(*) FILTER (WHERE user_id IS NULL) AS null_user_count,
               COUNT(DISTINCT user_id) AS distinct_user_count,
               COUNT(*) FILTER (WHERE resource_id IS NOT NULL) AS non_null_resource_count,
               COUNT(*) FILTER (WHERE resource_id IS NULL) AS null_resource_count,
               COUNT(DISTINCT resource_id) AS distinct_resource_count,
               COUNT(*) FILTER (WHERE user_id IS DISTINCT FROM resource_id) AS user_resource_disagreement_count
        FROM core.purchase_events
    """).iloc[0].to_dict()
    resource_classes = query_df(cursor, "SELECT resource_class, COUNT(*) AS event_count FROM core.purchase_events GROUP BY 1 ORDER BY 2 DESC, 1")

    case_df = query_df(cursor, """
        WITH ordered AS (
            SELECT case_key, activity_name, event_timestamp, value_status, recorded_value,
                   LAG(event_timestamp) OVER (PARTITION BY case_key ORDER BY source_position) AS prev_ts
            FROM core.purchase_events
        ),
        per_case AS (
            SELECT case_key, COUNT(*) AS event_count, COUNT(event_timestamp) AS valid_ts_count,
                   COUNT(DISTINCT event_timestamp) AS distinct_valid_ts_count,
                   BOOL_OR(event_timestamp IS NOT NULL AND prev_ts IS NOT NULL AND event_timestamp < prev_ts) AS has_decreasing_ts,
                   BOOL_OR(event_timestamp < TIMESTAMPTZ '2017-01-01 00:00:00+00') AS has_pre_2017_ts,
                   EXTRACT(EPOCH FROM (MAX(event_timestamp) - MIN(event_timestamp))) / 86400.0 AS observed_span_days,
                   COUNT(DISTINCT recorded_value) AS distinct_recorded_values,
                   COUNT(*) FILTER (WHERE activity_name = 'Create Purchase Order Item') AS order_create_count,
                   COUNT(*) FILTER (WHERE activity_name = 'Create Purchase Order Item' AND value_status = 'parsed' AND recorded_value IS NOT NULL) AS order_create_valid_val_count,
                   MAX(recorded_value) FILTER (WHERE activity_name = 'Create Purchase Order Item' AND value_status = 'parsed' AND recorded_value IS NOT NULL) AS order_create_value,
                   COUNT(*) FILTER (WHERE activity_name = 'Record Invoice Receipt') AS invoice_receipt_count,
                   COUNT(*) FILTER (WHERE activity_name = 'Record Invoice Receipt' AND value_status = 'parsed' AND recorded_value IS NOT NULL) AS invoice_receipt_valid_val_count
            FROM ordered GROUP BY case_key
        )
        SELECT c.case_key, c.category_code,
               COALESCE(p.event_count, 0)::BIGINT AS event_count,
               COALESCE(p.valid_ts_count, 0)::BIGINT AS valid_ts_count,
               COALESCE(p.distinct_valid_ts_count, 0)::BIGINT AS distinct_valid_ts_count,
               COALESCE(p.has_decreasing_ts, FALSE) AS has_decreasing_ts,
               COALESCE(p.has_pre_2017_ts, FALSE) AS has_pre_2017_ts,
               CASE WHEN COALESCE(p.event_count, 0) >= 2 AND COALESCE(p.valid_ts_count, 0) = COALESCE(p.event_count, 0)
                    THEN p.observed_span_days::DOUBLE PRECISION ELSE NULL END AS observed_span_days,
               COALESCE(p.distinct_recorded_values, 0)::BIGINT AS distinct_recorded_values,
               COALESCE(p.order_create_count, 0)::BIGINT AS order_create_count,
               COALESCE(p.order_create_valid_val_count, 0)::BIGINT AS order_create_valid_val_count,
               p.order_create_value,
               COALESCE(p.invoice_receipt_count, 0)::BIGINT AS invoice_receipt_count,
               COALESCE(p.invoice_receipt_valid_val_count, 0)::BIGINT AS invoice_receipt_valid_val_count
        FROM core.purchase_cases c LEFT JOIN per_case p ON c.case_key = p.case_key
    """)

    cursor.execute("SELECT txid_current_if_assigned() IS NULL")
    no_writes = bool(cursor.fetchone()[0])

    return {
        "tx": {"db": db, "iso": iso, "ro": ro, "tz": tz, "no_writes": no_writes},
        "pop": pop, "groups": groups, "activities": activities, "missing_act": missing_act,
        "cat_activities": cat_activities, "pre_2017_act": pre_2017_act,
        "ts_status": ts_status, "ts_years": ts_years, "ts_bounds": ts_bounds,
        "value_status": value_status, "resources": resources, "resource_classes": resource_classes,
        "case_df": case_df,
    }


def validate_results(data, category_df):
    """Confirm all required counts and reconciliation checks before generating charts."""
    case_df = data["case_df"]
    pop = data["pop"]
    activities = data["activities"]
    unparsed_ts = int(data["ts_status"].loc[data["ts_status"]["timestamp_status"] != "parsed", "event_count"].sum())
    distinct_act = int(activities["activity_name"].dropna().nunique())

    checks = {
        "cases": int(pop["total_cases"]) == EXPECTED["cases"],
        "events": int(case_df["event_count"].sum()) == EXPECTED["events"],
        "documents": int(pop["distinct_documents"]) == EXPECTED["documents"],
        "activities": distinct_act == EXPECTED["activities"] and int(data["missing_act"]["missing_events"]) == 0,
        "category_reconciled": int(category_df["case_count"].sum()) == EXPECTED["cases"] and int(category_df["event_count"].sum()) == EXPECTED["events"],
        "activity_reconciled": int(activities["event_count"].sum()) == EXPECTED["events"],
        "year_reconciled": int(data["ts_years"]["event_count"].sum()) + unparsed_ts == EXPECTED["events"],
        "case_dist_reconciled": len(case_df) == EXPECTED["cases"] and int(case_df["event_count"].sum()) == EXPECTED["events"],
        "value_reconciled": int(data["value_status"]["event_count"].sum()) == EXPECTED["events"],
        "read_only": data["tx"]["no_writes"],
    }
    failed = [k for k, ok in checks.items() if not ok]
    if failed:
        raise RuntimeError(f"Integrity validation failed for: {', '.join(failed)}")
    return checks


def plot_category_distribution(category_df, path):
    """Save horizontal bar chart of category case counts and shares."""
    df = category_df.sort_values("case_count", ascending=False).reset_index(drop=True)
    total = int(df["case_count"].sum())
    labels = [CATEGORY_LABELS.get(c, c) for c in df["category_code"]]
    colors = [CATEGORY_COLORS.get(c, "#4b5563") for c in df["category_code"]]

    fig, ax = plt.subplots(figsize=(11.2, 5.4), facecolor="white")
    bars = ax.barh(labels, df["case_count"], color=colors, height=0.56)
    ax.invert_yaxis()
    max_x = float(df["case_count"].max())
    ax.set_xlim(0, max_x * 1.28)
    ax.xaxis.set_major_formatter(mticker.StrMethodFormatter("{x:,.0f}"))
    ax.set_xlabel("Number of Cases", fontsize=11, labelpad=8)
    ax.set_title(f"Case Distribution by Purchasing Category (N = {total:,} Cases)", fontsize=13, fontweight="bold", pad=22)
    ax.text(0.5, 1.02, "Note: GR = goods receipt", transform=ax.transAxes, ha="center", va="bottom", fontsize=9.5, color="#4b5563")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    for bar, cnt, pct in zip(bars, df["case_count"], df["pct_of_cases"]):
        ax.text(bar.get_width() + max_x * 0.015, bar.get_y() + bar.get_height() / 2.0, f"{int(cnt):,} ({pct:.2f}%)", va="center", fontsize=10)
    fig.tight_layout()
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def plot_case_event_ecdf(case_df, category_df, path):
    """Save ECDF chart of event counts per case across all purchasing categories."""
    fig, ax = plt.subplots(figsize=(10.5, 5.9), facecolor="white")
    max_x = int(case_df["event_count"].max())
    has_zero = bool((case_df["event_count"] == 0).any())

    for cat in category_df["category_code"]:
        s = case_df.loc[case_df["category_code"] == cat, "event_count"]
        freq = s.value_counts().sort_index()
        x = freq.index.to_numpy(dtype=float)
        y = freq.cumsum().to_numpy(dtype=float) / len(s)
        if x[-1] < max_x:
            x, y = np.append(x, float(max_x)), np.append(y, 1.0)
        ax.step(x, y, where="post", linewidth=2.0, color=CATEGORY_COLORS.get(cat, "#4b5563"), label=f"{CATEGORY_LABELS.get(cat, cat)} (n={len(s):,})")

    if has_zero:
        ax.set_xscale("symlog", linthresh=1)
        ax.set_xlim(0, max_x * 1.15)
        ax.set_xlabel("Events per Case (symlog scale including zero-event cases)", fontsize=11, labelpad=8)
    else:
        ax.set_xscale("log")
        ax.set_xlim(1, max_x * 1.15)
        ax.set_xlabel("Events per Case (log10 scale, full population)", fontsize=11, labelpad=8)

    ax.set_ylim(0.0, 1.03)
    ax.xaxis.set_major_formatter(mticker.ScalarFormatter())
    ax.set_ylabel("Cumulative Proportion of Cases", fontsize=11, labelpad=8)
    ax.set_title("Empirical Cumulative Distribution of Events per Case by Category", fontsize=13, fontweight="bold", pad=22)
    ax.text(0.5, 1.02, "Note: GR = goods receipt; all curves extended to shared maximum event count", transform=ax.transAxes, ha="center", va="bottom", fontsize=9.5, color="#4b5563")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.legend(frameon=True, facecolor="white", edgecolor="#d1d5db", loc="lower right")
    fig.tight_layout()
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def plot_timestamp_years(ts_years, path):
    """Save logarithmic-scale bar chart of event counts by UTC year."""
    years = ts_years["utc_year"].astype(str).tolist()
    counts = ts_years["event_count"].tolist()

    fig, ax = plt.subplots(figsize=(10.5, 5.5), facecolor="white")
    bars = ax.bar(years, counts, color="#1f4e79", width=0.62)
    ax.set_yscale("log")
    ax.set_ylim(1, max(counts) * 3.5)
    ax.set_xlabel("UTC Year", fontsize=11, labelpad=8)
    ax.set_ylabel("Event Count (Logarithmic Scale, Base 10)", fontsize=11, labelpad=8)
    ax.set_title("Event Distribution by UTC Year (Logarithmic Count Scale)", fontsize=13, fontweight="bold", pad=14)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    for bar, cnt in zip(bars, counts):
        ax.text(bar.get_x() + bar.get_width() / 2.0, cnt * 1.15, f"{int(cnt):,}", ha="center", va="bottom", fontsize=8.5)
    fig.tight_layout()
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def generate_charts(case_df, category_df, ts_years, charts_dir):
    """Render charts in temp dir, verify full Pillow decoding, then move to destination."""
    charts_dir.mkdir(parents=True, exist_ok=True)
    names = ("category_distribution.png", "case_event_distribution.png", "event_timestamp_distribution.png")
    verified = []

    with tempfile.TemporaryDirectory() as tmp:
        tmp_paths = [Path(tmp) / n for n in names]
        plot_category_distribution(category_df, tmp_paths[0])
        plot_case_event_ecdf(case_df, category_df, tmp_paths[1])
        plot_timestamp_years(ts_years, tmp_paths[2])

        decoded = []
        for p, name in zip(tmp_paths, names):
            with Image.open(p) as img:
                img.load()
                decoded.append((p, charts_dir / name, img.size, str(img.format)))
        for src, dst, size_px, fmt in decoded:
            shutil.move(str(src), str(dst))
            verified.append({"path": dst, "format": fmt, "size_px": size_px, "bytes": dst.stat().st_size})
    return verified


def run_analysis(charts_dir=CHARTS_DIR):
    """Execute read-only EDA pipeline, validate invariants, and generate charts."""
    start = time.perf_counter()
    with connect_db() as conn, conn.transaction(), conn.cursor() as cur:
        data = fetch_all_data(cur)

    case_df = data["case_df"]
    category_df = case_df.groupby("category_code", as_index=False).agg(case_count=("case_key", "count"), event_count=("event_count", "sum")).sort_values(["case_count", "category_code"], ascending=[False, True]).reset_index(drop=True)
    category_df["pct_of_cases"] = (category_df["case_count"] / len(case_df)) * 100.0
    category_df["avg_events_per_case"] = category_df["event_count"] / category_df["case_count"]

    complexity_df = summarize_groups(case_df, "event_count", ["min", "mean", "median", "p75", "p90", "p95", "max"])
    eligible_full = case_df[case_df["observed_span_days"].notna()]
    eligible_sens = eligible_full[~eligible_full["has_pre_2017_ts"]]
    span_full = summarize_groups(eligible_full, "observed_span_days", ["min", "median", "mean", "p90", "p95", "max"])
    span_sens = summarize_groups(eligible_sens, "observed_span_days", ["min", "median", "mean", "p90", "p95", "max"])

    checks = validate_results(data, category_df)
    charts = generate_charts(case_df, category_df, data["ts_years"], Path(charts_dir))
    runtime = time.perf_counter() - start
    return {
        "runtime": runtime, "data": data, "category_df": category_df,
        "complexity_df": complexity_df, "eligible_full": eligible_full,
        "eligible_sens": eligible_sens, "span_full": span_full, "span_sens": span_sens,
        "checks": checks, "charts": charts,
    }


def print_report(res):
    """Print structured analytical results to stdout."""
    d, case_df = res["data"], res["data"]["case_df"]
    acts = d["activities"].copy()
    acts["activity_name_disp"] = acts["activity_name"].fillna("<MISSING>")
    pd.set_option("display.max_rows", 200)
    pd.set_option("display.width", 180)

    print(f"runtime_seconds={res['runtime']:.2f} tx={d['tx']}")
    print("population=", d["pop"], f"distinct_activities={int(acts['activity_name'].dropna().nunique())}", d["missing_act"])
    print("\n--- CATEGORY DISTRIBUTION ---\n", res["category_df"].to_string(index=False), sep="")
    for name, df in d["groups"].items():
        print(f"\n--- TOP 10 {name.upper()} (groups={len(df)}, cases={int(df['case_count'].sum())}) ---\n", df.head(10).to_string(index=False), sep="")

    print("\n--- ALL 42 ACTIVITIES ---\n", acts[["activity_name_disp", "activity_group", "activity_class", "event_count", "affected_case_count"]].rename(columns={"activity_name_disp": "activity_name"}).to_string(index=False), sep="")
    group_dist = acts.groupby(["activity_group", "activity_class"], as_index=False).agg(activity_count=("activity_name", "count"), event_count=("event_count", "sum")).sort_values("event_count", ascending=False)
    print("\n--- ACTIVITY GROUP & CLASS ---\n", group_dist.to_string(index=False), sep="")
    print("\n--- ACTIVITY BY CATEGORY ---\n", d["cat_activities"].to_string(index=False), sep="")
    print("\n--- CASE COMPLEXITY ---\n", res["complexity_df"].to_string(index=False), sep="")
    print(f"zero_event_cases={int((case_df['event_count'] == 0).sum())} single_event_cases={int((case_df['event_count'] == 1).sum())}")
    print(f"order_create_zero={int((case_df['order_create_count'] == 0).sum())} order_create_one={int((case_df['order_create_count'] == 1).sum())} order_create_multi={int((case_df['order_create_count'] > 1).sum())}")

    print("\n--- TIMESTAMPS ---\n", d["ts_status"].to_string(index=False), "\n", d["ts_years"].to_string(index=False), sep="")
    print("ts_bounds=", d["ts_bounds"], f"tied_cases={int((case_df['valid_ts_count'] > case_df['distinct_valid_ts_count']).sum())} decreasing_cases={int(case_df['has_decreasing_ts'].sum())}")
    print("--- TOP 10 PRE-2017 ACTIVITIES ---\n", d["pre_2017_act"].head(10).to_string(index=False), sep="")
    print(f"\n--- OBSERVED SPAN (full={len(res['eligible_full'])}, sens={len(res['eligible_sens'])}, excluded_total={int(case_df['has_pre_2017_ts'].sum())}) ---")
    print("Full:\n", res["span_full"].to_string(index=False), "\nSensitivity:\n", res["span_sens"].to_string(index=False), sep="")

    print("\n--- FINANCIAL VALUES ---\n", d["value_status"].to_string(index=False), sep="")
    print("distinct_values_per_case=\n", case_df["distinct_recorded_values"].value_counts().sort_index().to_string(), sep="")
    one_oc = case_df["order_create_count"] == 1
    one_ir = case_df["invoice_receipt_count"] == 1
    both = one_oc & one_ir
    oc_valid = one_oc & (case_df["order_create_valid_val_count"] == 1)
    ir_valid = one_ir & (case_df["invoice_receipt_valid_val_count"] == 1)
    print(f"one_oc={int(one_oc.sum())} (valid={int(oc_valid.sum())}), one_ir={int(one_ir.sum())} (valid={int(ir_valid.sum())}), both={int(both.sum())} (both_valid={int((both & oc_valid & ir_valid).sum())})")
    print("order_create_value_stats=", decimal_summary(case_df.loc[oc_valid, "order_create_value"]))

    print("\n--- RESOURCE COVERAGE ---\n", d["resources"], "\n", d["resource_classes"].to_string(index=False), sep="")
    print("\n--- CHECKS & CHARTS ---\n", res["checks"], "\n", res["charts"], sep="")


def main():
    print_report(run_analysis())
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
