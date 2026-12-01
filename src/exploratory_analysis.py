from __future__ import annotations

import os
import shutil
import sys
import tempfile
import time
from decimal import Decimal
from pathlib import Path
from typing import Any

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
REQUIRED_ENV_VARS = (
    "PGHOST",
    "PGPORT",
    "PGDATABASE",
    "PGUSER",
    "PGPASSWORD",
)
EXPECTED_CASES = 251734
EXPECTED_EVENTS = 1595923
EXPECTED_DOCUMENTS = 76349
EXPECTED_ACTIVITIES = 42

plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "axes.edgecolor": "#374151",
        "axes.linewidth": 0.9,
        "text.color": "#111827",
        "axes.labelcolor": "#111827",
        "xtick.color": "#111827",
        "ytick.color": "#111827",
    }
)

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


def load_db_config() -> dict[str, str]:
    """Read and validate standard PostgreSQL environment variables."""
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
    return config


def fetch_dataframe(
    cursor: psycopg.Cursor,
    query: str,
    params: tuple[Any, ...] | None = None,
) -> pd.DataFrame:
    """Execute a SQL query and return results as a pandas DataFrame."""
    cursor.execute(query, params)
    rows = cursor.fetchall()
    columns = [desc.name for desc in cursor.description]
    return pd.DataFrame(rows, columns=columns)


def verify_read_only_connection(cursor: psycopg.Cursor) -> dict[str, str]:
    """Confirm database is procurethread, REPEATABLE READ, READ ONLY, and UTC."""
    cursor.execute(
        """
        SELECT
            current_database(),
            current_setting('transaction_isolation'),
            current_setting('transaction_read_only'),
            current_setting('TIMEZONE')
        """
    )
    db_name, isolation_level, is_read_only, tz_name = cursor.fetchone()
    if db_name != "procurethread":
        raise RuntimeError(f"Connected database must be 'procurethread', got '{db_name}'.")
    if isolation_level != "repeatable read":
        raise RuntimeError(
            f"Expected REPEATABLE READ isolation level, got '{isolation_level}'."
        )
    if is_read_only != "on":
        raise RuntimeError(f"Expected read-only transaction, got '{is_read_only}'.")
    if tz_name != "UTC":
        raise RuntimeError(f"Expected UTC session timezone, got '{tz_name}'.")
    return {
        "database": db_name,
        "transaction_isolation": isolation_level,
        "transaction_read_only": is_read_only,
        "timezone": tz_name,
    }


def fetch_population_metrics(cursor: psycopg.Cursor) -> dict[str, Any]:
    """Retrieve case-level population counts and dimensional breakdowns."""
    summary_df = fetch_dataframe(
        cursor,
        """
        SELECT
            COUNT(*) AS total_cases,
            COUNT(DISTINCT document_id) AS distinct_documents,
            COUNT(DISTINCT supplier_id) AS distinct_suppliers,
            COUNT(DISTINCT company_id) AS distinct_companies
        FROM core.purchase_cases
        """,
    )

    group_queries = {
        "supplier": """
            SELECT
                COALESCE(supplier_id, '<MISSING>') AS supplier_id,
                COALESCE(supplier_name, '<MISSING>') AS supplier_name,
                COUNT(*) AS case_count
            FROM core.purchase_cases
            GROUP BY 1, 2
            ORDER BY case_count DESC, supplier_id, supplier_name
        """,
        "company": """
            SELECT
                COALESCE(company_id, '<MISSING>') AS company_id,
                COUNT(*) AS case_count
            FROM core.purchase_cases
            GROUP BY 1
            ORDER BY case_count DESC, company_id
        """,
        "spend_classification": """
            SELECT
                COALESCE(spend_classification, '<MISSING>') AS spend_classification,
                COUNT(*) AS case_count
            FROM core.purchase_cases
            GROUP BY 1
            ORDER BY case_count DESC, spend_classification
        """,
        "spend_area": """
            SELECT
                COALESCE(spend_area, '<MISSING>') AS spend_area,
                COUNT(*) AS case_count
            FROM core.purchase_cases
            GROUP BY 1
            ORDER BY case_count DESC, spend_area
        """,
        "sub_spend_area": """
            SELECT
                COALESCE(sub_spend_area, '<MISSING>') AS sub_spend_area,
                COUNT(*) AS case_count
            FROM core.purchase_cases
            GROUP BY 1
            ORDER BY case_count DESC, sub_spend_area
        """,
    }
    breakdowns = {
        name: fetch_dataframe(cursor, sql) for name, sql in group_queries.items()
    }
    return {"summary": summary_df.iloc[0].to_dict(), "breakdowns": breakdowns}


def fetch_activity_metrics(cursor: psycopg.Cursor) -> dict[str, Any]:
    """Retrieve full activity, category-activity, and pre-2017 activity counts."""
    activity_df = fetch_dataframe(
        cursor,
        """
        SELECT
            activity_name,
            activity_group,
            activity_class,
            COUNT(*) AS event_count,
            COUNT(DISTINCT case_key) AS affected_case_count
        FROM core.purchase_events
        GROUP BY 1, 2, 3
        ORDER BY event_count DESC, activity_name NULLS LAST
        """,
    )

    missing_activity_df = fetch_dataframe(
        cursor,
        """
        SELECT
            COUNT(*) AS missing_activity_events,
            COUNT(DISTINCT case_key) AS missing_activity_cases
        FROM core.purchase_events
        WHERE activity_name IS NULL
        """,
    )

    category_activity_df = fetch_dataframe(
        cursor,
        """
        SELECT
            c.category_code,
            e.activity_name,
            e.activity_group,
            e.activity_class,
            COUNT(*) AS event_count,
            COUNT(DISTINCT e.case_key) AS affected_case_count
        FROM core.purchase_events AS e
        JOIN core.purchase_cases AS c
            ON e.case_key = c.case_key
        GROUP BY 1, 2, 3, 4
        ORDER BY c.category_code, event_count DESC, activity_name NULLS LAST
        """,
    )

    pre_2017_activities_df = fetch_dataframe(
        cursor,
        """
        SELECT
            COALESCE(activity_name, '<MISSING>') AS activity_name,
            COUNT(*) AS event_count,
            COUNT(DISTINCT case_key) AS affected_case_count
        FROM core.purchase_events
        WHERE event_timestamp < TIMESTAMPTZ '2017-01-01 00:00:00+00'
        GROUP BY 1
        ORDER BY event_count DESC, activity_name
        """,
    )

    return {
        "activities": activity_df,
        "missing_summary": missing_activity_df.iloc[0].to_dict(),
        "category_activities": category_activity_df,
        "pre_2017_activities": pre_2017_activities_df,
    }


def fetch_event_quality_and_resource_metrics(cursor: psycopg.Cursor) -> dict[str, Any]:
    """Retrieve timestamp, financial value, and user/resource aggregations."""
    ts_status_df = fetch_dataframe(
        cursor,
        """
        SELECT timestamp_status, COUNT(*) AS event_count
        FROM core.purchase_events
        GROUP BY timestamp_status
        ORDER BY event_count DESC, timestamp_status
        """,
    )

    ts_year_df = fetch_dataframe(
        cursor,
        """
        SELECT
            EXTRACT(YEAR FROM event_timestamp AT TIME ZONE 'UTC')::INTEGER AS utc_year,
            COUNT(*) AS event_count
        FROM core.purchase_events
        WHERE event_timestamp IS NOT NULL
        GROUP BY 1
        ORDER BY 1
        """,
    )

    ts_bounds_df = fetch_dataframe(
        cursor,
        """
        SELECT
            MIN(event_timestamp) AS earliest_timestamp,
            MAX(event_timestamp) AS latest_timestamp,
            COUNT(*) FILTER (WHERE event_timestamp < TIMESTAMPTZ '2017-01-01 00:00:00+00') AS events_before_2017,
            COUNT(DISTINCT case_key) FILTER (WHERE event_timestamp < TIMESTAMPTZ '2017-01-01 00:00:00+00') AS cases_before_2017,
            COUNT(*) FILTER (WHERE event_timestamp < TIMESTAMPTZ '2018-01-01 00:00:00+00') AS events_before_2018,
            COUNT(DISTINCT case_key) FILTER (WHERE event_timestamp < TIMESTAMPTZ '2018-01-01 00:00:00+00') AS cases_before_2018
        FROM core.purchase_events
        """,
    )

    value_status_df = fetch_dataframe(
        cursor,
        """
        SELECT
            value_status,
            COUNT(*) AS event_count,
            COUNT(*) FILTER (WHERE recorded_value > 0) AS positive_count,
            COUNT(*) FILTER (WHERE recorded_value < 0) AS negative_count,
            COUNT(*) FILTER (WHERE recorded_value = 0) AS zero_count,
            COUNT(*) FILTER (WHERE recorded_value IS NULL) AS missing_or_invalid_count
        FROM core.purchase_events
        GROUP BY value_status
        ORDER BY event_count DESC, value_status
        """,
    )

    resource_df = fetch_dataframe(
        cursor,
        """
        SELECT
            COUNT(*) AS total_events,
            COUNT(*) FILTER (WHERE user_id IS NOT NULL) AS non_null_user_count,
            COUNT(*) FILTER (WHERE user_id IS NULL) AS null_user_count,
            COUNT(DISTINCT user_id) AS distinct_user_count,
            COUNT(*) FILTER (WHERE resource_id IS NOT NULL) AS non_null_resource_count,
            COUNT(*) FILTER (WHERE resource_id IS NULL) AS null_resource_count,
            COUNT(DISTINCT resource_id) AS distinct_resource_count,
            COUNT(*) FILTER (WHERE user_id IS DISTINCT FROM resource_id) AS user_resource_disagreement_count
        FROM core.purchase_events
        """,
    )

    resource_class_df = fetch_dataframe(
        cursor,
        """
        SELECT resource_class, COUNT(*) AS event_count
        FROM core.purchase_events
        GROUP BY resource_class
        ORDER BY event_count DESC, resource_class
        """,
    )

    return {
        "ts_status": ts_status_df,
        "ts_years": ts_year_df,
        "ts_bounds": ts_bounds_df.iloc[0].to_dict(),
        "value_status": value_status_df,
        "resource_summary": resource_df.iloc[0].to_dict(),
        "resource_classes": resource_class_df,
    }


def fetch_case_level_distributions(cursor: psycopg.Cursor) -> pd.DataFrame:
    """Compute case-level complexity, timestamp order/span, and value stats in SQL."""
    case_df = fetch_dataframe(
        cursor,
        """
        WITH ordered_events AS (
            SELECT
                e.case_key,
                e.event_key,
                e.source_position,
                e.activity_name,
                e.event_timestamp,
                e.value_status,
                e.recorded_value,
                LAG(e.event_timestamp) OVER (
                    PARTITION BY e.case_key
                    ORDER BY e.source_position
                ) AS prev_timestamp
            FROM core.purchase_events AS e
        ),
        per_case_events AS (
            SELECT
                oe.case_key,
                COUNT(*) AS event_count,
                COUNT(oe.event_timestamp) AS valid_ts_count,
                COUNT(DISTINCT oe.event_timestamp) AS distinct_valid_ts_count,
                BOOL_OR(
                    oe.event_timestamp IS NOT NULL
                    AND oe.prev_timestamp IS NOT NULL
                    AND oe.event_timestamp < oe.prev_timestamp
                ) AS has_decreasing_ts,
                BOOL_OR(
                    oe.event_timestamp < TIMESTAMPTZ '2017-01-01 00:00:00+00'
                ) AS has_pre_2017_ts,
                EXTRACT(EPOCH FROM (MAX(oe.event_timestamp) - MIN(oe.event_timestamp))) / 86400.0 AS observed_span_days,
                COUNT(DISTINCT oe.recorded_value) AS distinct_recorded_values,
                COUNT(*) FILTER (WHERE oe.activity_name = 'Create Purchase Order Item') AS order_create_count,
                COUNT(*) FILTER (
                    WHERE oe.activity_name = 'Create Purchase Order Item'
                      AND oe.value_status = 'parsed'
                      AND oe.recorded_value IS NOT NULL
                ) AS order_create_valid_val_count,
                MAX(oe.recorded_value) FILTER (
                    WHERE oe.activity_name = 'Create Purchase Order Item'
                      AND oe.value_status = 'parsed'
                      AND oe.recorded_value IS NOT NULL
                ) AS order_create_value,
                COUNT(*) FILTER (WHERE oe.activity_name = 'Record Invoice Receipt') AS invoice_receipt_count,
                COUNT(*) FILTER (
                    WHERE oe.activity_name = 'Record Invoice Receipt'
                      AND oe.value_status = 'parsed'
                      AND oe.recorded_value IS NOT NULL
                ) AS invoice_receipt_valid_val_count
            FROM ordered_events AS oe
            GROUP BY oe.case_key
        )
        SELECT
            c.case_key,
            c.category_code,
            COALESCE(pce.event_count, 0)::BIGINT AS event_count,
            COALESCE(pce.valid_ts_count, 0)::BIGINT AS valid_ts_count,
            COALESCE(pce.distinct_valid_ts_count, 0)::BIGINT AS distinct_valid_ts_count,
            COALESCE(pce.has_decreasing_ts, FALSE) AS has_decreasing_ts,
            COALESCE(pce.has_pre_2017_ts, FALSE) AS has_pre_2017_ts,
            CASE
                WHEN COALESCE(pce.event_count, 0) >= 2
                     AND COALESCE(pce.valid_ts_count, 0) = COALESCE(pce.event_count, 0)
                THEN pce.observed_span_days::DOUBLE PRECISION
                ELSE NULL
            END AS observed_span_days,
            COALESCE(pce.distinct_recorded_values, 0)::BIGINT AS distinct_recorded_values,
            COALESCE(pce.order_create_count, 0)::BIGINT AS order_create_count,
            COALESCE(pce.order_create_valid_val_count, 0)::BIGINT AS order_create_valid_val_count,
            pce.order_create_value AS order_create_value,
            COALESCE(pce.invoice_receipt_count, 0)::BIGINT AS invoice_receipt_count,
            COALESCE(pce.invoice_receipt_valid_val_count, 0)::BIGINT AS invoice_receipt_valid_val_count
        FROM core.purchase_cases AS c
        LEFT JOIN per_case_events AS pce
            ON c.case_key = pce.case_key
        """,
    )
    return case_df


def summarize_numeric_series(series: pd.Series) -> dict[str, float]:
    """Return min, mean, median, p75, p90, p95, and max using linear quantile."""
    return {
        "count": int(series.shape[0]),
        "min": float(series.min()),
        "mean": float(series.mean()),
        "median": float(series.quantile(0.50, interpolation="linear")),
        "p75": float(series.quantile(0.75, interpolation="linear")),
        "p90": float(series.quantile(0.90, interpolation="linear")),
        "p95": float(series.quantile(0.95, interpolation="linear")),
        "max": float(series.max()),
    }


def summarize_by_category(
    df: pd.DataFrame,
    value_col: str,
    column_order: list[str],
) -> pd.DataFrame:
    """Summarize overall and category-level distributions for a numeric column."""
    records: list[dict[str, Any]] = []
    if df.empty:
        return pd.DataFrame(columns=column_order)

    overall = summarize_numeric_series(df[value_col])
    overall["scope"] = "overall"
    records.append(overall)

    for category_code in (
        df.groupby("category_code")["case_key"]
        .count()
        .sort_values(ascending=False)
        .index
    ):
        subset = df.loc[df["category_code"] == category_code, value_col]
        stats = summarize_numeric_series(subset)
        stats["scope"] = category_code
        records.append(stats)

    return pd.DataFrame(records)[column_order]


def decimal_quantile(sorted_values: list[Decimal], q: Decimal) -> Decimal:
    """Compute continuous linear-interpolated quantile using exact Decimal arithmetic."""
    count = len(sorted_values)
    if count == 0:
        raise ValueError("Cannot compute quantile of empty Decimal sequence.")
    if count == 1:
        return sorted_values[0]
    pos = q * Decimal(count - 1)
    lower_idx = int(pos)
    upper_idx = min(lower_idx + 1, count - 1)
    fraction = pos - Decimal(lower_idx)
    lower_val = sorted_values[lower_idx]
    upper_val = sorted_values[upper_idx]
    return lower_val + (upper_val - lower_val) * fraction


def summarize_decimal_order_values(series: pd.Series) -> dict[str, Any]:
    """Compute exact min, median, p90, and max over Decimal monetary values."""
    values = [val if isinstance(val, Decimal) else Decimal(str(val)) for val in series if pd.notna(val)]
    if not values:
        raise ValueError("No valid Decimal values found for order-creation summary.")
    values.sort()
    return {
        "count": len(values),
        "all_decimal": all(isinstance(val, Decimal) for val in series if pd.notna(val)),
        "min": values[0],
        "median": decimal_quantile(values, Decimal("0.50")),
        "p90": decimal_quantile(values, Decimal("0.90")),
        "max": values[-1],
    }


def build_category_summary(case_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate case counts, percentages, event counts, and mean events by category."""
    total_cases = len(case_df)
    summary = (
        case_df.groupby("category_code", as_index=False)
        .agg(
            case_count=("case_key", "count"),
            event_count=("event_count", "sum"),
        )
        .sort_values(["case_count", "category_code"], ascending=[False, True])
        .reset_index(drop=True)
    )
    summary["pct_of_cases"] = (summary["case_count"] / total_cases) * 100.0
    summary["avg_events_per_case"] = summary["event_count"] / summary["case_count"]
    return summary


def build_complexity_table(case_df: pd.DataFrame) -> pd.DataFrame:
    """Compute overall and category-level case event-count distribution stats."""
    return summarize_by_category(
        case_df,
        "event_count",
        ["scope", "count", "min", "mean", "median", "p75", "p90", "p95", "max"],
    )


def build_span_comparison(case_df: pd.DataFrame) -> dict[str, Any]:
    """Compute observed event span stats by category for full vs post-2016 sensitivity."""
    eligible_full = case_df[case_df["observed_span_days"].notna()]
    excluded_pre_2017_cases = int(case_df["has_pre_2017_ts"].sum())
    eligible_excluded_cases = int(eligible_full["has_pre_2017_ts"].sum())
    eligible_sensitivity = eligible_full[~eligible_full["has_pre_2017_ts"]]
    cols = ["scope", "count", "min", "median", "mean", "p90", "p95", "max"]

    return {
        "full_eligible_cases": int(len(eligible_full)),
        "sensitivity_eligible_cases": int(len(eligible_sensitivity)),
        "excluded_pre_2017_cases_total": excluded_pre_2017_cases,
        "excluded_pre_2017_eligible_cases": eligible_excluded_cases,
        "full_stats": summarize_by_category(eligible_full, "observed_span_days", cols),
        "sensitivity_stats": summarize_by_category(
            eligible_sensitivity, "observed_span_days", cols
        ),
    }


def save_category_distribution_chart(
    category_df: pd.DataFrame,
    output_path: Path,
) -> None:
    """Save horizontal bar chart of purchasing category counts and share."""
    plot_df = category_df.sort_values("case_count", ascending=False).reset_index(drop=True)
    total_cases = int(plot_df["case_count"].sum())
    labels = [CATEGORY_LABELS.get(code, code) for code in plot_df["category_code"]]
    colors = [CATEGORY_COLORS.get(code, "#4b5563") for code in plot_df["category_code"]]

    fig, ax = plt.subplots(figsize=(11.2, 5.4), facecolor="white")
    ax.set_facecolor("white")
    bars = ax.barh(labels, plot_df["case_count"], color=colors, height=0.56)
    ax.invert_yaxis()

    max_count = float(plot_df["case_count"].max())
    ax.set_xlim(0, max_count * 1.28)
    ax.xaxis.set_major_formatter(mticker.StrMethodFormatter("{x:,.0f}"))
    ax.set_xlabel("Number of Cases", fontsize=11, labelpad=8)
    ax.set_title(
        f"Case Distribution by Purchasing Category (N = {total_cases:,} Cases)",
        fontsize=13,
        fontweight="bold",
        pad=22,
    )
    ax.text(
        0.5,
        1.02,
        "Note: GR = goods receipt",
        transform=ax.transAxes,
        ha="center",
        va="bottom",
        fontsize=9.5,
        color="#4b5563",
    )
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.grid(False)

    for bar, count, pct in zip(bars, plot_df["case_count"], plot_df["pct_of_cases"]):
        ax.text(
            bar.get_width() + max_count * 0.015,
            bar.get_y() + bar.get_height() / 2.0,
            f"{int(count):,} ({pct:.2f}%)",
            va="center",
            ha="left",
            fontsize=10,
            color="#111827",
        )

    fig.tight_layout()
    fig.savefig(output_path, dpi=200, facecolor="white")
    plt.close(fig)


def save_case_event_ecdf_chart(
    case_df: pd.DataFrame,
    category_df: pd.DataFrame,
    output_path: Path,
) -> None:
    """Save ECDF chart of event counts per case across all purchasing categories."""
    fig, ax = plt.subplots(figsize=(10.5, 5.9), facecolor="white")
    ax.set_facecolor("white")

    shared_max_x = int(case_df["event_count"].max())
    has_zero_events = bool((case_df["event_count"] == 0).any())

    for category_code in category_df["category_code"]:
        subset = case_df.loc[case_df["category_code"] == category_code, "event_count"]
        freq = subset.value_counts().sort_index()
        x_vals = freq.index.to_numpy(dtype=float)
        y_vals = freq.cumsum().to_numpy(dtype=float) / len(subset)
        if x_vals[-1] < shared_max_x:
            x_vals = np.append(x_vals, float(shared_max_x))
            y_vals = np.append(y_vals, 1.0)
        label = f"{CATEGORY_LABELS.get(category_code, category_code)} (n={len(subset):,})"
        ax.step(
            x_vals,
            y_vals,
            where="post",
            linewidth=2.0,
            color=CATEGORY_COLORS.get(category_code, "#4b5563"),
            label=label,
        )

    if has_zero_events:
        ax.set_xscale("symlog", linthresh=1)
        ax.set_xlim(0, shared_max_x * 1.15)
        x_label = "Events per Case (symlog scale including zero-event cases)"
    else:
        ax.set_xscale("log")
        ax.set_xlim(1, shared_max_x * 1.15)
        x_label = "Events per Case (log10 scale, full population)"

    ax.set_ylim(0.0, 1.03)
    ax.xaxis.set_major_formatter(mticker.ScalarFormatter())
    ax.set_xlabel(x_label, fontsize=11, labelpad=8)
    ax.set_ylabel("Cumulative Proportion of Cases", fontsize=11, labelpad=8)
    ax.set_title(
        "Empirical Cumulative Distribution of Events per Case by Category",
        fontsize=13,
        fontweight="bold",
        pad=22,
    )
    ax.text(
        0.5,
        1.02,
        "Note: GR = goods receipt; all curves extended to shared maximum event count",
        transform=ax.transAxes,
        ha="center",
        va="bottom",
        fontsize=9.5,
        color="#4b5563",
    )
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.grid(False)
    ax.legend(frameon=True, facecolor="white", edgecolor="#d1d5db", loc="lower right")

    fig.tight_layout()
    fig.savefig(output_path, dpi=200, facecolor="white")
    plt.close(fig)


def save_timestamp_year_chart(
    ts_years_df: pd.DataFrame,
    output_path: Path,
) -> None:
    """Save logarithmic-scale bar chart of event counts by UTC year."""
    years = ts_years_df["utc_year"].astype(str).tolist()
    counts = ts_years_df["event_count"].tolist()

    fig, ax = plt.subplots(figsize=(10.5, 5.5), facecolor="white")
    ax.set_facecolor("white")
    bars = ax.bar(years, counts, color="#1f4e79", width=0.62)

    ax.set_yscale("log")
    ax.set_ylim(1, max(counts) * 3.5)
    ax.set_xlabel("UTC Year", fontsize=11, labelpad=8)
    ax.set_ylabel("Event Count (Logarithmic Scale, Base 10)", fontsize=11, labelpad=8)
    ax.set_title(
        "Event Distribution by UTC Year (Logarithmic Count Scale)",
        fontsize=13,
        fontweight="bold",
        pad=14,
    )
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.grid(False)

    for bar, count in zip(bars, counts):
        ax.text(
            bar.get_x() + bar.get_width() / 2.0,
            count * 1.15,
            f"{int(count):,}",
            ha="center",
            va="bottom",
            fontsize=8.5,
            color="#111827",
        )

    fig.tight_layout()
    fig.savefig(output_path, dpi=200, facecolor="white")
    plt.close(fig)


def validate_database_results(
    cursor: psycopg.Cursor,
    tx_state: dict[str, str],
    population: dict[str, Any],
    activity_metrics: dict[str, Any],
    event_metrics: dict[str, Any],
    case_df: pd.DataFrame,
    category_df: pd.DataFrame,
) -> dict[str, Any]:
    """Validate all database reconciliation checks before generating charts."""
    summary = population["summary"]
    activities_df = activity_metrics["activities"]
    missing_summary = activity_metrics["missing_summary"]
    ts_status_df = event_metrics["ts_status"]
    ts_years_df = event_metrics["ts_years"]
    value_status_df = event_metrics["value_status"]

    total_cases = int(summary["total_cases"])
    distinct_docs = int(summary["distinct_documents"])
    total_events_from_cases = int(case_df["event_count"].sum())
    total_events_from_activities = int(activities_df["event_count"].sum())
    distinct_activities = int(activities_df["activity_name"].dropna().nunique())
    missing_activity_events = int(missing_summary["missing_activity_events"])

    unparsed_ts_events = int(
        ts_status_df.loc[ts_status_df["timestamp_status"] != "parsed", "event_count"].sum()
    )
    year_plus_unparsed_events = int(ts_years_df["event_count"].sum()) + unparsed_ts_events
    category_case_sum = int(category_df["case_count"].sum())
    category_event_sum = int(category_df["event_count"].sum())
    value_status_sum = int(value_status_df["event_count"].sum())

    cursor.execute("SELECT txid_current_if_assigned() IS NULL")
    no_txid_assigned = bool(cursor.fetchone()[0])

    if total_cases != EXPECTED_CASES:
        raise RuntimeError(f"Expected {EXPECTED_CASES} cases, got {total_cases}.")
    if total_events_from_cases != EXPECTED_EVENTS:
        raise RuntimeError(f"Expected {EXPECTED_EVENTS} events, got {total_events_from_cases}.")
    if distinct_docs != EXPECTED_DOCUMENTS:
        raise RuntimeError(f"Expected {EXPECTED_DOCUMENTS} documents, got {distinct_docs}.")
    if distinct_activities != EXPECTED_ACTIVITIES:
        raise RuntimeError(f"Expected {EXPECTED_ACTIVITIES} activities, got {distinct_activities}.")
    if missing_activity_events != 0:
        raise RuntimeError(
            f"Unexpected missing activity names in events: {missing_activity_events}."
        )
    if category_case_sum != total_cases or category_event_sum != EXPECTED_EVENTS:
        raise RuntimeError("Category totals do not reconcile with total cases/events.")
    if total_events_from_activities != EXPECTED_EVENTS:
        raise RuntimeError("Activity totals do not reconcile with total events.")
    if year_plus_unparsed_events != EXPECTED_EVENTS:
        raise RuntimeError("UTC year totals plus unparsed timestamps do not reconcile.")
    if len(case_df) != EXPECTED_CASES or total_events_from_cases != EXPECTED_EVENTS:
        raise RuntimeError("Case event-count distribution does not reconcile.")
    if value_status_sum != EXPECTED_EVENTS:
        raise RuntimeError("Financial value status totals do not reconcile.")
    if not no_txid_assigned:
        raise RuntimeError("Unexpected write transaction ID assigned during read-only run.")

    return {
        "database": tx_state["database"],
        "transaction_isolation": tx_state["transaction_isolation"],
        "transaction_read_only": tx_state["transaction_read_only"],
        "timezone": tx_state["timezone"],
        "cases": total_cases,
        "events": total_events_from_cases,
        "purchase_documents": distinct_docs,
        "activity_labels": distinct_activities,
        "missing_activity_events": missing_activity_events,
        "category_case_reconciled": category_case_sum == EXPECTED_CASES,
        "category_event_reconciled": category_event_sum == EXPECTED_EVENTS,
        "activity_event_reconciled": total_events_from_activities == EXPECTED_EVENTS,
        "year_timestamp_reconciled": year_plus_unparsed_events == EXPECTED_EVENTS,
        "case_distribution_reconciled": (
            len(case_df) == EXPECTED_CASES and total_events_from_cases == EXPECTED_EVENTS
        ),
        "value_status_reconciled": value_status_sum == EXPECTED_EVENTS,
        "read_only_no_writes": no_txid_assigned,
    }


def generate_and_verify_charts(
    case_df: pd.DataFrame,
    category_df: pd.DataFrame,
    ts_years_df: pd.DataFrame,
    charts_dir: Path,
) -> list[dict[str, Any]]:
    """Render charts into a temp directory, verify full Pillow decoding, then replace targets."""
    charts_dir.mkdir(parents=True, exist_ok=True)
    filenames = (
        "category_distribution.png",
        "case_event_distribution.png",
        "event_timestamp_distribution.png",
    )
    results: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as tmp_dir_str:
        tmp_dir = Path(tmp_dir_str)
        tmp_paths = [tmp_dir / name for name in filenames]

        save_category_distribution_chart(category_df, tmp_paths[0])
        save_case_event_ecdf_chart(case_df, category_df, tmp_paths[1])
        save_timestamp_year_chart(ts_years_df, tmp_paths[2])

        decoded_info: list[tuple[Path, Path, tuple[int, int], str]] = []
        for tmp_path, name in zip(tmp_paths, filenames):
            if not tmp_path.is_file() or tmp_path.stat().st_size == 0:
                raise RuntimeError(f"Generated chart missing or empty: {tmp_path}")
            with Image.open(tmp_path) as img:
                img.load()
                size_px = img.size
                fmt = str(img.format)
            decoded_info.append((tmp_path, charts_dir / name, size_px, fmt))

        for tmp_path, dest_path, size_px, fmt in decoded_info:
            shutil.move(str(tmp_path), str(dest_path))
            results.append(
                {
                    "path": dest_path,
                    "format": fmt,
                    "size_px": size_px,
                    "bytes": dest_path.stat().st_size,
                }
            )

    return results


def print_results(
    runtime_seconds: float,
    population: dict[str, Any],
    category_df: pd.DataFrame,
    activity_metrics: dict[str, Any],
    complexity_df: pd.DataFrame,
    case_df: pd.DataFrame,
    event_metrics: dict[str, Any],
    span_comparison: dict[str, Any],
    integrity: dict[str, Any],
    chart_results: list[dict[str, Any]],
) -> None:
    """Print complete structured EDA output to stdout."""
    summary = population["summary"]
    breakdowns = population["breakdowns"]
    activities_df = activity_metrics["activities"].copy()
    activities_df["activity_name_display"] = activities_df["activity_name"].fillna("<MISSING>")
    missing_summary = activity_metrics["missing_summary"]
    cat_act_df = activity_metrics["category_activities"].copy()
    cat_act_df["activity_name"] = cat_act_df["activity_name"].fillna("<MISSING>")
    pre_2017_act_df = activity_metrics["pre_2017_activities"]

    pd.set_option("display.max_rows", 200)
    pd.set_option("display.max_columns", 20)
    pd.set_option("display.width", 180)

    print(f"=== EXECUTION ===\nruntime_seconds={runtime_seconds:.2f}")
    print("\n=== POPULATION SUMMARY ===")
    for k, v in summary.items():
        print(f"{k}={v}")
    print(f"distinct_activities={int(activities_df['activity_name'].dropna().nunique())}")
    print(
        f"missing_activity_events={int(missing_summary['missing_activity_events'])} "
        f"missing_activity_cases={int(missing_summary['missing_activity_cases'])}"
    )

    print("\n=== CATEGORY DISTRIBUTION ===")
    print(category_df.to_string(index=False))

    print("\n=== TOP 10 SUPPLIERS / COMPANIES / SPEND GROUPS ===")
    for name in ("supplier", "company", "spend_classification", "spend_area", "sub_spend_area"):
        df = breakdowns[name]
        print(f"-- {name} (total_groups={len(df)}, total_cases={int(df['case_count'].sum())}) --")
        print(df.head(10).to_string(index=False))

    print("\n=== ACTIVITY FREQUENCY SUMMARY (ALL 42) ===")
    print(
        activities_df[
            [
                "activity_name_display",
                "activity_group",
                "activity_class",
                "event_count",
                "affected_case_count",
            ]
        ]
        .rename(columns={"activity_name_display": "activity_name"})
        .to_string(index=False)
    )

    print("\n=== ACTIVITY GROUP & CLASS DISTRIBUTIONS ===")
    group_dist = (
        activities_df.groupby(["activity_group", "activity_class"], as_index=False)
        .agg(activity_count=("activity_name", "count"), event_count=("event_count", "sum"))
        .sort_values("event_count", ascending=False)
    )
    print(group_dist.to_string(index=False))

    print("\n=== ACTIVITY FREQUENCY BY CATEGORY ===")
    print(cat_act_df.to_string(index=False))

    print("\n=== CASE COMPLEXITY (EVENTS PER CASE) ===")
    print(complexity_df.to_string(index=False))
    zero_event_cases = int((case_df["event_count"] == 0).sum())
    single_event_cases = int((case_df["event_count"] == 1).sum())
    print(f"zero_event_cases={zero_event_cases}")
    print(f"single_event_cases={single_event_cases}")

    print("\n=== ORDER-CREATION EVENT COVERAGE ===")
    oc_zero = int((case_df["order_create_count"] == 0).sum())
    oc_one = int((case_df["order_create_count"] == 1).sum())
    oc_multi = int((case_df["order_create_count"] > 1).sum())
    print(f"order_create_zero={oc_zero} order_create_one={oc_one} order_create_multi={oc_multi}")

    print("\n=== TIMESTAMP INVESTIGATION ===")
    print(event_metrics["ts_status"].to_string(index=False))
    print(event_metrics["ts_years"].to_string(index=False))
    print("ts_bounds:", event_metrics["ts_bounds"])
    tied_cases = int((case_df["valid_ts_count"] > case_df["distinct_valid_ts_count"]).sum())
    decreasing_cases = int(case_df["has_decreasing_ts"].sum())
    print(f"tied_timestamp_cases={tied_cases}")
    print(f"decreasing_source_order_timestamp_cases={decreasing_cases}")
    print("-- Top 10 activities before 2017 --")
    print(pre_2017_act_df.head(10).to_string(index=False))

    print("\n=== OBSERVED SPAN (DAYS) & SENSITIVITY ===")
    print(
        f"full_eligible_cases={span_comparison['full_eligible_cases']} "
        f"sensitivity_eligible_cases={span_comparison['sensitivity_eligible_cases']} "
        f"excluded_pre_2017_cases_total={span_comparison['excluded_pre_2017_cases_total']} "
        f"excluded_pre_2017_eligible_cases={span_comparison['excluded_pre_2017_eligible_cases']}"
    )
    print("-- Full Population Span --")
    print(span_comparison["full_stats"].to_string(index=False))
    print("-- Sensitivity Population (Excluding Pre-2017 Cases) Span --")
    print(span_comparison["sensitivity_stats"].to_string(index=False))

    print("\n=== FINANCIAL VALUE INVESTIGATION ===")
    print(event_metrics["value_status"].to_string(index=False))
    distinct_val_dist = (
        case_df["distinct_recorded_values"]
        .value_counts()
        .sort_index()
        .rename_axis("distinct_recorded_values_per_case")
        .reset_index(name="case_count")
    )
    print("-- Distinct recorded values per case --")
    print(distinct_val_dist.to_string(index=False))

    one_oc = case_df["order_create_count"] == 1
    one_ir = case_df["invoice_receipt_count"] == 1
    both_one = one_oc & one_ir
    one_oc_valid = one_oc & (case_df["order_create_valid_val_count"] == 1)
    one_ir_valid = one_ir & (case_df["invoice_receipt_valid_val_count"] == 1)
    both_valid = both_one & (case_df["order_create_valid_val_count"] == 1) & (
        case_df["invoice_receipt_valid_val_count"] == 1
    )
    print(
        f"one_order_create_cases={int(one_oc.sum())} "
        f"(with_valid_value={int(one_oc_valid.sum())})\n"
        f"one_invoice_receipt_cases={int(one_ir.sum())} "
        f"(with_valid_value={int(one_ir_valid.sum())})\n"
        f"both_one_cases={int(both_one.sum())} "
        f"(both_with_valid_value={int(both_valid.sum())}, "
        f"oc_valid_in_both={int((both_one & (case_df['order_create_valid_val_count'] == 1)).sum())}, "
        f"ir_valid_in_both={int((both_one & (case_df['invoice_receipt_valid_val_count'] == 1)).sum())})"
    )
    oc_stats = summarize_decimal_order_values(case_df.loc[one_oc_valid, "order_create_value"])
    print(
        f"order_create_value_stats: count={oc_stats['count']}, "
        f"all_decimal={oc_stats['all_decimal']}, "
        f"min={oc_stats['min']}, "
        f"median={oc_stats['median']}, "
        f"p90={oc_stats['p90']}, "
        f"max={oc_stats['max']}"
    )

    print("\n=== RESOURCE COVERAGE ===")
    print("resource_summary:", event_metrics["resource_summary"])
    print(event_metrics["resource_classes"].to_string(index=False))

    print("\n=== INTEGRITY CHECKS ===")
    for k, v in integrity.items():
        print(f"{k}={v}")

    print("\n=== CHARTS ===")
    for item in chart_results:
        rel_path = item["path"].relative_to(REPO_ROOT).as_posix()
        print(
            f"{rel_path}: format={item['format']}, size_px={item['size_px']}, bytes={item['bytes']}"
        )


def main() -> int:
    """Run read-only exploratory data analysis and generate verified PNG evidence charts."""
    start_time = time.perf_counter()
    config = load_db_config()

    with psycopg.connect(
        host=config["PGHOST"],
        port=config["PGPORT"],
        dbname=config["PGDATABASE"],
        user=config["PGUSER"],
        password=config["PGPASSWORD"],
    ) as conn:
        with conn.transaction():
            with conn.cursor() as cursor:
                cursor.execute(
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
                )
                cursor.execute("SET LOCAL TIME ZONE 'UTC'")
                tx_state = verify_read_only_connection(cursor)

                population = fetch_population_metrics(cursor)
                activity_metrics = fetch_activity_metrics(cursor)
                event_metrics = fetch_event_quality_and_resource_metrics(cursor)
                case_df = fetch_case_level_distributions(cursor)

                category_df = build_category_summary(case_df)
                complexity_df = build_complexity_table(case_df)
                span_comparison = build_span_comparison(case_df)

                integrity = validate_database_results(
                    cursor=cursor,
                    tx_state=tx_state,
                    population=population,
                    activity_metrics=activity_metrics,
                    event_metrics=event_metrics,
                    case_df=case_df,
                    category_df=category_df,
                )

    chart_results = generate_and_verify_charts(
        case_df=case_df,
        category_df=category_df,
        ts_years_df=event_metrics["ts_years"],
        charts_dir=CHARTS_DIR,
    )
    integrity["charts_verified"] = len(chart_results)

    runtime_seconds = time.perf_counter() - start_time
    print_results(
        runtime_seconds=runtime_seconds,
        population=population,
        category_df=category_df,
        activity_metrics=activity_metrics,
        complexity_df=complexity_df,
        case_df=case_df,
        event_metrics=event_metrics,
        span_comparison=span_comparison,
        integrity=integrity,
        chart_results=chart_results,
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
