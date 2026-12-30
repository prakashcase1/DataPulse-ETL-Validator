"""DataPulse: Automated ETL, Schema Validation, Anomaly Logging & SQL Export Pipeline."""
import json
import sqlite3
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
REPORT_DIR = ROOT / "reports"
REPORT_DIR.mkdir(parents=True, exist_ok=True)

REQUIRED_COLUMNS = [
    "transaction_id", "customer_id", "order_date", "category",
    "region", "quantity", "unit_price", "discount_pct",
]


def validate_schema(df: pd.DataFrame) -> dict:
    missing_cols = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing_cols:
        raise ValueError(f"Schema validation failed; missing columns: {missing_cols}")
    return {
        "input_rows": int(len(df)),
        "duplicate_transaction_ids": int(df.duplicated(subset=["transaction_id"]).sum()),
        "null_counts": {k: int(v) for k, v in df.isna().sum().items() if v > 0},
    }


def clean_and_transform(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    work = df.copy()
    work["category"] = work["category"].astype(str).str.strip().str.title()
    work["region"] = work["region"].fillna("Unknown").astype(str).str.strip()
    work["order_date_parsed"] = pd.to_datetime(work["order_date"], errors="coerce")

    reasons = []
    for idx, row in work.iterrows():
        errs = []
        if pd.isna(row["order_date_parsed"]):
            errs.append("invalid_order_date")
        if pd.isna(row["unit_price"]) or row["unit_price"] <= 0:
            errs.append("invalid_unit_price")
        if pd.isna(row["quantity"]) or row["quantity"] <= 0:
            errs.append("invalid_quantity")
        if pd.isna(row["discount_pct"]) or not (0 <= row["discount_pct"] <= 100):
            errs.append("invalid_discount_pct")
        reasons.append(";".join(errs))

    work["anomaly_reason"] = reasons
    work["is_duplicate"] = work.duplicated(subset=["transaction_id"], keep="first")

    quarantined = work[(work["anomaly_reason"] != "") | (work["is_duplicate"])].copy()
    clean = work[(work["anomaly_reason"] == "") & (~work["is_duplicate"])].copy()

    clean["order_date"] = clean["order_date_parsed"].dt.strftime("%Y-%m-%d")
    clean["gross_amount"] = (clean["quantity"] * clean["unit_price"]).round(2)
    clean["net_amount"] = (clean["gross_amount"] * (1 - clean["discount_pct"] / 100.0)).round(2)
    clean = clean.drop(columns=["order_date_parsed", "anomaly_reason", "is_duplicate"])
    return clean, quarantined


def load_to_sqlite(clean: pd.DataFrame, db_path: Path) -> dict:
    with sqlite3.connect(db_path) as conn:
        clean.to_sql("fact_transactions", conn, if_exists="replace", index=False)
        kpi_sql = """
            SELECT
                region,
                COUNT(*) AS order_count,
                ROUND(SUM(net_amount), 2) AS total_revenue,
                ROUND(AVG(net_amount), 2) AS avg_order_value
            FROM fact_transactions
            GROUP BY region
            ORDER BY total_revenue DESC;
        """
        kpi_df = pd.read_sql_query(kpi_sql, conn)
    kpi_df.to_csv(REPORT_DIR / "region_kpi_summary.csv", index=False)
    return kpi_df.to_dict(orient="records")


def run_pipeline(input_csv: Path | None = None) -> dict:
    input_csv = input_csv or (DATA_DIR / "raw_transactions.csv")
    df = pd.read_csv(input_csv)
    schema_report = validate_schema(df)
    clean, quarantined = clean_and_transform(df)

    clean.to_csv(DATA_DIR / "clean_transactions.csv", index=False)
    quarantined.to_csv(DATA_DIR / "quarantined_anomalies.csv", index=False)
    regional_kpis = load_to_sqlite(clean, DATA_DIR / "datapulse_warehouse.db")

    summary = {
        **schema_report,
        "clean_rows": int(len(clean)),
        "quarantined_rows": int(len(quarantined)),
        "data_quality_rate_pct": round(100.0 * len(clean) / max(len(df), 1), 2),
        "regional_kpis": regional_kpis,
    }
    (REPORT_DIR / "quality_report.json").write_text(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    result = run_pipeline()
    print(json.dumps(result, indent=2))
