# DataPulse — Automated ETL & Data Quality Validation Pipeline

Production-style Python, Pandas, and SQLite ETL pipeline that validates raw transaction schemas, quarantines malformed/duplicate records with explicit anomaly reasons, normalizes categories, loads clean records into a SQL warehouse table, and generates automated KPI & quality audit reports.

## Architecture
1. **Schema Validation (`validate_schema`)**: Verifies required columns, logs duplicate IDs, and reports null distributions.
2. **Cleaning & Quarantine (`clean_and_transform`)**: Standardizes categories/regions, flags invalid dates, negative/zero amounts, and out-of-range discounts without silently dropping rows.
3. **SQL Warehouse Load (`load_to_sqlite`)**: Loads clean records into SQLite (`fact_transactions`) and exports SQL-aggregated regional KPIs.
4. **Audit Reports**: Generates `reports/quality_report.json` and `reports/region_kpi_summary.csv`.

## Quickstart
```bash
python src/generate_sample_data.py
python src/pipeline.py
pytest tests/
```

## Tech Stack
- **Python 3.10+**, **Pandas**, **NumPy**, **SQLite / SQL**, **pytest**
