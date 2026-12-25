# QuickCart PySpark - Member 1

Member 1 owns deterministic data generation, raw ingestion, data cleansing,
rejection reports, and the A6 cross-record quality rules.

## Runtime

Use Python 3.11 and Java 17 on Linux, WSL, or Google Colab. Native Windows
Spark execution may fail when writing Parquet because Hadoop's `winutils.exe`
is not available.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python src/m1_generate.py
python src/m1_ingest_clean.py batch_1
python src/m1_ingest_clean.py batch_2
```

The generator is seeded and should report 113127 order lines for `batch_1`
and 5619 for `batch_2`. Each raw orders CSV also has five intentionally
malformed lines.

## Outputs

- `data/raw/<batch>/`: generated source CSVs.
- `data/clean/<batch>/<dataset>/`: accepted Parquet records with date and
  numeric fields typed.
- `data/rejected/<batch>/<dataset>/`: rejected records and their
  `rejection_reason`; a record can carry multiple reasons.
- `data/reports/<batch>/counts/`: source, accepted, rejected, and unexplained
  row counts.
- `data/reports/<batch>/quality/`: rejection counts by dataset and issue.
- `data/reports/<batch>/quality_issues/`: A6 rules R01-R04.

Source columns are initially read as strings with an explicit schema. This
preserves invalid values for rule-based quarantine instead of silently turning
them into nulls during CSV type inference. Valid ISO and `dd/MM/yyyy` dates are
standardized to Spark dates. Duplicate order lines are identified by
`(order_id, product_id)`; a deterministic copy is retained and the others are
rejected as exact or conflicting duplicates.
