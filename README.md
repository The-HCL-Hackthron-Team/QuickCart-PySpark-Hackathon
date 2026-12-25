# QuickCart PySpark Pipeline

## Member 1: data, ingestion and cleaning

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

## Member 3: storage, reconciliation and pipeline

Covers Missions 6, 8 and 9, extension A2, and issues T02 and T08.

### Run

```bash
python src/m1_generate.py
python src/run_pipeline.py batch_1
python src/run_pipeline.py batch_2
python src/run_pipeline.py batch_2
python src/m3_publish.py batch_2 --force --evidence
```

Start from an empty `data/` folder. Set `QK_BASE` to use a different data folder.
Member 2's performance comparison runs with `python src/m2_performance.py`.

### Workflow

```mermaid
flowchart LR
  A[Raw CSV] --> B[Clean and validate]
  B --> C[Rejected records and quality report]
  B --> D[Join and business metrics]
  D --> E[Business reports]
  D --> F[Incremental publish]
  F --> G[Parquet partitioned by order_month]
  F --> H[state.json]
  G --> I[Verify and reconcile]
```

### Design

- `fact_sales` is partitioned by `order_month`: queries filter by time and it has few values.
- `state.json` stores the watermark and the finished batches, so a rerun is skipped.
- Rows are merged on `order_id` and `product_id`, the latest batch wins, and only the affected months are overwritten.

### Results

| Measure | batch_1 | batch_2 |
|---|---|---|
| Source rows | 113132 | 5624 |
| Accepted | 109993 | 4910 |
| Rejected | 3139 | 714 |
| Joined | 109993 | 4910 |
| Join multiplication | 0 | 0 |
| Output | 109993 | 4910 |

The table holds 114903 rows after both batches, and stays at 114903 after a rerun.

| Issue | Before | After |
|---|---|---|
| T02 small files | `repartition(50)`: 650 files | `repartition("order_month")`: 13 files |
| T08 rerun duplicates | Appending twice: 2000 rows for 1000 | Merge and partition overwrite: stays 114903 |

### Assumptions and limitations

- Batch names follow `batch_<number>`.
- Records more than 7 days older than the watermark are skipped and need a backfill.
- The partition overwrite is not fully transactional. Delta Lake or Iceberg would fix this.
- Spark runs in local mode. To scale, use a cluster with object storage and tune shuffle partitions.
