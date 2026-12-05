"""Build sql/pipelinepulse.sql (schema + data) from sql/schema.sql and the CSVs in data/.

Run after every export (IDs are renumbered each time, so the INSERTs must be
regenerated together):

    python3 make_sql.py

sql/schema.sql is the shared database design and is kept in git.
sql/pipelinepulse.sql holds your own repo names, so it is gitignored.
"""
import csv
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCHEMA_FILE = HERE / "sql" / "schema.sql"
SQL_FILE = HERE / "sql" / "pipelinepulse.sql"
DATA_DIR = HERE / "data"
BATCH = 200

# Parents before children so foreign keys resolve in order.
TABLES = [
    ("PIPELINE", "pipeline.csv"),
    ("PIPELINE_STEP", "pipeline_step.csv"),
    ("PIPELINE_RUN", "pipeline_run.csv"),
    ("DATA_SOURCE", "data_source.csv"),
    ("DATASET", "dataset.csv"),
    ("USES_DATA", "uses_data.csv"),
    ("DATASET_DEPENDENCY", "dataset_dependency.csv"),
    ("QUALITY_CHECK", "quality_check.csv"),
    ("CHECK_RESULT", "check_result.csv"),
    ("INCIDENT", "incident.csv"),
]

NUMERIC = {
    "PipelineID", "StepID", "StepOrder", "RunNo", "RowsProcessed", "SourceID",
    "DatasetID", "UpstreamDatasetID", "DownstreamDatasetID", "CheckID",
    "ResultID", "FailedRows", "ObservedValue", "IncidentID",
}
# Columns declared NULL in the schema: an empty CSV field becomes NULL.
NULLABLE = {"Description", "EndTime", "RowsProcessed", "FailedRows", "ObservedValue", "ResolvedAt"}


def literal(col, value):
    if value == "":
        if col in NULLABLE:
            return "NULL"
        raise ValueError(f"empty value for NOT NULL column {col}")
    if col in NUMERIC:
        float(value)  # fail loudly on anything that isn't a number
        return value
    # Default sql_mode treats backslash as an escape character, so double it too.
    return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"


def table_sql(table, filename):
    with open(DATA_DIR / filename, newline="", encoding="utf-8") as f:
        rows = list(csv.reader(f))
    header, body = rows[0], rows[1:]
    out = [f"-- {table}: {len(body)} rows"]
    cols = ", ".join(header)
    for i in range(0, len(body), BATCH):
        values = ",\n".join(
            "(" + ", ".join(literal(c, v) for c, v in zip(header, row)) + ")"
            for row in body[i:i + BATCH]
        )
        out.append(f"INSERT INTO {table} ({cols}) VALUES\n{values};")
    return "\n".join(out), len(body)


def main():
    if not (DATA_DIR / "pipeline.csv").exists():
        raise SystemExit("No CSVs in data/. Run: python3 pipelinepulse.py pull")
    schema = SCHEMA_FILE.read_text(encoding="utf-8").rstrip() + "\n\n"

    parts, counts = [], []
    for table, filename in TABLES:
        sql, n = table_sql(table, filename)
        parts.append(sql)
        counts.append((table, n))

    count_query = "\nUNION ALL ".join(
        f"SELECT '{t}' AS relation, COUNT(*) AS row_count FROM {t}" for t, _ in counts
    )
    data = (
        "-- Data\n"
        "-- Real GitHub Actions metadata\n\n"
        "START TRANSACTION;\n\n"
        + "\n\n".join(parts)
        + "\n\nCOMMIT;\n\n"
        f"{count_query};\n\n"
        "-- Business rules from proposal 1.4 that keys cannot enforce (both should be 0).\n"
        "SELECT 'pipelines without steps' AS rule_check, COUNT(*) AS violations\n"
        "FROM PIPELINE p\n"
        "WHERE NOT EXISTS (SELECT 1 FROM PIPELINE_STEP s WHERE s.PipelineID = p.PipelineID)\n"
        "UNION ALL\n"
        "SELECT 'pipelines without datasets', COUNT(*)\n"
        "FROM PIPELINE p\n"
        "WHERE NOT EXISTS (SELECT 1 FROM USES_DATA u WHERE u.PipelineID = p.PipelineID);\n"
    )
    SQL_FILE.write_text(schema + data, encoding="utf-8")
    for t, n in counts:
        print(f"{t:<20}{n}")
    print(f"wrote {SQL_FILE}")


if __name__ == "__main__":
    main()
