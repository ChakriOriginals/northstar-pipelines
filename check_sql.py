"""Self-check for sql/pipelinepulse.sql. Run after make_sql.py:

    python3 check_sql.py

Runs the whole script in an in-memory SQLite database with foreign keys on,
so every PK, FK, UNIQUE, NOT NULL and CHECK constraint is enforced, then
checks rules that constraints cannot express. Exits non-zero on any problem.
shortcut: SQLite skips the MySQL-only lines (CREATE DATABASE, USE, the two
TIMESTAMPDIFF views) and compares names case-sensitively; the case-insensitive
UNIQUE check below covers the MySQL collation.
"""
import csv
import re
import sqlite3
import sys

# Attributes in the order of the relational schema diagram.
DIAGRAM = {
    "PIPELINE": ["PipelineID", "PipelineName", "Status", "Description"],
    "PIPELINE_STEP": ["StepID", "StepName", "StepType", "StepOrder", "Description", "PipelineID"],
    "PIPELINE_RUN": ["RunNo", "PipelineID", "StartTime", "EndTime", "RunStatus", "RowsProcessed"],
    "DATA_SOURCE": ["SourceID", "SourceName", "SourceType", "SourceLocation", "SourceStatus"],
    "DATASET": ["DatasetID", "DatasetName", "DataFormat", "StorageLocation", "SourceID"],
    "USES_DATA": ["PipelineID", "DatasetID", "DataRole"],
    "DATASET_DEPENDENCY": ["UpstreamDatasetID", "DownstreamDatasetID"],
    "QUALITY_CHECK": ["CheckID", "CheckName", "CheckType", "Severity", "Description", "DatasetID"],
    "CHECK_RESULT": ["ResultID", "ResultStatus", "FailedRows", "ObservedValue", "CheckedAt",
                     "CheckID", "PipelineID", "RunNo"],
    "INCIDENT": ["IncidentID", "IncidentType", "Severity", "Status", "OpenedAt", "ResolvedAt",
                 "Description", "PipelineID", "RunNo"],
}

# Each query counts violations of a business rule; all must be 0.
RULES = {
    "pipelines without steps": "SELECT COUNT(*) FROM PIPELINE p WHERE NOT EXISTS "
        "(SELECT 1 FROM PIPELINE_STEP s WHERE s.PipelineID = p.PipelineID)",
    "pipelines without datasets": "SELECT COUNT(*) FROM PIPELINE p WHERE NOT EXISTS "
        "(SELECT 1 FROM USES_DATA u WHERE u.PipelineID = p.PipelineID)",
    "step order gaps": "SELECT COUNT(*) FROM (SELECT 1 FROM PIPELINE_STEP GROUP BY PipelineID "
        "HAVING MAX(StepOrder) <> COUNT(*))",
    "results outside their run": "SELECT COUNT(*) FROM CHECK_RESULT c JOIN PIPELINE_RUN r "
        "USING (PipelineID, RunNo) WHERE c.CheckedAt < r.StartTime OR c.CheckedAt > r.EndTime",
    "incidents outside their run": "SELECT COUNT(*) FROM INCIDENT i JOIN PIPELINE_RUN r "
        "USING (PipelineID, RunNo) WHERE i.OpenedAt < r.StartTime OR i.OpenedAt > r.EndTime",
    "results for a dataset the pipeline does not use": "SELECT COUNT(*) FROM CHECK_RESULT c "
        "JOIN QUALITY_CHECK q USING (CheckID) WHERE NOT EXISTS (SELECT 1 FROM USES_DATA u "
        "WHERE u.PipelineID = c.PipelineID AND u.DatasetID = q.DatasetID)",
    "PASS results with FailedRows <> 0": "SELECT COUNT(*) FROM CHECK_RESULT "
        "WHERE ResultStatus = 'PASS' AND (FailedRows IS NULL OR FailedRows <> 0)",
    "pipeline names equal ignoring case": "SELECT COUNT(*) - COUNT(DISTINCT LOWER(PipelineName)) FROM PIPELINE",
    "dataset names equal ignoring case within a source":
        "SELECT COUNT(*) - COUNT(DISTINCT SourceID || '/' || LOWER(DatasetName)) FROM DATASET",
    "skipped results with an ObservedValue": "SELECT COUNT(*) FROM CHECK_RESULT "
        "WHERE ResultStatus = 'SKIPPED' AND ObservedValue IS NOT NULL",
    "dependency cycles": "WITH RECURSIVE w(s, c, d) AS (SELECT UpstreamDatasetID, "
        "DownstreamDatasetID, 1 FROM DATASET_DEPENDENCY UNION ALL SELECT w.s, x.DownstreamDatasetID, "
        "d + 1 FROM w JOIN DATASET_DEPENDENCY x ON x.UpstreamDatasetID = w.c WHERE d < 50) "
        "SELECT COUNT(*) FROM w WHERE s = c",
}


def main():
    problems = []
    sql = open("sql/pipelinepulse.sql", encoding="utf-8").read()
    schema = open("sql/schema.sql", encoding="utf-8").read()

    for table, want in DIAGRAM.items():
        with open(f"data/{table.lower()}.csv", newline="", encoding="utf-8") as f:
            header = next(csv.reader(f))
        body = re.search(rf"CREATE TABLE {table} \((.*?)\n\);", schema, re.S).group(1)
        ddl = [l.split()[0] for l in body.strip().splitlines()
               if l.strip() and not l.strip().startswith(("CONSTRAINT", "(", "'", "REFERENCES", "--"))]
        if header != want:
            problems.append(f"{table}.csv columns {header} differ from diagram {want}")
        if ddl != want:
            problems.append(f"{table} table columns {ddl} differ from diagram {want}")

    runnable = re.sub(r"^(SET NAMES|DROP DATABASE|CREATE DATABASE|USE ).*?;\n", "", sql, flags=re.M)
    runnable = re.sub(r"CREATE VIEW .*?;\n", "", runnable, flags=re.S)
    db = sqlite3.connect(":memory:")
    db.execute("PRAGMA foreign_keys = ON")
    try:
        db.executescript(runnable.replace("START TRANSACTION;", "BEGIN;"))
    except sqlite3.Error as e:
        sys.exit(f"FAIL: script does not run: {e}")
    if db.execute("PRAGMA foreign_key_check").fetchall():
        problems.append("foreign key violations")

    for table in DIAGRAM:
        print(f"{table:<20}{db.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0]:>6} rows")
    for name, query in RULES.items():
        n = db.execute(query).fetchone()[0]
        if n:
            problems.append(f"{name}: {n}")

    if problems:
        sys.exit("FAIL:\n  " + "\n  ".join(problems))
    print(f"OK: script runs, all constraints hold, {len(RULES)} rule checks pass")


if __name__ == "__main__":
    main()
