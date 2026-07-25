"""Point-in-time reconstruction demo: `python -m pipeline.timetravel [lake] [table]`

The investigator's question: *what did the alert queue look like when the
analyst reviewed it?* Answering it after the fact is only possible because
every write is a new immutable version rather than an edit in place — the
current state of a table is a replayable log, not the only state that ever
existed.

This prints the commit history of a table with the provenance stamped into
each commit (see pipeline/lineage.py), then reconstructs the earliest version
and compares it with the current one.
"""

from __future__ import annotations

import sys

from pyspark.sql import functions as F

from pipeline.lineage import parse_metadata, read_as_of, table_history, tables_in
from pipeline.session import build_spark

DEFAULT_TABLE = "gold.sar_candidates"


def commits(spark, path: str) -> list[dict]:
    """Commit history oldest-first, with the pipeline's stamp resolved."""
    rows = []
    for commit in reversed(table_history(spark, path).collect()):
        meta = parse_metadata(commit["userMetadata"])
        # operationMetrics is a map<string,string>, so counts arrive as text.
        written = (commit["operationMetrics"] or {}).get("numOutputRows")
        rows.append(
            {
                "version": commit["version"],
                "committed_at": commit["timestamp"],
                "run_id": meta.get("run_id", "—"),
                "stage": meta.get("stage", "—"),
                "batch_id": meta.get("batch_id"),
                "rows_written": int(written) if written is not None else None,
            }
        )
    return rows


def _by_rule(df) -> dict:
    if "rule_id" not in df.columns:
        return {}
    return {
        row["rule_id"]: row["count"] for row in df.groupBy("rule_id").count().orderBy("rule_id").collect()
    }


def main(argv: list[str] | None = None, spark=None) -> None:
    """Print the demo. A caller-supplied session is used as-is and left running;
    otherwise this owns the session and stops it on the way out."""
    argv = list(sys.argv[1:] if argv is None else argv)
    lake_dir = argv[0] if argv else "data/lake"
    table = argv[1] if len(argv) > 1 else DEFAULT_TABLE

    tables = tables_in(lake_dir)
    if table not in tables:
        available = ", ".join(sorted(tables)) or "none"
        raise SystemExit(
            f"{table} not found under {lake_dir}. Run `make pipeline` first. Available: {available}"
        )

    owns_session = spark is None
    spark = build_spark(app_name="aml-timetravel") if owns_session else spark
    path = tables[table]
    history = commits(spark, path)

    print(f"\nPoint-in-time reconstruction — {table}\n")
    print(f"{'ver':>4}  {'committed at':<24} {'stage':<14} {'batch':<12} {'rows':>7}  run")
    for commit in history:
        rows_written = "—" if commit["rows_written"] is None else commit["rows_written"]
        print(
            f"{commit['version']:>4}  {str(commit['committed_at']):<24} {commit['stage']:<14} "
            f"{commit['batch_id'] or '—':<12} {rows_written:>7}  {commit['run_id']}"
        )

    if len(history) < 2:
        print(
            "\nOnly one version exists, so there is nothing earlier to reconstruct yet.\n"
            "Run `make pipeline` again — every run commits a new version — then re-run this."
        )
        if owns_session:
            spark.stop()
        return

    first, latest = history[0], history[-1]
    then = read_as_of(spark, path, version=first["version"])
    now = spark.read.format("delta").load(path)
    then_count, now_count = then.count(), now.count()

    print(
        f"\nAs of version {first['version']} ({first['committed_at']}) vs now (version {latest['version']}):"
    )
    print(f"  rows:    {then_count} then | {now_count} now | {now_count - then_count:+d}")
    then_rules, now_rules = _by_rule(then), _by_rule(now)
    if then_rules or now_rules:
        print(f"  by rule: {then_rules} then")
        print(f"           {now_rules} now")
    if "detected_at" in now.columns:
        newest = now.agg(F.max("detected_at")).first()[0]
        print(f"  latest detection stamp now: {newest}")

    if then_count == now_count and then_rules == now_rules:
        # Reprocessing the same inputs is the common case for `make pipeline`,
        # and an unexplained "nothing changed" reads as a broken demo.
        print(
            "\nThe two versions are identical: the same inputs were reprocessed, and every\n"
            "stage here is deterministic, so a rerun over unchanged data lands the same rows.\n"
            "Versions diverge when the inputs do — under the daily DAG each run sees one more\n"
            "day of history, so the alert list genuinely grows. To see that here, ingest a\n"
            "subset of batches first, or compare a per-batch table: "
            "`make timetravel TABLE=bronze.transactions`."
        )

    print(
        "\nHow: Delta resolved which data files made up the table at that version and read\n"
        "exactly those — a log replay, not a backup restore. It works only while those files\n"
        "survive: VACUUM past the retention horizon deletes them and ends time travel for\n"
        "every version before it. That horizon is the policy decision in docs/governance.md §6."
    )
    if owns_session:
        spark.stop()


if __name__ == "__main__":
    main()
