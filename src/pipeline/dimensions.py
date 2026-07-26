"""Publish the account dimension into Silver, masked per the PII registry.

Until now the dimensions lived only as raw CSVs, read for referential checks
and never copied anywhere — so there was nothing to mask. The dbt marts change
that: an analyst-facing table carrying account attributes is exactly the
"analyst-facing copy" the registry says must not hold identifiers.

Masking is the same registry-driven step Silver applies to transaction names,
so `account_number` and `name` are replaced by salted hashes rather than being
dropped: an investigator with the salt can still confirm a match, and the
hashes join across tables. Everything analytically useful — the join keys,
`persona`, `region`, `opened_on` — survives in the clear because none of it
identifies a person.
"""

from __future__ import annotations

import yaml
from pyspark.sql import SparkSession

from pipeline.lineage import stamp
from pipeline.silver import _mask


def publish_accounts(
    spark: SparkSession,
    accounts_csv: str,
    out_path: str,
    registry_path: str,
    salt: str,
    run_log=None,
) -> dict:
    accounts = spark.read.option("header", True).csv(accounts_csv)
    masked = _mask(accounts, registry_path, salt, table="accounts")

    with open(registry_path) as f:
        rules = yaml.safe_load(f)["tables"]["accounts"].get("masked_columns", [])

    writer = masked.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    stamp(writer, run_log, "dimension_publish", source_file=accounts_csv.rsplit("/", 1)[-1]).save(out_path)

    stats = {
        "table": "silver.accounts",
        "rows": masked.count(),
        "masked_columns": [rule["column"] for rule in rules],
    }
    if run_log is not None:
        run_log.emit("dimension_published", **stats)
    return stats
