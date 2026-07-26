"""Generate the data dictionary from the metadata the pipeline actually runs on.

Hand-written data dictionaries drift: someone adds a column, nobody edits the
wiki, and six months later the document is actively misleading. Real catalogs
(Unity Catalog, Glue, DataHub, dbt docs) avoid this by *deriving* documentation
from live metadata. This module is the small-scale version of that idea — it
reads the same files the pipeline reads:

    config/schemas/bronze_transactions.json   column names, types, nullability
    config/pii_registry.yaml                  which columns are sensitive
    config/detection.yaml                     rule thresholds
    pipeline.bronze.AUDIT_COLUMNS             lineage columns Bronze adds
    pipeline.silver.QUARANTINE_REASONS        the quarantine vocabulary
    pipeline.detection.RULES / SAR_COLUMNS    rules and the Gold schema
    pipeline.lineage.LINEAGE_COLUMNS / STAGES the provenance table and stages

Run `make docs` to regenerate; a test fails if the checked-in copy is stale,
which is the enforcement half of the pattern (documentation as a build
artifact, reviewed in the diff like code).
"""

from __future__ import annotations

import sys
from pathlib import Path

import yaml

from pipeline.bronze import AUDIT_COLUMNS, load_contract
from pipeline.detection import RULES, SAR_COLUMNS
from pipeline.lineage import LINEAGE_COLUMNS, STAGES
from pipeline.silver import QUARANTINE_REASONS

RESTRICTED = "Restricted"
INTERNAL = "Internal"
DERIVED = "Derived"

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "docs" / "data_dictionary.md"

AUDIT_COLUMN_NOTES = {
    "batch_id": "processing date of the batch this row arrived in; the partition key",
    "source_file": "name of the source file the row was read from",
    "ingested_at": "wall-clock time the ingest job wrote the row",
}

DIMENSION_NOTES = {
    "customers": "KYC dimension produced by the generator. Not yet ingested into Silver.",
    "accounts": (
        "Account dimension. Read directly from CSV for Silver's referential checks (account_id "
        "only, no PII), and published to `silver.accounts` with identifiers masked so the dbt "
        "marts can carry account attributes without holding one."
    ),
}


def load_registry(path: str | Path) -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


def load_detection(path: str | Path) -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


def section(rendered: str, name: str) -> str:
    """Return the body of the `### \\`name\\`` section of a rendered dictionary."""
    marker = f"### `{name}`"
    start = rendered.index(marker)
    nxt = rendered.find("\n### ", start + len(marker))
    return rendered[start : nxt if nxt != -1 else len(rendered)]


def _masking_rules(registry: dict, table: str) -> list[dict]:
    return registry["tables"].get(table, {}).get("masked_columns", [])


def _table(header: list[str], rows: list[list[str]]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "|".join(["---"] * len(header)) + "|"]
    lines += ["| " + " | ".join(row) + " |" for row in rows]
    return "\n".join(lines) + "\n"


def _requirement(col: dict) -> str:
    """How Silver's `required_null` check treats this column — see silver._required_null."""
    if not col["nullable"]:
        return "required"
    exemption = col.get("required_unless")
    if exemption:
        return f"required unless `{exemption['column']}` = `{exemption['equals']}`"
    return "optional"


def _bronze_section(contract: list[dict], masked: set[str]) -> str:
    rows = [
        [
            f"`{col['name']}`",
            "string *(raw)*",
            RESTRICTED if col["name"] in masked else INTERNAL,
            f"declared `{col['type']}` in the contract; {_requirement(col)}",
        ]
        for col in contract
    ]
    rows += [[f"`{c}`", "string / timestamp", DERIVED, AUDIT_COLUMN_NOTES[c]] for c in AUDIT_COLUMNS]
    return (
        "### `bronze.transactions`\n\n"
        "Raw landing zone. Every business column is stored as a **string** — Bronze "
        "enforces the contract's column names and order, never its types, so a badly "
        "typed value survives as evidence instead of becoming a null.\n\n"
        + _table(["Column", "Stored type", "Classification", "Notes"], rows)
    )


def _silver_section(contract: list[dict], masking: list[dict]) -> str:
    replaced = {rule["column"]: rule for rule in masking}
    rows = []
    for col in contract:
        if col["name"] in replaced:
            rule = replaced[col["name"]]
            rows.append(
                [
                    f"`{rule['output']}`",
                    "string",
                    DERIVED,
                    f"`{rule['strategy']}` of `{col['name']}`; the raw value is dropped, not carried forward",
                ]
            )
        else:
            rows.append([f"`{col['name']}`", col["type"], INTERNAL, "cast per the contract"])
    rows += [[f"`{c}`", "string / timestamp", DERIVED, AUDIT_COLUMN_NOTES[c]] for c in AUDIT_COLUMNS]
    return (
        "### `silver.transactions`\n\n"
        "Typed, masked, validated. Only rows that passed **every** quality gate land "
        "here. Masked columns replace their source column outright, so no analyst-facing "
        "table ever holds the raw name.\n\n" + _table(["Column", "Type", "Classification", "Notes"], rows)
    )


def _quarantine_section(contract: list[dict]) -> str:
    rows = [[f"`{col['name']}`", "string *(raw)*", "as received from Bronze"] for col in contract]
    rows += [[f"`{c}`", "string / timestamp", AUDIT_COLUMN_NOTES[c]] for c in AUDIT_COLUMNS]
    rows.append(["`failure_reason`", "string", "every failed check, joined with `;` (see reasons below)"])
    reasons = _table(["Reason", "Meaning"], [[f"`{k}`", v] for k, v in QUARANTINE_REASONS.items()])
    return (
        "### `silver.quarantine`\n\n"
        "Rejected rows, kept as **raw strings** — the bad value is the evidence. Nothing "
        "is dropped, so row counts reconcile: `bronze = silver + quarantine`.\n\n"
        + _table(["Column", "Type", "Notes"], rows)
        + "\n**Failure reasons**\n\n"
        + reasons
    )


def _gold_section(detection: dict) -> str:
    schema = _table(["Column", "Notes"], [[f"`{name}`", note] for name, note in SAR_COLUMNS.items()])
    rule_rows = []
    for rule_id, (config_key, rule_fn) in RULES.items():
        summary = " ".join((rule_fn.__doc__ or "").split())
        summary = summary.split(":", 1)[1].strip() if ":" in summary.split(".")[0] else summary
        params = detection["rules"][config_key]
        thresholds = ", ".join(f"`{k}`={v}" for k, v in params.items())
        rule_rows.append([f"`{rule_id}`", summary, thresholds])
    return (
        "### `gold.sar_candidates`\n\n"
        "One row per account per rule per **episode** — a run of matches close enough "
        "together to be one pattern, so `window_start`/`window_end` bound the "
        "transactions that actually fired rather than the account's whole history. An "
        "account that structures twice, weeks apart, raises two alerts. Rewritten in "
        "full on every detection run, so re-running is idempotent.\n\n"
        + schema
        + "\n**Rules and their thresholds** (from `config/detection.yaml`; "
        f"`reporting_threshold` = {detection['reporting_threshold']:,})\n\n"
        + _table(["Rule", "What it looks for", "Thresholds"], rule_rows)
    )


def _dimension_section(registry: dict) -> str:
    body = ""
    for table, note in DIMENSION_NOTES.items():
        sensitive = registry["tables"].get(table, {}).get("sensitive_columns", [])
        masked = {rule["column"]: rule for rule in _masking_rules(registry, table)}
        rows = []
        for column in sensitive:
            if column in masked:
                handling = f"masked to `{masked[column]['output']}` ({masked[column]['strategy']})"
            else:
                handling = "PII — must be masked before any analyst-facing copy"
            rows.append([f"`{column}`", RESTRICTED, handling])
        body += (
            f"### `dim.{table}`\n\n{note}\n\n"
            + _table(["Sensitive column", "Classification", "Handling"], rows)
            + "\n"
        )
    return body.rstrip("\n") + "\n"


def _ops_section() -> str:
    schema = _table(["Column", "Notes"], [[f"`{name}`", note] for name, note in LINEAGE_COLUMNS.items()])
    stages = _table(["Stage", "What it writes"], [[f"`{s}`", note] for s, note in STAGES.items()])
    return (
        "### `ops.lineage`\n\n"
        "Provenance, derived from the Delta transaction log of every table the pipeline "
        "writes: one row per commit. Each write stamps its `run_id`, stage, and inputs into "
        "the commit itself (`userMetadata`), so this table is *reconstructed* from the logs "
        "rather than maintained alongside them. Rebuilt in full on every run.\n\n"
        + schema
        + "\n**Stages that stamp provenance**\n\n"
        + stages
    )


def build_dictionary(
    contract_path: str | Path,
    registry_path: str | Path,
    detection_path: str | Path,
) -> str:
    contract = load_contract(contract_path)
    registry = load_registry(registry_path)
    detection = load_detection(detection_path)
    masking = _masking_rules(registry, "transactions")
    masked = {rule["column"] for rule in masking}

    parts = [
        "<!-- GENERATED FILE — do not edit by hand.\n"
        "     Source: config/schemas/bronze_transactions.json, config/pii_registry.yaml,\n"
        "     config/detection.yaml, and the pipeline modules themselves.\n"
        "     Regenerate with: make docs -->\n",
        "# Data Dictionary\n",
        "Generated from the schema contract, the PII registry, and the detection config — "
        "the same files the pipeline reads at runtime. It cannot describe a column the "
        "pipeline does not have, and CI fails if this file is stale. See "
        "[concepts/data-governance.md](concepts/data-governance.md) for why it is built "
        "this way.\n",
        "**Classifications**\n",
        _table(
            ["Level", "Meaning", "Rule"],
            [
                [
                    RESTRICTED,
                    "directly identifies a person",
                    "never leaves Bronze in the clear; masked or dropped in Silver",
                ],
                [
                    INTERNAL,
                    "transactional detail, not directly identifying",
                    "readable by the pipeline and analysts",
                ],
                [
                    DERIVED,
                    "produced by the pipeline (hashes, lineage, detection output)",
                    "safe to share; carries no raw identifier",
                ],
            ],
        ),
        "## Tables\n",
        _bronze_section(contract, masked),
        _silver_section(contract, masking),
        _quarantine_section(contract),
        _gold_section(detection),
        "## Dimensions\n",
        _dimension_section(registry),
        "\n## Operational tables\n",
        _ops_section(),
    ]
    return "\n".join(parts)


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    output = Path(argv[0]) if argv else OUTPUT
    rendered = build_dictionary(
        ROOT / "config" / "schemas" / "bronze_transactions.json",
        ROOT / "config" / "pii_registry.yaml",
        ROOT / "config" / "detection.yaml",
    )
    output.write_text(rendered)
    print(f"wrote {output.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
