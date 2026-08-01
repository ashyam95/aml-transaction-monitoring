# Data Engineering Concepts — as built in this repo

Short educational notes on the DE concepts this project uses. Each note
explains the idea, points at the exact code here that embodies it, and
covers the pitfalls worth knowing (and being asked about in interviews).

**Convention:** a PR that introduces a new concept adds or extends a note
here, in the same PR — like `ROADMAP.md`, these docs move with the code.

| Note | Concept |
|---|---|
| [Medallion architecture](medallion-architecture.md) | Bronze/Silver/Gold layering, raw fidelity, quarantine-don't-drop |
| [Schema enforcement](schema-enforcement.md) | The three enforcement layers, and how they compare to dbt's `contract` flag |
| [Storage vs compute vs query engine](storage-compute-query.md) | Why Delta, Spark, and DuckDB are three separate choices |
| [Idempotency](idempotency.md) | Why re-running a pipeline step must be safe, and how partition replace does it |
| [Reproducibility & randomness](reproducibility-and-rng.md) | Seeds, independent RNG streams, and statistical vs cryptographic randomness |
| [Where dbt fits (ETL vs ELT)](where-dbt-fits.md) | Division of labor between Spark and dbt, and why both appear in this stack |
| [Quality gates & quarantine](quality-gates-and-quarantine.md) | Named checks, failure reasons, and the DLQ/reject-file family of patterns |
| [PII masking](pii-masking.md) | Salted hashing, why the salt is a secret key, and the registry-as-config pattern |
| [Window functions & detection](window-functions-and-detection.md) | Range vs row frames, time-bounded self-joins, and threshold design for AML rules |
| [Reconciliation & evaluation](reconciliation-and-evaluation.md) | Control totals, sealed answer keys, and two-way precision |
| [Orchestration](orchestration.md) | Why pipelines need a conductor; logical dates, backfills, and retry-safety |
| [Data governance](data-governance.md) | Policy vs mechanism, minimisation over permission, and why the data dictionary is generated |
| [Spark: local vs cluster](spark-local-vs-cluster.md) | Driver/executor topology, the three things that break when executors leave the process, and what standalone doesn't give you |
| [Lineage & time travel](lineage-and-time-travel.md) | The four granularities of lineage, how it's captured in practice, and reconstructing a table as it was |
| [Why distributed work costs what it costs](why-distributed-work-costs-what-it-costs.md) | Shuffle, broadcast vs sort-merge joins, skew and salting, partition pruning, and the cost of a Python UDF |
| [Streaming & exactly-once](streaming-and-exactly-once.md) | Triggers, checkpoints, why exactly-once is a property of the sink, and the `foreachBatch` trap |
