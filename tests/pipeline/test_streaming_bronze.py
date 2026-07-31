"""Bronze, fed by a stream instead of a loop.

The batch path walks a directory and ingests each file. The streaming path
waits for files to appear and ingests them as they do. The rows must not care
which one ran — so the first test here is equivalence, and everything after it
is about the things streaming adds that batch never had to answer:

* **What happens when it restarts?** A batch run is re-run by hand. A stream
  crashes at 3am and comes back. The checkpoint remembers which files were
  already processed, so nothing is read twice.
* **What happens when a micro-batch is retried?** The checkpoint knows the
  files, but the *write* can still be repeated if the driver dies after writing
  and before recording progress. Delta's `txnAppId`/`txnVersion` make the write
  itself idempotent, which is what turns at-least-once delivery into
  exactly-once storage.

That second one is the part people mean when they say "exactly-once", and it is
a property of the sink, not of the stream.
"""

import pandas as pd
import pytest

from pipeline.bronze import ingest_all
from pipeline.streaming import stream_bronze

CONTRACT = "config/schemas/bronze_transactions.json"


@pytest.fixture(scope="module")
def batches(generated):
    raw_dir, _ = generated
    return sorted((raw_dir / "batches").glob("batch_*.csv"))


def landing_with(batches, target, count=None):
    target.mkdir(parents=True, exist_ok=True)
    for source in batches[:count]:
        (target / source.name).write_bytes(source.read_bytes())
    return target


def bronze_rows(spark, path):
    return spark.read.format("delta").load(path)


def _stamped(spark, landing):
    """A micro-batch the way the stream hands it over: audit columns attached."""
    from pyspark.sql import functions as F

    return (
        spark.read.option("header", True)
        .csv(str(landing))
        .withColumn("batch_id", F.lit("2026-01-01"))
        .withColumn("source_file", F.lit("batch_2026-01-01.csv"))
        .withColumn("ingested_at", F.current_timestamp())
    )


class TestTheStreamAgreesWithTheLoop:
    def test_same_rows_as_the_batch_path(self, spark, batches, tmp_path):
        """Identical input, identical Bronze — audit columns aside."""
        streamed = tmp_path / "streamed"
        looped = tmp_path / "looped"
        landing = landing_with(batches, tmp_path / "landing", count=3)

        stream_bronze(
            spark,
            str(landing),
            str(streamed),
            CONTRACT,
            checkpoint_dir=str(tmp_path / "ckpt"),
            once=True,
        )
        ingest_all(spark, str(landing), str(looped), CONTRACT)

        business = [c for c in bronze_rows(spark, str(looped)).columns if c not in ("ingested_at",)]
        a = sorted(map(tuple, bronze_rows(spark, str(streamed)).select(*business).collect()))
        b = sorted(map(tuple, bronze_rows(spark, str(looped)).select(*business).collect()))
        assert a == b

    def test_batch_id_still_comes_from_the_file_name(self, spark, batches, tmp_path):
        landing = landing_with(batches, tmp_path / "landing", count=2)
        out = tmp_path / "bronze"
        stream_bronze(
            spark, str(landing), str(out), CONTRACT, checkpoint_dir=str(tmp_path / "ckpt"), once=True
        )

        expected = {p.stem.removeprefix("batch_") for p in sorted(landing.glob("*.csv"))}
        actual = {r["batch_id"] for r in bronze_rows(spark, str(out)).select("batch_id").distinct().collect()}
        assert actual == expected


class TestRestartingDoesNotDuplicate:
    def test_a_second_run_over_the_same_landing_reads_nothing_new(self, spark, batches, tmp_path):
        """The checkpoint is what makes this safe, not the sink."""
        landing = landing_with(batches, tmp_path / "landing", count=2)
        out = tmp_path / "bronze"
        checkpoint = str(tmp_path / "ckpt")

        stream_bronze(spark, str(landing), str(out), CONTRACT, checkpoint_dir=checkpoint, once=True)
        first = bronze_rows(spark, str(out)).count()
        stream_bronze(spark, str(landing), str(out), CONTRACT, checkpoint_dir=checkpoint, once=True)
        second = bronze_rows(spark, str(out)).count()

        assert first == second, "re-running the stream re-ingested files the checkpoint had seen"

    def test_new_files_are_picked_up_on_the_next_run(self, spark, batches, tmp_path):
        """The checkpoint must skip what it has seen without skipping the rest."""
        landing = landing_with(batches, tmp_path / "landing", count=1)
        out = tmp_path / "bronze"
        checkpoint = str(tmp_path / "ckpt")

        stream_bronze(spark, str(landing), str(out), CONTRACT, checkpoint_dir=checkpoint, once=True)
        after_one = bronze_rows(spark, str(out)).count()

        landing_with(batches, landing, count=2)  # a second day arrives
        stream_bronze(spark, str(landing), str(out), CONTRACT, checkpoint_dir=checkpoint, once=True)
        after_two = bronze_rows(spark, str(out)).count()

        assert after_two > after_one, "the new file was never ingested"
        expected = sum(len(pd.read_csv(p)) for p in batches[:2])
        assert after_two == expected


class TestTheWriteItselfIsIdempotent:
    """Checkpoints protect against re-reading. This protects against re-writing.

    A driver can die after a micro-batch's data is committed but before its
    progress is recorded; on restart that micro-batch runs again. Delta's
    transactional idempotency (`txnAppId` + `txnVersion`) makes the repeat a
    no-op instead of a double insert.
    """

    def test_replaying_a_micro_batch_writes_nothing_twice(self, spark, batches, tmp_path):
        from pipeline.streaming import write_micro_batch

        landing = landing_with(batches, tmp_path / "landing", count=1)
        out = str(tmp_path / "bronze")
        frame = _stamped(spark, landing)

        write_micro_batch(frame, out, app_id="test-app", batch_number=7)
        once = bronze_rows(spark, out).count()
        # The same micro-batch, delivered again exactly as a retry would.
        write_micro_batch(frame, out, app_id="test-app", batch_number=7)
        twice = bronze_rows(spark, out).count()

        assert once == twice, "a retried micro-batch was written twice"

    def test_a_later_micro_batch_still_lands(self, spark, batches, tmp_path):
        """Idempotency must not turn into 'ignores everything after the first'."""
        from pipeline.streaming import write_micro_batch

        landing = landing_with(batches, tmp_path / "landing", count=1)
        out = str(tmp_path / "bronze")
        frame = _stamped(spark, landing)

        write_micro_batch(frame, out, app_id="test-app", batch_number=1)
        first = bronze_rows(spark, out).count()
        write_micro_batch(frame, out, app_id="test-app", batch_number=2)
        assert bronze_rows(spark, out).count() == first * 2
