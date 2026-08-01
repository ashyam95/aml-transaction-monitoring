"""Replaying batch files as a stream, without lying about what a stream is.

The generator writes a day per file. A streaming source wants files to *appear*
over time, so the emitter copies them into a landing directory one at a time —
the same rows, arriving the way a feed would deliver them.

The detail that matters is atomicity. Spark's file source lists a directory and
reads whatever it finds, with no idea that a writer is halfway through. Copy a
40 MB batch in place and the stream can read a truncated file: a short row, a
split UTF-8 sequence, or silently fewer rows than the producer sent. Writing to
a temporary name and renaming is what makes the file appear complete or not at
all, because rename within a filesystem is atomic.
"""

from pathlib import Path

import pandas as pd
import pytest

from pipeline.replay import replay_batches


@pytest.fixture
def source(tmp_path):
    """Three small batch files, standing in for three days of extract."""
    src = tmp_path / "raw" / "batches"
    src.mkdir(parents=True)
    for day in ("2026-01-01", "2026-01-02", "2026-01-03"):
        pd.DataFrame({"txn_id": [f"{day}-1", f"{day}-2"], "amount": ["1", "2"]}).to_csv(
            src / f"batch_{day}.csv", index=False
        )
    return src


class TestWhatArrives:
    def test_every_source_file_lands(self, source, tmp_path):
        landing = tmp_path / "landing"
        emitted = replay_batches(source, landing)

        assert len(emitted) == 3
        assert sorted(p.name for p in landing.glob("*.csv")) == [
            "batch_2026-01-01.csv",
            "batch_2026-01-02.csv",
            "batch_2026-01-03.csv",
        ]

    def test_rows_are_unchanged(self, source, tmp_path):
        landing = tmp_path / "landing"
        replay_batches(source, landing)
        for original in sorted(source.glob("*.csv")):
            assert (landing / original.name).read_bytes() == original.read_bytes()

    def test_files_land_in_batch_order(self, source, tmp_path):
        """A feed delivers Monday before Tuesday; a replay that shuffles them
        would make every event-time question meaningless."""
        landing = tmp_path / "landing"
        emitted = replay_batches(source, landing)
        assert [p.name for p in emitted] == sorted(p.name for p in emitted)

    def test_limit_stops_early(self, source, tmp_path):
        landing = tmp_path / "landing"
        emitted = replay_batches(source, landing, limit=2)
        assert len(emitted) == 2
        assert len(list(landing.glob("*.csv"))) == 2

    def test_parquet_batches_replay_too(self, tmp_path):
        src = tmp_path / "raw" / "batches"
        src.mkdir(parents=True)
        pd.DataFrame({"txn_id": ["a"]}).astype("string").to_parquet(src / "batch_2026-01-01.parquet")
        landing = tmp_path / "landing"

        emitted = replay_batches(src, landing)
        assert [p.suffix for p in emitted] == [".parquet"]


class TestNothingPartialIsVisible:
    """The failure a file-source stream cannot detect on its own."""

    def test_no_temporary_files_are_left_behind(self, source, tmp_path):
        landing = tmp_path / "landing"
        replay_batches(source, landing)
        leftovers = [p.name for p in landing.iterdir() if p.suffix not in (".csv", ".parquet")]
        assert not leftovers, f"replay left scratch files a stream would try to read: {leftovers}"

    def test_the_visible_name_never_appears_before_the_content(self, source, tmp_path, monkeypatch):
        """Every byte must be on disk before the file has its final name.

        Checked by watching what exists at the moment of rename: if the
        destination already held a partial file, a stream listing the directory
        between those two moments would read it.
        """
        landing = tmp_path / "landing"
        seen: list[tuple[str, int]] = []
        real_replace = Path.replace

        def watching_replace(self, target):
            # Before the rename, the final name must not exist at all.
            seen.append((Path(target).name, Path(target).exists()))
            return real_replace(self, target)

        monkeypatch.setattr(Path, "replace", watching_replace)
        replay_batches(source, landing)

        assert seen, "replay never renamed anything — it is writing in place"
        assert not any(existed for _, existed in seen), (
            "a partially written file was visible under its final name"
        )


class TestPacing:
    def test_a_delay_is_honoured_between_files(self, source, tmp_path):
        """Accelerated, not instantaneous: a stream with no gaps between files
        is just a batch job with extra machinery."""
        import time

        landing = tmp_path / "landing"
        started = time.monotonic()
        replay_batches(source, landing, delay_seconds=0.05)
        elapsed = time.monotonic() - started

        # Three files, a gap after each of the first two at minimum.
        assert elapsed >= 0.10, f"replay took {elapsed:.3f}s; the delay was ignored"

    def test_zero_delay_is_the_default(self, source, tmp_path):
        import time

        landing = tmp_path / "landing"
        started = time.monotonic()
        replay_batches(source, landing)
        assert time.monotonic() - started < 1.0
