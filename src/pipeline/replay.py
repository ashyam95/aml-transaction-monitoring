"""Re-emit generated batch files as a stream, one file at a time.

The generator writes a day per file, all at once. A streaming source wants
files to *appear* over time, so this copies them into a landing directory with
an optional gap between each — the same rows, delivered the way a feed would.

Nothing here transforms data. That is the point: the streaming pipeline must
read exactly what the batch pipeline reads, or comparing the two proves
nothing.

**Why the temporary name.** Spark's file source lists a directory and reads
whatever it finds; it has no idea a writer is halfway through. Copy a 40 MB
batch directly into the landing directory and the stream can pick it up
truncated — a short row, a split UTF-8 sequence, or simply fewer rows than the
producer sent, with no error anywhere. Writing under a dotted name and then
renaming makes the file appear complete or not at all, because a rename within
a filesystem is atomic. Spark also ignores files whose names begin with `.` or
`_`, so the partial file is invisible even while it is being written.

This is not a synthetic-data concern. It is the standard failure of every
landing-zone ingestion built on a shared filesystem or an object store that
does not offer atomic multipart visibility, and the standard fix.
"""

from __future__ import annotations

import shutil
import time
from collections.abc import Iterable
from pathlib import Path

from pipeline.bronze import find_batches


def replay_batches(
    source_dir: str | Path,
    landing_dir: str | Path,
    *,
    delay_seconds: float = 0.0,
    limit: int | None = None,
    on_emit=None,
) -> list[Path]:
    """Copy batch files into `landing_dir` in batch order, atomically.

    `delay_seconds` paces the feed — accelerated time, not no time. `limit`
    stops early, which is what a test or a demo wants. `on_emit` is called with
    each landed path, so a caller can narrate progress without this module
    knowing what a run log is.
    """
    landing = Path(landing_dir)
    landing.mkdir(parents=True, exist_ok=True)

    emitted: list[Path] = []
    for index, source in enumerate(_ordered(source_dir, limit)):
        if index and delay_seconds:
            time.sleep(delay_seconds)
        emitted.append(_emit_atomically(source, landing))
        if on_emit is not None:
            on_emit(emitted[-1])
    return emitted


def _ordered(source_dir: str | Path, limit: int | None) -> Iterable[Path]:
    """Batch order, because a feed delivers Monday before Tuesday.

    `find_batches` is Bronze's own discovery, reused deliberately: the replay
    must see exactly the files the pipeline would, including its refusal to
    accept one batch in two formats.
    """
    batches = find_batches(source_dir)
    return batches[:limit] if limit is not None else batches


def _emit_atomically(source: Path, landing: Path) -> Path:
    final = landing / source.name
    staging = landing / f".{source.name}.partial"
    shutil.copyfile(source, staging)
    staging.replace(final)
    return final
