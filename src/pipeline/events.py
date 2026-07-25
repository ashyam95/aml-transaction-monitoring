"""Per-run event log: every pipeline stage narrates what it did.

One JSON line per event, appended as the run progresses. This file is the
source of truth the future simulation UI will tail and replay — see the
"every stage narrates itself" principle in docs/pipeline_design.md.

Every event carries the `run_id`, which is also stamped into each Delta commit
the run makes (see pipeline/lineage.py). One identity spans both: the events
say what a run did, the transaction logs say what it wrote.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from pipeline.lineage import new_run_id


class RunLog:
    def __init__(self, path: str | Path, run_id: str | None = None):
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self.run_id = run_id or new_run_id()

    def emit(self, event: str, **fields) -> None:
        record = {
            "event": event,
            "ts": datetime.now(timezone.utc).isoformat(),
            "run_id": self.run_id,
            **fields,
        }
        with open(self._path, "a") as f:
            f.write(json.dumps(record) + "\n")
