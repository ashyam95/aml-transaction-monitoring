"""Per-run event log: every pipeline stage narrates what it did.

One JSON line per event, appended as the run progresses. This file is the
source of truth the future simulation UI will tail and replay — see the
"every stage narrates itself" principle in docs/pipeline_design.md.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path


class RunLog:
    def __init__(self, path: str | Path):
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def emit(self, event: str, **fields) -> None:
        record = {"event": event, "ts": datetime.now(timezone.utc).isoformat(), **fields}
        with open(self._path, "a") as f:
            f.write(json.dumps(record) + "\n")
