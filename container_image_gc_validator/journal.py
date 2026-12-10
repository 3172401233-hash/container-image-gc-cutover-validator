from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Dict, List, Optional


class GCJournal:
    """Append-only GC audit and restart reconciliation log.

    Events are also retained in memory for short deterministic runs. When a path
    is supplied, each event is durably appended as one JSON line and can be
    replayed by a restarted GC task.
    """

    def __init__(self, path: Optional[str | os.PathLike[str]] = None):
        self.path = Path(path) if path is not None else None
        self.events: List[Dict] = []
        self._seq = 0
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, event_type: str, **payload) -> Dict:
        self._seq += 1
        event = {"seq": self._seq, "type": event_type, **payload}
        self.events.append(event)
        if self.path is not None:
            with self.path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
        return event

    def replay(self) -> List[Dict]:
        if self.path is not None and self.path.exists():
            events: List[Dict] = []
            with self.path.open("r", encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if line:
                        events.append(json.loads(line))
            self.events = events
            self._seq = max((int(event.get("seq", 0)) for event in events), default=0)
            return events
        return list(self.events)

    def events_for_run(self, run_id: str) -> List[Dict]:
        return [event for event in self.replay() if event.get("run_id") == run_id]

    def deleted_digests(self, run_id: Optional[str] = None) -> List[str]:
        events = self.replay()
        result = []
        for event in events:
            if event.get("type") != "layer_deleted":
                continue
            if run_id is None or event.get("run_id") == run_id:
                result.append(event["digest"])
        return result
