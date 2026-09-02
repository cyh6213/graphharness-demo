"""In-process event bus used by REST polling and Server-Sent Events."""

from __future__ import annotations

import json
import queue
import threading
import time
from collections import defaultdict
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class RuntimeEvent:
    event_type: str
    data: dict[str, Any]
    timestamp: float

    def to_sse(self) -> bytes:
        payload = json.dumps(
            {"event_type": self.event_type, "timestamp": self.timestamp, **self.data},
            ensure_ascii=False,
        )
        return f"event: {self.event_type}\ndata: {payload}\n\n".encode("utf-8")


class EventBus:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subscribers: dict[str, set[queue.Queue[RuntimeEvent]]] = defaultdict(set)

    def subscribe(self, run_id: str) -> queue.Queue[RuntimeEvent]:
        subscriber: queue.Queue[RuntimeEvent] = queue.Queue(maxsize=200)
        with self._lock:
            self._subscribers[run_id].add(subscriber)
        return subscriber

    def unsubscribe(self, run_id: str, subscriber: queue.Queue[RuntimeEvent]) -> None:
        with self._lock:
            self._subscribers[run_id].discard(subscriber)
            if not self._subscribers[run_id]:
                self._subscribers.pop(run_id, None)

    def publish(self, run_id: str, event_type: str, **data: Any) -> RuntimeEvent:
        event = RuntimeEvent(event_type=event_type, data={"run_id": run_id, **data}, timestamp=time.time())
        with self._lock:
            subscribers = list(self._subscribers.get(run_id, set()))
        for subscriber in subscribers:
            try:
                subscriber.put_nowait(event)
            except queue.Full:
                # A slow browser must not block the scheduler.
                pass
        return event
