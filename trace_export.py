"""Trace export pipeline: tail sampling, in-memory ring buffer and a pluggable
column-oriented exporter that speaks ClickHouse's HTTP interface when available
and falls back to a local NDJSON sink otherwise.

Design goals (matches the "portable / local / no system install" constraint):

* **No third-party driver.** ClickHouse ships an HTTP endpoint; we POST rows with
  the standard-library ``urllib``. If ``GH_TRACE_CLICKHOUSE_URL`` is unset (the
  default), we transparently degrade to appending NDJSON rows on disk.
* **Tail sampling.** Cheap, deterministic policy applied *after* a run settles:
  keep every FAILED / recovered / HITL-touched run (the interesting tails), and
  sample a configurable fraction of the boring COMPLETED ones.
* **Ring buffer.** Keep the last ``N`` exported trace summaries in memory so a
  dashboard can show "recent retained traces" without re-reading history.

The exporter consumes the flattened per-node trace from ``trace.build_run_trace``
(stable, already tested) and emits one column row per node span — the shape a
ClickHouse ``traces`` table would ingest. This keeps the write path decoupled
from the richer five-level tree used for interactive exploration.
"""

from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from pathlib import Path
from typing import Any, Deque

_ROOT = Path(__file__).resolve().parent


class TailSampler:
    """Decide whether a settled run's trace is worth retaining.

    ``keep_fraction`` applies only to unremarkable COMPLETED runs; anything with a
    failure, a recovery or a human-in-the-loop touch is always kept.
    """

    def __init__(self, keep_fraction: float = 1.0) -> None:
        self.keep_fraction = max(0.0, min(1.0, keep_fraction))

    def should_keep(self, trace: dict[str, Any]) -> tuple[bool, str]:
        status = (trace.get("status") or "").upper()
        totals = trace.get("totals", {}) or {}
        recovery = trace.get("recovery", {}) or {}
        if status in {"FAILED", "CANCELLED"}:
            return True, f"tail:{status.lower()}"
        if totals.get("tool_calls_failed"):
            return True, "tail:tool_error"
        if recovery.get("recovered_nodes"):
            return True, "tail:recovered"
        if trace.get("hitl"):
            return True, "tail:hitl"
        if self.keep_fraction >= 1.0:
            return True, "keep:all"
        # Deterministic per-run sampling: hash the run id into [0,1).
        bucket = (hash(trace.get("run_id", "")) & 0xFFFF) / 0xFFFF
        if bucket < self.keep_fraction:
            return True, f"sample:{self.keep_fraction:.2f}"
        return False, "drop:sampled_out"


class RingBuffer:
    """Fixed-capacity, thread-safe view of the most recently retained traces.

    Entries are de-duplicated by ``run_id``: re-exporting the same settled run
    (every ``/trace`` GET and SSE refresh triggers one) collapses onto a single,
    freshest row instead of flooding the panel with identical copies.
    """

    def __init__(self, capacity: int = 50) -> None:
        self._items: Deque[dict[str, Any]] = deque(maxlen=capacity)
        self._lock = threading.Lock()
        self.capacity = capacity

    def add(self, summary: dict[str, Any]) -> None:
        run_id = summary.get("run_id")
        with self._lock:
            if run_id is not None:
                # Drop a prior summary for the same run so the newest wins its slot.
                stale = [item for item in self._items if item.get("run_id") == run_id]
                for item in stale:
                    self._items.remove(item)
            self._items.appendleft(summary)

    def snapshot(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._items)


class _NdjsonSink:
    """Append column rows as NDJSON — the offline stand-in for ClickHouse."""

    kind = "ndjson"

    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.Lock()

    def insert(self, table: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
        payload = "".join(json.dumps({"_table": table, **row}, ensure_ascii=False) + "\n" for row in rows)
        with self._lock:
            with self.path.open("a", encoding="utf-8") as handle:
                handle.write(payload)
        return {"sink": self.kind, "path": str(self.path), "rows": len(rows)}


class _ClickHouseSink:
    """Insert rows via ClickHouse's HTTP interface using only the stdlib.

    Uses ``INSERT INTO <table> FORMAT JSONEachRow`` which accepts newline-
    delimited JSON in the request body — no native driver required.
    """

    kind = "clickhouse"

    def __init__(self, base_url: str, database: str = "default", timeout: float = 5.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.database = database
        self.timeout = timeout

    def insert(self, table: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
        body = "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows).encode("utf-8")
        query = f"INSERT INTO {self.database}.{table} FORMAT JSONEachRow"
        url = f"{self.base_url}/?query={urllib.parse.quote(query)}"
        request = urllib.request.Request(url, data=body, method="POST")
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            response.read()
        return {"sink": self.kind, "url": self.base_url, "rows": len(rows)}


class TraceExporter:
    """Tail-sample a settled run, buffer it and ship column rows to the sink.

    Wire-up is entirely env driven so the default (no env) path is fully local:
      * ``GH_TRACE_CLICKHOUSE_URL``  – enable the ClickHouse HTTP sink
      * ``GH_TRACE_CLICKHOUSE_DB``   – database name (default ``default``)
      * ``GH_TRACE_SAMPLE``          – keep fraction for boring COMPLETED runs
      * ``GH_TRACE_NDJSON``          – NDJSON fallback path
      * ``GH_TRACE_RING``            – ring buffer capacity
    """

    def __init__(self, env: dict[str, str] | None = None) -> None:
        env = env or dict(os.environ)
        self.sampler = TailSampler(keep_fraction=_float(env.get("GH_TRACE_SAMPLE"), 1.0))
        self.buffer = RingBuffer(capacity=int(_float(env.get("GH_TRACE_RING"), 50.0)))
        ch_url = env.get("GH_TRACE_CLICKHOUSE_URL")
        if ch_url:
            self.sink: Any = _ClickHouseSink(ch_url, env.get("GH_TRACE_CLICKHOUSE_DB", "default"))
        else:
            ndjson = env.get("GH_TRACE_NDJSON") or str(_ROOT / "trace_export.ndjson")
            self.sink = _NdjsonSink(Path(ndjson))
        self.table = env.get("GH_TRACE_TABLE", "gh_trace_spans")
        self._last_error: str | None = None

    @property
    def sink_kind(self) -> str:
        return self.sink.kind

    def export(self, trace: dict[str, Any]) -> dict[str, Any]:
        """Sample, (best-effort) ship and buffer one flattened run trace.

        Never raises: a sink failure degrades to buffering + a recorded error so
        the request path that triggered the export stays healthy.
        """
        keep, reason = self.sampler.should_keep(trace)
        summary = _summarize(trace, keep, reason)
        result: dict[str, Any] = {"kept": keep, "reason": reason, "sink": self.sink_kind}

        if keep:
            rows = _to_rows(trace)
            try:
                result.update(self.sink.insert(self.table, rows))
                summary["exported"] = True
            except (urllib.error.URLError, OSError) as error:
                self._last_error = str(error)
                summary["exported"] = False
                result["error"] = str(error)
        self.buffer.add(summary)
        return result

    def recent(self) -> dict[str, Any]:
        return {
            "sink": self.sink_kind,
            "sample_keep_fraction": self.sampler.keep_fraction,
            "capacity": self.buffer.capacity,
            "last_error": self._last_error,
            "items": self.buffer.snapshot(),
        }


# -- helpers ------------------------------------------------------------- #
def _summarize(trace: dict[str, Any], kept: bool, reason: str) -> dict[str, Any]:
    totals = trace.get("totals", {}) or {}
    return {
        "run_id": trace.get("run_id"),
        "plan_id": trace.get("plan_id"),
        "status": trace.get("status"),
        "kept": kept,
        "reason": reason,
        "exported": False,
        "wall_clock_ms": trace.get("wall_clock_ms"),
        "nodes": totals.get("nodes"),
        "total_tokens": totals.get("total_tokens"),
        "tool_calls": totals.get("tool_calls"),
        "recovered_nodes": len((trace.get("recovery", {}) or {}).get("recovered_nodes", [])),
        "captured_at": time.time(),
    }


def _to_rows(trace: dict[str, Any]) -> list[dict[str, Any]]:
    """One column row per node span — the ClickHouse ingest shape."""
    run_id = trace.get("run_id")
    plan_id = trace.get("plan_id")
    status = trace.get("status")
    rows: list[dict[str, Any]] = []
    for span in trace.get("spans", []) or []:
        tokens = span.get("tokens", {}) or {}
        rows.append(
            {
                "run_id": run_id,
                "plan_id": plan_id,
                "run_status": status,
                "node_id": span.get("node_id"),
                "node_status": span.get("status"),
                "runtime": span.get("runtime"),
                "duration_ms": span.get("duration_ms") or 0,
                "prompt_tokens": tokens.get("prompt_tokens", 0),
                "completion_tokens": tokens.get("completion_tokens", 0),
                "total_tokens": tokens.get("total_tokens", 0),
                "llm_rounds": tokens.get("rounds", 0),
                "tool_calls": len(span.get("tool_calls", []) or []),
                "checkpoint_id": span.get("checkpoint_id") or "",
                "replayed": bool(span.get("replayed")),
                "captured_at": time.time(),
            }
        )
    return rows


def _float(value: Any, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


# Import placed here to keep the module import cost low for callers that only use
# the sampler/buffer; ``urllib.parse`` is only needed by the ClickHouse sink.
import urllib.parse  # noqa: E402
