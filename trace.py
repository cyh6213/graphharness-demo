"""Read-side trace aggregation: turn the append-only event log into a
first-class provenance graph for a run.

The scheduler and runtime already emit fine-grained events into
``runtime_events`` (``trace.span.started/ended``, ``token.usage``,
``toolcall.started/finished``, ``node.status.changed``, ``checkpoint.saved``,
``hitl.*`` and ``run.*``). Those events are enough to reconstruct, per run:

* a span per node with wall-clock timing (start/end/duration),
* token usage rolled up per node and for the whole run,
* every MCP tool call with its own latency and success flag,
* recovery lineage (which nodes were replayed after a restart),
* run-level totals for dashboards.

This module is pure and read-only: it never touches the scheduler hot path,
so exposing it via an API cannot affect execution. It is deliberately tolerant
of missing fields so partial/interrupted runs still produce a useful trace.
"""

from __future__ import annotations

from typing import Any

from repository import Repository

# Pull the full history; runs in local dev never approach this many events.
_EVENT_FETCH_LIMIT = 100_000


def build_run_trace(repository: Repository, run_id: str) -> dict[str, Any] | None:
    """Aggregate the event log for ``run_id`` into a provenance graph.

    Returns ``None`` when the run does not exist so the caller can 404.
    """
    run = repository.get_run(run_id)
    if not run:
        return None

    events = repository.list_events(run_id, limit=_EVENT_FETCH_LIMIT)  # oldest -> newest
    node_rows = {node["node_id"]: node for node in run.get("nodes", [])}

    spans = _init_spans(node_rows)
    recovery_events = 0
    last_recovered_at: float | None = None
    hitl: list[dict[str, Any]] = []
    timeline: list[dict[str, Any]] = []

    for seq, event in enumerate(events):
        event_type = event["event_type"]
        payload = event.get("payload", {}) or {}
        created_at = event["created_at"]
        timeline.append({"seq": seq, "event_type": event_type, "created_at": created_at, **payload})

        node_id = payload.get("node_id")
        span = spans.get(node_id) if node_id else None

        if event_type == "trace.span.started" and span is not None:
            span["start_count"] += 1
            if span["started_at"] is None or created_at < span["started_at"]:
                span["started_at"] = created_at
            span["attempt_id"] = payload.get("attempt_id") or span["attempt_id"]
            # A span that (re)starts after a recovery event was replayed.
            if last_recovered_at is not None and created_at >= last_recovered_at:
                span["replayed"] = True
        elif event_type == "trace.span.ended" and span is not None:
            if span["ended_at"] is None or created_at > span["ended_at"]:
                span["ended_at"] = created_at
            span["span_status"] = payload.get("status") or span["span_status"]
        elif event_type == "token.usage" and span is not None:
            span["tokens"]["rounds"] += 1
            span["tokens"]["prompt_tokens"] += int(payload.get("prompt_tokens", 0) or 0)
            span["tokens"]["completion_tokens"] += int(payload.get("completion_tokens", 0) or 0)
            span["tokens"]["total_tokens"] += int(payload.get("total_tokens", 0) or 0)
        elif event_type == "toolcall.finished" and span is not None:
            span["tool_calls"].append(
                {
                    "tool_call_id": payload.get("tool_call_id"),
                    "tool_name": payload.get("tool_name"),
                    "status": payload.get("status"),
                    "duration_ms": payload.get("duration_ms"),
                }
            )
        elif event_type == "checkpoint.saved" and span is not None:
            span["checkpoint_id"] = payload.get("checkpoint_id")
        elif event_type == "run.recovered":
            recovery_events += 1
            last_recovered_at = created_at
        elif event_type in {
            "hitl.requested", "hitl.opened",
            "hitl.submitted", "hitl.resumed", "hitl.rejected",
        }:
            hitl.append(
                {
                    "event": event_type,
                    "node_id": node_id,
                    # 兼容旧 comment 字段(纯审批语义)与新 summary/submitter 字段(子 Agent 语义)。
                    "comment": payload.get("comment", ""),
                    "submitter": payload.get("submitter", ""),
                    "assignee": payload.get("assignee", ""),
                    "fields": payload.get("fields") or [],
                    "field_count": payload.get("field_count"),
                    "artifact_count": payload.get("artifact_count"),
                    "at": created_at,
                }
            )

    for span in spans.values():
        _finalize_span(span)

    ordered = sorted(
        spans.values(),
        key=lambda item: (item["started_at"] is None, item["started_at"] or 0.0),
    )
    recovered_nodes = [
        span["node_id"]
        for span in ordered
        if span["replayed"]
        or span["start_count"] > 1
        or span["disposition"] == "recovered_after_restart"
    ]

    return {
        "run_id": run_id,
        "plan_id": run.get("plan_id"),
        "status": run.get("status"),
        "created_at": run.get("created_at"),
        "completed_at": run.get("completed_at"),
        "wall_clock_ms": _wall_clock_ms(run, timeline),
        "totals": _totals(ordered),
        "recovery": {
            "recovered_events": recovery_events,
            "recovered_nodes": recovered_nodes,
        },
        "hitl": hitl,
        "spans": ordered,
        "timeline": timeline,
    }


def _init_spans(node_rows: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    spans: dict[str, dict[str, Any]] = {}
    for node_id, row in node_rows.items():
        output = row.get("output") or {}
        meta = output.get("meta", {}) if isinstance(output, dict) else {}
        # meta.executor 由 human_submission_to_output 打上("human"),AI/Mock 走 runtime 字段。
        # 汇总时把两者归一化到 executor,让度量能一眼看出这条 span 是人干的还是 Agent 干的。
        executor = str(meta.get("executor") or meta.get("runtime") or "").strip() or "unknown"
        spans[node_id] = {
            "node_id": node_id,
            "status": row.get("execution_status"),
            "disposition": row.get("disposition", "none"),
            "attempt_count": row.get("attempt_count", 0),
            "attempt_id": row.get("node_attempt_id"),
            "runtime": meta.get("runtime"),
            "executor": executor,
            "assignee": meta.get("assignee"),
            "submitter": meta.get("submitter"),
            "hitl_request_id": meta.get("hitl_request_id"),
            "started_at": None,
            "ended_at": None,
            "duration_ms": None,
            "span_status": None,
            "start_count": 0,
            "replayed": False,
            "tokens": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "rounds": 0},
            "tool_calls": [],
            "checkpoint_id": None,
            "warnings": list(output.get("warnings", []) if isinstance(output, dict) else []),
        }
    return spans


def _finalize_span(span: dict[str, Any]) -> None:
    if span["started_at"] is not None and span["ended_at"] is not None:
        span["duration_ms"] = max(0, int((span["ended_at"] - span["started_at"]) * 1000))


def _totals(spans: list[dict[str, Any]]) -> dict[str, Any]:
    by_status: dict[str, int] = {}
    by_executor: dict[str, int] = {}
    prompt = completion = total = rounds = tool_calls = tool_calls_failed = 0
    node_runtime_ms = 0
    human_runtime_ms = 0
    agent_runtime_ms = 0
    for span in spans:
        status = span["status"] or "UNKNOWN"
        by_status[status] = by_status.get(status, 0) + 1
        executor = span.get("executor") or "unknown"
        by_executor[executor] = by_executor.get(executor, 0) + 1
        tokens = span["tokens"]
        prompt += tokens["prompt_tokens"]
        completion += tokens["completion_tokens"]
        total += tokens["total_tokens"]
        rounds += tokens["rounds"]
        for call in span["tool_calls"]:
            tool_calls += 1
            if call.get("status") == "error":
                tool_calls_failed += 1
        if span["duration_ms"] is not None:
            node_runtime_ms += span["duration_ms"]
            if executor == "human":
                human_runtime_ms += span["duration_ms"]
            else:
                agent_runtime_ms += span["duration_ms"]
    return {
        "nodes": len(spans),
        "by_status": by_status,
        # 人和 Agent 的执行占比,便于回答"这个 Run 里人干了多少、Agent 干了多少"。
        "by_executor": by_executor,
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": total,
        "llm_rounds": rounds,
        "tool_calls": tool_calls,
        "tool_calls_failed": tool_calls_failed,
        # Sum of per-node compute time; exceeds wall_clock_ms when nodes run in parallel.
        "node_runtime_ms": node_runtime_ms,
        "human_runtime_ms": human_runtime_ms,
        "agent_runtime_ms": agent_runtime_ms,
    }


def _wall_clock_ms(run: dict[str, Any], timeline: list[dict[str, Any]]) -> int | None:
    start = run.get("created_at")
    if start is None:
        return None
    end = run.get("completed_at")
    if end is None and timeline:
        end = timeline[-1]["created_at"]
    if end is None:
        return None
    return max(0, int((end - start) * 1000))
