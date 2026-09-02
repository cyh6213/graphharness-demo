"""Five-level provenance tree (Run → Plan → Node → Round → Tool).

``trace.py`` flattens the append-only event log into a per-node summary. That is
enough for a Gantt chart but loses the nesting that makes a trace explorable:
which LLM *round* inside a node attempt issued which *tool* call, and how tokens
and latency roll up level by level.

This module reconstructs that hierarchy **read-only** from the very same events
the scheduler/runtime already emit:

* ``trace.span.started`` / ``trace.span.ended``  → node spans (+ attempt id)
* ``token.usage`` (carries ``round=N``)           → round spans under a node
* ``toolcall.started`` / ``toolcall.finished``    → tool spans under a round
* ``checkpoint.saved`` / ``run.recovered``        → checkpoint + replay lineage

The associativity rule that recovers Round→Tool parentage: a ``token.usage`` with
``round=N`` opens round N; every ``toolcall.*`` seen afterwards (until the next
``token.usage`` for the same node attempt) belongs to round N. This mirrors the
runtime's own loop in ``AgentRuntime.run_node``.

Nothing here runs on the scheduler hot path; it is pure aggregation over history.
"""

from __future__ import annotations

from typing import Any

from repository import Repository

_EVENT_FETCH_LIMIT = 100_000


def build_run_trace_tree(repository: Repository, run_id: str) -> dict[str, Any] | None:
    """Reconstruct the five-level span tree for ``run_id``.

    Returns ``None`` when the run is unknown so the caller can emit a 404.
    The shape is a single Run root whose ``children`` are Plan → Node → Round →
    Tool spans; every span carries ``span_kind``, timing, token and status roll-ups.
    """
    run = repository.get_run(run_id)
    if not run:
        return None

    events = repository.list_events(run_id, limit=_EVENT_FETCH_LIMIT)  # oldest -> newest
    node_rows = {node["node_id"]: node for node in run.get("nodes", [])}

    # Node spans keyed by node_id; each keeps an ordered list of round spans and,
    # per active attempt, a pointer to the round currently accepting tool calls.
    nodes: dict[str, dict[str, Any]] = {
        node_id: _new_node_span(node_id, row) for node_id, row in node_rows.items()
    }
    open_round: dict[str, dict[str, Any]] = {}  # node_id -> current round span
    tool_index: dict[str, dict[str, Any]] = {}  # tool_call_id -> tool span
    recovered_at: float | None = None

    for event in events:
        etype = event["event_type"]
        payload = event.get("payload", {}) or {}
        at = event["created_at"]
        node_id = payload.get("node_id")
        node = nodes.get(node_id) if node_id else None

        if etype == "run.recovered":
            recovered_at = at
        elif etype == "trace.span.started" and node is not None:
            node["start_count"] += 1
            if node["started_at"] is None or at < node["started_at"]:
                node["started_at"] = at
            node["attempt_id"] = payload.get("attempt_id") or node["attempt_id"]
            if recovered_at is not None and at >= recovered_at:
                node["replayed"] = True
            open_round.pop(node_id, None)  # a fresh attempt starts a fresh round chain
        elif etype == "trace.span.ended" and node is not None:
            if node["ended_at"] is None or at > node["ended_at"]:
                node["ended_at"] = at
            node["span_status"] = payload.get("status") or node["span_status"]
        elif etype == "token.usage" and node is not None:
            round_span = _new_round_span(node_id, payload, at)
            node["children"].append(round_span)
            open_round[node_id] = round_span
        elif etype == "toolcall.started" and node is not None:
            parent = open_round.get(node_id) or _implicit_round(node, node_id, at)
            tool_span = _new_tool_span(node_id, payload, at)
            parent["children"].append(tool_span)
            tool_index[payload.get("tool_call_id") or f"tc_{id(tool_span)}"] = tool_span
        elif etype == "toolcall.finished":
            tool_span = tool_index.get(payload.get("tool_call_id"))
            if tool_span is not None:
                tool_span["ended_at"] = at
                tool_span["status"] = payload.get("status") or tool_span["status"]
                tool_span["duration_ms"] = payload.get("duration_ms")
        elif etype == "checkpoint.saved" and node is not None:
            node["checkpoint_id"] = payload.get("checkpoint_id")

    node_spans = sorted(
        nodes.values(),
        key=lambda span: (span["started_at"] is None, span["started_at"] or 0.0),
    )
    for span in node_spans:
        _finalize_node(span)

    plan_span = _new_plan_span(run, node_spans)
    run_span = _new_run_span(run, [plan_span])
    _roll_up(run_span)

    return {
        "run_id": run_id,
        "generated_kind": "five_level_tree",
        "levels": ["run", "plan", "node", "round", "tool"],
        "tree": run_span,
        "totals": run_span["rollup"],
    }


# -- span constructors --------------------------------------------------- #
def _new_run_span(run: dict[str, Any], children: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "span_id": f"run::{run['run_id']}",
        "span_kind": "run",
        "label": run["run_id"],
        "status": run.get("status"),
        "started_at": run.get("created_at"),
        "ended_at": run.get("completed_at"),
        "children": children,
    }


def _new_plan_span(run: dict[str, Any], children: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "span_id": f"plan::{run.get('plan_id')}",
        "span_kind": "plan",
        "label": run.get("plan_name") or run.get("plan_id") or "plan",
        "status": run.get("status"),
        "started_at": run.get("created_at"),
        "ended_at": run.get("completed_at"),
        "children": children,
    }


def _new_node_span(node_id: str, row: dict[str, Any]) -> dict[str, Any]:
    output = row.get("output") or {}
    meta = output.get("meta", {}) if isinstance(output, dict) else {}
    return {
        "span_id": f"node::{node_id}",
        "span_kind": "node",
        "label": row.get("name") or node_id,
        "node_id": node_id,
        "status": row.get("execution_status"),
        "disposition": row.get("disposition", "none"),
        "runtime": meta.get("runtime"),
        "attempt_id": row.get("node_attempt_id"),
        "attempt_count": row.get("attempt_count", 0),
        "started_at": None,
        "ended_at": None,
        "duration_ms": None,
        "span_status": None,
        "start_count": 0,
        "replayed": False,
        "checkpoint_id": None,
        "warnings": list(output.get("warnings", []) if isinstance(output, dict) else []),
        "children": [],
    }


def _new_round_span(node_id: str, payload: dict[str, Any], at: float) -> dict[str, Any]:
    round_no = int(payload.get("round", 0) or 0)
    prompt = int(payload.get("prompt_tokens", 0) or 0)
    completion = int(payload.get("completion_tokens", 0) or 0)
    total = int(payload.get("total_tokens", 0) or 0) or (prompt + completion)
    return {
        "span_id": f"round::{node_id}::{payload.get('attempt_id') or 'a'}::{round_no}",
        "span_kind": "round",
        "label": f"LLM round {round_no}",
        "round": round_no,
        "node_id": node_id,
        "status": "SUCCEEDED",
        "started_at": at,
        "ended_at": at,
        "tokens": {"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": total},
        "children": [],
    }


def _implicit_round(node: dict[str, Any], node_id: str, at: float) -> dict[str, Any]:
    """Tool call arrived without a preceding ``token.usage`` (e.g. mock paths).

    Materialise a synthetic round-0 container so the tool still has a parent.
    """
    synthetic = _new_round_span(node_id, {"round": 0, "attempt_id": node.get("attempt_id")}, at)
    synthetic["label"] = "round (implicit)"
    node["children"].append(synthetic)
    return synthetic


def _new_tool_span(node_id: str, payload: dict[str, Any], at: float) -> dict[str, Any]:
    return {
        "span_id": f"tool::{payload.get('tool_call_id')}",
        "span_kind": "tool",
        "label": payload.get("tool_name") or "tool",
        "node_id": node_id,
        "tool_call_id": payload.get("tool_call_id"),
        "status": "RUNNING",
        "started_at": at,
        "ended_at": None,
        "duration_ms": None,
        "children": [],
    }


# -- finalisation & roll-up --------------------------------------------- #
def _finalize_node(span: dict[str, Any]) -> None:
    if span["started_at"] is not None and span["ended_at"] is not None:
        span["duration_ms"] = max(0, int((span["ended_at"] - span["started_at"]) * 1000))


def _roll_up(span: dict[str, Any]) -> dict[str, Any]:
    """Post-order accumulate tokens / tool counts / rounds up the tree."""
    roll = {
        "prompt_tokens": 0,
        "completion_tokens": 0,
        "total_tokens": 0,
        "llm_rounds": 0,
        "tool_calls": 0,
        "tool_calls_failed": 0,
        "nodes": 0,
    }
    kind = span["span_kind"]
    if kind == "round":
        tokens = span.get("tokens", {})
        roll["prompt_tokens"] += tokens.get("prompt_tokens", 0)
        roll["completion_tokens"] += tokens.get("completion_tokens", 0)
        roll["total_tokens"] += tokens.get("total_tokens", 0)
        roll["llm_rounds"] += 1
    elif kind == "tool":
        roll["tool_calls"] += 1
        if span.get("status") == "error":
            roll["tool_calls_failed"] += 1
    elif kind == "node":
        roll["nodes"] += 1

    for child in span.get("children", []):
        child_roll = _roll_up(child)
        for key in roll:
            roll[key] += child_roll[key]

    span["rollup"] = roll
    return roll
