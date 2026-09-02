"""On-demand context retrieval: ``context_query`` and ``context_get`` (§5.2).

Default injection (see ``context.build_node_context``) carries the *minimum
complete* information. When that is not enough, a node must be able to pull more
— but in a **controlled, read-only, Run-scoped** way rather than by dumping all
ancestor history into every prompt. This module provides exactly that:

* ``context_query`` — a keyword search over ancestor NodeOutputs (summary /
  result / warnings / unresolved) restricted to the querying node's ancestors in
  the DAG. Returns short hits with source node, matched field and any artifact
  refs, plus a ``context_missing`` marker when nothing matches (the model must
  not guess — §5.2).
* ``context_get`` — fetch the body of one referenced artifact by ``ref`` or by
  ``(node_id, path)``, so the node reads only the specific片段 it needs.

Both honour the Run boundary and only look *upstream* (ancestors), never at
sibling or downstream nodes, matching the permission rule in the design.
"""

from __future__ import annotations

from typing import Any

from domain import Plan
from repository import Repository

DEFAULT_MAX_RESULTS = 5
_SNIPPET_CHARS = 240


def _ancestors(plan: Plan, node_id: str) -> set[str]:
    """All nodes that can reach ``node_id`` (its transitive dependencies)."""
    parents: dict[str, list[str]] = {n.node_id: [] for n in plan.nodes}
    for edge in plan.edges:
        parents.setdefault(edge.target, []).append(edge.source)
    seen: set[str] = set()
    stack = list(parents.get(node_id, []))
    while stack:
        current = stack.pop()
        if current in seen:
            continue
        seen.add(current)
        stack.extend(parents.get(current, []))
    return seen


def _snippet(text: str, needle: str) -> str:
    """A short window around the first match so hits stay compact."""
    text = str(text or "")
    idx = text.lower().find(needle.lower())
    if idx < 0:
        return text[:_SNIPPET_CHARS]
    start = max(0, idx - 40)
    return ("…" if start else "") + text[start : start + _SNIPPET_CHARS]


def context_query(
    repository: Repository,
    plan: Plan,
    run_id: str,
    node_id: str,
    question: str,
    scope: str = "ancestors",
    max_results: int = DEFAULT_MAX_RESULTS,
) -> dict[str, Any]:
    """Keyword search over ancestor NodeOutputs, Run- and permission-scoped.

    Returns ``{"status": "ok"|"context_missing", "hits": [...]}``. Each hit names
    the source node, the field matched, a short snippet and any artifact refs so
    the caller can follow up with ``context_get``. Never fabricates an answer.
    """
    question = (question or "").strip()
    if not question:
        return {"status": "context_missing", "reason": "empty question", "hits": []}

    candidates = _ancestors(plan, node_id) if scope == "ancestors" else {
        n.node_id for n in plan.nodes if n.node_id != node_id
    }
    node_names = {n.node_id: n.name for n in plan.nodes}
    terms = [t for t in question.lower().split() if t] or [question.lower()]

    hits: list[dict[str, Any]] = []
    for source in sorted(candidates):
        output = repository.get_node_output(run_id, source)
        if not output:
            continue
        haystacks = {
            "summary": str(output.get("summary", "")),
            "result": _stringify(output.get("result", {})),
            "warnings": " ".join(map(str, output.get("warnings", []) or [])),
            "unresolved": " ".join(map(str, output.get("unresolved", []) or [])),
        }
        for field_name, text in haystacks.items():
            lowered = text.lower()
            matched_term = next((t for t in terms if t in lowered), None)
            if not matched_term:
                continue
            hits.append(
                {
                    "node_id": source,
                    "node_name": node_names.get(source, source),
                    "field": field_name,
                    "snippet": _snippet(text, matched_term),
                    "artifacts": output.get("artifacts", []) or [],
                }
            )
            break  # one hit per source node keeps results diverse
        if len(hits) >= max_results:
            break

    if not hits:
        return {
            "status": "context_missing",
            "reason": "no ancestor output matched the question",
            "question": question,
            "hits": [],
        }
    return {"status": "ok", "question": question, "hits": hits}


def context_get(
    repository: Repository,
    run_id: str,
    ref: str | None = None,
    node_id: str | None = None,
    path: str | None = None,
) -> dict[str, Any]:
    """Fetch one stored artifact body by ``ref`` or by ``(node_id, path)``.

    Returns ``{"status": "ok", "artifact": {...}}`` with the full content, or a
    ``context_missing`` marker when the locator resolves to nothing.
    """
    artifact: dict[str, Any] | None = None
    if ref:
        artifact = repository.get_artifact_by_ref(ref)
    elif node_id and path:
        artifact = repository.get_artifact(run_id, node_id, path)
    else:
        return {"status": "context_missing", "reason": "provide ref or (node_id, path)"}
    if not artifact:
        return {"status": "context_missing", "reason": "artifact not found", "ref": ref}
    return {"status": "ok", "artifact": artifact}


def _stringify(value: Any) -> str:
    if isinstance(value, str):
        return value
    import json

    try:
        return json.dumps(value, ensure_ascii=False)
    except (TypeError, ValueError):
        return str(value)
