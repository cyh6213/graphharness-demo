"""Deterministic context assembly for live node execution.

Implements the priority ladder from《节点上下文传递方案-v2.md》§5.1/§5.3 so a node
receives the *minimum complete* information instead of a raw JSON dump of every
upstream output:

    P0  安全规则 / 用户硬约束 / 当前节点任务   —— 永不裁剪
    P1  直接依赖结果 + 所需 Artifact 引用     —— 必须保留（逐项确定性压缩）
    P2  轻量 DAG 概览 + 风险信息              —— 过长时压缩
    P3  证据说明                             —— 保留引用、压缩正文
    P4  工具 / Skill 描述（当前节点候选）      —— 由 runtime 注入
    P5  主动查询结果                          —— 由 context_query 注入

The builder is **pure / deterministic**: identical inputs produce byte-identical
text, so replays and checkpoint restores stay reproducible. Large fields are not
inlined — they are referenced (see ``context_get``) with their original size so a
node can pull the full body on demand rather than paying for it by default.

No tokenizer is bundled with the stdlib prototype, so budgets are expressed in
characters as a deterministic proxy for the token budget the design describes.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

# Deterministic char budgets (tokenizer-free proxy for the §5.3 token ladder).
DEFAULT_SUMMARY_CHARS = 300
DEFAULT_RESULT_CHARS = 1200
DEFAULT_LIST_ITEMS = 10
DEFAULT_ITEM_CHARS = 200
DEFAULT_TOTAL_CHARS = 8000

_STATUS_ICON = {
    "SUCCEEDED": "✅",
    "SUCCESS": "✅",
    "PARTIAL": "◐",
    "FAILED": "❌",
    "SKIPPED": "⏭",
    "CANCELLED": "🚫",
    "RUNNING": "▶",
    "WAITING_HUMAN": "⏳",
    "PENDING": "…",
}


@dataclass
class ContextBudget:
    """Per-part char budgets. Small enough to keep prompts lean, generous enough
    to carry a full 7-node DAG plus a couple of upstream results uncompressed."""

    total_chars: int = DEFAULT_TOTAL_CHARS
    summary_chars: int = DEFAULT_SUMMARY_CHARS
    result_chars: int = DEFAULT_RESULT_CHARS
    list_items: int = DEFAULT_LIST_ITEMS
    item_chars: int = DEFAULT_ITEM_CHARS


@dataclass
class _Section:
    priority: int          # P0=0 .. P5=5; lower is kept first
    label: str
    body: str
    droppable: bool = True  # P0/P1 sections are never dropped, only compressed


# --------------------------------------------------------------------------- #
# Deterministic compression helpers
# --------------------------------------------------------------------------- #
def _truncate(text: Any, limit: int) -> tuple[str, bool]:
    """Cap a string to ``limit`` chars, tagging the original length when cut."""
    text = str(text or "").strip()
    if len(text) <= limit:
        return text, False
    return text[:limit].rstrip() + f"…[已截断/共{len(text)}字]", True


def _cap_list(items: list[Any], budget: ContextBudget) -> tuple[list[str], int]:
    """Keep at most ``list_items`` entries, each capped to ``item_chars``.

    Returns the capped list and the number of dropped entries so the caller can
    surface an honest "还有 N 项省略" marker instead of silently losing risk info.
    """
    kept: list[str] = []
    for item in items[: budget.list_items]:
        text, _ = _truncate(item if isinstance(item, str) else json.dumps(item, ensure_ascii=False), budget.item_chars)
        kept.append(text)
    dropped = max(0, len(items) - budget.list_items)
    return kept, dropped


def _shrink_result(result: dict[str, Any], budget: ContextBudget) -> tuple[Any, bool]:
    """Fold oversized ``result`` leaves into refs while keeping the shape readable.

    A compact result passes through untouched. Once serialized length exceeds the
    budget, each large top-level value is replaced with a ``<large:…>`` marker that
    points the node at ``context_get`` — the body is stored, never dropped.
    """
    raw = json.dumps(result, ensure_ascii=False)
    if len(raw) <= budget.result_chars:
        return result, False
    if not isinstance(result, dict):
        text, _ = _truncate(raw, budget.result_chars)
        return text, True
    shrunk: dict[str, Any] = {}
    for key, value in result.items():
        serialized = json.dumps(value, ensure_ascii=False)
        if len(serialized) > budget.item_chars:
            shrunk[key] = f"<large:{len(serialized)}字/已折叠·用 context_get 读取 result.{key}>"
        else:
            shrunk[key] = value
    return shrunk, True


# --------------------------------------------------------------------------- #
# Section builders (one per priority band)
# --------------------------------------------------------------------------- #
def _dependency_section(dependencies: list[dict[str, Any]], budget: ContextBudget) -> _Section:
    """P1 — every direct dependency's status/summary/result/warnings/unresolved.

    The old code passed only ``summary`` + ``result``; the design requires the
    full contract so a node can see partial-success, risks and open items.
    """
    if not dependencies:
        body = "（无直接依赖）"
        return _Section(priority=1, label="直接依赖结果", body=body, droppable=False)

    blocks: list[str] = []
    for dep in dependencies:
        node_id = dep.get("node_id", "?")
        name = dep.get("node_name") or node_id
        role = dep.get("role") or "Agent"
        status = str(dep.get("status") or dep.get("execution_status") or "UNKNOWN").upper()
        icon = _STATUS_ICON.get(status, "•")
        summary, _ = _truncate(dep.get("summary", ""), budget.summary_chars)
        lines = [f"▸ {node_id}「{name}」[{icon}{status}] · {role}"]
        if summary:
            lines.append(f"  摘要: {summary}")
        result, shrunk = _shrink_result(dep.get("result", {}) or {}, budget)
        if result:
            marker = "（大字段已引用化）" if shrunk else ""
            lines.append(f"  结果{marker}: {json.dumps(result, ensure_ascii=False)}")
        warnings, w_dropped = _cap_list(list(dep.get("warnings", []) or []), budget)
        if warnings:
            tail = f"（+{w_dropped}项省略）" if w_dropped else ""
            lines.append(f"  ⚠ 警告{tail}: " + "; ".join(warnings))
        unresolved, u_dropped = _cap_list(list(dep.get("unresolved", []) or []), budget)
        if unresolved:
            tail = f"（+{u_dropped}项省略）" if u_dropped else ""
            lines.append(f"  ⛳ 未决{tail}: " + "; ".join(unresolved))
        blocks.append("\n".join(lines))
    return _Section(priority=1, label="直接依赖结果", body="\n".join(blocks), droppable=False)


def _overview_section(overview: dict[str, Any], budget: ContextBudget) -> _Section | None:
    """P2 — a lightweight DAG overview so a node knows where it sits in the plan."""
    if not overview:
        return None
    goal, _ = _truncate(overview.get("goal", ""), budget.summary_chars)
    nodes = overview.get("nodes", []) or []
    edges = overview.get("edges", []) or []
    current = overview.get("current")
    succ: dict[str, list[str]] = {}
    for edge in edges:
        succ.setdefault(edge.get("source"), []).append(edge.get("target"))
    lines: list[str] = []
    if goal:
        lines.append(f"工作流目标: {goal}")
    lines.append(f"节点总数: {len(nodes)}")
    for node in nodes:
        nid = node.get("id")
        icon = _STATUS_ICON.get(str(node.get("status", "")).upper(), "")
        marker = "▷当前 " if nid == current else ""
        downstream = "→ " + ", ".join(succ.get(nid, [])) if succ.get(nid) else "→ (终点)"
        lines.append(f"  {marker}{nid}({node.get('type', 'AGENT')}){icon} {downstream}")
    return _Section(priority=2, label="DAG 概览", body="\n".join(lines))


def _evidence_section(dependencies: list[dict[str, Any]], budget: ContextBudget) -> _Section | None:
    """P3 — evidence *references* only (tool calls etc.), never raw tool payloads."""
    refs: list[str] = []
    for dep in dependencies:
        for item in dep.get("evidence", []) or []:
            if isinstance(item, dict):
                kind = item.get("type", "ref")
                label = item.get("tool_name") or item.get("ref") or item.get("path") or ""
                status = item.get("status", "")
                refs.append(f"[{kind}] {label} {status}".strip())
            else:
                refs.append(str(item))
    if not refs:
        return None
    kept, dropped = _cap_list(refs, budget)
    tail = f"（+{dropped}项省略，用 context_get 取回）" if dropped else ""
    return _Section(priority=3, label=f"证据引用{tail}", body="\n".join(f"  · {r}" for r in kept))


# --------------------------------------------------------------------------- #
# Public API
# --------------------------------------------------------------------------- #
def build_node_context(
    dependencies: list[dict[str, Any]],
    overview: dict[str, Any] | None = None,
    extra_sections: list[tuple[int, str, str]] | None = None,
    budget: ContextBudget | None = None,
) -> tuple[str, dict[str, Any]]:
    """Assemble the upstream-context text a node sees, by priority and budget.

    ``dependencies`` is the ordered list of direct-dependency NodeOutputs (each a
    dict with node_id/node_name/role/status/summary/result/warnings/unresolved/
    evidence). ``overview`` carries goal + DAG topology. ``extra_sections`` lets
    the runtime inject P4/P5 material (tool descriptions, query hits).

    Returns ``(text, stats)``. ``stats`` powers a ``context.injected`` Trace event
    so injection is observable: which sections were kept/compressed/dropped and
    the final char count.
    """
    budget = budget or ContextBudget()
    sections: list[_Section] = [_dependency_section(dependencies, budget)]
    overview_section = _overview_section(overview or {}, budget)
    if overview_section:
        sections.append(overview_section)
    evidence_section = _evidence_section(dependencies, budget)
    if evidence_section:
        sections.append(evidence_section)
    for priority, label, body in extra_sections or []:
        sections.append(_Section(priority=priority, label=label, body=body))

    # Highest priority first; within a priority keep the declared order stable.
    sections.sort(key=lambda s: s.priority)

    included: list[str] = []
    kept_labels: list[str] = []
    dropped_labels: list[str] = []
    used = 0
    for section in sections:
        rendered = f"【{section.label}】\n{section.body}"
        cost = len(rendered) + 2  # +2 for the joining blank line
        if used + cost <= budget.total_chars or not section.droppable:
            included.append(rendered)
            kept_labels.append(section.label)
            used += cost
        else:
            remaining = budget.total_chars - used
            if remaining > 120:  # room for a meaningfully truncated tail
                truncated, _ = _truncate(rendered, remaining)
                included.append(truncated)
                kept_labels.append(section.label + "(截断)")
                used += len(truncated)
            else:
                dropped_labels.append(section.label)

    text = "\n\n".join(included)
    stats = {
        "total_chars": len(text),
        "budget_chars": budget.total_chars,
        "sections_kept": kept_labels,
        "sections_dropped": dropped_labels,
        "dependency_count": len(dependencies),
        "trimmed": bool(dropped_labels) or any("(截断)" in label for label in kept_labels),
    }
    return text, stats
