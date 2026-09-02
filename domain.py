"""GraphHarness core domain contracts.

This prototype intentionally uses only the Python standard library so it can
run without external services. The contracts map directly to the backend
blueprint and can later be moved to a production service unchanged in spirit.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from typing import Any


TERMINAL_NODE_STATUSES = {"SUCCEEDED", "FAILED", "SKIPPED", "CANCELLED"}
NODE_TYPES = {"START", "AGENT", "REVIEW", "HUMAN", "TOOL", "MERGE"}

# HITL 输入字段的类型词表。人作为子 Agent 时,一个字段就是它交付契约的一个槽位。
HUMAN_FIELD_KINDS = {"text", "markdown", "enum", "number", "boolean", "artifact", "json"}


@dataclass(frozen=True)
class Edge:
    source: str
    target: str


# Failure-governance ladder. Each policy is the terminal action taken *after*
# a node's automatic retries (``max_retries``) are exhausted:
#   retry        L1 only  — retry then, if still failing, fail the run (== terminate)
#   circuit_break L2 — count toward the run breaker; trip it once the run's failure
#                       budget is spent, cancelling the still-pending frontier
#   degrade      L3 — skip this node and let independent downstream work continue
#   dead_letter  L4 — park the node (with context) in the DLQ for later replay,
#                     then fail the run
#   terminate    L5 — abort the whole run immediately (legacy default behaviour)
FAIL_POLICIES = {"retry", "circuit_break", "degrade", "dead_letter", "terminate"}


@dataclass
class Node:
    node_id: str
    name: str
    node_type: str = "AGENT"
    role: str = "Mock Agent"
    agent_id: str = ""
    tool_id: str = ""
    input_schema: dict[str, Any] = field(default_factory=dict)
    output_schema: dict[str, Any] = field(default_factory=dict)
    mock_duration_ms: int = 300
    mock_result: dict[str, Any] = field(default_factory=dict)
    condition: dict[str, Any] | None = None
    fail_policy: str = "terminate"
    # Failure-governance knobs (all optional; sensible defaults keep old plans working).
    max_retries: int = 0
    retry_backoff_ms: int = 200
    critical: bool = True
    # Deterministic failure injection for demos/tests: fail the first N attempts.
    mock_fail_times: int = 0
    # Live-runtime fields (used by AgentRuntime; ignored by the Mock executor).
    prompt: str = ""
    system_prompt: str = ""
    # Workspace/Git fields (§2.1/§7). Optional so old plans keep validating.
    writable: bool = True                              # false → read-only node, no branch/worktree
    workspace_paths: list[str] = field(default_factory=list)  # files this node is allowed to touch
    # Mock file writes for the workspace demo — {path: content} materialised into
    # the node's worktree before ``commit_node`` is called.
    mock_writes: dict[str, str] = field(default_factory=dict)
    # HITL 契约(仅 HUMAN 节点使用):把"人"当作子 Agent,声明它必须交付什么。
    #   assignee:      角色/人的标签(RD_LEAD、qualification_owner 等)
    #   instructions:  给人的任务说明(等价于 Agent 的 prompt)
    #   fields:        输出契约,每项 {name, kind, label, required, enum, hint, max_chars}
    # 空 fields 时退化为审批语义(只交一个 decision)。
    human_spec: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "Node":
        policy = str(raw.get("fail_policy", "terminate"))
        return cls(
            node_id=raw["node_id"],
            name=raw.get("name", raw["node_id"]),
            node_type=raw.get("node_type", "AGENT"),
            role=raw.get("role", "Mock Agent"),
            agent_id=str(raw.get("agent_id", raw.get("agent", "")) or ""),
            tool_id=str(raw.get("tool_id", raw.get("tool", "")) or ""),
            input_schema=dict(raw.get("input_schema", {}) or {}),
            output_schema=dict(raw.get("output_schema", {}) or {}),
            mock_duration_ms=int(raw.get("mock_duration_ms", 300)),
            mock_result=raw.get("mock_result", {}),
            condition=raw.get("condition"),
            fail_policy=policy if policy in FAIL_POLICIES else "terminate",
            max_retries=max(0, int(raw.get("max_retries", 0))),
            retry_backoff_ms=max(0, int(raw.get("retry_backoff_ms", 200))),
            critical=bool(raw.get("critical", True)),
            mock_fail_times=max(0, int(raw.get("mock_fail_times", 0))),
            prompt=str(raw.get("prompt", "")),
            system_prompt=str(raw.get("system_prompt", "")),
            writable=bool(raw.get("writable", True)),
            workspace_paths=list(raw.get("workspace_paths", []) or []),
            mock_writes=dict(raw.get("mock_writes", {}) or {}),
            human_spec=dict(raw.get("human_spec", {}) or {}),
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class Plan:
    plan_id: str
    version: int
    name: str
    nodes: list[Node]
    edges: list[Edge]

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "Plan":
        return cls(
            plan_id=raw["plan_id"],
            version=int(raw.get("version", 1)),
            name=raw.get("name", raw["plan_id"]),
            nodes=[Node.from_dict(node) for node in raw["nodes"]],
            edges=[
                Edge(source=edge["source"], target=edge["target"])
                for edge in raw.get("edges", [])
            ],
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan_id": self.plan_id,
            "version": self.version,
            "name": self.name,
            "nodes": [node.to_dict() for node in self.nodes],
            "edges": [asdict(edge) for edge in self.edges],
        }

    def validate(self) -> list[str]:
        """Validate node references and use Kahn's algorithm to detect cycles."""
        errors: list[str] = []
        node_ids = [node.node_id for node in self.nodes]
        unique_ids = set(node_ids)
        if len(unique_ids) != len(node_ids):
            errors.append("node_id must be unique")

        for node in self.nodes:
            if node.node_type not in NODE_TYPES:
                errors.append(f"node {node.node_id}: unknown node_type {node.node_type}")
            if node.mock_duration_ms < 0:
                errors.append(f"node {node.node_id}: mock_duration_ms must be non-negative")
            if node.fail_policy not in FAIL_POLICIES:
                errors.append(f"node {node.node_id}: unknown fail_policy {node.fail_policy}")
            if node.max_retries < 0:
                errors.append(f"node {node.node_id}: max_retries must be non-negative")

        indegree = {node_id: 0 for node_id in unique_ids}
        outgoing = {node_id: [] for node_id in unique_ids}
        for edge in self.edges:
            if edge.source not in unique_ids or edge.target not in unique_ids:
                errors.append(f"edge {edge.source}->{edge.target}: node does not exist")
                continue
            if edge.source == edge.target:
                errors.append(f"edge {edge.source}->{edge.target}: self cycle")
                continue
            indegree[edge.target] += 1
            outgoing[edge.source].append(edge.target)

        ready = [node_id for node_id, degree in indegree.items() if degree == 0]
        visited = 0
        while ready:
            current = ready.pop()
            visited += 1
            for successor in outgoing[current]:
                indegree[successor] -= 1
                if indegree[successor] == 0:
                    ready.append(successor)
        if visited != len(unique_ids):
            errors.append("DAG contains a cycle")
        return errors


@dataclass
class ArtifactRef:
    """A reference to a large produced artifact (§4.1), never its full body.

    The body lives in the Artifact store (see ``repository.save_artifact``); the
    NodeOutput only carries a locator so downstream context stays lean and the
    content is pulled on demand via ``context_get``.
    """

    path: str
    type: str = "blob"          # code | doc | report | data | blob
    ref: str = ""               # state://... locator into the artifact store
    commit_sha: str = ""        # workspace version this artifact belongs to
    description: str = ""
    size: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# NodeOutput.status is a small closed vocabulary so downstream routing/branching
# never has to guess from free text (§4.1).
NODE_OUTPUT_STATUSES = {"success", "partial", "failed"}

# Size budgets for structured output (§4.2 "结构化输出" + §5.3). Fields larger
# than these are a smell: big bodies belong in artifacts, not inline output.
MAX_SUMMARY_CHARS = 2000
MAX_RESULT_CHARS = 20000
MAX_LIST_ITEMS = 50


@dataclass
class NodeOutput:
    status: str
    summary: str
    result: dict[str, Any]
    evidence: list[dict[str, Any]] = field(default_factory=list)
    unresolved: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    artifacts: list[dict[str, Any]] = field(default_factory=list)
    meta: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def validate(self) -> list[str]:
        """Structural checks for the output contract (§4). Non-throwing: returns
        a list of human-readable problems so callers decide how strict to be."""
        errors: list[str] = []
        if self.status not in NODE_OUTPUT_STATUSES:
            errors.append(f"status must be one of {sorted(NODE_OUTPUT_STATUSES)}, got {self.status!r}")
        if not isinstance(self.result, dict):
            errors.append("result must be an object")
        if not isinstance(self.summary, str):
            errors.append("summary must be a string")
        if len(self.summary or "") > MAX_SUMMARY_CHARS:
            errors.append(f"summary exceeds {MAX_SUMMARY_CHARS} chars (put big bodies in artifacts)")
        try:
            result_len = len(json.dumps(self.result, ensure_ascii=False))
            if result_len > MAX_RESULT_CHARS:
                errors.append(f"result exceeds {MAX_RESULT_CHARS} chars (reference it via artifacts)")
        except (TypeError, ValueError):
            errors.append("result is not JSON-serializable")
        for name in ("evidence", "unresolved", "warnings", "artifacts"):
            value = getattr(self, name)
            if not isinstance(value, list):
                errors.append(f"{name} must be a list")
            elif len(value) > MAX_LIST_ITEMS:
                errors.append(f"{name} exceeds {MAX_LIST_ITEMS} items")
        return errors

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "NodeOutput":
        return cls(
            status=str(raw.get("status", "success")),
            summary=str(raw.get("summary", "")),
            result=raw.get("result", {}) or {},
            evidence=list(raw.get("evidence", []) or []),
            unresolved=list(raw.get("unresolved", []) or []),
            warnings=list(raw.get("warnings", []) or []),
            artifacts=list(raw.get("artifacts", []) or []),
            meta=dict(raw.get("meta", {}) or {}),
        )


# --------------------------------------------------------------------------- #
# Human-as-sub-Agent 契约
# --------------------------------------------------------------------------- #
def normalize_human_spec(raw: dict[str, Any] | None) -> dict[str, Any]:
    """把节点声明的 human_spec 规范化,填齐默认值并淘汰非法字段。

    产出的字典是"人这个子 Agent 的输入 schema + 输出契约"两件套:
      · 输入:instructions(相当于 prompt)、assignee、context_note
      · 输出:fields = 一组字段,每个字段是一个必填/可填的产物槽位

    fields 为空时视为"纯审批"节点,自动补一个 enum 字段 ``decision``,兼容旧流程。
    """
    raw = raw or {}
    assignee = str(raw.get("assignee") or "").strip() or "human"
    instructions = str(raw.get("instructions") or "").strip()
    fields_raw = raw.get("fields") or []
    if not isinstance(fields_raw, list):
        fields_raw = []
    fields: list[dict[str, Any]] = []
    seen_names: set[str] = set()
    for entry in fields_raw:
        if not isinstance(entry, dict):
            continue
        name = str(entry.get("name") or "").strip()
        if not name or name in seen_names:
            continue
        kind = str(entry.get("kind") or "text").strip().lower()
        if kind not in HUMAN_FIELD_KINDS:
            kind = "text"
        field_def: dict[str, Any] = {
            "name": name,
            "kind": kind,
            "label": str(entry.get("label") or name),
            "required": bool(entry.get("required", False)),
            "hint": str(entry.get("hint") or ""),
        }
        if kind == "enum":
            options = [str(x) for x in (entry.get("enum") or []) if str(x).strip()]
            field_def["enum"] = options
        if kind in {"text", "markdown"}:
            field_def["max_chars"] = int(entry.get("max_chars") or MAX_RESULT_CHARS)
        if kind == "artifact":
            field_def["multiple"] = bool(entry.get("multiple", False))
            field_def["accept"] = str(entry.get("accept") or "")
        if entry.get("default") is not None:
            field_def["default"] = entry["default"]
        fields.append(field_def)
        seen_names.add(name)
    if not fields:
        fields = [{
            "name": "decision",
            "kind": "enum",
            "label": "审批决定",
            "required": True,
            "enum": ["approve", "reject"],
            "hint": "空 fields 契约的兼容项:approve 视为节点成功,reject 视为失败。",
        }]
    return {
        "assignee": assignee,
        "instructions": instructions,
        "fields": fields,
    }


def validate_human_submission(
    spec: dict[str, Any], submission: dict[str, Any] | None,
) -> list[str]:
    """按 spec.fields 检查用户交上来的 values,返回可读错误列表(空 = 通过)。"""
    errors: list[str] = []
    values = (submission or {}).get("values") or {}
    if not isinstance(values, dict):
        return ["submission.values must be an object"]
    for field_def in spec.get("fields", []) or []:
        name = field_def["name"]
        kind = field_def["kind"]
        required = bool(field_def.get("required"))
        value = values.get(name)
        missing = value is None or (isinstance(value, str) and not value.strip()) or (
            isinstance(value, list) and not value
        )
        if missing:
            if required:
                errors.append(f"字段 {name} 必填")
            continue
        if kind == "enum":
            options = field_def.get("enum") or []
            if str(value) not in options:
                errors.append(f"字段 {name} 必须是 {options} 之一")
        elif kind == "number":
            try:
                float(value)
            except (TypeError, ValueError):
                errors.append(f"字段 {name} 必须是数字")
        elif kind == "boolean":
            if not isinstance(value, bool):
                errors.append(f"字段 {name} 必须是 true/false")
        elif kind in {"text", "markdown"}:
            limit = int(field_def.get("max_chars") or MAX_RESULT_CHARS)
            if isinstance(value, str) and len(value) > limit:
                errors.append(f"字段 {name} 超过 {limit} 字")
        elif kind == "artifact":
            refs = value if isinstance(value, list) else [value]
            for ref in refs:
                if not (isinstance(ref, dict) and ref.get("ref", "").startswith("state://")):
                    errors.append(f"字段 {name} 期望 artifact 引用({{ref: state://...}})")
                    break
        elif kind == "json":
            if not isinstance(value, (dict, list)):
                errors.append(f"字段 {name} 期望结构化 JSON(对象或数组)")
    return errors


def human_submission_to_output(
    node_id: str,
    spec: dict[str, Any],
    submission: dict[str, Any],
    request_id: str,
    submitter: str,
) -> NodeOutput:
    """把人的一次提交转成标准 NodeOutput,与 AI Agent 的产物在下游完全对等。

    · summary 优先取用户显式填的 summary;否则拼一句"assignee 提交了 N 项"。
    · result   全量结构化字段 → 下游 P1 依赖直接读。
    · artifacts artifact-kind 字段自动聚合到 artifacts,让 §4.1 的引用化正常工作。
    · meta.executor="human" 标记这是人 Agent 干的,和 AI 分开度量。
    """
    values = dict(submission.get("values") or {})
    summary = str(submission.get("summary") or "").strip()
    if not summary:
        summary = f"{spec.get('assignee','human')} 提交了 {len(values)} 项产物"
    artifacts: list[dict[str, Any]] = []
    for field_def in spec.get("fields", []) or []:
        if field_def["kind"] != "artifact":
            continue
        value = values.get(field_def["name"])
        if not value:
            continue
        refs = value if isinstance(value, list) else [value]
        for ref in refs:
            if isinstance(ref, dict) and ref.get("ref"):
                artifacts.append(ref)
    status = "success"
    decision = values.get("decision")
    if isinstance(decision, str) and decision.lower() in {"reject", "rejected", "no"}:
        status = "failed"
    return NodeOutput(
        status=status,
        summary=summary[:MAX_SUMMARY_CHARS],
        result=values,
        artifacts=artifacts,
        warnings=list(submission.get("warnings") or []),
        unresolved=list(submission.get("unresolved") or []),
        evidence=list(submission.get("evidence") or []),
        meta={
            "node_id": node_id,
            "executor": "human",
            "hitl_request_id": request_id,
            "assignee": spec.get("assignee"),
            "submitter": submitter,
        },
    )
