"""End-to-end checks for the context-passing upgrades (context.py, artifact
store, context_query/context_get, NodeOutput schema validation).

Runs entirely on the Mock executor + a temp SQLite DB, so no LLM is required.
"""

from __future__ import annotations

import json
import sys
import tempfile
import time
import uuid
from pathlib import Path

# The portable CPython distribution uses an isolated import path.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from context import ContextBudget, build_node_context
from context_query import context_get, context_query
from domain import NodeOutput, Plan
from events import EventBus
from repository import Repository
from scheduler import KahnScheduler


def _line(msg: str) -> None:
    print(msg)


def test_context_builder_priority_and_compression() -> None:
    deps = [
        {
            "node_id": "n1", "node_name": "解析目标", "role": "Req Agent", "status": "success",
            "summary": "s" * 500, "result": {"big": "x" * 5000, "ok": True},
            "warnings": [f"w{i}" for i in range(20)], "unresolved": ["u1"],
            "evidence": [{"type": "tool_call", "tool_name": "fs__read", "status": "ok"}],
        }
    ]
    overview = {
        "goal": "构建系统", "current": "n2",
        "nodes": [{"id": "n1", "type": "START", "status": "SUCCEEDED"},
                  {"id": "n2", "type": "AGENT", "status": "RUNNING"}],
        "edges": [{"source": "n1", "target": "n2"}],
    }
    text, stats = build_node_context(deps, overview=overview, budget=ContextBudget())
    assert "解析目标" in text, "dependency name must appear"
    assert "DAG 概览" in text, "overview section must appear"
    assert "已截断" in text or "已折叠" in text, "oversized fields must be compressed"
    assert "+10项省略" in text, "warning list must cap at 10 with honest marker"
    assert stats["dependency_count"] == 1
    _line("PASS  context builder: priority assembly + deterministic compression")


def test_context_builder_total_budget_drop() -> None:
    # P1 dependencies are never dropped (§5.3), but lower-priority sections yield
    # to the budget. Build many deps plus a droppable evidence section and assert
    # the droppable one is the first to go while P1 survives.
    deps = [
        {"node_id": f"n{i}", "node_name": f"节点{i}", "role": "A", "status": "success",
         "summary": "m" * 200, "result": {"k": "v"}, "warnings": [], "unresolved": [],
         "evidence": [{"type": "tool_call", "tool_name": f"t{i}", "status": "ok"}]}
        for i in range(30)
    ]
    text, stats = build_node_context(deps, overview={}, budget=ContextBudget(total_chars=600))
    assert "直接依赖结果" in stats["sections_kept"], "P1 dependencies are never dropped"
    assert "证据引用" in " ".join(stats["sections_dropped"]) or stats["trimmed"], \
        "lower-priority sections must yield to the budget"
    assert "m" * 201 not in text, "each dependency summary must be individually capped"
    _line("PASS  context builder: P1 preserved, lower-priority sections yield to budget")


def test_nodeoutput_validation() -> None:
    good = NodeOutput(status="success", summary="ok", result={"a": 1})
    assert good.validate() == [], "well-formed output must validate clean"
    bad = NodeOutput(status="done", summary="x" * 5000, result={"big": "y" * 30000})
    errors = bad.validate()
    assert any("status" in e for e in errors), "invalid status must be flagged"
    assert any("summary" in e for e in errors), "oversized summary must be flagged"
    assert any("result" in e for e in errors), "oversized result must be flagged"
    _line("PASS  NodeOutput schema validation: status enum + size budgets")


def _plan_with_large_output(plan_id: str) -> Plan:
    """A tiny 2-node chain; n1 emits an oversized result to trigger artifact spill."""
    return Plan.from_dict({
        "plan_id": plan_id, "version": 1, "name": "artifact-spill-test",
        "nodes": [
            {"node_id": "n1", "name": "生产大产物", "node_type": "START", "role": "Producer",
             "mock_duration_ms": 0, "mock_result": {"report": "R" * 5000, "score": 0.9}},
            {"node_id": "n2", "name": "消费", "node_type": "AGENT", "role": "Consumer",
             "mock_duration_ms": 0, "mock_result": {"done": True}},
        ],
        "edges": [{"source": "n1", "target": "n2"}],
    })


def test_artifact_spill_and_context_get() -> None:
    tmp = Path(tempfile.gettempdir()) / f"gh_ctx_test_{uuid.uuid4().hex[:8]}.db"
    repo = Repository(tmp)
    scheduler = KahnScheduler(repo, EventBus(), max_node_workers=2, runtime=None)
    plan = _plan_with_large_output(f"plan_{uuid.uuid4().hex[:8]}")
    repo.save_plan(plan)
    run_id = f"run_{uuid.uuid4().hex[:8]}"
    repo.create_run(run_id, plan)
    scheduler.start(run_id, plan)
    _await_terminal(repo, run_id)

    output = repo.get_node_output(run_id, "n1")
    assert output is not None, "n1 must have produced output"
    report = output["result"]["report"]
    assert isinstance(report, dict) and "$ref" in report, "oversized result.report must be a ref"
    assert report["size"] == 5000, "ref must record original size"

    artifacts = repo.list_artifacts(run_id, "n1")
    assert len(artifacts) == 1 and artifacts[0]["path"] == "result/report", "artifact must be stored out-of-line"

    fetched = context_get(repo, run_id, ref=report["$ref"])
    assert fetched["status"] == "ok", "context_get by ref must succeed"
    assert fetched["artifact"]["content"] == "R" * 5000, "context_get must return the full body"
    _line("PASS  artifact spill: large result folded to ref + context_get retrieval")


def test_context_query_ancestors_and_missing() -> None:
    tmp = Path(tempfile.gettempdir()) / f"gh_ctx_q_{uuid.uuid4().hex[:8]}.db"
    repo = Repository(tmp)
    scheduler = KahnScheduler(repo, EventBus(), max_node_workers=2, runtime=None)
    plan = Plan.from_dict({
        "plan_id": f"plan_{uuid.uuid4().hex[:8]}", "version": 1, "name": "query-test",
        "nodes": [
            {"node_id": "design", "name": "接口设计", "node_type": "START", "role": "Architect",
             "mock_duration_ms": 0, "mock_result": {"auth": "OAuth2 bearer token"}},
            {"node_id": "impl", "name": "实现", "node_type": "AGENT", "role": "Dev", "mock_duration_ms": 0},
        ],
        "edges": [{"source": "design", "target": "impl"}],
    })
    repo.save_plan(plan)
    run_id = f"run_{uuid.uuid4().hex[:8]}"
    repo.create_run(run_id, plan)
    scheduler.start(run_id, plan)
    _await_terminal(repo, run_id)

    hit = context_query(repo, plan, run_id, "impl", "OAuth2", scope="ancestors")
    assert hit["status"] == "ok", "ancestor query must find upstream design detail"
    assert hit["hits"][0]["node_id"] == "design", "hit must point at the ancestor"

    miss = context_query(repo, plan, run_id, "impl", "不存在的关键词xyz")
    assert miss["status"] == "context_missing", "no match must return context_missing, not a guess"

    # design has no ancestors -> querying from it returns missing, never itself.
    self_scope = context_query(repo, plan, run_id, "design", "OAuth2")
    assert self_scope["status"] == "context_missing", "a node must not read its own/downstream output"
    _line("PASS  context_query: ancestor-scoped hits + context_missing (no fabrication)")


def _await_terminal(repo: Repository, run_id: str, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        run = repo.get_run(run_id)
        if run and run["status"] in {"COMPLETED", "FAILED", "CANCELLED"}:
            return
        time.sleep(0.05)
    raise TimeoutError(f"run {run_id} did not settle within {timeout}s")


if __name__ == "__main__":
    test_context_builder_priority_and_compression()
    test_context_builder_total_budget_drop()
    test_nodeoutput_validation()
    test_artifact_spill_and_context_get()
    test_context_query_ancestors_and_missing()
    print("\nALL CONTEXT TESTS PASSED")
