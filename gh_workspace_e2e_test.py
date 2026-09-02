"""P9 端到端测试：驱动 KahnScheduler 走完 Workspace/Git 全流程。

覆盖 P2~P8 的完整能力：
* P2  运行时初始化 Workspace 基线 + 为可写节点分配分支/worktree。
* P3  节点 commit + `workspace_commit` 绑定到 Checkpoint、`node_io_state`。
* P4  MERGE 节点无冲突路径 → 确定性 octopus/顺序三方合并 + `head_commit` 更新。
* P5  MERGE Agent L1 自动 union/pick 解决行级冲突 → 合并 commit 落盘。
* P6  MERGE Agent 无法处理时升级到 HITL；批准注入 `resolutions` → 冲突落盘。
* P7  Artifact 折叠时携带 `commit_sha`；`node_io_state.workspace_commit` 可查。
* P8  Trace 事件流覆盖 `workspace.initialized/branch.created/commit.created/`
      `merge.started/resolved/completed` + `hitl.requested/resumed`。

测试不依赖后端 HTTP 服务，直接实例化 `Repository + KahnScheduler`，
所有节点通过 `mock_writes` 制造真实的 Git 变更。
"""

from __future__ import annotations

import json
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from domain import Plan
from events import EventBus
from repository import Repository
from scheduler import KahnScheduler
from workspace import WorkspaceManager

_ROOT = Path(__file__).resolve().parent


def _line(msg: str) -> None:
    print(msg)


def _fresh_env() -> tuple[Repository, EventBus, WorkspaceManager, Path]:
    tmp = Path(tempfile.mkdtemp(prefix=f"gh_e2e_{uuid.uuid4().hex[:6]}_"))
    repo = Repository(tmp / "gh.db")
    bus = EventBus()
    workspace = WorkspaceManager(root=tmp / "workspaces")
    return repo, bus, workspace, tmp


def _make_scheduler(repo: Repository, bus: EventBus, workspace: WorkspaceManager) -> KahnScheduler:
    return KahnScheduler(repo, bus, max_node_workers=4, workspace=workspace)


def _wait_for_run(repo: Repository, run_id: str, targets: set[str], timeout: float = 180.0) -> str:
    """Poll ``runs.status`` until it lands in ``targets`` or ``timeout`` elapses.

    The default 180s window accounts for portable MinGit on Windows — every
    subprocess spawns cold and a full merge can take 30+ seconds on its own.
    """
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        row = repo.get_run(run_id)
        last = (row or {}).get("status", "") if row else ""
        if last in targets:
            return last
        time.sleep(0.1)
    return last


def _events_of(repo: Repository, run_id: str, event_type: str) -> list[dict]:
    return [event for event in repo.list_events(run_id, limit=500) if event["event_type"] == event_type]


def _run_ids(repo: Repository, plan: Plan, name: str) -> str:
    """Register a plan + create an empty run row so the scheduler can pick it up."""
    repo.save_plan(plan)
    run_id = f"run_{name}_{uuid.uuid4().hex[:8]}"
    repo.create_run(run_id, plan)
    return run_id


def _wait_hitl(repo: Repository, run_id: str, timeout: float = 300.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        pending = repo.list_pending_hitl(run_id)
        if pending:
            return pending[0]
        time.sleep(0.05)
    raise AssertionError(f"expected pending HITL request for run {run_id}")


# --------------------------------------------------------------------------- #
# Reusable plan fabricators — each returns a Plan tailored to one scenario.
# --------------------------------------------------------------------------- #
def _plan_parallel_merge(
    plan_id: str, node_writes: dict[str, dict[str, str]], edges: list[tuple[str, str]] | None = None
) -> Plan:
    """Two writable nodes → MERGE node. ``node_writes`` maps node_id → {path: content}."""
    nodes = [
        {"node_id": "start", "name": "开始", "node_type": "START",
         "role": "seed", "mock_duration_ms": 20, "writable": False},
    ]
    for node_id, writes in node_writes.items():
        nodes.append({
            "node_id": node_id, "name": node_id, "node_type": "AGENT",
            "role": "writer", "mock_duration_ms": 20, "mock_writes": writes,
        })
    nodes.append({
        "node_id": "merge", "name": "合并结果", "node_type": "MERGE",
        "role": "merger", "mock_duration_ms": 20, "writable": False,
    })
    edge_list = [("start", node_id) for node_id in node_writes]
    edge_list += [(node_id, "merge") for node_id in node_writes]
    if edges:
        edge_list += edges
    return Plan.from_dict({
        "plan_id": plan_id, "version": 1, "name": plan_id,
        "nodes": nodes,
        "edges": [{"source": src, "target": tgt} for src, tgt in edge_list],
    })


# --------------------------------------------------------------------------- #
# P2 + P3 — baseline, per-node branch/worktree, commit + Checkpoint 绑定
# --------------------------------------------------------------------------- #
def test_baseline_branches_commits_and_checkpoint_binding() -> None:
    repo, bus, workspace, tmp = _fresh_env()
    scheduler = _make_scheduler(repo, bus, workspace)
    plan = _plan_parallel_merge("plan_p2p3", {
        "writer_a": {"docs/a.md": "hello from A\n"},
        "writer_b": {"docs/b.md": "hello from B\n"},
    })
    run_id = _run_ids(repo, plan, "p2p3")
    scheduler.start(run_id, plan)

    final = _wait_for_run(repo, run_id, {"COMPLETED", "FAILED", "CANCELLED"}, timeout=180)
    assert final == "COMPLETED", f"run must complete, got {final}"

    row = repo.get_run(run_id) or {}
    base = row.get("workspace_base_commit") or ""
    head = row.get("workspace_head_commit") or ""
    assert base and head, f"runs must record base + head commit, got {base=!r} {head=!r}"
    assert head != base, "head must advance beyond baseline after merge"

    # P3 — each writable node's commit is persisted on node_io_state.
    node_map = {node["node_id"]: node for node in row["nodes"]}
    assert node_map["writer_a"]["workspace_commit"], "writer_a must record its commit sha"
    assert node_map["writer_b"]["workspace_commit"], "writer_b must record its commit sha"
    # Merge node's commit surfaces via output (meta.workspace_commit).
    merge_out = node_map["merge"].get("output") or {}
    merge_commit = (merge_out.get("meta") or {}).get("workspace_commit", "")
    assert merge_commit == head, "merge node's workspace_commit must equal run head"

    # P8 — Trace events include branch.created / commit.created for every writer.
    branches = _events_of(repo, run_id, "workspace.branch.created")
    commits = _events_of(repo, run_id, "workspace.commit.created")
    assert {event["payload"]["node_id"] for event in branches} >= {"writer_a", "writer_b"}, \
        f"expected branch.created for both writers, got {branches}"
    assert {event["payload"]["node_id"] for event in commits} >= {"writer_a", "writer_b"}, \
        f"expected commit.created for both writers, got {commits}"

    _line("PASS  P2+P3: 基线 + 分支 + 节点 commit + workspace_commit 绑定")


# --------------------------------------------------------------------------- #
# P4 — MERGE 节点确定性三方合并（无冲突）
# --------------------------------------------------------------------------- #
def test_merge_node_clean_three_way() -> None:
    repo, bus, workspace, tmp = _fresh_env()
    scheduler = _make_scheduler(repo, bus, workspace)
    plan = _plan_parallel_merge("plan_p4", {
        "writer_docs": {"docs/spec.md": "spec content\n"},
        "writer_code": {"src/hello.py": "print('hi')\n"},
    })
    run_id = _run_ids(repo, plan, "p4")
    scheduler.start(run_id, plan)
    assert _wait_for_run(repo, run_id, {"COMPLETED"}, timeout=300) == "COMPLETED"

    started = _events_of(repo, run_id, "workspace.merge.started")
    completed = _events_of(repo, run_id, "workspace.merge.completed")
    assert started and completed, "merge.started/completed must both fire"
    sources = set(started[0]["payload"]["source_branches"])
    assert any("writer_docs" in branch for branch in sources)
    assert any("writer_code" in branch for branch in sources)

    payload = completed[0]["payload"]
    assert payload["commit_sha"], "merge must yield a commit sha"
    assert payload["strategy"] in {"octopus", "manual", "ff"}, f"unexpected strategy: {payload}"

    # Both files must exist on the base worktree after the merge.
    base_dir = workspace.run_dir(run_id)
    assert (base_dir / "docs/spec.md").read_text(encoding="utf-8") == "spec content\n"
    assert (base_dir / "src/hello.py").read_text(encoding="utf-8") == "print('hi')\n"

    _line("PASS  P4: MERGE 节点无冲突三方合并 → head 落盘 + 双分支产物同时存在")


# --------------------------------------------------------------------------- #
# P5 — Merge Agent L1 自动 union 解决行级冲突
# --------------------------------------------------------------------------- #
def test_merge_agent_auto_resolves_text_conflict() -> None:
    repo, bus, workspace, tmp = _fresh_env()
    scheduler = _make_scheduler(repo, bus, workspace)
    # Both writers append distinct lines to the SAME text file — Merge Agent
    # should union both non-overlapping sets of lines and produce a clean commit.
    plan = _plan_parallel_merge("plan_p5", {
        "writer_a": {"notes.md": "line-A\ncommon\n"},
        "writer_b": {"notes.md": "line-B\ncommon\n"},
    })
    run_id = _run_ids(repo, plan, "p5")
    scheduler.start(run_id, plan)
    final = _wait_for_run(repo, run_id, {"COMPLETED", "FAILED"}, timeout=180)
    assert final == "COMPLETED", f"expected auto-resolve → COMPLETED, got {final}"

    resolved = _events_of(repo, run_id, "workspace.merge.resolved")
    assert resolved, "workspace.merge.resolved must fire when Merge Agent acts"
    assert resolved[0]["payload"]["strategy"] == "merge_agent", \
        f"strategy must be merge_agent, got {resolved[0]}"

    merged_text = (workspace.run_dir(run_id) / "notes.md").read_text(encoding="utf-8")
    # Union must include lines from both sides.
    assert "line-A" in merged_text and "line-B" in merged_text, \
        f"merge agent should union both lines, got {merged_text!r}"

    _line("PASS  P5: MERGE Agent L1 自动 union 解决文本冲突 → merge_agent 策略")


# --------------------------------------------------------------------------- #
# P6 — HITL 升级：结构化 JSON 冲突 → 人工提交 resolutions
# --------------------------------------------------------------------------- #
def test_merge_conflict_escalates_to_hitl_and_resumes() -> None:
    repo, bus, workspace, tmp = _fresh_env()
    scheduler = _make_scheduler(repo, bus, workspace)
    # Two writers stamp DIFFERENT JSON blobs at the same path — the Merge Agent
    # refuses to guess structured formats, so this must escalate to HITL (§7.2 L3).
    plan = _plan_parallel_merge("plan_p6", {
        "writer_a": {"config.json": '{"owner":"A","x":1}\n'},
        "writer_b": {"config.json": '{"owner":"B","x":2}\n'},
    })
    run_id = _run_ids(repo, plan, "p6")
    scheduler.start(run_id, plan)

    hitl = _wait_hitl(repo, run_id)
    assert hitl["node_id"] == "merge", f"HITL must target the MERGE node, got {hitl}"
    assert "冲突" in hitl["prompt"], f"prompt should describe the conflict, got {hitl['prompt']!r}"
    # The Trace event carries the conflict metadata so the frontend can render it.
    conflicts_evt = _events_of(repo, run_id, "workspace.merge.conflicted")
    assert conflicts_evt, "workspace.merge.conflicted must fire before HITL"
    assert "config.json" in conflicts_evt[0]["payload"]["conflicts"]

    # Human picks a specific merged blob — MERGE node awakens and finishes.
    resolutions = {"resolutions": {"config.json": '{"owner":"A+B","x":3}\n'}}
    ok = repo.resolve_hitl(run_id, "merge", "approve", json.dumps(resolutions))
    assert ok, "resolve_hitl must find the pending request"

    final = _wait_for_run(repo, run_id, {"COMPLETED", "FAILED"}, timeout=180)
    assert final == "COMPLETED", f"HITL approval must resume the run, got {final}"

    merged = (workspace.run_dir(run_id) / "config.json").read_text(encoding="utf-8")
    assert '"owner":"A+B"' in merged, f"HITL payload must land on disk, got {merged!r}"

    resolved = _events_of(repo, run_id, "workspace.merge.resolved")
    assert any(event["payload"]["strategy"] == "hitl" for event in resolved), \
        f"resolved event must record strategy=hitl, got {resolved}"

    _line("PASS  P6: 冲突 → HITL 升级 → 人工提交 JSON resolutions → 合并落盘")


# --------------------------------------------------------------------------- #
# P7 — Artifact 折叠携带 commit_sha；节点 diff 可按 commit 定位历史版本
# --------------------------------------------------------------------------- #
def test_artifact_carries_commit_sha_and_diff_is_readable() -> None:
    repo, bus, workspace, tmp = _fresh_env()
    scheduler = _make_scheduler(repo, bus, workspace)

    # Fabricate an oversized ``result`` string so ``_normalize_output`` spills it
    # into the artifact store — the resulting ref must carry the node's own
    # workspace_commit so ``context_get`` can pin the version.
    big_payload = "x" * 4000
    plan = Plan.from_dict({
        "plan_id": "plan_p7", "version": 1, "name": "plan_p7",
        "nodes": [
            {"node_id": "start", "name": "开始", "node_type": "START",
             "role": "seed", "mock_duration_ms": 10, "writable": False},
            {"node_id": "writer", "name": "写手", "node_type": "AGENT",
             "role": "writer", "mock_duration_ms": 10,
             "mock_result": {"report": big_payload},
             "mock_writes": {"reports/report.md": "final report\n"}},
            {"node_id": "merge", "name": "合并", "node_type": "MERGE",
             "role": "merger", "writable": False, "mock_duration_ms": 10},
        ],
        "edges": [
            {"source": "start", "target": "writer"},
            {"source": "writer", "target": "merge"},
        ],
    })
    run_id = _run_ids(repo, plan, "p7")
    scheduler.start(run_id, plan)
    assert _wait_for_run(repo, run_id, {"COMPLETED"}, timeout=300) == "COMPLETED"

    # The oversized field must have spilled to an artifact whose commit_sha is set.
    artifacts = repo.list_artifacts(run_id, "writer")
    assert artifacts, "writer's oversized result must produce at least one artifact"
    art = artifacts[0]
    assert art["commit_sha"], f"artifact must carry the writer's commit_sha, got {art}"

    # And that commit_sha must equal the writer's persisted workspace_commit.
    writer_row = next(node for node in (repo.get_run(run_id) or {})["nodes"] if node["node_id"] == "writer")
    assert writer_row["workspace_commit"] == art["commit_sha"], \
        f"artifact.commit_sha must equal node_io_state.workspace_commit"

    # The diff between baseline and writer commit must show the mock write.
    base = (repo.get_run(run_id) or {})["workspace_base_commit"]
    diff = workspace.diff(run_id, base, art["commit_sha"])
    assert "reports/report.md" in diff, f"diff must expose the mock write, got:\n{diff[:200]}"

    _line("PASS  P7: 大字段折叠为 artifact 时携带 commit_sha + diff 按 commit 定位")


# --------------------------------------------------------------------------- #
# P8 — Trace event stream 完整覆盖 workspace 事件（frontend/HITL 用）
# --------------------------------------------------------------------------- #
def test_workspace_events_expose_full_trace() -> None:
    repo, bus, workspace, tmp = _fresh_env()
    scheduler = _make_scheduler(repo, bus, workspace)
    plan = _plan_parallel_merge("plan_p8", {
        "writer_a": {"notes.md": "hello-a\n"},
        "writer_b": {"notes.md": "hello-a\nhello-b\n"},  # 严格扩展 → agent 直接选 theirs
    })
    run_id = _run_ids(repo, plan, "p8")
    scheduler.start(run_id, plan)
    assert _wait_for_run(repo, run_id, {"COMPLETED"}, timeout=300) == "COMPLETED"

    event_types = {event["event_type"] for event in repo.list_events(run_id, limit=500)}
    required = {
        "workspace.initialized",
        "workspace.branch.created",
        "workspace.commit.created",
        "workspace.merge.started",
        "workspace.merge.completed",
    }
    missing = required - event_types
    assert not missing, f"trace must expose {sorted(required)}, missing {sorted(missing)}"

    _line("PASS  P8: Trace 事件流暴露 workspace initialized/branch/commit/merge 全链路")


# --------------------------------------------------------------------------- #
# Bonus: 幂等 — 重启同一 run_id 时 workspace 目录不被重复初始化
# --------------------------------------------------------------------------- #
def test_workspace_init_is_idempotent_across_restart() -> None:
    repo, bus, workspace, tmp = _fresh_env()
    scheduler = _make_scheduler(repo, bus, workspace)
    plan = _plan_parallel_merge("plan_idem", {
        "writer_a": {"x.md": "1\n"},
    })
    run_id = _run_ids(repo, plan, "idem")
    scheduler.start(run_id, plan)
    assert _wait_for_run(repo, run_id, {"COMPLETED"}, timeout=300) == "COMPLETED"

    base_before = (repo.get_run(run_id) or {})["workspace_base_commit"]
    # Re-invoke init on the same run_id — must not create a new baseline commit.
    again = workspace.init_run(run_id, seed_files={"README.md": "reset"})
    assert again == base_before, "init_run must be idempotent per run_id"

    _line("PASS  bonus: WorkspaceManager.init_run 幂等")


if __name__ == "__main__":
    tests = [
        test_baseline_branches_commits_and_checkpoint_binding,
        test_merge_node_clean_three_way,
        test_merge_agent_auto_resolves_text_conflict,
        test_merge_conflict_escalates_to_hitl_and_resumes,
        test_artifact_carries_commit_sha_and_diff_is_readable,
        test_workspace_events_expose_full_trace,
        test_workspace_init_is_idempotent_across_restart,
    ]
    passed = 0
    failures: list[str] = []
    for fn in tests:
        try:
            fn()
            passed += 1
        except Exception as error:  # noqa: BLE001 - surface every failure for inspection
            failures.append(f"{fn.__name__}: {error!r}")
            _line(f"FAIL  {fn.__name__}: {error!r}")
    _line(f"\nWORKSPACE P9 E2E RESULT: {passed}/{len(tests)} passed")
    if failures:
        _line("Failures:")
        for line in failures:
            _line(f"  - {line}")
        sys.exit(1)
