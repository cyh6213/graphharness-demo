"""Deterministic DAG execution based on Kahn topological scheduling."""

from __future__ import annotations

import json
import threading
import time
import uuid
from concurrent.futures import Future, ThreadPoolExecutor, wait
from pathlib import Path
from typing import Any

from domain import (
    Node,
    NodeOutput,
    Plan,
    TERMINAL_NODE_STATUSES,
    human_submission_to_output,
    normalize_human_spec,
    validate_human_submission,
)
from events import EventBus
from repository import Repository
from runtime import AgentRuntime, RuntimeExecutionError, RuntimeNotConfigured
from workspace import (
    ConflictFile,
    MergeResult,
    NodeWorktree,
    WorkspaceError,
    WorkspaceManager,
)

# Any single top-level ``result`` value larger than this (serialized) is spilled
# to the independent Artifact store and replaced with a ref (§4.2 大内容引用化).
_ARTIFACT_SPILL_CHARS = 2000
_WORKSPACES_DIR = Path(__file__).resolve().parent / "workspaces"


class KahnScheduler:
    """Runs independent nodes in parallel and persists a checkpoint per node."""

    def __init__(
        self,
        repository: Repository,
        events: EventBus,
        max_node_workers: int = 8,
        runtime: AgentRuntime | None = None,
        failure_budget: int = 3,
        workspace: WorkspaceManager | None = None,
    ) -> None:
        self.repository = repository
        self.events = events
        self.max_node_workers = max_node_workers
        self.runtime = runtime
        # Circuit breaker: how many ``circuit_break`` node failures a single run
        # tolerates before the breaker trips and cancels the pending frontier.
        self.failure_budget = max(1, failure_budget)
        # Workspace/Git manager. Lazily created so tests can inject a stub or
        # skip it entirely (writable=False plans still work when git is missing).
        self._workspace = workspace
        self._workspace_lock = threading.RLock()
        self._runs: dict[str, threading.Thread] = {}
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ #
    # Workspace helpers
    # ------------------------------------------------------------------ #
    @property
    def workspace(self) -> WorkspaceManager | None:
        """Best-effort accessor for the shared WorkspaceManager. Returns None
        when Git is unavailable so writable=False demos keep running."""
        if self._workspace is not None:
            return self._workspace
        with self._workspace_lock:
            if self._workspace is not None:
                return self._workspace
            try:
                self._workspace = WorkspaceManager(_WORKSPACES_DIR)
            except WorkspaceError:
                return None
        return self._workspace

    def start(self, run_id: str, plan: Plan, recovered: bool = False) -> bool:
        with self._lock:
            existing = self._runs.get(run_id)
            if existing and existing.is_alive():
                return False
        thread = threading.Thread(target=self._execute, args=(run_id, plan), daemon=True, name=f"run-{run_id}")
        with self._lock:
            self._runs[run_id] = thread
        thread.start()
        if recovered:
            self._emit(run_id, "run.recovered", recovery_source="sqlite_checkpoint")
        return True

    def resume(self, run_id: str, plan: Plan) -> bool:
        with self._lock:
            existing = self._runs.get(run_id)
            if existing and existing.is_alive():
                return True
        if not self.repository.prepare_resume(run_id):
            return False
        return self.start(run_id, plan, recovered=True)

    def restart(self, run_id: str, plan: Plan) -> bool:
        """Re-schedule a run whose node states were rewritten out-of-band
        (e.g. after a rollback). Unlike ``resume`` it does not require the run
        to still be non-terminal; it simply picks up the persisted PENDING
        frontier and drives it to completion."""
        with self._lock:
            existing = self._runs.get(run_id)
            if existing and existing.is_alive():
                return True
        return self.start(run_id, plan, recovered=True)

    def recover(self) -> int:
        recovered = 0
        for run in self.repository.list_recoverable_runs():
            plan = self.repository.get_plan_version(run["plan_id"], run["plan_version"])
            if plan and self.resume(run["run_id"], plan):
                recovered += 1
        return recovered

    def _emit(self, run_id: str, event_type: str, **payload: Any) -> None:
        self.repository.append_event(run_id, event_type, payload)
        self.events.publish(run_id, event_type, **payload)

    def _execute(self, run_id: str, plan: Plan) -> None:
        overrides = self.repository.get_run_node_overrides(run_id)
        editable = {
            "name", "role", "agent_id", "tool_id", "node_type", "prompt", "system_prompt",
            "input_schema", "output_schema", "human_spec",
            "mock_duration_ms", "fail_policy", "mock_result", "condition",
            "max_retries", "retry_backoff_ms", "critical", "mock_fail_times",
            "input",
        }
        for node in plan.nodes:
            for key, value in (overrides.get(node.node_id) or {}).items():
                if key in editable:
                    setattr(node, key, value)
        nodes = {node.node_id: node for node in plan.nodes}
        predecessors: dict[str, set[str]] = {node_id: set() for node_id in nodes}
        successors: dict[str, list[str]] = {node_id: [] for node_id in nodes}
        for edge in plan.edges:
            predecessors[edge.target].add(edge.source)
            successors[edge.source].append(edge.target)

        # Bring up (or reattach to) the Run's Workspace + Git baseline before any
        # node runs so downstream commits, checkpoints and Trace events can
        # reference ``workspace_base_commit`` (§6.1 / §7.1).
        base_commit = self._init_workspace(run_id, plan)
        node_worktrees: dict[str, NodeWorktree] = {}

        persisted = self.repository.get_run(run_id) or {"nodes": []}
        statuses = {
            node_id: next(
                (row["execution_status"] for row in persisted["nodes"] if row["node_id"] == node_id),
                "PENDING",
            )
            for node_id in nodes
        }
        was_waiting = any(status == "WAITING_HUMAN" for status in statuses.values())
        if not was_waiting:
            previous = persisted.get("status", "PENDING")
            self.repository.set_run_status(run_id, "RUNNING")
            if previous != "RUNNING":
                self._emit(run_id, "run.status.changed", previous=previous, current="RUNNING")
        ready = [
            node_id
            for node_id, dependencies in predecessors.items()
            if statuses[node_id] in {"PENDING", "WAITING_HUMAN"}
            and all(statuses[parent] in TERMINAL_NODE_STATUSES for parent in dependencies)
        ]
        running: dict[Future[dict[str, Any]], str] = {}
        failure_count = 0  # circuit-breaker tally for this run

        with ThreadPoolExecutor(max_workers=self.max_node_workers, thread_name_prefix="gh-node") as pool:
            while ready or running:
                if self.repository.is_cancelled(run_id):
                    for node_id, status in statuses.items():
                        if status == "PENDING":
                            self._set_status(run_id, node_id, statuses, "CANCELLED", disposition="cancelled")
                    self.repository.set_run_status(run_id, "CANCELLED")
                    self._emit(run_id, "run.cancelled")
                    return

                while ready and len(running) < self.max_node_workers:
                    # Pause is cooperative: let already running futures finish,
                    # then stop at this checkpoint boundary.
                    if self.repository.is_pause_requested(run_id):
                        break
                    node_id = ready.pop(0)
                    if statuses[node_id] not in {"PENDING", "WAITING_HUMAN"}:
                        continue
                    node = nodes[node_id]
                    if not self._condition_matches(run_id, node):
                        self._set_status(run_id, node_id, statuses, "SKIPPED", disposition="condition_not_met")
                        self._emit(run_id, "node.skipped", node_id=node_id, reason="condition_not_met")
                        self._discover_ready(nodes, predecessors, statuses, ready)
                        continue
                    attempt_id = f"nat_{uuid.uuid4().hex[:12]}"
                    if node.node_type == "HUMAN":
                        if statuses[node_id] == "PENDING":
                            request_id = f"hitl_{uuid.uuid4().hex[:12]}"
                            spec = normalize_human_spec(getattr(node, "human_spec", None))
                            prompt = spec["instructions"] or f"请节点「{node.name}」的负责人接手"
                            self.repository.create_hitl_request(
                                request_id,
                                run_id,
                                node_id,
                                prompt,
                                spec=spec,
                                assignee=spec["assignee"],
                            )
                            self._set_status(
                                run_id,
                                node_id,
                                statuses,
                                "WAITING_HUMAN",
                                attempt_id=attempt_id,
                                increment_attempt=True,
                            )
                            self.repository.set_run_status(run_id, "WAITING_HUMAN")
                            self._emit(
                                run_id,
                                "hitl.opened",
                                request_id=request_id,
                                node_id=node_id,
                                assignee=spec["assignee"],
                                fields=[f["name"] for f in spec["fields"]],
                                required_fields=[f["name"] for f in spec["fields"] if f.get("required")],
                                prompt=prompt,
                            )
                        running[pool.submit(self._wait_for_human, run_id, node, attempt_id)] = node_id
                        continue
                    self._set_status(run_id, node_id, statuses, "RUNNING", attempt_id=attempt_id, increment_attempt=True)
                    self._emit(run_id, "node.status.changed", node_id=node_id, previous="PENDING", current="RUNNING")
                    # §7.1 Provision a per-node worktree off the shared baseline
                    # for every writable node (Merge nodes handle their own
                    # branching in ``_run_merge_node``).
                    if node.node_type != "MERGE":
                        self._provision_worktree(run_id, node, base_commit, node_worktrees)
                    context = self._collect_context(run_id, predecessors[node_id], nodes)
                    context["_overview"] = self._build_overview(plan, nodes, statuses, node_id)
                    node_override = overrides.get(node_id) or {}
                    if "input" in node_override:
                        context["_run_input"] = node_override["input"]
                    if node.node_type == "MERGE":
                        running[pool.submit(
                            self._run_merge_node, run_id, plan, node, attempt_id,
                            predecessors[node_id], node_worktrees,
                        )] = node_id
                    else:
                        running[pool.submit(
                            self._execute_node, run_id, node, attempt_id, context,
                            node_worktrees.get(node_id),
                        )] = node_id

                if not running:
                    if self.repository.is_pause_requested(run_id):
                        self.repository.set_run_status(run_id, "PAUSED")
                        self._emit(run_id, "run.paused", boundary="checkpoint")
                        return
                    continue
                done, _ = wait(running, return_when="FIRST_COMPLETED")
                for future in done:
                    node_id = running.pop(future)
                    try:
                        output = future.result()
                        # Merge/writable nodes commit their worktree first so the
                        # sha is inside NodeOutput.meta.workspace_commit and
                        # Checkpoint (§6.2 保存时序).
                        output = self._commit_node_output(run_id, nodes[node_id], node_worktrees, output)
                        output = self._normalize_output(run_id, node_id, output)
                        previous = statuses[node_id]
                        self._set_status(run_id, node_id, statuses, "SUCCEEDED", output=output)
                        if previous == "WAITING_HUMAN":
                            self.repository.set_run_status(run_id, "RUNNING")
                        checkpoint_id = f"ckpt_{uuid.uuid4().hex[:12]}"
                        self.repository.save_checkpoint(
                            checkpoint_id, run_id, plan, node_id, "SUCCEEDED", output, successors[node_id]
                        )
                        self._emit(run_id, "checkpoint.saved", node_id=node_id, checkpoint_id=checkpoint_id)
                        self._emit(run_id, "node.status.changed", node_id=node_id, previous=previous, current="SUCCEEDED")
                    except Exception as error:  # keep one failed node observable, do not bury it
                        node = nodes[node_id]
                        attempts = self._attempt_count(run_id, node_id)
                        output = NodeOutput(
                            status="failed",
                            summary=f"节点 {node.name} 失败：{error}",
                            result={},
                            warnings=[str(error)],
                            meta={"node_id": node_id, "attempts": attempts},
                        ).to_dict()
                        self._emit(
                            run_id,
                            "exception.raised",
                            node_id=node_id,
                            error_type=type(error).__name__,
                            message=str(error),
                            fail_policy=node.fail_policy,
                            attempts=attempts,
                        )
                        action, failure_count = self._govern_failure(
                            run_id, plan, node, statuses, error, output, failure_count, predecessors, attempts
                        )
                        if action == "abort":
                            self.repository.set_run_status(run_id, "FAILED")
                            self._emit(run_id, "run.failed", node_id=node_id, fail_policy=node.fail_policy)
                            return
                        # action == "continue": node settled (SKIPPED/degraded); keep scheduling.
                    self._discover_ready(nodes, predecessors, statuses, ready)

                if not running and self.repository.is_pause_requested(run_id):
                    self.repository.set_run_status(run_id, "PAUSED")
                    self._emit(run_id, "run.paused", boundary="checkpoint")
                    return

        self.repository.set_run_status(run_id, "COMPLETED")
        self._emit(run_id, "run.completed", final_status="COMPLETED")

    def _attempt_count(self, run_id: str, node_id: str) -> int:
        run = self.repository.get_run(run_id) or {"nodes": []}
        row = next((node for node in run["nodes"] if node["node_id"] == node_id), None)
        return int(row.get("attempt_count", 0)) if row else 0

    def _govern_failure(
        self,
        run_id: str,
        plan: Plan,
        node: Node,
        statuses: dict[str, str],
        error: Exception,
        output: dict[str, Any],
        failure_count: int,
        predecessors: dict[str, set[str]],
        attempts: int,
    ) -> tuple[str, int]:
        """Apply the node's terminal ``fail_policy`` after its retries are spent.

        Returns ``(action, failure_count)`` where ``action`` is ``"abort"`` (fail
        the whole run) or ``"continue"`` (node settled, keep scheduling). This is
        the five-level failure-governance ladder:

        * ``degrade``       -> mark node SKIPPED, let independent branches proceed.
        * ``dead_letter``   -> park node in DLQ (replayable), then abort the run.
        * ``circuit_break`` -> tally the failure; trip the breaker and cancel the
                               pending frontier once the run's budget is spent.
        * ``retry`` / ``terminate`` (and unknown) -> abort the run (retries, if any,
          already happened at L1 inside ``_execute_node``).
        """
        policy = node.fail_policy
        node_id = node.node_id

        if policy == "degrade" and not node.critical:
            self._set_status(run_id, node_id, statuses, "SKIPPED", disposition="degraded", output=output)
            self._emit(
                run_id, "node.degraded", node_id=node_id, error_type=type(error).__name__,
                message=str(error), attempts=attempts,
            )
            self._emit(run_id, "node.status.changed", node_id=node_id, previous="RUNNING", current="SKIPPED")
            return "continue", failure_count

        if policy == "dead_letter":
            self._set_status(run_id, node_id, statuses, "FAILED", disposition="dead_lettered", output=output)
            dlq_id = f"dlq_{uuid.uuid4().hex[:12]}"
            context = self._collect_context(run_id, predecessors.get(node_id, set()), {node.node_id: node})
            self.repository.add_dead_letter(
                dlq_id, run_id, node_id, plan.plan_id, node.name, policy, attempts,
                type(error).__name__, str(error), context,
            )
            self._emit(
                run_id, "node.dead_lettered", node_id=node_id, dlq_id=dlq_id,
                error_type=type(error).__name__, message=str(error), attempts=attempts,
            )
            return "abort", failure_count

        if policy == "circuit_break":
            failure_count += 1
            self._set_status(run_id, node_id, statuses, "FAILED", disposition="circuit_break", output=output)
            self._emit(run_id, "node.status.changed", node_id=node_id, previous="RUNNING", current="FAILED")
            if failure_count >= self.failure_budget:
                # Breaker trips: cancel the still-pending frontier to stop the bleeding.
                cancelled = []
                for other_id, status in statuses.items():
                    if status == "PENDING":
                        self._set_status(run_id, other_id, statuses, "CANCELLED", disposition="circuit_broken")
                        cancelled.append(other_id)
                self._emit(
                    run_id, "run.circuit_broken", node_id=node_id, failures=failure_count,
                    budget=self.failure_budget, cancelled_nodes=cancelled,
                )
                return "abort", failure_count
            # Budget remains: let independent branches keep running.
            self._emit(
                run_id, "circuit.failure.counted", node_id=node_id,
                failures=failure_count, budget=self.failure_budget,
            )
            return "continue", failure_count

        # retry / terminate / unknown -> hard-fail the run (L5).
        self._set_status(run_id, node_id, statuses, "FAILED", disposition="terminate", output=output)
        self._emit(run_id, "node.status.changed", node_id=node_id, previous="RUNNING", current="FAILED")
        return "abort", failure_count

    def _wait_for_human(self, run_id: str, node: Node, attempt_id: str) -> dict[str, Any]:
        """把 HUMAN 节点当作"人这个子 Agent"运行:轮询 SUBMITTED 提交,校验后
        转成标准 NodeOutput,让下游节点感受不到人和 AI 的差别。

        · PENDING     -- 请求已开出,人还没交,继续等。
        · SUBMITTED   -- 人交上来了 (values + 可选 artifacts + summary);校验通过则
                          转成 NodeOutput,并把请求置为 CONSUMED。
        · 其它状态     -- 兼容层(比如 rollback 删掉了请求),按超时或失败处理。
        """
        self._emit(
            run_id, "trace.span.started",
            node_id=node.node_id, attempt_id=attempt_id, span_kind="human",
        )
        while True:
            if self.repository.is_cancelled(run_id):
                self._emit(
                    run_id, "trace.span.ended",
                    node_id=node.node_id, attempt_id=attempt_id, span_kind="human", status="cancelled",
                )
                raise RuntimeError("run cancelled while waiting for human submission")
            request = self.repository.get_hitl_request(run_id, node.node_id)
            if request and request["status"] == "SUBMITTED":
                spec = request.get("spec") or normalize_human_spec(getattr(node, "human_spec", None))
                submission = request.get("submission") or {}
                errors = validate_human_submission(spec, submission)
                if errors:
                    # 契约不通过就退回 PENDING,让人重新提交(把错误留在事件里可观测)。
                    self._emit(
                        run_id, "hitl.rejected",
                        request_id=request["request_id"],
                        node_id=node.node_id,
                        reason="submission_invalid",
                        errors=errors,
                    )
                    self.repository.create_hitl_request(
                        request["request_id"], run_id, node.node_id,
                        request["prompt"], spec=spec, assignee=spec.get("assignee"),
                    )
                    time.sleep(0.2)
                    continue
                output = human_submission_to_output(
                    node_id=node.node_id,
                    spec=spec,
                    submission=submission,
                    request_id=request["request_id"],
                    submitter=request.get("submitter") or "",
                )
                output_dict = output.to_dict()
                output_dict.setdefault("meta", {})["attempt_id"] = attempt_id
                self.repository.mark_hitl_consumed(run_id, node.node_id)
                self._emit(
                    run_id, "hitl.resumed",
                    request_id=request["request_id"],
                    node_id=node.node_id,
                    submitter=request.get("submitter") or "",
                    field_count=len(output.result),
                    artifact_count=len(output.artifacts),
                    result_status=output.status,
                )
                self._emit(
                    run_id, "trace.span.ended",
                    node_id=node.node_id, attempt_id=attempt_id, span_kind="human",
                    status="ok" if output.status != "failed" else "error",
                )
                if output.status == "failed":
                    # 人明确决定 reject -> 沿用治理阶梯,让节点走 fail_policy。
                    raise RuntimeError(output.summary or f"human rejected node {node.node_id}")
                return output_dict
            time.sleep(0.1)

    def _execute_node(
        self,
        run_id: str,
        node: Node,
        attempt_id: str,
        context: dict[str, Any] | None = None,
        worktree: NodeWorktree | None = None,
    ) -> dict[str, Any]:
        """Run a node with L1 automatic retries + exponential-ish backoff.

        Each attempt is a fresh trace span, so the Trace view shows every try.
        The worker retries *inside its own pool thread*, so sibling nodes keep
        running in parallel while this one backs off. Once ``max_retries`` is
        exhausted the last exception propagates to the scheduler loop, which
        then applies the node's terminal ``fail_policy`` (circuit_break / degrade
        / dead_letter / terminate).
        """
        last_error: Exception | None = None
        for attempt in range(node.max_retries + 1):
            if attempt > 0:
                # Re-arm the node for another try (bumps attempt_count for the trace).
                self.repository.update_node(run_id, node.node_id, "RUNNING", increment_attempt=True)
                self._emit(
                    run_id,
                    "node.retry.scheduled",
                    node_id=node.node_id,
                    attempt=attempt,
                    max_retries=node.max_retries,
                    backoff_ms=node.retry_backoff_ms,
                    error_type=type(last_error).__name__ if last_error else "Unknown",
                    message=str(last_error) if last_error else "",
                )
                time.sleep(node.retry_backoff_ms / 1000)
            try:
                output = self._run_once(run_id, node, attempt_id, context, attempt)
                # Materialise any mock writes into this node's worktree so the
                # subsequent commit surfaces a real diff (§4.1 artifacts).
                self._apply_mock_writes(node, worktree)
                return output
            except Exception as error:  # noqa: BLE001 - governed by fail_policy upstream
                last_error = error
        assert last_error is not None
        raise last_error

    def _run_once(
        self, run_id: str, node: Node, attempt_id: str, context: dict[str, Any] | None, attempt: int
    ) -> dict[str, Any]:
        """Execute a node exactly once via the live AgentRuntime, falling back to Mock.

        The live path drives an OpenAI-compatible LLM plus MCP tools. When no
        runtime is configured (RuntimeNotConfigured) or a live run fails
        (RuntimeExecutionError), we degrade to the deterministic Mock executor
        so local development and demos keep working.
        """
        self._emit(run_id, "trace.span.started", node_id=node.node_id, attempt_id=attempt_id, span_kind="node")
        # Deterministic nodes (those declaring a fixed ``mock_result``) always run
        # via the Mock executor, even under a live LLM runtime. This keeps their
        # structured output stable so branch conditions can route on it reliably.
        if self.runtime and self.runtime.is_live() and not node.mock_result and not node.mock_fail_times:
            try:
                output = self.runtime.run_node(
                    node,
                    context or {},
                    lambda event_type, **payload: self._emit(run_id, event_type, **payload),
                    attempt_id,
                )
                self._emit(
                    run_id, "trace.span.ended", node_id=node.node_id, attempt_id=attempt_id, span_kind="node", status="ok"
                )
                return output
            except RuntimeNotConfigured:
                pass  # fall through to Mock
            except RuntimeExecutionError:
                self._emit(
                    run_id,
                    "trace.span.ended",
                    node_id=node.node_id,
                    attempt_id=attempt_id,
                    span_kind="node",
                    status="error",
                )
                raise
        return self._execute_node_mock(run_id, node, attempt_id, attempt, context)

    def _execute_node_mock(
        self,
        run_id: str,
        node: Node,
        attempt_id: str,
        attempt: int = 0,
        context: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Deterministic Mock Agent runtime used when no live LLM is configured.

        ``mock_fail_times`` injects reproducible failures: the first N attempts
        raise, so ``max_retries`` and the failure-governance ladder can be
        demonstrated without real flakiness.
        """
        duration = max(node.mock_duration_ms, 0) / 1000
        time.sleep(duration)
        if attempt < node.mock_fail_times:
            self._emit(
                run_id, "trace.span.ended", node_id=node.node_id, attempt_id=attempt_id, span_kind="node", status="error"
            )
            raise RuntimeError(f"注入的故障：第 {attempt + 1} 次尝试（共需失败 {node.mock_fail_times} 次）")
        run_input = (context or {}).get("_run_input")
        result = node.mock_result
        if run_input is not None:
            if isinstance(result, dict):
                result = {**result, "run_input": run_input}
            else:
                result = {"value": result, "run_input": run_input}
        output = NodeOutput(
            status="success",
            summary=f"{node.name} completed by {node.role}",
            result=result,
            meta={
                "node_id": node.node_id, "attempt_id": attempt_id,
                "runtime": "mock", "schema_version": "v1",
                **({"run_input": run_input} if run_input is not None else {}),
            },
        ).to_dict()
        self._emit(run_id, "trace.span.ended", node_id=node.node_id, attempt_id=attempt_id, span_kind="node", status="ok")
        return output

    def _collect_context(
        self, run_id: str, parents: set[str], nodes: dict[str, Node] | None = None
    ) -> dict[str, Any]:
        """Gather each direct dependency's full NodeOutput contract as context.

        Per《节点上下文传递方案-v2.md》§5.1 the downstream node must see the full
        contract — ``status``/``summary``/``result``/``warnings``/``unresolved``
        (+ evidence refs) — not just summary+result. Assembly, prioritisation and
        budget trimming happen later in ``context.build_node_context``; here we
        only collect faithfully.
        """
        nodes = nodes or {}
        context: dict[str, Any] = {}
        for parent in parents:
            output = self.repository.get_node_output(run_id, parent)
            if not output:
                continue
            node = nodes.get(parent)
            context[parent] = {
                "node_id": parent,
                "node_name": node.name if node else parent,
                "role": node.role if node else "",
                "status": output.get("status", ""),
                "summary": output.get("summary", ""),
                "result": output.get("result", {}),
                "warnings": output.get("warnings", []),
                "unresolved": output.get("unresolved", []),
                "evidence": output.get("evidence", []),
                "artifacts": output.get("artifacts", []),
            }
        return context

    @staticmethod
    def _build_overview(
        plan: Plan, nodes: dict[str, Node], statuses: dict[str, str], current: str
    ) -> dict[str, Any]:
        """A lightweight DAG snapshot (§5.1) so a node knows where it sits."""
        goal = ""
        start = next((n for n in plan.nodes if n.node_type == "START"), None)
        if start and isinstance(start.mock_result, dict):
            goal = str(start.mock_result.get("goal", "") or "")
        return {
            "goal": goal or plan.name,
            "current": current,
            "nodes": [
                {"id": n.node_id, "type": n.node_type, "status": statuses.get(n.node_id, "PENDING")}
                for n in plan.nodes
            ],
            "edges": [{"source": e.source, "target": e.target} for e in plan.edges],
        }

    def _normalize_output(self, run_id: str, node_id: str, output: dict[str, Any]) -> dict[str, Any]:
        """Validate the NodeOutput contract and spill oversized fields to artifacts.

        Two responsibilities from the design:
        * §4 结构化输出校验 — run ``NodeOutput.validate`` and record any contract
          violations as warnings (non-fatal: the prototype prefers observability
          over hard failure), plus a ``node.output.invalid`` Trace event.
        * §4.2 大内容引用化 — any oversized top-level ``result`` value is written to
          the independent Artifact store and replaced inline with an ArtifactRef,
          so downstream context never carries the full body by default.
        """
        try:
            model = NodeOutput.from_dict(output)
        except Exception:  # malformed dict: leave it untouched, don't mask upstream data
            return output

        result = model.result if isinstance(model.result, dict) else {}
        artifacts: list[dict[str, Any]] = list(model.artifacts)
        # §7 P7 — tag artifacts collected inside NodeOutput with the node's own
        # workspace_commit so downstream context_get can pin the file version.
        commit_sha = str((model.meta or {}).get("workspace_commit", "") or "")
        for existing in artifacts:
            if isinstance(existing, dict) and not existing.get("commit_sha") and commit_sha:
                existing["commit_sha"] = commit_sha
        for key, value in list(result.items()):
            try:
                serialized = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
            except (TypeError, ValueError):
                continue
            if len(serialized) <= _ARTIFACT_SPILL_CHARS:
                continue
            artifact_id = f"art_{uuid.uuid4().hex[:12]}"
            ref = self.repository.save_artifact(
                artifact_id, run_id, node_id, path=f"result/{key}",
                content=serialized, artifact_type="data",
                commit_sha=commit_sha,
                description=f"{node_id}.result.{key} 折叠产物",
            )
            result[key] = {"$ref": ref["ref"], "size": ref["size"], "type": ref["type"]}
            artifacts.append(ref)
            self._emit(
                run_id, "artifact.created", node_id=node_id,
                path=ref["path"], ref=ref["ref"], size=ref["size"], type=ref["type"],
                commit_sha=commit_sha,
            )
        model.result = result
        model.artifacts = artifacts

        errors = model.validate()
        if errors:
            model.warnings = list(model.warnings) + [f"schema: {msg}" for msg in errors]
            self._emit(run_id, "node.output.invalid", node_id=node_id, errors=errors)
        return model.to_dict()

    def _set_status(
        self,
        run_id: str,
        node_id: str,
        statuses: dict[str, str],
        status: str,
        disposition: str = "none",
        attempt_id: str | None = None,
        output: dict[str, Any] | None = None,
        increment_attempt: bool = False,
    ) -> None:
        statuses[node_id] = status
        self.repository.update_node(
            run_id, node_id, status, disposition, attempt_id, output, increment_attempt
        )

    @staticmethod
    def _discover_ready(
        nodes: dict[str, Node],
        predecessors: dict[str, set[str]],
        statuses: dict[str, str],
        ready: list[str],
    ) -> None:
        for node_id in nodes:
            if statuses[node_id] != "PENDING" or node_id in ready:
                continue
            if all(statuses[parent] in TERMINAL_NODE_STATUSES for parent in predecessors[node_id]):
                ready.append(node_id)

    def _condition_matches(self, run_id: str, node: Node) -> bool:
        """Evaluate a compact condition DSL against an upstream NodeOutput.

        Example: {"source": "risk_score", "path": "risk_score", "op": ">=", "value": 0.72}
        """
        if not node.condition:
            return True
        condition = node.condition
        output = self.repository.get_node_output(run_id, condition["source"]) or {}
        actual: Any = output.get("result", {})
        for segment in condition.get("path", "").split("."):
            if segment:
                actual = actual.get(segment) if isinstance(actual, dict) else None
        expected = condition.get("value")
        op = condition.get("op", "==")
        return {
            "==": lambda: actual == expected,
            "!=": lambda: actual != expected,
            ">": lambda: actual is not None and actual > expected,
            ">=": lambda: actual is not None and actual >= expected,
            "<": lambda: actual is not None and actual < expected,
            "<=": lambda: actual is not None and actual <= expected,
        }.get(op, lambda: False)()

    # ------------------------------------------------------------------ #
    # Workspace / Git integration (Task #8, phases P2-P7)
    # ------------------------------------------------------------------ #
    def _init_workspace(self, run_id: str, plan: Plan) -> str:
        """Create (or reattach to) the Run's Workspace + baseline commit (§7.1).

        Returns the baseline ``commit_sha`` — empty string when git is
        unavailable so old plans keep working. Emits
        ``workspace.initialized`` exactly once per Run so Trace has an anchor.
        """
        # Unit tests that exercise context/artifact contracts intentionally pass
        # ``runtime=None`` and no WorkspaceManager. Avoid spawning Git for those
        # tests; production and workspace E2E paths inject a real runtime or
        # manager and retain the full Run -> Workspace contract.
        if self.runtime is None and self._workspace is None:
            return ""
        requires_git = any(
            node.node_type == "MERGE"
            or bool(node.mock_writes)
            or bool(node.workspace_paths)
            for node in plan.nodes
        )
        if not requires_git:
            logical_base = f"logical://{run_id}"
            self.repository.set_workspace_commits(
                run_id, base_commit=logical_base, head_commit=logical_base
            )
            self._emit(
                run_id, "workspace.initialized",
                workspace_base_commit=logical_base, path=f"logical://{run_id}",
            )
            return logical_base
        workspace = self.workspace
        if workspace is None:
            return ""
        run_row = self.repository.get_run(run_id) or {}
        existing_base = run_row.get("workspace_base_commit") or ""
        seeds = {
            "PLAN.md": self._plan_seed_readme(plan),
            "workspace/README.md": "Node产物写入自己的 worktree，Merge 节点会把变更汇合到 base 分支。\n",
        }
        base = workspace.init_run(run_id, seed_files=seeds)
        if base and base != existing_base:
            self.repository.set_workspace_commits(run_id, base_commit=base, head_commit=base)
            self._emit(
                run_id, "workspace.initialized",
                workspace_base_commit=base, path=str(workspace.run_dir(run_id)),
            )
        return base

    @staticmethod
    def _plan_seed_readme(plan: Plan) -> str:
        """Seed the workspace baseline with a human-readable plan snapshot so the
        first commit surfaces meaningful content in Trace/diffs."""
        lines = [f"# {plan.name}", f"plan_id: {plan.plan_id}", f"version: {plan.version}", ""]
        for node in plan.nodes:
            lines.append(f"- {node.node_id} · {node.name} ({node.node_type})")
        return "\n".join(lines) + "\n"

    def _provision_worktree(
        self,
        run_id: str,
        node: Node,
        base_commit: str,
        cache: dict[str, NodeWorktree],
    ) -> NodeWorktree | None:
        """Ensure a writable node has its own branch/worktree off the baseline.

        Returns ``None`` for read-only nodes or when git is unavailable so the
        rest of the scheduler stays operable in prototype mode. Idempotent —
        already-provisioned worktrees are simply returned from ``cache``.
        """
        if not node.writable or not base_commit or base_commit.startswith("logical://"):
            return None
        workspace = self.workspace
        if workspace is None:
            return None
        if node.node_id in cache:
            return cache[node.node_id]
        worktree = workspace.add_node_worktree(run_id, node.node_id, base_commit)
        cache[node.node_id] = worktree
        self._emit(
            run_id, "workspace.branch.created",
            node_id=node.node_id, branch=worktree.branch,
            base_commit=base_commit, path=str(worktree.path),
        )
        return worktree

    @staticmethod
    def _apply_mock_writes(node: Node, worktree: NodeWorktree | None) -> None:
        """Materialise ``mock_writes`` into the node's worktree.

        The Mock executor doesn't touch files; ``mock_writes`` lets demos and
        tests still produce real diffs that Git can commit and merge.
        """
        if not worktree or not node.mock_writes:
            return
        for rel, content in node.mock_writes.items():
            target = worktree.path / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")

    def _commit_node_output(
        self,
        run_id: str,
        node: Node,
        worktrees: dict[str, NodeWorktree],
        output: dict[str, Any],
    ) -> dict[str, Any]:
        """Commit the node's worktree, then splice the sha into NodeOutput.meta.

        Merge nodes carry their own ``workspace_commit`` already; only writable
        AGENT/TOOL/REVIEW nodes are committed here. Emits
        ``workspace.commit.created`` per §8.
        """
        workspace = self.workspace
        commit_sha = ""
        if workspace is not None and node.node_id in worktrees:
            worktree = worktrees[node.node_id]
            try:
                commit_sha = workspace.commit_node(worktree, f"{node.node_id}: {node.name}")
            except WorkspaceError as error:
                self._emit(
                    run_id, "workspace.commit.failed",
                    node_id=node.node_id, error=str(error),
                )
                return output
            if commit_sha:
                self._emit(
                    run_id, "workspace.commit.created",
                    node_id=node.node_id, branch=worktree.branch,
                    commit_sha=commit_sha, changed_paths=worktree.changed_paths,
                )
                self.repository.set_node_workspace_commit(run_id, node.node_id, commit_sha)
        # Merge nodes already put their sha in meta before returning; keep it.
        if node.node_type == "MERGE":
            commit_sha = commit_sha or str((output.get("meta", {}) or {}).get("workspace_commit", ""))
        if commit_sha:
            meta = dict(output.get("meta", {}) or {})
            meta.setdefault("workspace_commit", commit_sha)
            output["meta"] = meta
        return output

    def _run_merge_node(
        self,
        run_id: str,
        plan: Plan,
        node: Node,
        attempt_id: str,
        parents: set[str],
        worktrees: dict[str, NodeWorktree],
    ) -> dict[str, Any]:
        """Execute a MERGE node — §7.2 汇合 with the three-way ladder:

            1. Deterministic Git merge across parents' branches.
            2. On conflict, delegate to the (stub) Merge Agent for a text-level
               resolution (union/ours) — records ``workspace.merge.resolved``.
            3. Persistent conflicts raise ``ConflictEscalation`` which the
               scheduler surfaces as a HITL request (P6).
        """
        workspace = self.workspace
        self._emit(run_id, "trace.span.started", node_id=node.node_id, attempt_id=attempt_id, span_kind="merge")
        if workspace is None:
            # No git → best-effort success so the demo runs.
            self._emit(run_id, "trace.span.ended", node_id=node.node_id, attempt_id=attempt_id, span_kind="merge", status="ok")
            return NodeOutput(
                status="success",
                summary=f"{node.name} skipped (git unavailable)",
                result={"merged_branches": [], "workspace_commit": ""},
                meta={"node_id": node.node_id, "attempt_id": attempt_id, "runtime": "merge"},
            ).to_dict()
        source_branches = [
            worktrees[p].branch for p in sorted(parents)
            if p in worktrees and worktrees[p].commit  # only parents that committed something
        ]
        self._emit(
            run_id, "workspace.merge.started",
            node_id=node.node_id, target_branch="main",
            source_branches=source_branches,
        )
        merge = workspace.merge_branches(run_id, "main", source_branches)
        if merge.conflicts:
            # Try the Merge Agent (L1 auto-resolve). Repeated conflicts escalate.
            resolved, remaining = self._merge_agent_resolve(merge.conflicts)
            if not remaining:
                commit_sha = workspace.resolve_conflicts(
                    run_id, "main", resolved,
                    message=f"merge {'+'.join(merge.merged_sources)} into main (agent resolved)",
                )
                self._emit(
                    run_id, "workspace.merge.resolved",
                    node_id=node.node_id, commit_sha=commit_sha,
                    conflicts=len(merge.conflicts), strategy="merge_agent",
                )
                merge.commit = commit_sha
                merge.strategy = "merge_agent"
            else:
                # §7.2 L3 — escalate to a human. The merge worktree stays in the
                # conflicted state so the frontend can present ours/theirs/base.
                self._emit(
                    run_id, "workspace.merge.conflicted",
                    node_id=node.node_id, conflicts=[c.path for c in remaining],
                )
                commit_sha = self._await_conflict_resolution(
                    run_id, node, remaining, resolved,
                )
                self._emit(
                    run_id, "workspace.merge.resolved",
                    node_id=node.node_id, commit_sha=commit_sha,
                    conflicts=len(merge.conflicts), strategy="hitl",
                )
                merge.commit = commit_sha
                merge.strategy = "hitl"
        self.repository.set_workspace_commits(run_id, head_commit=merge.commit)
        self._emit(
            run_id, "workspace.merge.completed",
            node_id=node.node_id, commit_sha=merge.commit,
            merged_sources=merge.merged_sources, strategy=merge.strategy,
        )
        self._emit(run_id, "trace.span.ended", node_id=node.node_id, attempt_id=attempt_id, span_kind="merge", status="ok")
        return NodeOutput(
            status="success",
            summary=f"{node.name} merged {len(merge.merged_sources)} 分支",
            result={
                "merged_branches": merge.merged_sources,
                "workspace_commit": merge.commit,
                "strategy": merge.strategy,
            },
            meta={"node_id": node.node_id, "attempt_id": attempt_id, "runtime": "merge",
                  "workspace_commit": merge.commit},
        ).to_dict()

    @staticmethod
    def _merge_agent_resolve(
        conflicts: list[ConflictFile],
    ) -> tuple[dict[str, str], list[ConflictFile]]:
        """Toy Merge Agent (§7.2 L1): resolves plain text/JSON conflicts by
        unioning both sides when neither is a strict extension of the other.

        Returns ``(resolutions, remaining)``: ``resolutions`` maps file → resolved
        content; ``remaining`` are conflicts the agent didn't dare touch (binary
        blobs, structured formats, empty diffs). The scheduler escalates
        ``remaining`` to HITL.
        """
        resolutions: dict[str, str] = {}
        remaining: list[ConflictFile] = []
        for conflict in conflicts:
            ours, theirs, base = conflict.ours, conflict.theirs, conflict.base
            # Fast paths first — one side is unchanged relative to base, pick the other.
            if base and ours == base and theirs != base:
                resolutions[conflict.path] = theirs
                continue
            if base and theirs == base and ours != base:
                resolutions[conflict.path] = ours
                continue
            # Structured formats (JSON/binary) → do not guess.
            if conflict.path.endswith((".json", ".png", ".jpg", ".pdf", ".bin")):
                remaining.append(conflict)
                continue
            # Union merge for line-based text: append theirs' new lines after ours.
            ours_lines = ours.splitlines()
            theirs_lines = theirs.splitlines()
            extra = [line for line in theirs_lines if line not in ours_lines]
            if not extra:
                # Nothing new to add and neither side wins — leave to HITL.
                remaining.append(conflict)
                continue
            merged = "\n".join(ours_lines + extra) + ("\n" if ours.endswith("\n") or theirs.endswith("\n") else "")
            resolutions[conflict.path] = merged
        return resolutions, remaining

    def _await_conflict_resolution(
        self,
        run_id: str,
        node: Node,
        conflicts: list[ConflictFile],
        pre_resolved: dict[str, str],
    ) -> str:
        """Block a merge node until a HITL request lands with the human's picks.

        The HITL comment is a JSON blob ``{"resolutions": {path: content}}``. The
        merge worktree stays in the conflicted state throughout so the frontend
        can render ours/theirs/base side-by-side.
        """
        workspace = self.workspace
        request_id = f"hitl_{uuid.uuid4().hex[:12]}"
        prompt = self._render_conflict_prompt(node, conflicts)
        self.repository.create_hitl_request(request_id, run_id, node.node_id, prompt)
        self.repository.update_node(run_id, node.node_id, "WAITING_HUMAN", "conflict_hitl")
        self.repository.set_run_status(run_id, "WAITING_HUMAN")
        self._emit(
            run_id, "hitl.requested",
            request_id=request_id, node_id=node.node_id, prompt=prompt,
            reason="merge_conflict",
            conflicts=[{"path": c.path, "ours_lines": len(c.ours.splitlines()),
                        "theirs_lines": len(c.theirs.splitlines())} for c in conflicts],
        )
        while True:
            if self.repository.is_cancelled(run_id):
                if workspace is not None:
                    workspace.abort_merge(run_id)
                raise RuntimeError("run cancelled while awaiting merge HITL")
            request = self.repository.get_hitl_request(run_id, node.node_id)
            # Legacy ``resolve_hitl`` and the dynamic submit endpoint both
            # represent an accepted merge decision; the former uses APPROVED
            # while the contract-based path uses SUBMITTED.
            if request and request["status"] in {"APPROVED", "SUBMITTED"}:
                self._emit(
                    run_id, "hitl.resumed",
                    request_id=request["request_id"], node_id=node.node_id,
                    comment=request["comment"] or "",
                )
                picks = self._parse_conflict_decision(request["comment"] or "", conflicts)
                # Layer the human's picks on top of any agent-resolved files so both
                # kinds of resolution land in a single commit.
                resolutions = {**pre_resolved, **picks}
                assert workspace is not None
                commit_sha = workspace.resolve_conflicts(
                    run_id, "main", resolutions,
                    message=f"merge {node.node_id}: resolved by HITL",
                )
                self.repository.mark_hitl_consumed(run_id, node.node_id)
                self.repository.set_run_status(run_id, "RUNNING")
                return commit_sha
            if request and request["status"] == "REJECTED":
                if workspace is not None:
                    workspace.abort_merge(run_id)
                self._emit(
                    run_id, "hitl.rejected",
                    request_id=request["request_id"], node_id=node.node_id,
                    comment=request["comment"] or "",
                )
                raise RuntimeError(f"human rejected merge on {node.node_id}")
            time.sleep(0.1)

    @staticmethod
    def _render_conflict_prompt(node: Node, conflicts: list[ConflictFile]) -> str:
        """Compact human-readable prompt describing what needs picking."""
        head = f"Merge 节点「{node.name}」发现 {len(conflicts)} 个冲突文件，需要人工裁决："
        lines = [head]
        for conflict in conflicts:
            lines.append(f"  · {conflict.path}  (ours {len(conflict.ours)} 字 / theirs {len(conflict.theirs)} 字)")
        lines.append("请在 comment 里以 JSON 形式提交 {\"resolutions\": {\"path\": \"最终内容\"}} 或指定 {\"pick\": {\"path\": \"ours|theirs\"}}。")
        return "\n".join(lines)

    @staticmethod
    def _parse_conflict_decision(
        comment: str, conflicts: list[ConflictFile]
    ) -> dict[str, str]:
        """Translate the HITL comment into ``{path: content}`` resolutions.

        Accepts either an explicit ``resolutions`` map or a ``pick`` shortcut
        (``ours``/``theirs``). Unknown paths are ignored so a truncated payload
        can't corrupt the tree. A bare ``ours``/``theirs`` string picks that
        side for *every* file.
        """
        picks: dict[str, str] = {}
        try:
            payload = json.loads(comment or "{}")
        except (ValueError, TypeError):
            payload = {}
        by_path = {c.path: c for c in conflicts}
        if isinstance(payload, dict):
            for path, content in (payload.get("resolutions") or {}).items():
                if path in by_path and isinstance(content, str):
                    picks[path] = content
            for path, side in (payload.get("pick") or {}).items():
                if path in by_path and side in {"ours", "theirs"}:
                    picks[path] = by_path[path].ours if side == "ours" else by_path[path].theirs
        # Blanket fallback: bare "ours" / "theirs" in comment picks that side for
        # every unresolved file so demos stay one-click.
        text = (comment or "").strip().lower()
        if text in {"ours", "theirs"}:
            for conflict in conflicts:
                picks.setdefault(
                    conflict.path,
                    conflict.ours if text == "ours" else conflict.theirs,
                )
        # Anything still unresolved defaults to "theirs" so replays never hang.
        for conflict in conflicts:
            picks.setdefault(conflict.path, conflict.theirs or conflict.ours)
        return picks
