"""GraphHarness local backend: REST + Server-Sent Events, standard library only."""

from __future__ import annotations

import json
import os
import queue
import sys
import time
import uuid
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parent
# The portable CPython distribution uses an isolated import path.
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
DEMO_FILE = ROOT.parent / "项目" / "项目" / "graphharness-demo" / "index.html"
DEMO_DIR = DEMO_FILE.parent

from domain import Plan
from events import EventBus
from repository import Repository
from runtime import build_runtime
from scheduler import KahnScheduler
from templates import build_from_template, list_templates
from trace import build_run_trace
from trace_sdk import build_run_trace_tree
from trace_export import TraceExporter
from context_query import context_query, context_get


repository = Repository(ROOT / "graphharness.db")
events = EventBus()
runtime = build_runtime()
scheduler = KahnScheduler(repository, events, runtime=runtime)
trace_exporter = TraceExporter()
_DRAFT_PLANS: dict[str, Plan] = {}


def envelope(data=None, message: str = "ok", success: bool = True) -> dict:
    return {"success": success, "data": data, "message": message}


# —— Agent / Tool / Eval / Settings 只读元信息:让 UI 摆脱硬编码 ——
_AGENT_CATALOG = [
    {"agent_id": "planner", "name": "Graph Planner", "icon": "P",
     "role": "目标 → 可审查 DAG", "skills": ["plan.generate", "dag.validate"]},
    {"agent_id": "review", "name": "Review Agent", "icon": "R",
     "role": "独立质量校验与返工建议", "skills": ["rule-check", "evidence"]},
    {"agent_id": "requirement", "name": "Requirement Agent", "icon": "Q",
     "role": "解析目标与验收标准", "skills": ["requirement.parse"]},
    {"agent_id": "execution", "name": "Execution Agent", "icon": "E",
     "role": "调用具体工具落地方案", "skills": ["tool.invoke", "workspace.write"]},
    {"agent_id": "report", "name": "Report Agent", "icon": "S",
     "role": "汇总执行结果与证据链", "skills": ["report.compose"]},
    {"agent_id": "human", "name": "Human Agent", "icon": "H",
     "role": "把人当作有契约的子 Agent 接入", "skills": ["hitl.submit"]},
]

_TOOL_CATALOG = [
    {"tool_id": "workspace.read", "server": "builtin", "type": "context",
     "success_rate": 0.99, "avg_latency_ms": 30, "avg_cost": 0.0,
     "description": "从 Workspace 读取产物或状态"},
    {"tool_id": "workspace.write", "server": "builtin", "type": "execution",
     "success_rate": 0.98, "avg_latency_ms": 45, "avg_cost": 0.0,
     "description": "把产物写入节点 Worktree,后续被 commit_node"},
    {"tool_id": "context.query", "server": "builtin", "type": "retrieval",
     "success_rate": 0.97, "avg_latency_ms": 90, "avg_cost": 0.0,
     "description": "按需检索祖先域上下文"},
    {"tool_id": "artifact.save", "server": "builtin", "type": "artifact",
     "success_rate": 0.99, "avg_latency_ms": 60, "avg_cost": 0.0,
     "description": "独立存储 Artifact,超长内容自动引用化"},
    {"tool_id": "hitl.request", "server": "builtin", "type": "hitl",
     "success_rate": 1.0, "avg_latency_ms": 40, "avg_cost": 0.0,
     "description": "开出 HITL 契约让人作为子 Agent 交付产物"},
]


def _list_agents() -> list[dict]:
    return [dict(item) for item in _AGENT_CATALOG]


def _list_tools() -> list[dict]:
    return [dict(item) for item in _TOOL_CATALOG]


def _eval_placeholder() -> dict:
    """本地版本还没接评测集,先给一份诚实的占位:说清"还没接",避免前端骗人。"""
    return {
        "status": "not_configured",
        "message": "本地演示未接入评测集,连接评测服务后此处会显示 DAG 正确率、节点完成率与 Tool Top-K 召回。",
        "datasets": [],
        "metrics": [],
    }


def _load_settings() -> dict:
    """读取系统运行时配置:优先环境变量,不存在时给合理默认值。"""
    max_workers = int(os.environ.get("GRAPHHARNESS_MAX_WORKERS", "8"))
    sample_keep = float(os.environ.get("GRAPHHARNESS_SAMPLE_KEEP", "0.2"))
    default_fail_policy = os.environ.get("GRAPHHARNESS_FAIL_POLICY", "terminate")
    return {
        "runtime": {
            "mode": runtime.mode,
            "max_workers": max_workers,
            "checkpoint_frequency": "每节点完成后",
            "default_fail_policy": default_fail_policy,
        },
        "trace": {
            "sample_keep_fraction": sample_keep,
            "failure_keep": True,
            "sensitive_masking": "落库前动态脱敏",
        },
        "host": os.environ.get("GRAPHHARNESS_HOST", "0.0.0.0"),
    }


def build_task_plan(name: str, goal: str) -> dict:
    plan_id = f"plan_{uuid.uuid4().hex[:12]}"
    common_duration = 450
    return {
        "plan_id": plan_id,
        "version": 1,
        "name": name,
        "nodes": [
            {
                "node_id": "understand_goal",
                "name": "解析目标与验收标准",
                "node_type": "START",
                "role": "Requirement Agent",
                "mock_duration_ms": common_duration,
                "mock_result": {"goal": goal},
            },
            {
                "node_id": "collect_context",
                "name": "收集任务上下文",
                "node_type": "AGENT",
                "role": "Context Agent",
                "mock_duration_ms": 700,
            },
            {
                "node_id": "draft_solution",
                "name": "生成执行方案",
                "node_type": "AGENT",
                "role": "Planning Agent",
                "mock_duration_ms": 850,
            },
            {
                "node_id": "quality_review",
                "name": "独立质量审查",
                "node_type": "REVIEW",
                "role": "Review Agent",
                "mock_duration_ms": 550,
                "mock_result": {"quality_score": 0.94},
            },
            {
                "node_id": "owner_approval",
                "name": "负责人审批",
                "node_type": "HUMAN",
                "role": "Task Owner",
                "human_spec": {
                    "assignee": "task_owner",
                    "instructions": (
                        "作为负责人,请评估上游产出并给出决策。你交付的产物将作为下游节点的输入,"
                        "格式与 Agent 完全一致(decision + 意见 + 可选附件)。"
                    ),
                    "fields": [
                        {"name": "decision", "kind": "enum", "label": "审批决定",
                         "required": True, "enum": ["approve", "reject"],
                         "hint": "approve = 放行下游 execute_action;reject = 触发 fail_policy。"},
                        {"name": "review_note", "kind": "markdown", "label": "审批意见",
                         "required": True, "max_chars": 4000,
                         "hint": "写清判断依据、风险与后续 Agent 需要关注的重点。"},
                        {"name": "attachment", "kind": "artifact", "label": "补充材料(可选)",
                         "required": False,
                         "hint": "上传截图/说明文档时先调 /hitl/{node}/artifact 拿到 ref 再填入。"},
                    ],
                },
            },
            {
                "node_id": "execute_action",
                "name": "执行已批准方案",
                "node_type": "TOOL",
                "role": "Execution Agent",
                "mock_duration_ms": 700,
            },
            {
                "node_id": "final_report",
                "name": "汇总执行结果",
                "node_type": "REVIEW",
                "role": "Report Agent",
                "mock_duration_ms": 450,
            },
        ],
        "edges": [
            {"source": "understand_goal", "target": "collect_context"},
            {"source": "understand_goal", "target": "draft_solution"},
            {"source": "collect_context", "target": "quality_review"},
            {"source": "draft_solution", "target": "quality_review"},
            {"source": "quality_review", "target": "owner_approval"},
            {"source": "owner_approval", "target": "execute_action"},
            {"source": "execute_action", "target": "final_report"},
        ],
    }


class ApiHandler(BaseHTTPRequestHandler):
    server_version = "GraphHarness/0.1"

    def log_message(self, format: str, *args) -> None:
        print(f"[http] {self.address_string()} {format % args}")

    def do_OPTIONS(self) -> None:
        self.send_response(HTTPStatus.NO_CONTENT)
        self._cors_headers()
        self.end_headers()

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path, query = parsed.path, parse_qs(parsed.query)
        if path in {
            "/", "/demo", "/dashboard", "/create", "/plans", "/runs",
            "/hitl", "/governance", "/tools", "/agents", "/eval", "/settings",
        }:
            self._html(DEMO_FILE)
        elif path.startswith("/runs/") or path.startswith("/dags/"):
            self._html(self._standalone_page(path))
        elif path == "/@vite/client":
            self._javascript()
        elif path == "/api/system/health":
            self._json(
                HTTPStatus.OK,
                envelope(
                    {
                        "status": "UP",
                        "runtime": "python-stdlib",
                        "workers": 8,
                        "agent_runtime": runtime.mode,
                    }
                ),
            )
        elif path == "/api/dashboard/metrics":
            self._dashboard()
        elif path == "/api/dashboard/summary":
            self._dashboard_summary()
        elif path == "/api/hitl":
            self._json(HTTPStatus.OK, envelope(repository.list_pending_hitl()))
        elif path.startswith("/api/runs/") and "/hitl/" in path:
            self._get_hitl_detail(path)
        elif path == "/api/trace/buffer":
            self._json(HTTPStatus.OK, envelope(trace_exporter.recent()))
        elif path == "/api/dlq":
            run_id = query.get("run_id", [None])[0]
            include = query.get("all", ["0"])[0] in {"1", "true", "yes"}
            self._json(HTTPStatus.OK, envelope(repository.list_dead_letters(run_id, include_requeued=include)))
        elif path == "/api/exceptions":
            self._json(HTTPStatus.OK, envelope(repository.list_exception_nodes()))
        elif path == "/api/runs":
            self._json(HTTPStatus.OK, envelope(repository.list_runs(int(query.get("limit", ["20"])[0]))))
        elif path == "/api/plans":
            self._json(HTTPStatus.OK, envelope(repository.list_plans(int(query.get("limit", ["50"])[0]))))
        elif path == "/api/templates":
            self._json(HTTPStatus.OK, envelope(list_templates()))
        elif path == "/api/agents":
            self._json(HTTPStatus.OK, envelope(_list_agents()))
        elif path == "/api/tools":
            self._json(HTTPStatus.OK, envelope(self._tool_stats()))
        elif path == "/api/search":
            self._search(query.get("q", [""])[0])
        elif path.startswith("/api/drafts/"):
            draft_id = path.strip("/").split("/")[2]
            draft = _DRAFT_PLANS.get(draft_id)
            if not draft:
                self._not_found()
            else:
                self._json(HTTPStatus.OK, envelope(draft.to_dict()))
        elif path == "/api/eval":
            self._json(HTTPStatus.OK, envelope(_eval_placeholder()))
        elif path == "/api/settings":
            self._json(HTTPStatus.OK, envelope(_load_settings()))
        elif path.startswith("/api/workspace/"):
            self._get_workspace(path)
        elif path.startswith("/api/plans/") and path.endswith("/versions"):
            self._get_plan_versions(path)
        elif path.startswith("/api/plans/"):
            self._get_plan(path)
        elif path.startswith("/api/runs/"):
            self._get_run(path, query)
        else:
            self._not_found()

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        body = self._body()
        if path in {"/api/plans", "/api/plans/generate"}:
            self._save_plan(body)
        elif path.startswith("/api/plans/") and path.endswith("/copy"):
            self._copy_plan(path, body)
        elif path.startswith("/api/plans/") and path.endswith("/archive"):
            self._archive_plan(path, body)
        elif path.startswith("/api/plans/") and path.endswith("/validate"):
            self._validate_plan(path)
        elif path.startswith("/api/plans/") and path.endswith("/structure"):
            self._edit_plan_structure(path, body)
        elif path.startswith("/api/plans/") and "/nodes/" in path:
            self._update_plan_node(path, body)
        elif path == "/api/runs":
            self._start_run(body)
        elif path.startswith("/api/runs/") and path.endswith("/decision"):
            self._resolve_hitl(path, body)
        elif path.startswith("/api/runs/") and "/hitl/" in path and path.endswith("/submit"):
            self._submit_hitl(path, body)
        elif path.startswith("/api/runs/") and "/hitl/" in path and path.endswith("/artifact"):
            self._upload_hitl_artifact(path, body)
        elif path.startswith("/api/runs/") and path.endswith("/resume"):
            self._resume_run(path)
        elif path.startswith("/api/runs/") and path.endswith("/pause"):
            self._pause_run(path)
        elif path.startswith("/api/runs/") and path.endswith("/rollback"):
            self._rollback_run(path, body)
        elif path.startswith("/api/runs/") and path.endswith("/recovery/plan"):
            self._recovery_plan(path, body)
        elif path.startswith("/api/runs/") and path.endswith("/recovery/execute"):
            self._recovery_execute(path, body)
        elif path.startswith("/api/runs/") and "/dlq/" in path and path.endswith("/requeue"):
            self._requeue_dead_letter(path)
        elif path.startswith("/api/runs/") and path.endswith("/cancel"):
            run_id = path.split("/")[3]
            changed = repository.request_cancel(run_id)
            self._json(HTTPStatus.OK, envelope({"run_id": run_id, "cancel_requested": changed}))
        else:
            self._not_found()

    def _save_plan(self, body: dict) -> None:
        is_draft = bool(body.get("draft"))
        if not body:
            body = json.loads((ROOT / "sample_plan.json").read_text(encoding="utf-8"))
        elif not body.get("nodes"):
            # A name/goal *without* an explicit DAG means "generate a plan for me".
            # A body that already carries ``nodes`` is a full custom plan and must
            # be persisted verbatim (even when it also has a display name).
            name = str(body.get("name") or "未命名协作任务").strip()
            goal = str(body.get("goal") or "完成任务并输出可审查结果").strip()
            template_id = str(body.get("template_id") or "generic").strip()
            body = build_from_template(template_id, name[:120], goal[:4000], build_task_plan)
        try:
            plan = Plan.from_dict(body)
            errors = plan.validate()
            if is_draft:
                _DRAFT_PLANS[plan.plan_id] = plan
            else:
                repository.save_plan(plan)
        except (KeyError, TypeError, ValueError) as error:
            self._json(HTTPStatus.BAD_REQUEST, envelope(message=str(error), success=False))
            return
        status = HTTPStatus.CREATED if not errors else HTTPStatus.UNPROCESSABLE_ENTITY
        self._json(status, envelope({
            "plan_id": plan.plan_id, "draft_id": plan.plan_id if is_draft else None,
            "dag": plan.to_dict(), "validation_errors": errors,
        }, success=not errors))

    def _validate_plan(self, path: str) -> None:
        plan_id = path.split("/")[3]
        plan = repository.get_plan(plan_id)
        if not plan:
            self._not_found()
            return
        errors = plan.validate()
        self._json(HTTPStatus.OK, envelope({"plan_id": plan_id, "valid": not errors, "errors": errors}))

    def _start_run(self, body: dict) -> None:
        plan_id = body.get("plan_id")
        if body.get("draft_id"):
            draft = _DRAFT_PLANS.get(str(body["draft_id"]))
            if not draft:
                self._json(HTTPStatus.NOT_FOUND, envelope(message="draft not found", success=False))
                return
            repository.save_plan(draft)
            plan_id = draft.plan_id
            _DRAFT_PLANS.pop(str(body["draft_id"]), None)
        plan_version = body.get("plan_version")
        plan = (repository.get_plan_version(plan_id, int(plan_version))
                if plan_id and plan_version else repository.get_plan(plan_id)) if plan_id else None
        if not plan:
            self._json(HTTPStatus.BAD_REQUEST, envelope(message="plan_id is required and must exist", success=False))
            return
        if plan.validate():
            self._json(HTTPStatus.UNPROCESSABLE_ENTITY, envelope(message="plan is invalid", success=False))
            return
        run_id = f"run_{uuid.uuid4().hex[:12]}"
        parameters = body.get("parameters") if isinstance(body.get("parameters"), dict) else {
            key: body.get(key) for key in (
                "task_name", "goal", "input", "workspace_baseline", "budget",
                "timeout", "execution_policy", "constraints"
            ) if key in body
        }
        repository.create_run(run_id, plan, parameters)
        repository.append_event(run_id, "run.created", {
            "plan_id": plan.plan_id, "plan_version": plan.version,
            "parameters": parameters or {},
        })
        scheduler.start(run_id, plan)
        self._json(HTTPStatus.ACCEPTED, envelope({"run_id": run_id, "status": "QUEUED", "plan_version": plan.version}))

    def _resume_run(self, path: str) -> None:
        run_id = path.split("/")[3]
        run = repository.get_run(run_id)
        if not run:
            self._not_found()
            return
        repository.clear_pause(run_id)
        plan = repository.get_plan_version(run["plan_id"], run["plan_version"])
        if not plan or not scheduler.resume(run_id, plan):
            self._json(
                HTTPStatus.CONFLICT,
                envelope(message="run is terminal or already being scheduled", success=False),
            )
            return
        repository.append_event(run_id, "run.resumed", {"from_status": run.get("status")})
        events.publish(run_id, "run.resumed", from_status=run.get("status"))
        self._json(HTTPStatus.ACCEPTED, envelope({"run_id": run_id, "status": "RECOVERING"}))

    def _pause_run(self, path: str) -> None:
        run_id = path.split("/")[3]
        run = repository.get_run(run_id)
        if not run:
            self._not_found()
            return
        changed = repository.request_pause(run_id)
        if changed:
            repository.append_event(run_id, "run.pause.requested", {"effective_at": "checkpoint"})
            events.publish(run_id, "run.pause.requested", effective_at="checkpoint")
        self._json(HTTPStatus.OK, envelope({
            "run_id": run_id, "pause_requested": changed or run.get("pause_requested"),
            "status": run.get("status"),
        }))

    def _update_plan_node(self, path: str, body: dict) -> None:
        # /api/plans/{plan_id}/nodes/{node_id}
        segments = path.strip("/").split("/")
        if len(segments) != 5 or segments[3] != "nodes":
            self._not_found()
            return
        plan_id, node_id = segments[2], segments[4]
        draft = _DRAFT_PLANS.get(plan_id)
        if draft:
            dag = draft.to_dict()
            target = next((node for node in dag["nodes"] if node["node_id"] == node_id), None)
            if not target:
                self._not_found()
                return
            editable = {
                "name", "role", "agent_id", "tool_id", "node_type", "prompt", "system_prompt",
                "input_schema", "output_schema", "human_spec",
                "mock_duration_ms", "fail_policy", "mock_result", "condition",
                "max_retries", "retry_backoff_ms", "critical", "mock_fail_times",
            }
            target.update({key: value for key, value in (body or {}).items() if key in editable})
            try:
                draft = Plan.from_dict(dag)
                _DRAFT_PLANS[plan_id] = draft
            except (KeyError, TypeError, ValueError) as error:
                self._json(HTTPStatus.BAD_REQUEST, envelope(message=str(error), success=False))
                return
            self._json(HTTPStatus.OK, envelope({
                "plan_id": plan_id, "version": draft.version,
                "node_id": node_id, "valid": not draft.validate(),
                "errors": draft.validate(),
            }))
            return
        try:
            plan = repository.update_plan_node(plan_id, node_id, body or {})
        except ValueError as error:
            self._json(HTTPStatus.CONFLICT, envelope(message=str(error), success=False))
            return
        if plan is None:
            self._not_found()
            return
        errors = plan.validate()
        self._json(
            HTTPStatus.OK,
            envelope(
                {"plan_id": plan.plan_id, "version": plan.version, "node_id": node_id,
                 "valid": not errors, "errors": errors},
                success=not errors,
            ),
        )

    def _edit_plan_structure(self, path: str, body: dict) -> None:
        segments = path.strip("/").split("/")
        if len(segments) != 4 or segments[3] != "structure":
            self._not_found()
            return
        plan_id = segments[2]
        current = _DRAFT_PLANS.get(plan_id) or repository.get_plan(plan_id)
        if not current:
            self._not_found()
            return
        payload = dict(body or {})
        payload["plan_id"] = plan_id
        payload["version"] = current.version if plan_id in _DRAFT_PLANS else current.version + 1
        payload.setdefault("name", current.name)
        payload.setdefault("nodes", [node.to_dict() for node in current.nodes])
        payload.setdefault("edges", [edge.to_dict() for edge in current.edges])
        try:
            plan = Plan.from_dict(payload)
            errors = plan.validate()
            if plan_id in _DRAFT_PLANS:
                _DRAFT_PLANS[plan_id] = plan
            else:
                repository.save_plan(plan)
        except (KeyError, TypeError, ValueError) as error:
            self._json(HTTPStatus.BAD_REQUEST, envelope(message=str(error), success=False))
            return
        self._json(
            HTTPStatus.OK,
            envelope({
                "plan_id": plan.plan_id,
                "version": plan.version,
                "valid": not errors,
                "errors": errors,
                "dag": plan.to_dict(),
            }, success=not errors),
        )

    def _rollback_run(self, path: str, body: dict) -> None:
        # /api/runs/{run_id}/rollback  body: {"node_id": ..., "restart": true}
        run_id = path.split("/")[3]
        node_id = body.get("node_id")
        if not node_id:
            self._json(HTTPStatus.BAD_REQUEST, envelope(message="node_id is required", success=False))
            return
        result = repository.rollback_run(run_id, node_id)
        if result is None:
            self._not_found()
            return
        events.publish(run_id, "run.rolled_back", from_node=node_id, reset_nodes=result["reset_nodes"])
        repository.append_event(run_id, "run.rolled_back",
                                {"from_node": node_id, "reset_nodes": result["reset_nodes"]})
        restarted = False
        if body.get("restart", True):
            current_run = repository.get_run(run_id)
            plan = (repository.get_plan_version(current_run["plan_id"], current_run["plan_version"])
                    if current_run else None)
            restarted = bool(plan and scheduler.restart(run_id, plan))
        result["restarted"] = restarted
        self._json(HTTPStatus.ACCEPTED, envelope(result))

    def _requeue_dead_letter(self, path: str) -> None:
        # /api/runs/{run_id}/dlq/{node_id}/requeue
        segments = path.strip("/").split("/")
        if len(segments) != 6 or segments[3] != "dlq":
            self._not_found()
            return
        run_id, node_id = segments[2], segments[4]
        result = repository.requeue_dead_letter(run_id, node_id)
        if result is None:
            self._json(
                HTTPStatus.CONFLICT,
                envelope(message="dead-letter entry not found or already requeued", success=False),
            )
            return
        events.publish(run_id, "dlq.requeued", node_id=node_id, reset_nodes=result["reset_nodes"])
        repository.append_event(run_id, "dlq.requeued",
                                {"node_id": node_id, "dlq_id": result.get("dlq_id"),
                                 "reset_nodes": result["reset_nodes"]})
        recovered_run = repository.get_run(run_id)
        plan = (repository.get_plan_version(recovered_run["plan_id"], recovered_run["plan_version"])
                if recovered_run else None)
        if recovered_run and plan:
            latest = repository.get_plan(recovered_run["plan_id"])
            latest_node = next((n for n in (latest.nodes if latest else []) if n.node_id == node_id), None)
            bound_node = next((n for n in plan.nodes if n.node_id == node_id), None)
            if latest_node and bound_node:
                editable = {
                    "name", "role", "agent_id", "tool_id", "node_type", "prompt", "system_prompt",
                    "input_schema", "output_schema", "human_spec",
                    "mock_duration_ms", "fail_policy", "mock_result", "condition",
                    "max_retries", "retry_backoff_ms", "critical", "mock_fail_times",
                }
                patch = {
                    key: getattr(latest_node, key)
                    for key in editable
                    if getattr(latest_node, key) != getattr(bound_node, key)
                }
                if patch:
                    repository.save_run_node_override(run_id, node_id, patch)
        result["restarted"] = bool(plan and scheduler.restart(run_id, plan))
        self._json(HTTPStatus.ACCEPTED, envelope(result))

    def _resolve_hitl(self, path: str, body: dict) -> None:
        segments = path.strip("/").split("/")
        if len(segments) != 6 or segments[3] != "hitl":
            self._not_found()
            return
        run_id, node_id = segments[2], segments[4]
        decision = body.get("decision")
        if decision not in {"approve", "reject"}:
            self._json(
                HTTPStatus.BAD_REQUEST,
                envelope(message="decision must be approve or reject", success=False),
            )
            return
        changed = repository.resolve_hitl(
            run_id, node_id, decision, str(body.get("comment", ""))[:2000]
        )
        if not changed:
            self._json(
                HTTPStatus.CONFLICT,
                envelope(message="pending HITL request not found", success=False),
            )
            return
        self._json(
            HTTPStatus.OK,
            envelope({"run_id": run_id, "node_id": node_id, "decision": decision}),
        )

    def _submit_hitl(self, path: str, body: dict) -> None:
        """POST /api/runs/{run_id}/hitl/{node_id}/submit
        Body: {"values": {...}, "summary": "?", "warnings": [...], "submitter": "?"}

        把人作为子 Agent 交付的产物写入请求。之后调度器的 poll 循环会
        按 human_spec 校验、转成 NodeOutput、置为 CONSUMED,与 AI 走同一条通路。
        """
        segments = path.strip("/").split("/")
        if len(segments) != 6 or segments[3] != "hitl":
            self._not_found()
            return
        run_id, node_id = segments[2], segments[4]
        values = body.get("values")
        if not isinstance(values, dict):
            self._json(
                HTTPStatus.BAD_REQUEST,
                envelope(message="values must be an object", success=False),
            )
            return
        request = repository.get_hitl_request(run_id, node_id)
        if not request or request.get("status") != "PENDING":
            self._json(
                HTTPStatus.CONFLICT,
                envelope(message="pending HITL request not found", success=False),
            )
            return
        from domain import normalize_human_spec, validate_human_submission
        spec = request.get("spec") or normalize_human_spec(None)
        submission = {
            "values": values,
            "summary": str(body.get("summary") or "")[:2000],
            "warnings": [str(w) for w in (body.get("warnings") or [])][:20],
            "unresolved": [str(u) for u in (body.get("unresolved") or [])][:20],
            "evidence": list(body.get("evidence") or [])[:20],
        }
        errors = validate_human_submission(spec, submission)
        if errors:
            self._json(
                HTTPStatus.UNPROCESSABLE_ENTITY,
                envelope({"errors": errors}, message="submission invalid", success=False),
            )
            return
        submitter = str(body.get("submitter") or "human")[:120]
        changed = repository.submit_hitl(run_id, node_id, submission, submitter)
        if not changed:
            self._json(
                HTTPStatus.CONFLICT,
                envelope(message="pending HITL request not found", success=False),
            )
            return
        events.publish(
            run_id, "hitl.submitted",
            request_id=request["request_id"], node_id=node_id,
            submitter=submitter, field_count=len(values),
        )
        repository.append_event(
            run_id, "hitl.submitted",
            {"request_id": request["request_id"], "node_id": node_id,
             "submitter": submitter, "field_count": len(values)},
        )
        self._json(
            HTTPStatus.ACCEPTED,
            envelope({"run_id": run_id, "node_id": node_id, "status": "SUBMITTED"}),
        )

    def _upload_hitl_artifact(self, path: str, body: dict) -> None:
        """POST /api/runs/{run_id}/hitl/{node_id}/artifact
        Body: {"path": "review.md", "content": "...", "type": "doc?", "description": "?"}

        人上传的文件走同一套 Artifact 通道,返回 ``state://`` ref;前端把这个 ref
        塞进 submit 的 ``values`` 里,与 Agent 产物完全同构。
        """
        segments = path.strip("/").split("/")
        if len(segments) != 6 or segments[3] != "hitl":
            self._not_found()
            return
        run_id, node_id = segments[2], segments[4]
        request = repository.get_hitl_request(run_id, node_id)
        if not request or request.get("status") != "PENDING":
            self._json(
                HTTPStatus.CONFLICT,
                envelope(message="pending HITL request not found", success=False),
            )
            return
        art_path = str(body.get("path") or "").strip()
        content = body.get("content")
        if not art_path or not isinstance(content, str):
            self._json(
                HTTPStatus.BAD_REQUEST,
                envelope(message="path and content are required", success=False),
            )
            return
        artifact_id = f"hart_{uuid.uuid4().hex[:12]}"
        ref = repository.save_artifact(
            artifact_id, run_id, node_id, art_path[:200], content,
            artifact_type=str(body.get("type") or "doc"),
            description=str(body.get("description") or "human upload")[:500],
        )
        self._json(HTTPStatus.CREATED, envelope(ref))

    def _get_hitl_detail(self, path: str) -> None:
        """GET /api/runs/{run_id}/hitl/{node_id} — 拉取 spec + 状态,给前端画动态表单。"""
        segments = path.strip("/").split("/")
        if len(segments) != 5 or segments[3] != "hitl":
            self._not_found()
            return
        run_id, node_id = segments[2], segments[4]
        request = repository.get_hitl_request(run_id, node_id)
        if not request:
            self._not_found()
            return
        self._json(HTTPStatus.OK, envelope(request))

    def _get_workspace(self, path: str) -> None:
        """GET /api/workspace/{run_id} — 汇总 run 的产物 / commit / 分支视图。"""
        segments = path.strip("/").split("/")
        if len(segments) != 3:
            self._not_found()
            return
        run_id = segments[2]
        run = repository.get_run(run_id)
        if not run:
            self._not_found()
            return
        plan = repository.get_plan_version(run["plan_id"], run["plan_version"]) or repository.get_plan(run["plan_id"])
        artifacts_meta = repository.list_artifacts(run_id)
        # Hydrate body content so the工作区 file viewer can render on click without
        # a second request. Truncate large blobs to keep the response bounded.
        artifacts = []
        plan_nodes = {n.node_id: n for n in (plan.nodes if plan else [])}
        for meta in artifacts_meta:
            full = repository.get_artifact(run_id, meta["node_id"], meta["path"])
            content = (full or {}).get("content") or ""
            if len(content) > 16384:
                content = content[:16384] + "\n\n… (truncated)"
            node_meta = plan_nodes.get(meta["node_id"])
            artifacts.append({
                **meta,
                "node_name": node_meta.name if node_meta else meta["node_id"],
                "content": content,
            })
        node_by_id = {node["node_id"]: node for node in run.get("nodes", [])}
        branches = []
        for node_id, state in node_by_id.items():
            commit = state.get("workspace_commit")
            if not commit:
                continue
            node_meta = plan_nodes.get(node_id)
            branches.append({
                "branch": f"node/{node_id}",
                "commit": commit,
                "name": node_meta.name if node_meta else node_id,
                "status": state.get("execution_status"),
                "updated_at": state.get("updated_at"),
            })
        self._json(HTTPStatus.OK, envelope({
            "run_id": run_id,
            "plan_id": run["plan_id"],
            "plan_name": plan.name if plan else None,
            "status": run.get("status"),
            "base_commit": run.get("workspace_base_commit"),
            "head_commit": run.get("workspace_head_commit"),
            "artifacts": artifacts,
            "branches": branches,
        }))

    def _get_plan(self, path: str) -> None:
        segments = path.strip("/").split("/")
        plan_id = segments[2]
        version = None
        if len(segments) >= 4 and segments[3].startswith("v"):
            try:
                version = int(segments[3][1:])
            except ValueError:
                pass
        plan = repository.get_plan_version(plan_id, version) if version else repository.get_plan(plan_id)
        if not plan:
            self._not_found()
            return
        self._json(HTTPStatus.OK, envelope(plan.to_dict()))

    def _get_run(self, path: str, query: dict | None = None) -> None:
        query = query or {}
        segments = path.strip("/").split("/")
        if len(segments) < 3:
            self._not_found()
            return
        run_id = segments[2]
        if len(segments) == 4 and segments[3] == "stream":
            self._stream(run_id)
            return
        if len(segments) == 4 and segments[3] == "trace":
            # ``?tree=1`` returns the five-level Run→Plan→Node→Round→Tool tree;
            # the default flat shape stays byte-for-byte compatible with clients.
            if query.get("tree", ["0"])[0] in {"1", "true", "yes"}:
                tree = build_run_trace_tree(repository, run_id)
                if tree is None:
                    self._not_found()
                    return
                self._json(HTTPStatus.OK, envelope(tree))
                return
            trace = build_run_trace(repository, run_id)
            if trace is None:
                self._not_found()
                return
            # Settled runs are tail-sampled + shipped to the trace sink (read-only
            # side effect; never blocks or mutates execution state).
            if (trace.get("status") or "").upper() in {"COMPLETED", "FAILED", "CANCELLED"}:
                try:
                    trace["export"] = trace_exporter.export(trace)
                except Exception as error:  # never let observability break the read
                    trace["export"] = {"error": str(error)}
            self._json(HTTPStatus.OK, envelope(trace))
            return
        run = repository.get_run(run_id)
        if not run:
            self._not_found()
            return
        if len(segments) == 4 and segments[3] == "events":
            self._json(HTTPStatus.OK, envelope(repository.list_events(run_id)))
            return
        if len(segments) == 4 and segments[3] == "repairs":
            self._json(HTTPStatus.OK, envelope(repository.list_run_repairs(run_id)))
            return
        if len(segments) == 4 and segments[3] == "recovery-attempts":
            self._json(HTTPStatus.OK, envelope(repository.list_recovery_attempts(run_id)))
            return
        if len(segments) == 4 and segments[3] == "graph":
            self._json(
                HTTPStatus.OK,
                envelope(
                    {
                        "run_id": run_id,
                        "nodes": [
                            {"id": node["node_id"], "status": node["execution_status"], "attempts": node["attempt_count"]}
                            for node in run["nodes"]
                        ],
                    }
                ),
            )
            return
        if len(segments) == 4 and segments[3] == "artifacts":
            node_id = (query.get("node_id", [None])[0])
            self._json(HTTPStatus.OK, envelope(repository.list_artifacts(run_id, node_id)))
            return
        if len(segments) == 4 and segments[3] == "context-get":
            # ?ref=state://... OR ?node_id=..&path=..  — fetch one artifact body.
            ref = query.get("ref", [None])[0]
            node_id = query.get("node_id", [None])[0]
            art_path = query.get("path", [None])[0]
            result = context_get(repository, run_id, ref=ref, node_id=node_id, path=art_path)
            self._emit_context_event(run_id, node_id, "context.queried" if result["status"] == "ok" else "context.missing")
            self._json(HTTPStatus.OK, envelope(result, success=result["status"] == "ok"))
            return
        if len(segments) == 4 and segments[3] == "context-query":
            # ?node_id=..&q=..&scope=ancestors&max_results=5 — ancestor search.
            plan = repository.get_plan_version(run["plan_id"], run["plan_version"]) or repository.get_plan(run["plan_id"])
            node_id = query.get("node_id", [""])[0]
            question = query.get("q", [""])[0]
            scope = query.get("scope", ["ancestors"])[0]
            try:
                max_results = int(query.get("max_results", ["5"])[0])
            except ValueError:
                max_results = 5
            if not plan:
                self._not_found()
                return
            result = context_query(repository, plan, run_id, node_id, question, scope, max_results)
            self._emit_context_event(run_id, node_id, "context.queried" if result["status"] == "ok" else "context.missing")
            self._json(HTTPStatus.OK, envelope(result, success=result["status"] == "ok"))
            return
        self._json(HTTPStatus.OK, envelope(run))

    def _emit_context_event(self, run_id: str, node_id: str | None, event_type: str) -> None:
        """Record an on-demand query as a Trace fact (§8 context.queried/missing)."""
        try:
            repository.append_event(run_id, event_type, {"node_id": node_id or "", "source": "context_api"})
            events.publish(run_id, event_type, node_id=node_id or "", source="context_api")
        except Exception:  # observability must never break the read path
            pass

    # ------- New: dashboard summary / plan copy / recovery plan/execute ------

    NON_TERMINAL_NODE_STATUSES = {"PENDING", "RUNNING", "WAITING_HUMAN"}

    def _copy_plan(self, path: str, body: dict | None = None) -> None:
        """POST /api/plans/{plan_id}/copy — clone an existing DAG into a new plan_id."""
        segments = path.strip("/").split("/")
        if len(segments) != 4 or segments[3] != "copy":
            self._not_found()
            return
        plan_id = segments[2]
        version = (body or {}).get("version") if isinstance(body, dict) else None
        plan = repository.copy_plan(plan_id, int(version) if version else None)
        if plan is None:
            self._not_found()
            return
        self._json(HTTPStatus.CREATED, envelope({"new_plan_id": plan.plan_id, "name": plan.name}))

    def _archive_plan(self, path: str, body: dict) -> None:
        plan_id = path.strip("/").split("/")[2]
        archived = body.get("archived", True) if isinstance(body, dict) else True
        if not repository.archive_plan(plan_id, bool(archived)):
            self._not_found()
            return
        self._json(HTTPStatus.OK, envelope({
            "plan_id": plan_id, "archived": bool(archived),
        }))

    def _tool_stats(self) -> list[dict]:
        """Return catalog metadata enriched from append-only tool call events."""
        stats = {item["tool_id"]: dict(item) for item in _TOOL_CATALOG}
        with repository._connect() as connection:
            rows = connection.execute(
                """SELECT event_type,payload_json FROM runtime_events
                   WHERE event_type IN ('tool.called','tool.completed','tool.failed')"""
            ).fetchall()
        counts: dict[str, dict] = {}
        for row in rows:
            try:
                payload = json.loads(row["payload_json"])
            except (TypeError, ValueError):
                continue
            tool_id = payload.get("tool_id") or payload.get("tool")
            if not tool_id:
                continue
            item = counts.setdefault(str(tool_id), {
                "calls": 0, "success": 0, "failure": 0, "latencies": [], "cost": 0.0,
                "by_agent": {}, "by_dag": {},
            })
            event = row["event_type"]
            if event != "tool.completed" and event != "tool.failed":
                item["calls"] += 1
            if payload.get("status") in {"ok", "success", "SUCCEEDED"} or event == "tool.completed":
                item["success"] += 1
            if payload.get("status") in {"failed", "error", "FAILED"} or event == "tool.failed":
                item["failure"] += 1
            if payload.get("latency_ms") is not None:
                item["latencies"].append(float(payload["latency_ms"]))
            item["cost"] += float(payload.get("cost", 0) or 0)
            agent_id = payload.get("agent_id") or payload.get("agent")
            dag_id = payload.get("dag_id") or payload.get("plan_id")
            for bucket, key in ((item["by_agent"], agent_id), (item["by_dag"], dag_id)):
                if key:
                    stat = bucket.setdefault(str(key), {"calls": 0, "success": 0, "failure": 0})
                    stat["calls"] += 1
                    if event == "tool.completed" or payload.get("status") in {"ok", "success", "SUCCEEDED"}:
                        stat["success"] += 1
                    if event == "tool.failed" or payload.get("status") in {"failed", "error", "FAILED"}:
                        stat["failure"] += 1
        for tool_id, item in stats.items():
            observed = counts.get(tool_id)
            if not observed:
                item.setdefault("calls", 0)
                item.setdefault("failure_rate", round(1 - float(item.get("success_rate", 0) or 0), 4))
                item.setdefault("cost", item.get("avg_cost", 0.0))
                item.setdefault("by_agent", {})
                item.setdefault("by_dag", {})
                continue
            calls = max(observed["calls"], observed["success"] + observed["failure"], 1)
            item.update({
                "calls": observed["calls"], "success_rate": round(observed["success"] / calls, 4),
                "failure_rate": round(observed["failure"] / calls, 4),
                "avg_latency_ms": round(sum(observed["latencies"]) / len(observed["latencies"]), 2)
                    if observed["latencies"] else item.get("avg_latency_ms", 0),
                "cost": round(observed["cost"], 6),
                "by_agent": observed.get("by_agent", {}),
                "by_dag": observed.get("by_dag", {}),
            })
        for tool_id, observed in counts.items():
            if tool_id in stats:
                continue
            calls = max(observed["calls"], observed["success"] + observed["failure"], 1)
            stats[tool_id] = {
                "tool_id": tool_id, "server": "runtime", "type": "observed",
                "calls": observed["calls"],
                "success_rate": round(observed["success"] / calls, 4),
                "failure_rate": round(observed["failure"] / calls, 4),
                "avg_latency_ms": round(sum(observed["latencies"]) / len(observed["latencies"]), 2)
                    if observed["latencies"] else 0,
                "cost": round(observed["cost"], 6),
                "by_agent": observed.get("by_agent", {}),
                "by_dag": observed.get("by_dag", {}),
            }
        return list(stats.values())

    def _search(self, query: str) -> None:
        q = str(query or "").strip().lower()
        if not q:
            self._json(HTTPStatus.OK, envelope({"query": "", "groups": []}))
            return
        groups = []
        runs = [r for r in repository.list_runs(200)
                if q in str(r.get("run_id", "")).lower() or q in str(r.get("plan_name", "")).lower()]
        if runs:
            groups.append({"type": "Run", "items": [
                {"label": r.get("plan_name") or r["run_id"], "run_id": r["run_id"],
                 "href": f"/runs/{r['run_id']}"} for r in runs[:20]
            ]})
        plans = [p for p in repository.list_plans(200)
                 if q in str(p.get("plan_id", "")).lower() or q in str(p.get("name", "")).lower()]
        if plans:
            groups.append({"type": "DAG", "items": [
                {"label": p["name"], "plan_id": p["plan_id"], "version": p["version"],
                 "href": f"/dags/{p['plan_id']}/review"} for p in plans[:20]
            ]})
        hitl = [h for h in repository.list_pending_hitl()
                if q in str(h.get("run_id", "")).lower() or q in str(h.get("node_id", "")).lower()
                or q in str(h.get("prompt", "")).lower()]
        if hitl:
            groups.append({"type": "HITL", "items": [
                {"label": h.get("prompt") or h["node_id"], "run_id": h["run_id"],
                 "node_id": h["node_id"], "href": f"/hitl?run_id={h['run_id']}&node_id={h['node_id']}"}
                for h in hitl[:20]
            ]})
        tools = [t for t in self._tool_stats() if q in str(t.get("tool_id", "")).lower()]
        if tools:
            groups.append({"type": "Tool", "items": [
                {"label": t["tool_id"], "tool_id": t["tool_id"], "href": "/tools"} for t in tools
            ]})
        agents = [a for a in _AGENT_CATALOG
                  if q in str(a.get("agent_id", "")).lower()
                  or q in str(a.get("name", "")).lower()
                  or q in str(a.get("role", "")).lower()]
        if agents:
            groups.append({"type": "Agent", "items": [
                {"label": a["name"], "agent_id": a["agent_id"], "href": "/agents"} for a in agents
            ]})
        exceptions = [x for x in repository.list_exception_nodes()
                      if q in str(x.get("run_id", "")).lower()
                      or q in str(x.get("node_id", "")).lower()
                      or q in str(x.get("message", "")).lower()]
        if exceptions:
            groups.append({"type": "Exception", "items": [
                {"label": x.get("message") or x.get("node_id"), "run_id": x["run_id"],
                 "node_id": x.get("node_id"), "href": f"/runs/{x['run_id']}?node_id={x.get('node_id') or ''}"}
                for x in exceptions[:20]
            ]})
        artifacts = []
        for item in repository.list_runs(200):
            for artifact in repository.list_artifacts(item["run_id"]):
                if q in str(artifact.get("path", "")).lower() or q in str(artifact.get("artifact_id", "")).lower():
                    artifacts.append({
                        "label": artifact.get("path") or artifact.get("artifact_id"),
                        "run_id": item["run_id"], "node_id": artifact.get("node_id"),
                        "href": f"/runs/{item['run_id']}/workspace",
                    })
        if artifacts:
            groups.append({"type": "Artifact", "items": artifacts[:20]})
        self._json(HTTPStatus.OK, envelope({"query": query, "groups": groups}))

    def _get_plan_versions(self, path: str) -> None:
        """GET /api/plans/{plan_id}/versions — return persisted version rows."""
        segments = path.strip("/").split("/")
        if len(segments) != 5 or segments[3] != "versions":
            # /api/plans/{id}/versions has 5 segments after strip: api,plans,id,versions -> 4
            pass
        # api/plans/{plan_id}/versions → after strip: ['api','plans','{plan_id}','versions']
        if len(segments) != 4 or segments[3] != "versions":
            self._not_found()
            return
        plan_id = segments[2]
        versions = repository.plan_versions(plan_id)
        if versions is None:
            self._not_found()
            return
        self._json(HTTPStatus.OK, envelope(versions))

    def _dashboard_summary(self) -> None:
        """GET /api/dashboard/summary — the compact 三大问题 dashboard payload."""
        runs = repository.list_runs(100)
        now = time.time()
        local = time.localtime(now)
        day_start = time.mktime((local.tm_year, local.tm_mon, local.tm_mday, 0, 0, 0, 0, 0, -1))
        running = sum(1 for run in runs if run["status"] in {"PENDING", "QUEUED", "RUNNING"})
        waiting_hitl = sum(1 for run in runs if run["status"] == "WAITING_HUMAN")
        exception_index = repository.list_exception_nodes(100)
        exceptions = sum(1 for run in runs if run["status"] == "FAILED") + sum(
            1 for item in exception_index if item["event_type"] == "node.dead_lettered"
        )
        completed_today = sum(
            1 for run in runs
            if run["status"] == "COMPLETED" and (run.get("completed_at") or 0) >= day_start
        )

        recent_runs: list[dict] = []
        priority = [r for r in runs if r["status"] in {"PENDING", "RUNNING", "WAITING_HUMAN"}]
        others = [r for r in runs if r not in priority]
        for run in (priority + others)[:5]:
            detail = repository.get_run(run["run_id"]) or {}
            current_node = run.get("current_node")
            recent_runs.append({
                "run_id": run["run_id"],
                "plan_name": run.get("plan_name") or run.get("plan_id"),
                "status": run["status"],
                "current_node": current_node,
                "started_at": run.get("created_at"),
                "elapsed_sec": max(0, int(now - (run.get("created_at") or now))),
            })

        recent_exceptions = []
        for entry in exception_index[:5]:
            recent_exceptions.append({
                "run_id": entry.get("run_id"),
                "node_id": entry.get("node_id"),
                "node_name": entry.get("node_name") or entry.get("node_id"),
                "message": entry.get("message") or entry.get("error_type") or "",
                "created_at": entry.get("created_at"),
            })

        hitl_todos = []
        for entry in repository.list_pending_hitl()[:5]:
            hitl_todos.append({
                "run_id": entry.get("run_id"),
                "node_id": entry.get("node_id"),
                "prompt": entry.get("prompt") or "",
                "created_at": entry.get("created_at"),
            })

        # System health: simple heuristic — DOWN if all recent runs failed within 24h,
        # DEGRADED if there are any exceptions or DLQ items, otherwise UP. Defaults to UP.
        system_health = "UP"
        if exceptions and (exceptions >= max(1, running + completed_today)):
            system_health = "DEGRADED"
        if recent_exceptions and not (running or completed_today):
            system_health = "DEGRADED"

        self._json(HTTPStatus.OK, envelope({
            "system_health": system_health,
            "stats": {
                "running": running,
                "waiting_hitl": waiting_hitl,
                "exceptions": exceptions,
                "completed_today": completed_today,
            },
            "recent_runs": recent_runs,
            "recent_exceptions": recent_exceptions,
            "hitl_todos": hitl_todos,
        }))

    def _recovery_preview(self, run_id: str, body: dict) -> tuple[HTTPStatus, dict]:
        """Compute the recovery preview WITHOUT mutating state.

        Returns (status, payload) so both /plan and /execute can share the logic.
        """
        run = repository.get_run(run_id)
        if not run:
            return HTTPStatus.NOT_FOUND, envelope(message="run not found", success=False)
        plan = repository.get_plan_version(run["plan_id"], run["plan_version"]) or repository.get_plan(run["plan_id"])
        if not plan:
            return HTTPStatus.NOT_FOUND, envelope(message="plan not found", success=False)

        mode = str(body.get("mode") or "full")
        if mode not in {"full", "impact", "manual"}:
            return HTTPStatus.BAD_REQUEST, envelope(message="mode must be full/impact/manual", success=False)

        all_node_ids = [node.node_id for node in plan.nodes]
        node_set = set(all_node_ids)
        successors: dict[str, list[str]] = {nid: [] for nid in all_node_ids}
        predecessors: dict[str, list[str]] = {nid: [] for nid in all_node_ids}
        indegree = {nid: 0 for nid in all_node_ids}
        for edge in plan.edges:
            if edge.source in successors and edge.target in indegree:
                successors[edge.source].append(edge.target)
                predecessors[edge.target].append(edge.source)
                indegree[edge.target] += 1

        modified = [str(x) for x in (body.get("modified_node_ids") or []) if x in node_set]
        node_id = body.get("node_id")
        node_id = str(node_id) if node_id and str(node_id) in node_set else None
        selected = [str(x) for x in (body.get("selected_nodes") or []) if x in node_set]

        def downstream_closure(roots: list[str]) -> set[str]:
            visited: set[str] = set()
            frontier = list(roots)
            while frontier:
                current = frontier.pop()
                if current in visited or current not in successors:
                    continue
                visited.add(current)
                frontier.extend(successors.get(current, []))
            return visited

        node_status = {n["node_id"]: n.get("execution_status") for n in run.get("nodes") or []}
        will_rerun: set[str] = set()
        violations: list[str] = []
        snapshot_node_id = node_id

        if mode == "full":
            roots = [nid for nid in all_node_ids if indegree.get(nid, 0) == 0]
            will_rerun = set(all_node_ids)
            if snapshot_node_id is None:
                snapshot_node_id = roots[0] if roots else (all_node_ids[0] if all_node_ids else None)
        elif mode == "impact":
            roots = modified[:] if modified else ([node_id] if node_id else [])
            will_rerun = downstream_closure(roots)
            if snapshot_node_id is None:
                snapshot_node_id = roots[0] if roots else None
        else:  # manual
            will_rerun = set(selected)
            # A node whose ancestors (transitive) include a will_rerun node
            # must itself be in will_rerun, otherwise dependency is inconsistent.
            def ancestors(target: str) -> set[str]:
                seen: set[str] = set()
                frontier = list(predecessors.get(target, []))
                while frontier:
                    current = frontier.pop()
                    if current in seen:
                        continue
                    seen.add(current)
                    frontier.extend(predecessors.get(current, []))
                return seen
            for nid in all_node_ids:
                if nid in will_rerun:
                    continue
                if ancestors(nid) & will_rerun:
                    violations.append(f"节点 {nid} 的上游被选中重跑,但自身未被选中,存在依赖不一致")
            if snapshot_node_id is None and selected:
                snapshot_node_id = selected[0]

        # reuse = SUCCEEDED but not in will_rerun and not modified
        will_reuse = [
            nid for nid in all_node_ids
            if node_status.get(nid) in {"SUCCEEDED", "SKIPPED"}
            and nid not in will_rerun and nid not in modified
        ]
        modified_list = list(modified)
        will_rerun_list = sorted(will_rerun)
        unaffected = [
            nid for nid in all_node_ids
            if nid not in will_rerun and nid not in modified
        ]

        return HTTPStatus.OK, envelope({
            "run_id": run_id,
            "mode": mode,
            "snapshot_node_id": snapshot_node_id,
            "will_rerun": will_rerun_list,
            "will_reuse": will_reuse,
            "modified": modified_list,
            "unaffected": unaffected,
            "violations": violations,
        })

    def _recovery_plan(self, path: str, body: dict) -> None:
        """POST /api/runs/{run_id}/recovery/plan — preview impact, no state changes."""
        segments = path.strip("/").split("/")
        # api/runs/{run_id}/recovery/plan → ['api','runs','{run_id}','recovery','plan']
        if len(segments) != 5 or segments[3] != "recovery" or segments[4] != "plan":
            self._not_found()
            return
        run_id = segments[2]
        status, payload = self._recovery_preview(run_id, body or {})
        self._json(status, payload)

    def _recovery_execute(self, path: str, body: dict) -> None:
        """POST /api/runs/{run_id}/recovery/execute — commit the recovery plan."""
        segments = path.strip("/").split("/")
        if len(segments) != 5 or segments[3] != "recovery" or segments[4] != "execute":
            self._not_found()
            return
        run_id = segments[2]
        status, preview = self._recovery_preview(run_id, body or {})
        if status != HTTPStatus.OK:
            self._json(status, preview)
            return
        data = preview.get("data") or {}
        if data.get("violations"):
            self._json(
                HTTPStatus.UNPROCESSABLE_ENTITY,
                envelope({"violations": data["violations"]}, message="dependency inconsistency", success=False),
            )
            return
        snapshot_node_id = data.get("snapshot_node_id")
        if not snapshot_node_id:
            self._json(
                HTTPStatus.BAD_REQUEST,
                envelope(message="no snapshot_node_id could be determined", success=False),
            )
            return
        result = repository.rollback_run(run_id, snapshot_node_id)
        if result is None:
            self._not_found()
            return
        mode = data.get("mode")
        repository.mark_recovery_dispositions(
            run_id,
            data.get("will_rerun") or [],
            data.get("will_reuse") or [],
            data.get("modified") or [],
            data.get("unaffected") or [],
        )
        attempt_id = f"recovery_{uuid.uuid4().hex[:12]}"
        repository.record_recovery_attempt(
            attempt_id, run_id, mode or "impact", snapshot_node_id,
            data.get("will_rerun") or [], data.get("will_reuse") or [],
            data.get("modified") or [],
        )
        for repair in body.get("repairs") or []:
            if not isinstance(repair, dict) or not repair.get("node_id"):
                continue
            repository.save_run_repair(
                f"repair_{uuid.uuid4().hex[:12]}", run_id, str(repair["node_id"]),
                repair.get("before") or {}, repair.get("after") or {},
                repair.get("diff") or {}, mode or "impact",
                bool(body.get("save_as_plan")),
                str(body.get("modified_by") or body.get("operator") or "operator"),
            )
            if isinstance(repair.get("after"), dict):
                repository.save_run_node_override(
                    run_id, str(repair["node_id"]), repair["after"]
                )
        saved_plan_version = None
        if body.get("save_as_plan"):
            current_run = repository.get_run(run_id)
            base_plan = (
                repository.get_plan_version(current_run["plan_id"], current_run["plan_version"])
                if current_run else None
            )
            if base_plan:
                dag = base_plan.to_dict()
                if isinstance(body.get("structure"), dict):
                    dag.update({
                        key: value for key, value in body["structure"].items()
                        if key in {"nodes", "edges", "name"}
                    })
                for repair in body.get("repairs") or []:
                    target = next(
                        (node for node in dag.get("nodes", [])
                         if node.get("node_id") == repair.get("node_id")),
                        None,
                    )
                    if target is not None and isinstance(repair.get("after"), dict):
                        target.update(repair["after"])
                existing_versions = repository.plan_versions(base_plan.plan_id) or []
                dag["version"] = max(
                    [int(version["version"]) for version in existing_versions] or
                    [int(base_plan.version)]
                ) + 1
                try:
                    saved_plan = Plan.from_dict(dag)
                    if not repository.save_plan(saved_plan):
                        saved_plan_version = saved_plan.version
                except (KeyError, TypeError, ValueError):
                    saved_plan_version = None
        events.publish(
            run_id, "run.recovery.executed",
            mode=mode, snapshot_node_id=snapshot_node_id,
            rerun_count=len(data.get("will_rerun") or []),
            reuse_count=len(data.get("will_reuse") or []),
            modified_count=len(data.get("modified") or []),
        )
        repository.append_event(run_id, "run.recovery.executed", {
            "mode": mode,
            "snapshot_node_id": snapshot_node_id,
            "rerun_count": len(data.get("will_rerun") or []),
            "reuse_count": len(data.get("will_reuse") or []),
            "modified_count": len(data.get("modified") or []),
        })
        current_run = repository.get_run(run_id)
        plan = (repository.get_plan_version(current_run["plan_id"], current_run["plan_version"])
                if current_run else None)
        restarted = bool(plan and scheduler.restart(run_id, plan))
        self._json(HTTPStatus.ACCEPTED, envelope({
            "run_id": run_id,
            "snapshot_node_id": snapshot_node_id,
            "reset_nodes": result["reset_nodes"],
            "restarted": restarted,
            "mode": mode,
            "recovery_attempt_id": attempt_id,
            "saved_plan_version": saved_plan_version,
        }))

    def _dashboard(self) -> None:
        runs = repository.list_runs(100)
        active = sum(1 for run in runs if run["status"] in {"PENDING", "QUEUED", "RUNNING"})
        waiting_hitl = sum(1 for run in runs if run["status"] == "WAITING_HUMAN")
        failed_runs = sum(1 for run in runs if run["status"] == "FAILED")
        completed = sum(1 for run in runs if run["status"] == "COMPLETED")
        terminal = sum(1 for run in runs if run["status"] in {"COMPLETED", "FAILED", "CANCELLED"})
        now = time.time()
        local = time.localtime(now)
        day_start = time.mktime((local.tm_year, local.tm_mon, local.tm_mday, 0, 0, 0, 0, 0, -1))
        completed_today = sum(
            1 for run in runs
            if run["status"] == "COMPLETED" and float(run.get("completed_at") or 0) >= day_start
        )
        tokens = repository.sum_tokens_since(day_start)
        exceptions = repository.list_exception_nodes(40)
        self._json(
            HTTPStatus.OK,
            envelope(
                {
                    "active_runs": active,
                    "running": active,
                    "waiting_hitl": waiting_hitl,
                    "exceptions": failed_runs + sum(1 for item in exceptions if item["event_type"] == "node.dead_lettered"),
                    "today_completed": completed_today,
                    "completion_rate": round(completed / terminal, 3) if terminal else 0,
                    "pending_hitl": len(repository.list_pending_hitl()),
                    "today_tokens": tokens["total_tokens"],
                    "today_token_breakdown": tokens,
                    "recent_runs": runs[:4],
                    "recent_exceptions": exceptions[:8],
                }
            ),
        )

    def _stream(self, run_id: str) -> None:
        if not repository.get_run(run_id):
            self._not_found()
            return
        self.send_response(HTTPStatus.OK)
        self._cors_headers()
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        subscriber = events.subscribe(run_id)
        try:
            while True:
                if repository.get_run(run_id)["status"] in {"COMPLETED", "FAILED", "CANCELLED"}:
                    return
                try:
                    event = subscriber.get(timeout=10)
                    self.wfile.write(event.to_sse())
                    self.wfile.flush()
                except queue.Empty:
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            return
        finally:
            events.unsubscribe(run_id, subscriber)

    def _body(self) -> dict:
        content_length = int(self.headers.get("Content-Length", "0"))
        if not content_length:
            return {}
        try:
            return json.loads(self.rfile.read(content_length).decode("utf-8"))
        except json.JSONDecodeError:
            return {}

    def _json(self, status: HTTPStatus, payload: dict) -> None:
        encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self._cors_headers()
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def _html(self, file_path: Path) -> None:
        if not file_path.is_file():
            self._not_found()
            return
        content = file_path.read_bytes()
        self.send_response(HTTPStatus.OK)
        self._cors_headers()
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    @staticmethod
    def _standalone_page(path: str) -> Path:
        if "/trace" in path:
            return DEMO_DIR / "trace.html"
        if "/workspace" in path:
            return DEMO_DIR / "workspace.html"
        if "/recover" in path:
            return DEMO_DIR / "recover.html"
        if path.startswith("/dags/"):
            return DEMO_DIR / "dag-review.html"
        return DEMO_DIR / "run.html"

    def _javascript(self) -> None:
        self.send_response(HTTPStatus.OK)
        self._cors_headers()
        self.send_header("Content-Type", "application/javascript; charset=utf-8")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _cors_headers(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")

    def _not_found(self) -> None:
        self._json(HTTPStatus.NOT_FOUND, envelope(message="resource not found", success=False))


def _detect_lan_ip() -> str:
    """Best-effort discovery of the machine's LAN IP for a shareable URL."""
    import socket

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # No packet is actually sent; this just picks the default route interface.
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        sock.close()


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8080
    # Bind to 0.0.0.0 so other machines on the network (and tunnels) can reach it.
    host = os.environ.get("GRAPHHARNESS_HOST", "0.0.0.0")
    recovered = scheduler.recover()
    server = ThreadingHTTPServer((host, port), ApiHandler)
    lan_ip = _detect_lan_ip()
    print(
        f"GraphHarness backend listening on {host}:{port}"
        f" (agent_runtime={runtime.mode}, recovered {recovered} run(s))"
    )
    print(f"  · 本机访问:   http://127.0.0.1:{port}")
    print(f"  · 局域网访问: http://{lan_ip}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        runtime.close()


if __name__ == "__main__":
    main()
