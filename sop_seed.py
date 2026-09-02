"""播种 SOP 标准案例：广告机审策略搭建。

默认创建一个停在第一个 HITL 的 Run，方便从前端逐步演示。
使用 ``--complete`` 会依次提交三个审批节点，生成完整 Trace。
"""

from __future__ import annotations

import json
import sys
import time
import urllib.request


PORT = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1].isdigit() else "8080"
COMPLETE = "--complete" in sys.argv
BASE = f"http://127.0.0.1:{PORT}"


def call(method: str, path: str, body: dict | None = None) -> dict:
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    request = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data else {},
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        payload = json.loads(response.read().decode("utf-8"))
    if not payload.get("success", True):
        raise RuntimeError(payload.get("message", "request failed"))
    return payload.get("data") or {}


def wait_for_hitl(run_id: str) -> dict | None:
    deadline = time.time() + 30
    while time.time() < deadline:
        pending = [item for item in call("GET", "/api/hitl") if item.get("run_id") == run_id]
        if pending:
            return pending[0]
        status = call("GET", f"/api/runs/{run_id}").get("status")
        if status in {"COMPLETED", "FAILED", "CANCELLED"}:
            return None
        time.sleep(0.25)
    raise TimeoutError("等待 HITL 节点超时")


plan = call(
    "POST",
    "/api/plans/generate",
    {
        "template_id": "ad_review_strategy",
        "name": "食品外包装_千川_0糖0脂0卡 · 标准案例",
        "goal": (
            "按 SOP 完成食品外包装千川 0糖0脂0卡机审策略搭建，"
            "验证特征清单、MIMO DAG、object_id=921452953 测试、发布审批和 Tag 回传。"
        ),
    },
)
run = call(
    "POST",
    "/api/runs",
    {
        "plan_id": plan["plan_id"],
        "parameters": {
            "task_name": "食品外包装_千川_0糖0脂0卡 · 标准案例",
            "goal": "完整演示策略树、DAG、HITL、Trace 与发布回传",
            "object_id": "921452953",
            "workspace_baseline": "main",
            "execution_policy": "kahn",
            "budget": 0,
            "timeout": 1800,
        },
    },
)
run_id = run["run_id"]
print(f"plan_id={plan['plan_id']}")
print(f"run_id={run_id}")

if COMPLETE:
    decisions = {
        "feature_review": {
            "decision": "approve",
            "review_note": "已核对 SOP 与上报字段，确认特征清单完整。",
            "approved_features": ["包装正面图片", "营养成分表", "0糖0脂0卡宣称"],
        },
        "dag_review": {
            "decision": "approve",
            "review_note": "流程、人审分流、Prompt 和测试检查点均符合 SOP。",
            "human_review_required": "yes",
            "prompt_note": "保留对公章、复杂宣称和低置信度样本的人审分流。",
        },
        "publish_approval": {
            "decision": "approve",
            "review_note": "测试通过，允许发布并挂回策略树。",
            "approval_note": "食品外包装_千川_0糖0脂0卡",
        },
    }
    while True:
        item = wait_for_hitl(run_id)
        if not item:
            break
        values = decisions.get(item["node_id"], {"decision": "approve", "review_note": "标准案例审批通过。"})
        call(
            "POST",
            f"/api/runs/{run_id}/hitl/{item['node_id']}/submit",
            {"values": values, "summary": values["review_note"], "submitter": "sop_case_owner"},
        )
        print(f"approved={item['node_id']}")
    print("status=" + str(call("GET", f"/api/runs/{run_id}").get("status")))
else:
    item = wait_for_hitl(run_id)
    print("waiting_node=" + str(item.get("node_id") if item else "none"))
