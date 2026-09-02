"""异常五级治理端到端自检 (against a live Mock backend).

覆盖：
  L1 自动重试：mock_fail_times < max_retries+1 → 最终 SUCCEEDED，Run COMPLETED
  L2 熔断止损：多个 circuit_break 关键节点失败达阈值 → run.circuit_broken，前沿 CANCELLED
  L3 降级跳过：非关键 degrade 节点失败 → 该节点 SKIPPED，下游继续，Run COMPLETED
  L4 死信队列：关键 dead_letter 节点失败 → 进入 DLQ、Run FAILED；随后 /dlq 可见并可重放
  L5 终止    ：terminate 节点失败 → Run FAILED

用法:
    python gh_governance_test.py            # 默认 http://127.0.0.1:8090
    python gh_governance_test.py 8080
"""
import json
import sys
import time
import urllib.error
import urllib.request

PORT = sys.argv[1] if len(sys.argv) > 1 else "8090"
BASE = f"http://127.0.0.1:{PORT}/api"
results = []


def call(method, path, body=None, timeout=60):
    url = BASE + path
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if data else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode()
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as error:
        raw = error.read().decode()
        try:
            return error.code, json.loads(raw)
        except Exception:
            return error.code, {"raw": raw}


def record(feature, ok, evidence):
    results.append((feature, ok, evidence))
    print(f"[{'PASS' if ok else 'FAIL'}] {feature}: {evidence}")


def save_plan(plan):
    status, payload = call("POST", "/plans", plan)
    assert status in (200, 201), f"save plan failed: {status} {payload}"
    return plan["plan_id"]


def start_run(plan_id):
    status, payload = call("POST", "/runs", {"plan_id": plan_id})
    assert status in (200, 202), f"start run failed: {status} {payload}"
    return payload["data"]["run_id"]


def wait_terminal(run_id, timeout=30):
    deadline = time.time() + timeout
    terminal = {"COMPLETED", "FAILED", "CANCELLED", "WAITING_HUMAN"}
    while time.time() < deadline:
        status, payload = call("GET", f"/runs/{run_id}")
        run = payload.get("data", {})
        if run.get("status") in terminal:
            return run
        time.sleep(0.3)
    return call("GET", f"/runs/{run_id}")[1].get("data", {})


def node_status(run, node_id):
    return next((n["execution_status"] for n in run.get("nodes", []) if n["node_id"] == node_id), None)


def linear_plan(plan_id, nodes):
    """nodes: list of dicts (node_id required). Builds a simple START->...->end chain."""
    edges = [{"source": nodes[i]["node_id"], "target": nodes[i + 1]["node_id"]} for i in range(len(nodes) - 1)]
    return {"plan_id": plan_id, "version": 1, "name": plan_id, "nodes": nodes, "edges": edges}


# ---------------------------------------------------------------- L1 自动重试
def test_retry():
    pid = f"gov_retry_{int(time.time())}"
    plan = linear_plan(pid, [
        {"node_id": "start", "name": "开始", "node_type": "START", "mock_duration_ms": 20},
        {"node_id": "flaky", "name": "偶发失败", "node_type": "AGENT", "mock_duration_ms": 20,
         "fail_policy": "retry", "max_retries": 3, "retry_backoff_ms": 20, "mock_fail_times": 2},
        {"node_id": "done", "name": "收尾", "node_type": "REVIEW", "mock_duration_ms": 20},
    ])
    save_plan(plan)
    run = wait_terminal(start_run(pid))
    attempts = next((n.get("attempt_count", 0) for n in run.get("nodes", []) if n["node_id"] == "flaky"), 0)
    ok = run.get("status") == "COMPLETED" and node_status(run, "flaky") == "SUCCEEDED" and attempts >= 3
    record("L1 自动重试", ok, f"status={run.get('status')} flaky={node_status(run,'flaky')} attempts={attempts}")


# ---------------------------------------------------------------- L3 降级跳过
def test_degrade():
    pid = f"gov_degrade_{int(time.time())}"
    plan = linear_plan(pid, [
        {"node_id": "start", "name": "开始", "node_type": "START", "mock_duration_ms": 20},
        {"node_id": "optional", "name": "可选增强(非关键)", "node_type": "AGENT", "mock_duration_ms": 20,
         "fail_policy": "degrade", "critical": False, "mock_fail_times": 5, "max_retries": 1, "retry_backoff_ms": 10},
        {"node_id": "done", "name": "收尾", "node_type": "REVIEW", "mock_duration_ms": 20},
    ])
    save_plan(plan)
    run = wait_terminal(start_run(pid))
    ok = run.get("status") == "COMPLETED" and node_status(run, "optional") == "SKIPPED" and node_status(run, "done") == "SUCCEEDED"
    record("L3 降级跳过", ok, f"status={run.get('status')} optional={node_status(run,'optional')} done={node_status(run,'done')}")


# ---------------------------------------------------------------- L4 死信队列 + 重放
def test_dead_letter_and_requeue():
    pid = f"gov_dlq_{int(time.time())}"
    plan = linear_plan(pid, [
        {"node_id": "start", "name": "开始", "node_type": "START", "mock_duration_ms": 20},
        {"node_id": "critical_io", "name": "关键写库", "node_type": "TOOL", "mock_duration_ms": 20,
         "fail_policy": "dead_letter", "critical": True, "mock_fail_times": 99, "max_retries": 1, "retry_backoff_ms": 10},
        {"node_id": "done", "name": "收尾", "node_type": "REVIEW", "mock_duration_ms": 20},
    ])
    save_plan(plan)
    run_id = start_run(pid)
    run = wait_terminal(run_id)
    failed_and_parked = run.get("status") == "FAILED" and node_status(run, "critical_io") == "FAILED"

    _, payload = call("GET", "/dlq")
    dlq = payload.get("data", [])
    entry = next((d for d in dlq if d["run_id"] == run_id and d["node_id"] == "critical_io"), None)
    listed = entry is not None
    record("L4 死信队列入队", failed_and_parked and listed,
           f"status={run.get('status')} dlq_listed={listed} err={entry.get('error_type') if entry else None}")

    # 重放：把注入失败次数改回 0，再重放（重放会重置该节点为 PENDING 并重新调度）
    call("POST", f"/plans/{pid}/nodes/critical_io", {"mock_fail_times": 0})
    status, payload = call("POST", f"/runs/{run_id}/dlq/critical_io/requeue")
    requeued_ok = status in (200, 202) and payload.get("success")
    reset_nodes = payload.get("data", {}).get("reset_nodes", []) if requeued_ok else []
    run2 = wait_terminal(run_id)
    replayed_ok = run2.get("status") == "COMPLETED" and node_status(run2, "critical_io") == "SUCCEEDED"
    # 重放后该 DLQ 条目应从默认列表(PARKED)消失
    _, payload2 = call("GET", "/dlq")
    gone = not any(d["run_id"] == run_id and d["node_id"] == "critical_io" for d in payload2.get("data", []))
    record("L4 死信重放恢复", requeued_ok and replayed_ok and gone,
           f"requeue={status} reset={reset_nodes} status2={run2.get('status')} parked_cleared={gone}")


# ---------------------------------------------------------------- L2 熔断止损
def test_circuit_break():
    pid = f"gov_cb_{int(time.time())}"
    # 3 个并行的关键 circuit_break 节点全部失败；默认 failure_budget=3 → 熔断，取消其余 PENDING
    nodes = [{"node_id": "start", "name": "开始", "node_type": "START", "mock_duration_ms": 20}]
    for i in range(3):
        nodes.append({"node_id": f"cb{i}", "name": f"易碎服务{i}", "node_type": "AGENT", "mock_duration_ms": 20,
                      "fail_policy": "circuit_break", "critical": True, "mock_fail_times": 99})
    nodes.append({"node_id": "tail", "name": "下游(应被取消)", "node_type": "REVIEW", "mock_duration_ms": 20})
    edges = [{"source": "start", "target": f"cb{i}"} for i in range(3)]
    edges += [{"source": f"cb{i}", "target": "tail"} for i in range(3)]
    save_plan({"plan_id": pid, "version": 1, "name": pid, "nodes": nodes, "edges": edges})
    run_id = start_run(pid)
    run = wait_terminal(run_id)
    _, ev_payload = call("GET", f"/runs/{run_id}/events")
    events = ev_payload.get("data", [])
    tripped = any(e["event_type"] == "run.circuit_broken" for e in events)
    ok = run.get("status") == "FAILED" and tripped
    record("L2 熔断止损", ok, f"status={run.get('status')} circuit_broken_event={tripped} tail={node_status(run,'tail')}")


# ---------------------------------------------------------------- L5 终止
def test_terminate():
    pid = f"gov_term_{int(time.time())}"
    plan = linear_plan(pid, [
        {"node_id": "start", "name": "开始", "node_type": "START", "mock_duration_ms": 20},
        {"node_id": "hardfail", "name": "硬失败", "node_type": "AGENT", "mock_duration_ms": 20,
         "fail_policy": "terminate", "mock_fail_times": 99},
        {"node_id": "done", "name": "收尾", "node_type": "REVIEW", "mock_duration_ms": 20},
    ])
    save_plan(plan)
    run = wait_terminal(start_run(pid))
    ok = run.get("status") == "FAILED" and node_status(run, "hardfail") == "FAILED" and node_status(run, "done") == "PENDING"
    record("L5 终止", ok, f"status={run.get('status')} hardfail={node_status(run,'hardfail')} done={node_status(run,'done')}")


def main():
    print(f"== 异常五级治理端到端自检 @ {BASE} ==")
    status, _ = call("GET", "/system/health")
    if status != 200:
        print(f"后端未就绪 (health={status})，请先启动 {BASE.replace('/api','')} 上的 Mock 后端")
        sys.exit(2)
    test_retry()
    test_degrade()
    test_circuit_break()
    test_dead_letter_and_requeue()
    test_terminate()
    passed = sum(1 for _, ok, _ in results if ok)
    print(f"\n== 结果：{passed}/{len(results)} 通过 ==")
    sys.exit(0 if passed == len(results) else 1)


if __name__ == "__main__":
    main()
