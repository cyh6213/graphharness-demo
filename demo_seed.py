"""GraphHarness 演示数据播种 + 全功能自检 (against a live backend on :8080).

运行后：
  1. 逐一验证每个已实现功能，打印 PASS/FAIL 证据；
  2. 在系统里留下几个"可辨识"的 Run，供浏览器演示时直接点开：
       · [演示] 已完成闭环        -> COMPLETED（HITL 自动批准）
       · [演示] 等待人工审批      -> WAITING_HUMAN（停在 HITL 卡点，供现场审批/驳回）
       · [演示] 条件分支          -> 高风险分支 SUCCEEDED / 低风险分支 SKIPPED
       · [演示] 回滚重跑          -> 先跑完再回滚到中间节点并重跑成功
       · [演示] 已改节点的计划     -> 计划版本从 v1 升到 v2

用法:
    python demo_seed.py            # 默认 http://127.0.0.1:8080
    python demo_seed.py 8090       # 指定端口
"""
import json
import sys
import time
import urllib.error
import urllib.request

PORT = sys.argv[1] if len(sys.argv) > 1 else "8080"
BASE = f"http://127.0.0.1:{PORT}"
results = []
seeded = {}


def call(method, path, body=None, timeout=90):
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


def wait_status(run_id, target, timeout=120, poll=0.5):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        _, r = call("GET", f"/api/runs/{run_id}")
        last = r.get("data", {}).get("status")
        if last in target:
            return last
        time.sleep(poll)
    return last


def approve_pending(run_id, decision="approve", comment="演示自动处理"):
    _, r = call("GET", "/api/hitl")
    for item in r.get("data", []):
        if item.get("run_id") == run_id:
            call("POST", f"/api/runs/{run_id}/hitl/{item['node_id']}/decision",
                 {"decision": decision, "comment": comment})
            return item["node_id"]
    return None


def submit_pending_as_sub_agent(run_id, values, summary, artifacts=None, submitter="qa_agent"):
    """把人当作一个子 Agent 来交付:调用结构化 /submit 接口。

    这与 approve_pending 的区别是"契约级":approve 只回 decision,submit 回一整
    组按 human_spec 声明的字段(意见 + 附件 + 结构化标签),下游节点直接读 result。
    """
    _, r = call("GET", "/api/hitl")
    node_id = None
    for item in r.get("data", []):
        if item.get("run_id") == run_id:
            node_id = item["node_id"]
            break
    if not node_id:
        return None, {}
    resolved_values = dict(values)
    for name, spec in (artifacts or {}).items():
        _, art = call(
            "POST", f"/api/runs/{run_id}/hitl/{node_id}/artifact",
            {"path": spec["path"], "content": spec["content"],
             "type": spec.get("type", "doc"), "description": spec.get("description", "human upload")},
        )
        resolved_values[name] = art.get("data") or art  # /artifact 直接返回 ref 字典
    st, r = call(
        "POST", f"/api/runs/{run_id}/hitl/{node_id}/submit",
        {"values": resolved_values, "summary": summary, "submitter": submitter},
    )
    return node_id, {"http": st, "payload": r, "values": resolved_values}


print("=" * 72)
print(f"GraphHarness 演示数据播种 + 自检  ({BASE})")
print("=" * 72)

# 0. 健康 & 运行模式
st, r = call("GET", "/api/system/health")
d = r.get("data", {})
record("系统健康 / 运行模式", st == 200 and d.get("status") == "UP",
       f"status={d.get('status')} runtime={d.get('agent_runtime')} workers={d.get('workers')}")

# 1. 已完成闭环（创建->生成DAG->运行->HITL批准->完成）
st, r = call("POST", "/api/plans/generate", {"name": "[演示] 已完成闭环", "goal": "跑通创建→审查→运行→人审→完成的完整链路"})
pid = r.get("data", {}).get("plan_id")
st, r = call("POST", "/api/runs", {"plan_id": pid})
rid = r.get("data", {}).get("run_id")
f1 = wait_status(rid, {"WAITING_HUMAN", "COMPLETED", "FAILED"})
node = approve_pending(rid, "approve") if f1 == "WAITING_HUMAN" else None
f1b = wait_status(rid, {"COMPLETED", "FAILED"}) if node else f1
seeded["completed"] = rid
record("闭环: 创建→DAG→运行→HITL批准→完成", f1b == "COMPLETED",
       f"plan={pid} run={rid} status={f1b}")

# 2. Trace 溯源（span 树 / token / 工具调用）
st, r = call("GET", f"/api/runs/{rid}/trace")
d = r.get("data", {})
totals = d.get("totals", {})
record("Trace 溯源 (span/token/tool)", st == 200 and len(d.get("spans", [])) > 0,
       f"spans={len(d.get('spans', []))} wall_ms={d.get('wall_clock_ms')} "
       f"tokens={totals.get('total_tokens')} tool_calls={totals.get('tool_calls')}")

# 3. 事件日志（append-only）
st, r = call("GET", f"/api/runs/{rid}/events")
evs = r.get("data", [])
record("事件日志 (append-only)", st == 200 and len(evs) > 0,
       f"count={len(evs)} types={len(sorted({e.get('event_type') for e in evs}))}")

# 4. 等待人工审批（留一个 WAITING_HUMAN 供现场演示审批/驳回）
st, r = call("POST", "/api/plans/generate", {"name": "[演示] 等待人工审批", "goal": "停在 HITL 卡点，现场演示审批或驳回"})
pid2 = r.get("data", {}).get("plan_id")
st, r = call("POST", "/api/runs", {"plan_id": pid2})
rid2 = r.get("data", {}).get("run_id")
f2 = wait_status(rid2, {"WAITING_HUMAN", "COMPLETED", "FAILED"})
seeded["waiting"] = rid2
_, r = call("GET", "/api/hitl")
mine = [h for h in r.get("data", []) if h.get("run_id") == rid2]
record("HITL 卡点生成 (WAITING_HUMAN)", f2 == "WAITING_HUMAN" and len(mine) >= 1,
       f"run={rid2} status={f2} pending_for_run={len(mine)} (保留供现场审批)")

# 5. HITL 驳回 -> Run 失败（异常深究：可在 Trace/事件里追因）
st, r = call("POST", "/api/plans/generate", {"name": "[演示] 驳回失败(可深究)", "goal": "驳回后 Run 失败，用于演示异常深究"})
pid3 = r.get("data", {}).get("plan_id")
st, r = call("POST", "/api/runs", {"plan_id": pid3})
rid3 = r.get("data", {}).get("run_id")
wait_status(rid3, {"WAITING_HUMAN", "COMPLETED", "FAILED"})
approve_pending(rid3, "reject", "演示驳回")
f3 = wait_status(rid3, {"FAILED", "COMPLETED", "CANCELLED"})
seeded["failed"] = rid3
record("HITL 驳回→Run 失败 (异常深究素材)", f3 == "FAILED",
       f"run={rid3} status={f3}")

# 5b. HITL 人=子 Agent：结构化交付（意见 + markdown + 上传文件），下游读到与 AI 同构的 NodeOutput
st, r = call("POST", "/api/plans/generate",
             {"name": "[演示] 人=子Agent·结构化交付", "goal": "验证人提交按 human_spec 的字段化产物,下游可直接读"})
pid_sa = r.get("data", {}).get("plan_id")
st, r = call("POST", "/api/runs", {"plan_id": pid_sa})
rid_sa = r.get("data", {}).get("run_id")
f_sa_wait = wait_status(rid_sa, {"WAITING_HUMAN", "COMPLETED", "FAILED"})
sub_node, sub_ack = submit_pending_as_sub_agent(
    rid_sa,
    values={
        "decision": "approve",
        "review_note": "# 通过\n\n- 风险已缓解\n- 需要下游关注日志脱敏",
    },
    artifacts={
        "attachment": {"path": "review.md", "content": "# 现场审阅\n\n通过原因略。",
                        "type": "doc", "description": "人上传的审阅记录"},
    },
    summary="approve · 提交意见与附件",
    submitter="qa_agent",
)
f_sa = wait_status(rid_sa, {"COMPLETED", "FAILED"})
_, r = call("GET", f"/api/runs/{rid_sa}")
sa_nodes = {n["node_id"]: n for n in r.get("data", {}).get("nodes", [])}
sa_out = (sa_nodes.get(sub_node) or {}).get("output") or {}
sa_result = sa_out.get("result") or {}
sa_meta = sa_out.get("meta") or {}
sa_arts = sa_out.get("artifacts") or []
seeded["sub_agent"] = rid_sa
record(
    "HITL 人=子Agent 结构化交付 (result+artifact+meta.executor)",
    f_sa == "COMPLETED"
    and sa_result.get("decision") == "approve"
    and "通过" in str(sa_result.get("review_note", ""))
    and sa_meta.get("executor") == "human"
    and any(str(a.get("ref", "")).startswith("state://") for a in sa_arts),
    f"run={rid_sa} status={f_sa} node={sub_node} executor={sa_meta.get('executor')} "
    f"fields={list(sa_result.keys())} artifacts={len(sa_arts)}",
)

# 5c. 契约校验：漏填 required 字段应被 422 拒绝，Run 仍停在 WAITING_HUMAN
st, r = call("POST", "/api/plans/generate",
             {"name": "[演示] 人=子Agent·契约校验", "goal": "验证漏填必填字段被拒绝"})
pid_val = r.get("data", {}).get("plan_id")
st, r = call("POST", "/api/runs", {"plan_id": pid_val})
rid_val = r.get("data", {}).get("run_id")
wait_status(rid_val, {"WAITING_HUMAN", "COMPLETED", "FAILED"})
_, hitl = call("GET", "/api/hitl")
val_node = next((h["node_id"] for h in hitl.get("data", []) if h.get("run_id") == rid_val), None)
val_st, val_body = (None, {})
if val_node:
    val_st, val_body = call(
        "POST", f"/api/runs/{rid_val}/hitl/{val_node}/submit",
        {"values": {"decision": "approve"}, "submitter": "qa_agent"},
    )
_, r = call("GET", f"/api/runs/{rid_val}")
val_run_status = r.get("data", {}).get("status")
seeded["sub_agent_validation"] = rid_val
record(
    "HITL 契约校验 (漏填 → 422 且仍等待人接手)",
    val_st == 422
    and "review_note" in json.dumps(val_body.get("data") or {}, ensure_ascii=False)
    and val_run_status == "WAITING_HUMAN",
    f"run={rid_val} http={val_st} run_status={val_run_status}",
)

# 6. 条件分支（condition DSL + skip 未选中分支）
branch_plan = {
    "plan_id": f"plan_demo_branch_{int(time.time())}",
    "version": 1,
    "name": "[演示] 条件分支",
    "nodes": [
        {"node_id": "score", "name": "风险打分", "node_type": "START", "mock_duration_ms": 10,
         "mock_result": {"risk_score": 0.9}},
        {"node_id": "high", "name": "高风险→人审", "node_type": "AGENT", "mock_duration_ms": 10,
         "condition": {"source": "score", "path": "risk_score", "op": ">=", "value": 0.72}},
        {"node_id": "low", "name": "低风险→直通", "node_type": "AGENT", "mock_duration_ms": 10,
         "condition": {"source": "score", "path": "risk_score", "op": "<", "value": 0.72}},
    ],
    "edges": [{"source": "score", "target": "high"}, {"source": "score", "target": "low"}],
}
st, r = call("POST", "/api/plans", branch_plan)
bpid = r.get("data", {}).get("plan_id")
st, r = call("POST", "/api/runs", {"plan_id": bpid})
brid = r.get("data", {}).get("run_id")
wait_status(brid, {"COMPLETED", "FAILED"})
_, r = call("GET", f"/api/runs/{brid}")
nodes = {n["node_id"]: n["execution_status"] for n in r.get("data", {}).get("nodes", [])}
seeded["branch"] = brid
record("条件分支 (选中执行 / 未选中 SKIPPED)",
       nodes.get("high") == "SUCCEEDED" and nodes.get("low") == "SKIPPED",
       f"run={brid} nodes={nodes}")

# 7. 修改节点（编辑字段 + 计划升版）
st, r = call("POST", "/api/plans/generate", {"name": "[演示] 改节点后升版", "goal": "编辑节点并升版"})
pid5 = r.get("data", {}).get("plan_id")
_, r = call("GET", f"/api/plans/{pid5}")
before = r.get("data", {})
tnode = before.get("nodes", [{}])[0].get("node_id")
v0 = before.get("version")
st, r = call("POST", f"/api/plans/{pid5}/nodes/{tnode}",
             {"name": "已编辑·解析目标", "prompt": "用更严格的验收标准复述目标", "role": "Requirement Agent v2"})
v1 = (r.get("data") or {}).get("version")
_, r = call("GET", f"/api/plans/{pid5}")
after = {n["node_id"]: n for n in r.get("data", {}).get("nodes", [])}
seeded["edited_plan"] = pid5
record("修改节点 (字段生效 + 版本 v↑)",
       st == 200 and after.get(tnode, {}).get("name") == "已编辑·解析目标" and (v1 or 0) > (v0 or 0),
       f"plan={pid5} node={tnode} v={v0}->{v1}")

# 8. 回滚重跑（跑完 -> 回滚中间节点 -> 自动重跑成功）
chain_plan = {
    "plan_id": f"plan_demo_chain_{int(time.time())}",
    "version": 1,
    "name": "[演示] 回滚重跑",
    "nodes": [
        {"node_id": "a", "name": "A 采集", "node_type": "START", "mock_duration_ms": 10, "mock_result": {"ok": 1}},
        {"node_id": "b", "name": "B 加工", "node_type": "AGENT", "mock_duration_ms": 10, "mock_result": {"ok": 1}},
        {"node_id": "c", "name": "C 汇总", "node_type": "AGENT", "mock_duration_ms": 10, "mock_result": {"ok": 1}},
    ],
    "edges": [{"source": "a", "target": "b"}, {"source": "b", "target": "c"}],
}
st, r = call("POST", "/api/plans", chain_plan)
cpid = r.get("data", {}).get("plan_id")
st, r = call("POST", "/api/runs", {"plan_id": cpid})
crid = r.get("data", {}).get("run_id")
wait_status(crid, {"COMPLETED", "FAILED"})
st, r = call("POST", f"/api/runs/{crid}/rollback", {"node_id": "b", "restart": True})
rb = r.get("data", {})
final_rb = wait_status(crid, {"COMPLETED", "FAILED"})
_, r = call("GET", f"/api/runs/{crid}")
fnodes = {n["node_id"]: n["execution_status"] for n in r.get("data", {}).get("nodes", [])}
seeded["rollback"] = crid
record("回滚重跑 (重置后继 + 自动重跑)",
       set(rb.get("reset_nodes", [])) == {"b", "c"} and rb.get("restarted") is True
       and final_rb == "COMPLETED" and fnodes.get("c") == "SUCCEEDED",
       f"run={crid} reset={sorted(rb.get('reset_nodes', []))} restarted={rb.get('restarted')} final={final_rb}")

# 9. 崩溃恢复 / Resume 调度 API（幂等重建调度）
st, r = call("POST", f"/api/runs/{rid2}/resume")
record("Resume / 崩溃恢复调度 API", st in (200, 202, 409),
       f"run={rid2} resume_http={st} msg={r.get('message')}")

# 10. 取消 Run
st, r = call("POST", "/api/plans/generate", {"name": "[演示] 取消", "goal": "验证取消"})
pid6 = r.get("data", {}).get("plan_id")
st, r = call("POST", "/api/runs", {"plan_id": pid6})
rid6 = r.get("data", {}).get("run_id")
st, r = call("POST", f"/api/runs/{rid6}/cancel")
creq = r.get("data", {}).get("cancel_requested")
fc = wait_status(rid6, {"CANCELLED", "COMPLETED", "WAITING_HUMAN"}, timeout=30)
record("取消 Run", st == 200 and creq is True, f"run={rid6} cancel_requested={creq} final={fc}")

# 11. Dashboard 聚合指标
st, r = call("GET", "/api/dashboard/metrics")
d = r.get("data", {})
record("Dashboard 聚合指标", st == 200 and "active_runs" in d,
       f"active={d.get('active_runs')} completion={d.get('completion_rate')} "
       f"pending_hitl={d.get('pending_hitl')} today_tokens={d.get('today_tokens')}")


def gov_linear(pid, nodes):
    edges = [{"source": nodes[i]["node_id"], "target": nodes[i + 1]["node_id"]} for i in range(len(nodes) - 1)]
    return {"plan_id": pid, "version": 1, "name": pid, "nodes": nodes, "edges": edges}


def gov_node_status(run_id, node_id):
    _, r = call("GET", f"/api/runs/{run_id}")
    return next((n["execution_status"] for n in r.get("data", {}).get("nodes", []) if n["node_id"] == node_id), None)


# 12. 异常治理 L1 自动重试（偶发失败节点自动重试后成功）
pid = f"plan_demo_gov_retry_{int(time.time())}"
call("POST", "/api/plans", gov_linear(pid, [
    {"node_id": "start", "name": "开始", "node_type": "START", "mock_duration_ms": 10},
    {"node_id": "flaky", "name": "[治理] 偶发失败·自动重试", "node_type": "AGENT", "mock_duration_ms": 10,
     "fail_policy": "retry", "max_retries": 3, "retry_backoff_ms": 20, "mock_fail_times": 2},
    {"node_id": "done", "name": "收尾", "node_type": "REVIEW", "mock_duration_ms": 10},
]))
_, r = call("POST", "/api/runs", {"plan_id": pid})
grid = r.get("data", {}).get("run_id")
gf = wait_status(grid, {"COMPLETED", "FAILED"})
seeded["gov_retry"] = grid
record("L1 自动重试 (重试后成功)", gf == "COMPLETED" and gov_node_status(grid, "flaky") == "SUCCEEDED",
       f"run={grid} status={gf} flaky={gov_node_status(grid, 'flaky')}")

# 13. 异常治理 L3 降级跳过（非关键节点失败→跳过，下游继续）
pid = f"plan_demo_gov_degrade_{int(time.time())}"
call("POST", "/api/plans", gov_linear(pid, [
    {"node_id": "start", "name": "开始", "node_type": "START", "mock_duration_ms": 10},
    {"node_id": "optional", "name": "[治理] 可选增强·非关键降级", "node_type": "AGENT", "mock_duration_ms": 10,
     "fail_policy": "degrade", "critical": False, "mock_fail_times": 9, "max_retries": 1, "retry_backoff_ms": 10},
    {"node_id": "done", "name": "收尾", "node_type": "REVIEW", "mock_duration_ms": 10},
]))
_, r = call("POST", "/api/runs", {"plan_id": pid})
grid = r.get("data", {}).get("run_id")
gf = wait_status(grid, {"COMPLETED", "FAILED"})
seeded["gov_degrade"] = grid
record("L3 降级跳过 (非关键→SKIPPED，下游继续)",
       gf == "COMPLETED" and gov_node_status(grid, "optional") == "SKIPPED" and gov_node_status(grid, "done") == "SUCCEEDED",
       f"run={grid} status={gf} optional={gov_node_status(grid, 'optional')} done={gov_node_status(grid, 'done')}")

# 14. 异常治理 L2 熔断止损（多关键节点失败达阈值→熔断，取消前沿）
pid = f"plan_demo_gov_cb_{int(time.time())}"
cb_nodes = [{"node_id": "start", "name": "开始", "node_type": "START", "mock_duration_ms": 10}]
for i in range(3):
    cb_nodes.append({"node_id": f"cb{i}", "name": f"[治理] 易碎服务{i}·熔断", "node_type": "AGENT",
                     "mock_duration_ms": 10, "fail_policy": "circuit_break", "critical": True, "mock_fail_times": 9})
cb_nodes.append({"node_id": "tail", "name": "下游(应被熔断取消)", "node_type": "REVIEW", "mock_duration_ms": 10})
cb_edges = [{"source": "start", "target": f"cb{i}"} for i in range(3)]
cb_edges += [{"source": f"cb{i}", "target": "tail"} for i in range(3)]
call("POST", "/api/plans", {"plan_id": pid, "version": 1, "name": pid, "nodes": cb_nodes, "edges": cb_edges})
_, r = call("POST", "/api/runs", {"plan_id": pid})
grid = r.get("data", {}).get("run_id")
gf = wait_status(grid, {"COMPLETED", "FAILED"})
_, r = call("GET", f"/api/runs/{grid}/events")
tripped = any(e.get("event_type") == "run.circuit_broken" for e in r.get("data", []))
seeded["gov_circuit"] = grid
record("L2 熔断止损 (达阈值熔断，取消前沿)", gf == "FAILED" and tripped,
       f"run={grid} status={gf} circuit_broken={tripped} tail={gov_node_status(grid, 'tail')}")

# 15. 异常治理 L4 死信队列（关键节点失败→入 DLQ，保留供现场重放）
pid = f"plan_demo_gov_dlq_{int(time.time())}"
call("POST", "/api/plans", gov_linear(pid, [
    {"node_id": "start", "name": "开始", "node_type": "START", "mock_duration_ms": 10},
    {"node_id": "critical_io", "name": "[治理] 关键写库·死信队列", "node_type": "TOOL", "mock_duration_ms": 10,
     "fail_policy": "dead_letter", "critical": True, "mock_fail_times": 99, "max_retries": 1, "retry_backoff_ms": 10},
    {"node_id": "done", "name": "收尾", "node_type": "REVIEW", "mock_duration_ms": 10},
]))
_, r = call("POST", "/api/runs", {"plan_id": pid})
grid = r.get("data", {}).get("run_id")
gf = wait_status(grid, {"COMPLETED", "FAILED"})
# 把注入失败次数改回 0，便于现场“重放”一键恢复成功
call("POST", f"/api/plans/{pid}/nodes/critical_io", {"mock_fail_times": 0})
_, r = call("GET", "/api/dlq")
parked = any(x["run_id"] == grid and x["node_id"] == "critical_io" for x in r.get("data", []))
seeded["gov_dlq"] = grid
record("L4 死信队列 (关键节点入 DLQ，可现场重放)", gf == "FAILED" and parked,
       f"run={grid} status={gf} dlq_parked={parked} (已把 mock_fail_times 归零，重放即成功)")

print("=" * 72)
passed = sum(1 for _, ok, _ in results if ok)
print(f"自检合计: {passed}/{len(results)} PASS")
print("-" * 72)
print("演示可直接点开的 Run / Plan（记下 ID，在网页里对号入座）:")
labels = {
    "completed": "已完成闭环 (Runs 里状态=已完成，可看 Trace 甘特图)",
    "waiting": "等待人工 (去 HITL 工作台演示 批准/驳回)",
    "failed": "驳回失败 (演示 异常深究：Trace + 事件日志追因)",
    "branch": "条件分支 (Run 详情执行图：high=已完成, low=已跳过)",
    "rollback": "回滚重跑 (Run 详情点『回滚重跑…』)",
    "edited_plan": "已改节点计划 (DAG 审查页版本已升到 v2)",
    "gov_retry": "L1 自动重试 (Run 详情事件日志可见『已安排自动重试』)",
    "gov_degrade": "L3 降级跳过 (执行图 optional=已跳过, done=已完成)",
    "gov_circuit": "L2 熔断止损 (事件日志『已熔断止损』, 下游被取消)",
    "gov_dlq": "L4 死信队列 (去『异常治理』页，点该节点『重放』即恢复成功)",
}
for key, text in labels.items():
    if key in seeded:
        print(f"  · {seeded[key]:<28} {text}")
print("=" * 72)
