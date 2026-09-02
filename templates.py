"""SOP 模板库:把常见的"可流水线化 + 强人工介入"任务沉淀为可复用 DAG。

一个人 = 一个流水线工厂:选一个模板 -> 传入任务名/目标 -> 一键落地成一张
可版本化、可运行、可回滚的真实 DAG。新增 SOP 只需要在这里加一个 builder
并登记进 ``TEMPLATES``,前端会自动出现在"创建任务"页的模板下拉里。
"""

from __future__ import annotations

import uuid
from typing import Callable


def _plan_id() -> str:
    return f"plan_{uuid.uuid4().hex[:12]}"


def _humans(assignee: str, instructions: str, extra_fields: list[dict] | None = None) -> dict:
    fields: list[dict] = [
        {"name": "decision", "kind": "enum", "label": "审批决定", "required": True,
         "enum": ["approve", "reject"], "hint": "approve 放行下游;reject 触发 fail_policy。"},
        {"name": "review_note", "kind": "markdown", "label": "审批意见", "required": True,
         "max_chars": 4000, "hint": "写清判断依据、风险与后续 Agent 需要关注的重点。"},
    ]
    fields.extend(extra_fields or [])
    return {"assignee": assignee, "instructions": instructions, "fields": fields}


def qualification_review(name: str, goal: str) -> dict:
    """资质审核 SOP —— 多平台特征核对 + 独立质量审 + 资质负责人审批 + 上线。"""
    return {
        "plan_id": _plan_id(), "version": 1, "name": name,
        "nodes": [
            {"node_id": "understand_goal", "name": "解析资质要求", "node_type": "START",
             "role": "Requirement Agent", "mock_duration_ms": 400, "mock_result": {"goal": goal}},
            {"node_id": "collect_platform_a", "name": "平台 A 特征核对", "node_type": "AGENT",
             "role": "Platform-A Agent", "mock_duration_ms": 800},
            {"node_id": "collect_platform_b", "name": "平台 B 特征核对", "node_type": "AGENT",
             "role": "Platform-B Agent", "mock_duration_ms": 800},
            {"node_id": "quality_review", "name": "独立质量审查", "node_type": "REVIEW",
             "role": "Review Agent", "mock_duration_ms": 500,
             "mock_result": {"quality_score": 0.94}},
            {"node_id": "owner_approval", "name": "资质负责人审批", "node_type": "HUMAN",
             "role": "Qualification Owner",
             "human_spec": _humans(
                 "qualification_owner",
                 "作为资质负责人,请审阅上游特征核对与质量审查结果,给出决策与意见,必要时上传补充材料。",
                 [{"name": "attachment", "kind": "artifact", "label": "补充材料(可选)",
                   "hint": "上传截图或文档后会自动填入 state:// 引用。"}],
             )},
            {"node_id": "publish", "name": "上线资质策略", "node_type": "TOOL",
             "role": "Publish Agent", "mock_duration_ms": 600},
            {"node_id": "final_report", "name": "汇总执行报告", "node_type": "REVIEW",
             "role": "Report Agent", "mock_duration_ms": 400},
        ],
        "edges": [
            {"source": "understand_goal", "target": "collect_platform_a"},
            {"source": "understand_goal", "target": "collect_platform_b"},
            {"source": "collect_platform_a", "target": "quality_review"},
            {"source": "collect_platform_b", "target": "quality_review"},
            {"source": "quality_review", "target": "owner_approval"},
            {"source": "owner_approval", "target": "publish"},
            {"source": "publish", "target": "final_report"},
        ],
    }


def customer_complaint(name: str, goal: str) -> dict:
    """客诉处置 SOP —— 分类 → 事实核对 → 补偿方案 → 主管审批 → 执行 → 结案。"""
    return {
        "plan_id": _plan_id(), "version": 1, "name": name,
        "nodes": [
            {"node_id": "triage", "name": "客诉分类与紧急度评估", "node_type": "START",
             "role": "Triage Agent", "mock_duration_ms": 350, "mock_result": {"goal": goal}},
            {"node_id": "fact_check", "name": "订单/物流事实核对", "node_type": "AGENT",
             "role": "Fact-Check Agent", "mock_duration_ms": 700},
            {"node_id": "compensation", "name": "生成补偿方案", "node_type": "AGENT",
             "role": "Compensation Agent", "mock_duration_ms": 600},
            {"node_id": "supervisor_review", "name": "客服主管审批", "node_type": "HUMAN",
             "role": "Support Supervisor",
             "human_spec": _humans(
                 "support_supervisor",
                 "请审阅补偿方案是否合理,并给出决定与备注。",
             )},
            {"node_id": "execute", "name": "执行补偿动作", "node_type": "TOOL",
             "role": "Execution Agent", "mock_duration_ms": 500},
            {"node_id": "close_report", "name": "结案报告", "node_type": "REVIEW",
             "role": "Report Agent", "mock_duration_ms": 400},
        ],
        "edges": [
            {"source": "triage", "target": "fact_check"},
            {"source": "fact_check", "target": "compensation"},
            {"source": "compensation", "target": "supervisor_review"},
            {"source": "supervisor_review", "target": "execute"},
            {"source": "execute", "target": "close_report"},
        ],
    }


def supplier_onboarding(name: str, goal: str) -> dict:
    """供应商准入 SOP —— 资质收集 → 合规扫描 + 风控评级 → 采购/法务双签 → 建档。"""
    return {
        "plan_id": _plan_id(), "version": 1, "name": name,
        "nodes": [
            {"node_id": "collect_docs", "name": "收集供应商资质材料", "node_type": "START",
             "role": "Onboarding Agent", "mock_duration_ms": 400, "mock_result": {"goal": goal}},
            {"node_id": "compliance_scan", "name": "合规扫描", "node_type": "AGENT",
             "role": "Compliance Agent", "mock_duration_ms": 700},
            {"node_id": "risk_score", "name": "风控评级", "node_type": "AGENT",
             "role": "Risk Agent", "mock_duration_ms": 600},
            {"node_id": "procurement_sign", "name": "采购主管审批", "node_type": "HUMAN",
             "role": "Procurement Lead",
             "human_spec": _humans("procurement_lead", "请审阅供应商信息并签署采购意见。")},
            {"node_id": "legal_sign", "name": "法务合规审批", "node_type": "HUMAN",
             "role": "Legal Reviewer",
             "human_spec": _humans("legal_reviewer", "请审阅合规扫描结果并签署法务意见。")},
            {"node_id": "archive", "name": "建立供应商档案", "node_type": "TOOL",
             "role": "Archive Agent", "mock_duration_ms": 500},
        ],
        "edges": [
            {"source": "collect_docs", "target": "compliance_scan"},
            {"source": "collect_docs", "target": "risk_score"},
            {"source": "compliance_scan", "target": "procurement_sign"},
            {"source": "risk_score", "target": "legal_sign"},
            {"source": "procurement_sign", "target": "archive"},
            {"source": "legal_sign", "target": "archive"},
        ],
    }


def knowledge_refresh(name: str, goal: str) -> dict:
    """知识库增量刷新 SOP —— 采集 → 清洗 → 差分 → 值班编辑审校 → 发布。"""
    return {
        "plan_id": _plan_id(), "version": 1, "name": name,
        "nodes": [
            {"node_id": "collect", "name": "采集增量数据", "node_type": "START",
             "role": "Collector Agent", "mock_duration_ms": 500, "mock_result": {"goal": goal}},
            {"node_id": "clean", "name": "清洗与去重", "node_type": "AGENT",
             "role": "Cleaner Agent", "mock_duration_ms": 600},
            {"node_id": "diff", "name": "与线上版本差分", "node_type": "AGENT",
             "role": "Diff Agent", "mock_duration_ms": 500},
            {"node_id": "editor_review", "name": "值班编辑审校", "node_type": "HUMAN",
             "role": "Editor",
             "human_spec": _humans("editor", "请审校差分内容并给出发布决定。")},
            {"node_id": "publish", "name": "发布到知识库", "node_type": "TOOL",
             "role": "Publisher Agent", "mock_duration_ms": 500},
        ],
        "edges": [
            {"source": "collect", "target": "clean"},
            {"source": "clean", "target": "diff"},
            {"source": "diff", "target": "editor_review"},
            {"source": "editor_review", "target": "publish"},
        ],
    }


def ad_review_strategy(name: str, goal: str) -> dict:
    """广告机审策略搭建 SOP：特征准备、DAG 搭建、测试迭代、发布与回传。"""
    return {
        "plan_id": _plan_id(), "version": 1, "name": name,
        "nodes": [
            {"node_id": "strategy_mount", "name": "检查策略树并挂载策略包", "node_type": "START",
             "role": "策略配置 Agent", "mock_duration_ms": 350,
             "mock_result": {"scope": "食品外包装", "business_line": "千川", "mounted": True}},
            {"node_id": "feature_checklist", "name": "比对上报 JSON 与特征清单", "node_type": "AGENT",
             "role": "特征清单 Agent", "mock_duration_ms": 500,
             "mock_result": {"missing_features": ["包装正面图片", "营养成分表", "0糖0脂0卡宣称"]}},
            {"node_id": "feature_review", "name": "审核缺失特征清单", "node_type": "HUMAN",
             "role": "特征负责人",
             "human_spec": _humans(
                 "feature_owner",
                 "请核对 SOP、上报 JSON 与 AI 输出的缺失特征清单，确认字段覆盖和命名规范。",
                 [{"name": "approved_features", "kind": "json", "label": "确认后的特征清单",
                   "required": True, "hint": "可修正或补充 AI 建议的特征。"}],
             )},
            {"node_id": "feature_publish", "name": "发布 report_data 与 V2 特征", "node_type": "TOOL",
             "role": "特征中心操作 Agent", "mock_duration_ms": 450,
             "mock_result": {"report_data_version": "draft-1", "v2_key": "mimo_content_feature_builder_v2_new"}},
            {"node_id": "dag_build", "name": "生成食品外包装机审 DAG", "node_type": "AGENT",
             "role": "MIMO DAG Builder", "mock_duration_ms": 700,
             "mock_result": {"nodes": ["图片处理", "LLM 初判", "结果解析", "条件判断", "结果输出"]}},
            {"node_id": "dag_review", "name": "确认流程、人审点与 Prompt", "node_type": "HUMAN",
             "role": "机审策略负责人",
             "human_spec": _humans(
                 "strategy_owner",
                 "请确认 DAG 流程、人审分流、Prompt 和两个测试检查点是否覆盖 SOP。",
                 [{"name": "human_review_required", "kind": "enum", "label": "是否保留人审分流",
                   "required": True, "enum": ["yes", "no"]},
                  {"name": "prompt_note", "kind": "markdown", "label": "Prompt 迭代意见",
                   "required": False, "max_chars": 4000}],
             )},
            {"node_id": "dag_test", "name": "用 object_id 921452953 测试迭代", "node_type": "REVIEW",
             "role": "效果评测 Agent", "mock_duration_ms": 650,
             "mock_result": {"object_id": "921452953", "todo_count": 0, "expected": "通过"}},
            {"node_id": "publish_approval", "name": "发布审批并获取 TagID", "node_type": "HUMAN",
             "role": "发布审批人",
             "human_spec": _humans(
                 "release_approver",
                 "测试达标后审批 MIMO 应用发布，确认上线影响和审批备注。",
                 [{"name": "approval_note", "kind": "markdown", "label": "发布审批备注",
                   "required": True, "max_chars": 2000}],
             )},
            {"node_id": "tag_output", "name": "创建 hit / hitdetail 输出特征集", "node_type": "TOOL",
             "role": "输出特征集 Builder", "mock_duration_ms": 500,
             "mock_result": {"hit": "食品外包装_千川_0糖0脂0卡_hit",
                             "hitdetail": "食品外包装_千川_0糖0脂0卡_hitdetail"}},
            {"node_id": "mount_verify", "name": "挂回策略树并验证线上调用", "node_type": "REVIEW",
             "role": "上线验证 Agent", "mock_duration_ms": 450,
             "mock_result": {"tag_id": "TAG-DEMO-921452953", "verified": True}},
        ],
        "edges": [
            {"source": "strategy_mount", "target": "feature_checklist"},
            {"source": "feature_checklist", "target": "feature_review"},
            {"source": "feature_review", "target": "feature_publish"},
            {"source": "feature_publish", "target": "dag_build"},
            {"source": "dag_build", "target": "dag_review"},
            {"source": "dag_review", "target": "dag_test"},
            {"source": "dag_test", "target": "publish_approval"},
            {"source": "publish_approval", "target": "tag_output"},
            {"source": "tag_output", "target": "mount_verify"},
        ],
    }


TemplateBuilder = Callable[[str, str], dict]

# 展示元数据(不含 builder,前端消费用)。generic 由 app.build_task_plan 提供,
# 这里只给它一条 metadata,dispatch 时会 fallback。
TEMPLATES: list[dict] = [
    {"template_id": "generic", "label": "通用协作任务",
     "description": "适用于没有专属 SOP 的临时任务,7 节点:目标解析 → 双分支协作 → 独立质量审 → 负责人审批 → 执行 → 汇总。",
     "node_count": 7, "human_nodes": 1},
    {"template_id": "qualification_review", "label": "资质审核",
     "description": "多平台特征核对(并行) → 独立质量审查 → 资质负责人审批 → 上线 → 汇总报告。",
     "node_count": 7, "human_nodes": 1},
    {"template_id": "customer_complaint", "label": "客诉处置",
     "description": "分类分级 → 订单/物流事实核对 → 补偿方案 → 客服主管审批 → 执行 → 结案。",
     "node_count": 6, "human_nodes": 1},
    {"template_id": "supplier_onboarding", "label": "供应商准入",
     "description": "收集资质 → 合规扫描 + 风控评级(并行) → 采购/法务双签 → 建档。",
     "node_count": 6, "human_nodes": 2},
    {"template_id": "knowledge_refresh", "label": "知识库刷新",
     "description": "采集 → 清洗 → 差分 → 值班编辑审校 → 发布。",
     "node_count": 5, "human_nodes": 1},
    {"template_id": "ad_review_strategy", "label": "广告机审策略搭建",
     "description": "策略挂载 → 特征清单 → 特征发布 → MIMO DAG → 测试迭代 → 发布审批 → Tag 回传。",
     "node_count": 10, "human_nodes": 3},
]

_BUILDERS: dict[str, TemplateBuilder] = {
    "qualification_review": qualification_review,
    "customer_complaint": customer_complaint,
    "supplier_onboarding": supplier_onboarding,
    "knowledge_refresh": knowledge_refresh,
    "ad_review_strategy": ad_review_strategy,
}


def build_from_template(
    template_id: str, name: str, goal: str, fallback: TemplateBuilder,
) -> dict:
    """Build a Plan dict for ``template_id``. Unknown ids fall back to the
    generic 7-node builder so /api/plans/generate remains the safe default."""
    builder = _BUILDERS.get(template_id)
    return builder(name, goal) if builder else fallback(name, goal)


def list_templates() -> list[dict]:
    return [dict(item) for item in TEMPLATES]
