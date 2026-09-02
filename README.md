# GraphHarness

> 多 Agent 协作编排引擎 — 将可 SOP 化的长链路、强人工介入任务转化为 DAG 流水线，实现"一人多 DAG、一 DAG 多 Run"。

GraphHarness 是一个轻量级、标准库优先的多 Agent 工作流编排引擎。它将复杂的业务 SOP 建模为可版本化、可运行的 DAG（有向无环图），通过 Kahn 拓扑调度实现并行执行，并内置了完整的人工介入（HITL）、失败治理、工作区隔离和 Trace 溯源能力。

## 核心特性

### 编排引擎
- **DAG 建模与校验**：节点唯一性、边引用、环检测等完整拓扑校验
- **Kahn 拓扑调度**：依赖解除即入队，最多 8 节点并行执行
- **条件分支**：基于上游 `NodeOutput.result` 的 DSL 裁决，未选节点自动 `SKIPPED`
- **Checkpoint 持久化**：每节点完成后保存快照，支持崩溃恢复与断点续跑

### Agent 运行时
- **Mock 模式**：零配置开箱即跑，本地开发不依赖任何外部服务
- **Live 模式**：OpenAI 兼容 LLM（GPT / DeepSeek / Qwen / Ollama）+ MCP 工具调用
- **自动降级**：LLM 不可用时自动回退 Mock，保证本地随时可跑
- **Tool-calling 循环**：多轮工具调用，支持 MCP stdio 和 HTTP 两种传输

### 人工介入（HITL）
- **人 = 子 Agent**：通过 `human_spec` 声明契约字段，人的产物与 AI 走同一条 Checkpoint / Trace 通路
- **结构化交付**：支持 text、markdown、enum、number、boolean、artifact、json 七种字段类型
- **契约校验**：必填字段缺失自动拒绝，保留 Run 在 WAITING_HUMAN 状态
- **审批兼容**：空字段时退化为 approve/reject 审批语义

### 失败治理
五级治理阶梯，逐级升级：

| 级别 | 策略 | 行为 |
|------|------|------|
| L1 | `retry` | 自动重试（可配置次数与退避），耗尽后终止 |
| L2 | `circuit_break` | 累计失败达阈值后熔断，取消前沿未执行节点 |
| L3 | `degrade` | 非关键节点失败 → 跳过，独立下游继续执行 |
| L4 | `dead_letter` | 关键节点失败 → 入死信队列，保留上下文供重放 |
| L5 | `terminate` | 立即终止整个 Run |

### 工作区隔离
- **Git 驱动**：每个 Run 一个 Git 仓库，每个可写节点独立 worktree
- **三方合并**：Merge 节点汇合并行分支，冲突自动代理裁决或升级 HITL
- **版本绑定**：每个产物关联 `commit_sha`，Trace 可追溯任意版本

### 可观测性
- **五级 Trace 树**：Run → Plan → Node → Round → Tool，含 Token 用量与延迟
- **SSE 实时推送**：前端通过 `GET /api/runs/{runId}/stream` 订阅实时事件
- **Artifact 引用化**：超大内容自动折叠为 `state://` 引用，按需拉取

## 快速开始

```bash
# 零依赖启动（Mock 模式）
python app.py

# 接入 LLM（Live 模式）
export GH_LLM_BASE_URL="https://api.deepseek.com/v1"
export GH_LLM_MODEL="deepseek-chat"
export GH_LLM_API_KEY="<your-key>"
python app.py
```

服务启动在 `http://127.0.0.1:8080`。

```powershell
# 验证演示 DAG
Invoke-RestMethod -Method Post `
  -Uri http://127.0.0.1:8080/api/plans/generate `
  -ContentType application/json `
  -Body (Get-Content .\sample_plan.json -Raw)

# 启动一个 Run
$run = Invoke-RestMethod -Method Post `
  -Uri http://127.0.0.1:8080/api/runs `
  -ContentType application/json `
  -Body '{"plan_id":"plan_demo_risk_review"}'

# 查看实时事件流
curl.exe -N http://127.0.0.1:8080/api/runs/$($run.data.run_id)/stream
```

## 项目结构

```
.
├── app.py              # 主入口：REST API + SSE 服务
├── domain.py           # 核心领域模型：Node / Plan / Edge / NodeOutput
├── scheduler.py        # Kahn 拓扑调度器：并行执行、失败治理、HITL
├── runtime.py          # Agent 运行时：LLM + MCP 工具调用循环
├── workspace.py        # Git 工作区管理：worktree 隔离、三方合并
├── repository.py       # SQLite 持久化：Plan / Run / Checkpoint / Artifact
├── context.py          # 上下文组装：优先级注入、预算裁剪
├── context_query.py    # 上下文查询：按需检索祖先域信息
├── events.py           # 事件总线：SSE 友好的发布/订阅
├── trace.py            # Trace 聚合：Gantt 视图、Token 统计
├── trace_sdk.py        # 五级 Trace 树：Run → Plan → Node → Round → Tool
├── trace_export.py     # Trace 导出器
├── templates.py        # SOP 模板库：6 种内置业务模板
├── demo_seed.py        # 演示数据播种 + 全功能自检
├── sop_seed.py         # SOP 标准案例播种
├── sample_plan.json    # 演示 DAG 定义
├── start-live.cmd      # Windows 一键启动（双击）
├── start-live.ps1      # PowerShell 一键启动（Ollama + Live 模式）
├── gh_*.py             # 测试文件
└── .gitignore
```

## REST API

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/system/health` | 健康检查（含运行时模式） |
| GET | `/api/dashboard/metrics` | 运行概览指标 |
| POST | `/api/plans/generate` | 根据模板/名称/目标生成 Plan |
| GET | `/api/plans/{planId}` | 获取 Plan 详情 |
| POST | `/api/plans/{planId}/validate` | 校验 DAG 拓扑 |
| POST | `/api/runs` | 启动 Run |
| GET | `/api/runs` | Run 列表 |
| GET | `/api/runs/{runId}` | Run 详情与节点状态 |
| GET | `/api/runs/{runId}/graph` | 前端画布数据 |
| GET | `/api/runs/{runId}/events` | 事件历史 |
| GET | `/api/runs/{runId}/stream` | SSE 实时事件流 |
| GET | `/api/runs/{runId}/trace` | Trace 溯源 |
| POST | `/api/runs/{runId}/cancel` | 取消 Run |
| POST | `/api/runs/{runId}/resume` | 崩溃恢复 |
| POST | `/api/runs/{runId}/rollback` | 回滚到指定节点 |
| GET | `/api/hitl` | 待处理人工节点 |
| POST | `/api/runs/{runId}/hitl/{nodeId}/submit` | 结构化提交人工产物 |
| POST | `/api/runs/{runId}/hitl/{nodeId}/decision` | 审批决定（兼容） |
| GET | `/api/dlq` | 死信队列列表 |

## 环境变量

| 变量 | 说明 | 默认值 |
|------|------|--------|
| `GH_LLM_BASE_URL` | OpenAI 兼容端点 | 未设置 → Mock 模式 |
| `GH_LLM_API_KEY` | API 密钥 | 空 |
| `GH_LLM_MODEL` | 模型名称 | 未设置 → Mock 模式 |
| `GH_LLM_TIMEOUT` | 单次调用超时（秒） | 60 |
| `GH_LLM_MAX_ROUNDS` | 每节点最大 tool-calling 轮数 | 6 |
| `GH_LLM_TEMPERATURE` | 采样温度 | 0.2 |
| `GH_MCP_SERVERS` | MCP Server 配置 JSON 数组 | 无 |

## 内置 SOP 模板

| 模板 | 节点数 | 人工节点 | 说明 |
|------|--------|----------|------|
| 通用协作任务 | 7 | 1 | 目标解析 → 双分支协作 → 质量审 → 审批 → 执行 |
| 资质审核 | 7 | 1 | 多平台特征核对 → 质量审查 → 负责人审批 → 上线 |
| 客诉处置 | 6 | 1 | 分类 → 事实核对 → 补偿方案 → 主管审批 → 执行 |
| 供应商准入 | 6 | 2 | 资质收集 → 合规扫描 + 风控 → 采购/法务双签 |
| 知识库刷新 | 5 | 1 | 采集 → 清洗 → 差分 → 编辑审校 → 发布 |
| 广告机审策略搭建 | 10 | 3 | 策略挂载 → 特征清单 → DAG 搭建 → 测试 → 审批 |

## License

MIT