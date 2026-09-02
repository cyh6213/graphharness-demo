"""Real Agent runtime: OpenAI-compatible LLM + MCP tools + tool-calling loop.

Built on the official ``openai`` and ``mcp`` SDKs instead of hand-rolled HTTP,
so protocol details, retries and transport edge cases are maintained upstream.
The runtime is provider agnostic: any OpenAI-compatible Chat Completions
endpoint works (OpenAI / DeepSeek / Volcano Ark / vLLM / Ollama) by pointing
GH_LLM_BASE_URL at it. When no LLM is configured, ``build_runtime`` returns a
runtime whose ``is_live()`` is False; the scheduler then falls back to the Mock
node executor so local development never breaks.

The scheduler stays synchronous and multi-threaded. The MCP SDK is async, so
``McpSession`` bridges it onto a dedicated background event loop and preserves
the previous synchronous contract (``.tools`` / ``.call_tool``), meaning
``McpToolHub``, ``AgentRuntime`` and the scheduler are unchanged.

Environment variables
----------------------
GH_LLM_BASE_URL   e.g. https://api.openai.com/v1  (or http://localhost:11434/v1)
GH_LLM_API_KEY    provider key ("" allowed for keyless local servers)
GH_LLM_MODEL      e.g. gpt-4o-mini / deepseek-chat / qwen2.5
GH_LLM_TIMEOUT    per-call HTTP timeout seconds (default 60)
GH_LLM_MAX_ROUNDS max tool-calling rounds per node (default 6)
GH_LLM_TEMPERATURE sampling temperature (default 0.2)
GH_MCP_SERVERS    JSON array of MCP server configs, e.g.
                  [{"name":"fs","transport":"stdio","command":"npx",
                    "args":["-y","@modelcontextprotocol/server-filesystem","."]},
                   {"name":"web","transport":"http","url":"http://127.0.0.1:9000/mcp"}]
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import threading
import time
from concurrent.futures import Future
from dataclasses import dataclass, field
from typing import Any, Callable

from openai import (
    APIConnectionError,
    APIError,
    APIStatusError,
    APITimeoutError,
    OpenAI,
)

from context import build_node_context

EmitFn = Callable[..., None]

_TOOL_NAME_RE = re.compile(r"[^a-zA-Z0-9_-]")
_NAMESPACE_SEP = "__"


class RuntimeNotConfigured(RuntimeError):
    """Raised when a live LLM run is requested but no endpoint is configured."""


class RuntimeExecutionError(RuntimeError):
    """Raised when a live run is configured but fails irrecoverably."""


# --------------------------------------------------------------------------- #
# OpenAI-compatible LLM client (official openai SDK)
# --------------------------------------------------------------------------- #
@dataclass
class LlmConfig:
    base_url: str
    api_key: str
    model: str
    timeout: float = 60.0
    temperature: float = 0.2
    max_rounds: int = 6

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "LlmConfig | None":
        env = env if env is not None else dict(os.environ)
        base_url = (env.get("GH_LLM_BASE_URL") or "").strip().rstrip("/")
        model = (env.get("GH_LLM_MODEL") or "").strip()
        if not base_url or not model:
            return None
        return cls(
            base_url=base_url,
            api_key=(env.get("GH_LLM_API_KEY") or "").strip(),
            model=model,
            timeout=_float(env.get("GH_LLM_TIMEOUT"), 60.0),
            temperature=_float(env.get("GH_LLM_TEMPERATURE"), 0.2),
            max_rounds=int(_float(env.get("GH_LLM_MAX_ROUNDS"), 6.0)),
        )


class LlmClient:
    """OpenAI-compatible Chat Completions client backed by the official SDK.

    Returns plain dicts so the rest of the runtime keeps the same shape it had
    when talking to the raw HTTP API.
    """

    def __init__(self, config: LlmConfig) -> None:
        self.config = config
        # Ollama and other keyless servers reject an empty key, so send a
        # harmless placeholder when none is configured.
        self._client = OpenAI(
            base_url=config.base_url,
            api_key=config.api_key or "no-key",
            timeout=config.timeout,
            max_retries=2,
        )

    def chat(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "model": self.config.model,
            "messages": messages,
            "temperature": self.config.temperature,
        }
        if tools:
            kwargs["tools"] = tools
            kwargs["tool_choice"] = "auto"
        try:
            completion = self._client.chat.completions.create(**kwargs)
        except APIStatusError as error:
            detail = str(getattr(error, "message", "") or error)[:500]
            raise RuntimeExecutionError(f"LLM HTTP {error.status_code}: {detail}") from error
        except (APIConnectionError, APITimeoutError) as error:
            raise RuntimeExecutionError(f"LLM transport error: {error}") from error
        except APIError as error:
            raise RuntimeExecutionError(f"LLM API error: {error}") from error
        return completion.model_dump()


# --------------------------------------------------------------------------- #
# MCP client (JSON-RPC 2.0 over stdio or HTTP)
# --------------------------------------------------------------------------- #
@dataclass
class McpServerConfig:
    name: str
    transport: str  # "stdio" | "http"
    command: str | None = None
    args: list[str] = field(default_factory=list)
    env: dict[str, str] = field(default_factory=dict)
    url: str | None = None
    timeout: float = 30.0

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "McpServerConfig":
        return cls(
            name=str(raw["name"]),
            transport=str(raw.get("transport", "stdio")),
            command=raw.get("command"),
            args=list(raw.get("args", [])),
            env=dict(raw.get("env", {})),
            url=raw.get("url"),
            timeout=_float(raw.get("timeout"), 30.0),
        )


class _AsyncLoopThread:
    """A dedicated background event loop for driving async MCP sessions.

    The scheduler is synchronous; the MCP SDK is async. This runs one event
    loop on its own thread and lets synchronous callers submit coroutines and
    block for the result, so the rest of the runtime stays unchanged.
    """

    def __init__(self) -> None:
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run, daemon=True, name="mcp-loop")
        self._thread.start()

    def _run(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    def submit(self, coro: Any) -> Future:
        return asyncio.run_coroutine_threadsafe(coro, self._loop)

    def run(self, coro: Any, timeout: float | None = None) -> Any:
        return self.submit(coro).result(timeout)

    def stop(self) -> None:
        self._loop.call_soon_threadsafe(self._loop.stop)


class McpSession:
    """One initialized MCP server connection exposing tools/list and tools/call.

    Backed by the official ``mcp`` SDK (async), bridged onto a shared background
    event loop so the public surface (``.tools`` list of dicts, synchronous
    ``.call_tool``) matches what ``McpToolHub`` already expects.
    """

    def __init__(self, config: McpServerConfig, loop: _AsyncLoopThread) -> None:
        self.config = config
        self._loop = loop
        self.tools: list[dict[str, Any]] = []
        self._session: Any = None
        self._commands: Any = None  # asyncio.Queue, created inside _serve
        self._serve_future: Future | None = None
        self._ready: Future = Future()  # thread-safe handshake signal
        self._closed = False

    # -- lifecycle -------------------------------------------------------- #
    def start(self) -> None:
        """Open the transport, initialize, and cache the tool catalog.

        The whole session lives inside a single long-running coroutine so that
        the SDK's anyio cancel scopes are always entered and exited on the same
        task. Synchronous callers talk to it through a command queue, and the
        handshake result is delivered via a thread-safe Future.
        """
        self._serve_future = self._loop.submit(self._serve())
        self.tools = self._ready.result(timeout=self.config.timeout)

    async def _serve(self) -> None:
        from contextlib import AsyncExitStack

        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client

        self._commands = asyncio.Queue()
        try:
            async with AsyncExitStack() as stack:
                if self.config.transport == "stdio":
                    if not self.config.command:
                        raise ValueError(f"MCP server {self.config.name}: stdio transport needs 'command'")
                    params = StdioServerParameters(
                        command=self.config.command,
                        args=self.config.args,
                        env={**os.environ, **self.config.env},
                    )
                    read, write = await stack.enter_async_context(stdio_client(params))
                elif self.config.transport == "http":
                    if not self.config.url:
                        raise ValueError(f"MCP server {self.config.name}: http transport needs 'url'")
                    from mcp.client.streamable_http import streamable_http_client

                    read, write, _ = await stack.enter_async_context(
                        streamable_http_client(self.config.url)
                    )
                else:
                    raise ValueError(f"unsupported MCP transport: {self.config.transport}")

                session = await stack.enter_async_context(ClientSession(read, write))
                await session.initialize()
                listed = await session.list_tools()
                self._session = session
                tools = [self._tool_to_dict(tool) for tool in listed.tools]
                self._ready.set_result(tools)  # unblock start()

                # Serve tool calls until close() enqueues a stop sentinel.
                while True:
                    command, args, result_future = await self._commands.get()
                    if command == "stop":
                        result_future.set_result(None)
                        break
                    try:
                        result = await session.call_tool(args[0], args[1])
                        result_future.set_result(result)
                    except Exception as error:  # deliver failure to the caller
                        result_future.set_exception(error)
        except Exception as error:
            if not self._ready.done():
                self._ready.set_exception(error)

    @staticmethod
    def _tool_to_dict(tool: Any) -> dict[str, Any]:
        # mcp>=2 renamed fields to snake_case (input_schema); older releases
        # used camelCase (inputSchema). Accept either so we track SDK changes.
        schema = getattr(tool, "input_schema", None) or getattr(tool, "inputSchema", None)
        return {
            "name": tool.name,
            "description": tool.description or "",
            "inputSchema": schema or {"type": "object", "properties": {}},
        }

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        # Only hand a stop sentinel to a serve loop that is still running;
        # if _serve already exited (e.g. failed handshake) the queue would
        # never be drained and we'd leak a pending task.
        serve_running = self._serve_future is not None and not self._serve_future.done()
        if self._commands is not None and serve_running:
            try:
                async def _send_stop() -> None:
                    fut = asyncio.get_event_loop().create_future()
                    await self._commands.put(("stop", None, fut))
                    await fut

                self._loop.run(_send_stop(), timeout=5)
            except Exception:
                pass
        self._session = None

    # -- calls ------------------------------------------------------------ #
    def call_tool(self, tool_name: str, arguments: dict[str, Any]) -> str:
        if self._session is None or self._commands is None:
            raise RuntimeExecutionError(f"MCP session {self.config.name} not started")

        async def _dispatch() -> Any:
            fut = asyncio.get_event_loop().create_future()
            await self._commands.put(("call", (tool_name, arguments), fut))
            return await fut

        result = self._loop.run(_dispatch(), timeout=self.config.timeout)
        chunks: list[str] = []
        for item in result.content:
            text = getattr(item, "text", None)
            if text is not None:
                chunks.append(str(text))
            else:
                dumped = item.model_dump() if hasattr(item, "model_dump") else item
                chunks.append(json.dumps(dumped, ensure_ascii=False, default=str))
        text = "\n".join(chunks) if chunks else ""
        # mcp>=2 uses is_error; older releases used isError.
        is_error = getattr(result, "is_error", None)
        if is_error is None:
            is_error = getattr(result, "isError", False)
        if is_error:
            raise RuntimeExecutionError(f"MCP tool {tool_name} error: {text}")
        return text


class McpToolHub:
    """Aggregates tools across MCP servers and routes calls to the right one."""

    def __init__(self, sessions: list[McpSession], loop: "_AsyncLoopThread | None" = None) -> None:
        self._sessions = sessions
        self._loop = loop
        self._route: dict[str, tuple[McpSession, str]] = {}
        self._openai_tools: list[dict[str, Any]] = []
        self._build_catalog()

    def _build_catalog(self) -> None:
        for session in self._sessions:
            for tool in session.tools:
                original = str(tool.get("name", ""))
                if not original:
                    continue
                exposed = _namespace_tool(session.config.name, original)
                self._route[exposed] = (session, original)
                self._openai_tools.append(
                    {
                        "type": "function",
                        "function": {
                            "name": exposed,
                            "description": str(tool.get("description", "")),
                            "parameters": tool.get("inputSchema")
                            or {"type": "object", "properties": {}},
                        },
                    }
                )

    @property
    def openai_tools(self) -> list[dict[str, Any]]:
        return list(self._openai_tools)

    def has_tools(self) -> bool:
        return bool(self._openai_tools)

    def call(self, exposed_name: str, arguments: dict[str, Any]) -> str:
        if exposed_name not in self._route:
            raise RuntimeExecutionError(f"unknown tool: {exposed_name}")
        session, original = self._route[exposed_name]
        return session.call_tool(original, arguments)

    def close(self) -> None:
        for session in self._sessions:
            session.close()
        if self._loop is not None:
            self._loop.stop()


# --------------------------------------------------------------------------- #
# Agent runtime: the tool-calling loop that replaces the Mock executor
# --------------------------------------------------------------------------- #
class AgentRuntime:
    def __init__(self, llm: LlmClient | None, tool_hub: McpToolHub | None) -> None:
        self._llm = llm
        self._tool_hub = tool_hub

    def is_live(self) -> bool:
        return self._llm is not None

    @property
    def mode(self) -> str:
        if not self._llm:
            return "mock"
        return "live+mcp" if self._tool_hub and self._tool_hub.has_tools() else "live"

    def close(self) -> None:
        if self._tool_hub:
            self._tool_hub.close()

    def run_node(
        self,
        node: Any,
        context: dict[str, Any],
        emit: EmitFn,
        attempt_id: str,
    ) -> dict[str, Any]:
        """Run one node against the LLM, resolving tool calls via MCP.

        Returns a NodeOutput dict. Raises RuntimeNotConfigured when no LLM is
        available so the scheduler can fall back to the Mock executor.
        """
        if not self._llm:
            raise RuntimeNotConfigured("no LLM endpoint configured")

        messages = self._build_messages(node, context, emit, attempt_id)
        tools = self._tool_hub.openai_tools if self._tool_hub else None
        tool_calls_made: list[dict[str, Any]] = []
        token_totals = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
        max_rounds = self._llm.config.max_rounds

        for round_index in range(1, max_rounds + 1):
            response = self._llm.chat(messages, tools=tools)
            self._accumulate_usage(token_totals, response.get("usage"))
            emit(
                "token.usage",
                node_id=node.node_id,
                attempt_id=attempt_id,
                round=round_index,
                **_usage_snapshot(response.get("usage")),
            )
            choice = (response.get("choices") or [{}])[0]
            message = choice.get("message", {}) or {}
            requested = message.get("tool_calls") or []
            if not requested:
                summary = str(message.get("content") or "").strip()
                return self._finalize(node, attempt_id, summary, tool_calls_made, token_totals)

            # Preserve the assistant turn that requested tools, then answer each.
            messages.append({"role": "assistant", "content": message.get("content"), "tool_calls": requested})
            for call in requested:
                result_text = self._invoke_tool(node, call, emit, attempt_id, tool_calls_made)
                messages.append(
                    {"role": "tool", "tool_call_id": call.get("id", ""), "content": result_text}
                )

        # Exhausted rounds: ask once more for a final answer without tools.
        response = self._llm.chat(messages)
        self._accumulate_usage(token_totals, response.get("usage"))
        summary = str(((response.get("choices") or [{}])[0].get("message") or {}).get("content") or "").strip()
        output = self._finalize(node, attempt_id, summary, tool_calls_made, token_totals)
        output["warnings"].append(f"reached max tool-calling rounds ({max_rounds})")
        return output

    # -- helpers ---------------------------------------------------------- #
    def _build_messages(
        self, node: Any, context: dict[str, Any], emit: EmitFn, attempt_id: str
    ) -> list[dict[str, Any]]:
        system_prompt = getattr(node, "system_prompt", "") or (
            f"你是 GraphHarness 工作流中的“{node.role}”，负责节点“{node.name}”。"
            "严格围绕目标产出结论；如需外部信息请调用可用工具。"
            "完成后用简洁中文给出结论。"
        )
        user_prompt = getattr(node, "prompt", "") or f"请完成节点任务：{node.name}。"

        # Split the DAG overview (injected by the scheduler under ``_overview``)
        # from the direct-dependency map, then assemble by priority + budget
        # instead of dumping raw JSON (§5.1/§5.3).
        overview = context.get("_overview") if isinstance(context, dict) else None
        dependencies = [
            value
            for key, value in (context or {}).items()
            if not key.startswith("_") and isinstance(value, dict)
        ]
        if dependencies or overview:
            context_text, stats = build_node_context(dependencies, overview=overview)
            if context_text:
                user_prompt += "\n\n=== 上游上下文（已按优先级组装/裁剪）===\n" + context_text
            try:
                emit(
                    "context.injected",
                    node_id=node.node_id,
                    attempt_id=attempt_id,
                    **stats,
                )
            except Exception:  # observability must never break execution
                pass
        return [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ]

    def _invoke_tool(
        self,
        node: Any,
        call: dict[str, Any],
        emit: EmitFn,
        attempt_id: str,
        tool_calls_made: list[dict[str, Any]],
    ) -> str:
        function = call.get("function", {}) or {}
        name = function.get("name", "")
        raw_arguments = function.get("arguments") or "{}"
        try:
            arguments = json.loads(raw_arguments) if isinstance(raw_arguments, str) else dict(raw_arguments)
        except json.JSONDecodeError:
            arguments = {}
        tool_call_id = call.get("id") or f"tc_{len(tool_calls_made) + 1}"
        emit(
            "toolcall.started",
            node_id=node.node_id,
            attempt_id=attempt_id,
            tool_call_id=tool_call_id,
            tool_name=name,
        )
        started = time.time()
        try:
            if not self._tool_hub:
                raise RuntimeExecutionError("tool requested but no MCP tools available")
            result_text = self._tool_hub.call(name, arguments)
            status = "ok"
        except RuntimeExecutionError as error:
            result_text = f"工具调用失败：{error}"
            status = "error"
        duration_ms = int((time.time() - started) * 1000)
        tool_calls_made.append(
            {"tool_call_id": tool_call_id, "tool_name": name, "status": status, "duration_ms": duration_ms}
        )
        emit(
            "toolcall.finished",
            node_id=node.node_id,
            attempt_id=attempt_id,
            tool_call_id=tool_call_id,
            tool_name=name,
            status=status,
            duration_ms=duration_ms,
        )
        return result_text

    @staticmethod
    def _finalize(
        node: Any,
        attempt_id: str,
        summary: str,
        tool_calls_made: list[dict[str, Any]],
        token_totals: dict[str, int],
    ) -> dict[str, Any]:
        result: dict[str, Any] = {}
        parsed = _try_parse_json(summary)
        if isinstance(parsed, dict):
            result = parsed
        else:
            result = {"content": summary}
        evidence = [
            {"type": "tool_call", **call} for call in tool_calls_made
        ]
        return {
            "status": "success",
            "summary": summary or f"{node.name} 已由 LLM 执行完成",
            "result": result,
            "evidence": evidence,
            "unresolved": [],
            "warnings": [],
            "meta": {
                "node_id": node.node_id,
                "attempt_id": attempt_id,
                "runtime": "live",
                "tool_calls": len(tool_calls_made),
                "token_usage": token_totals,
                "schema_version": "v1",
            },
        }

    @staticmethod
    def _accumulate_usage(totals: dict[str, int], usage: dict[str, Any] | None) -> None:
        if not usage:
            return
        for key in ("prompt_tokens", "completion_tokens", "total_tokens"):
            totals[key] = totals.get(key, 0) + int(usage.get(key, 0) or 0)


# --------------------------------------------------------------------------- #
# Assembly
# --------------------------------------------------------------------------- #
def build_runtime(
    env: dict[str, str] | None = None,
    logger: Callable[[str], None] = print,
) -> AgentRuntime:
    """Construct an AgentRuntime from the environment; never raises on config gaps."""
    env = env if env is not None else dict(os.environ)
    llm_config = LlmConfig.from_env(env)
    llm = LlmClient(llm_config) if llm_config else None

    tool_hub: McpToolHub | None = None
    if llm:  # tools are useless without an LLM to drive them
        tool_hub = _build_tool_hub(env, logger)

    if llm:
        endpoint = llm_config.base_url  # type: ignore[union-attr]
        tools = tool_hub.openai_tools if tool_hub else []
        logger(f"[runtime] live LLM at {endpoint} model={llm_config.model} tools={len(tools)}")  # type: ignore[union-attr]
    else:
        logger("[runtime] no LLM configured; using Mock node executor")
    return AgentRuntime(llm, tool_hub)


def _build_tool_hub(env: dict[str, str], logger: Callable[[str], None]) -> McpToolHub | None:
    raw = (env.get("GH_MCP_SERVERS") or "").strip()
    if not raw:
        return None
    try:
        configs = [McpServerConfig.from_dict(item) for item in json.loads(raw)]
    except (json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
        logger(f"[runtime] ignoring GH_MCP_SERVERS: {error}")
        return None
    loop = _AsyncLoopThread()  # one shared event loop drives all MCP sessions
    sessions: list[McpSession] = []
    for config in configs:
        session = McpSession(config, loop)
        try:
            session.start()
            sessions.append(session)
            logger(f"[runtime] MCP '{config.name}' ready with {len(session.tools)} tool(s)")
        except Exception as error:  # a broken server must not crash the runtime
            logger(f"[runtime] MCP '{config.name}' failed to start: {error}")
            session.close()
    if not sessions:
        loop.stop()
        return None
    return McpToolHub(sessions, loop)


# --------------------------------------------------------------------------- #
# Small utilities
# --------------------------------------------------------------------------- #
def _namespace_tool(server: str, tool: str) -> str:
    safe_server = _TOOL_NAME_RE.sub("_", server)
    safe_tool = _TOOL_NAME_RE.sub("_", tool)
    return f"{safe_server}{_NAMESPACE_SEP}{safe_tool}"[:64]


def _try_parse_json(text: str) -> Any:
    text = text.strip()
    if not (text.startswith("{") and text.endswith("}")):
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return None


def _usage_snapshot(usage: dict[str, Any] | None) -> dict[str, int]:
    usage = usage or {}
    return {
        "prompt_tokens": int(usage.get("prompt_tokens", 0) or 0),
        "completion_tokens": int(usage.get("completion_tokens", 0) or 0),
        "total_tokens": int(usage.get("total_tokens", 0) or 0),
    }


def _float(value: Any, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default
