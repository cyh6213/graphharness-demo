"""HTTP contract smoke tests for the standalone pages and observability payloads."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from urllib.request import urlopen

BASE = os.environ.get("GRAPH_HARNESS_BASE", "http://127.0.0.1:8090")


def get(path: str):
    with urlopen(BASE + path, timeout=10) as response:
        body = response.read()
        return response.status, body


def main() -> None:
    status, body = get("/api/runs?limit=1")
    assert status == 200
    runs = json.loads(body)["data"]
    assert runs and {"current_node", "failed_node"}.issubset(runs[0])
    run_id = runs[0]["run_id"]
    plan_id = runs[0]["plan_id"]

    for path, marker in (
        (f"/runs/{run_id}", "DAG 依赖图"),
        (f"/runs/{run_id}/trace", "Span 时间线"),
        (f"/runs/{run_id}/workspace", "Run Workspace"),
        (f"/runs/{run_id}/recover?node_id={runs[0].get('current_node') or ''}", "Run 异常修复"),
        (f"/dags/{plan_id}/review", "DAG 审查"),
    ):
        status, body = get(path)
        assert status == 200 and marker.encode("utf-8") in body, (path, status)

    _, body = get("/api/dashboard/summary")
    stats = json.loads(body)["data"]["stats"]
    assert {"running", "waiting_hitl", "exceptions", "completed_today"} <= stats.keys()

    _, body = get("/api/search?q=owner_approval")
    groups = json.loads(body)["data"]["groups"]
    assert any(group["type"] in {"HITL", "Exception"} for group in groups)

    print("PASS standalone pages + run list + dashboard + search contracts")


if __name__ == "__main__":
    main()
