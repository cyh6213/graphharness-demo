"""Focused regression checks for immutable versions and Run execution overlays."""

from __future__ import annotations

import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from domain import Plan
from events import EventBus
from repository import Repository
from scheduler import KahnScheduler


def _plan(version: int, result: dict) -> Plan:
    return Plan.from_dict({
        "plan_id": "followup_plan",
        "version": version,
        "name": f"Follow-up v{version}",
        "nodes": [
            {
                "node_id": "start",
                "name": "Start",
                "node_type": "START",
                "mock_duration_ms": 1,
                "mock_result": result,
            },
        ],
        "edges": [],
    })


def main() -> None:
    directory = tempfile.mkdtemp(prefix="graphharness-followup-")
    try:
        repository = Repository(Path(directory) / "test.db")
        plan_v1 = _plan(1, {"value": "v1"})
        assert repository.save_plan(plan_v1) == []
        repository.create_run("followup_run_1", plan_v1, {"task_name": "Run-1"})

        plan_v2 = _plan(2, {"value": "v2"})
        assert repository.save_plan(plan_v2) == []
        assert repository.get_plan_version("followup_plan", 1).to_dict()["nodes"][0]["mock_result"]["value"] == "v1"
        assert repository.get_plan_version("followup_plan", 2).to_dict()["nodes"][0]["mock_result"]["value"] == "v2"

        repository.save_run_node_override(
            "followup_run_1", "start", {"input": {"direction": "corrected"}}
        )
        scheduler = KahnScheduler(repository, EventBus(), runtime=None)
        assert scheduler.start("followup_run_1", plan_v1)
        deadline = time.time() + 5
        while time.time() < deadline:
            run = repository.get_run("followup_run_1")
            if run and run["status"] in {"COMPLETED", "FAILED"}:
                break
            time.sleep(0.02)
        run = repository.get_run("followup_run_1")
        assert run and run["status"] == "COMPLETED", run
        output = run["nodes"][0]["output"]
        assert output["result"]["run_input"]["direction"] == "corrected"
        print("PASS immutable versions + Run execution overlay")
        test_pause_resume_contract()
    finally:
        # sqlite connections are intentionally process-wide in the legacy
        # Repository implementation; leave the OS temp directory for cleanup.
        pass


def test_pause_resume_contract() -> None:
    directory = tempfile.mkdtemp(prefix="graphharness-pause-")
    try:
        repository = Repository(Path(directory) / "test.db")
        plan = Plan.from_dict({
            "plan_id": "pause_plan", "version": 1, "name": "Pause",
            "nodes": [{"node_id": "slow", "name": "Slow", "node_type": "AGENT",
                       "mock_duration_ms": 250, "mock_result": {"ok": True}}],
            "edges": [],
        })
        repository.save_plan(plan)
        repository.create_run("pause_run", plan)
        scheduler = KahnScheduler(repository, EventBus(), runtime=None)
        scheduler.start("pause_run", plan)
        time.sleep(0.03)
        repository.request_pause("pause_run")
        deadline = time.time() + 5
        while time.time() < deadline and (repository.get_run("pause_run") or {}).get("status") != "PAUSED":
            time.sleep(0.02)
        assert repository.get_run("pause_run")["status"] == "PAUSED"
        repository.clear_pause("pause_run")
        assert scheduler.resume("pause_run", plan)
        deadline = time.time() + 5
        while time.time() < deadline and (repository.get_run("pause_run") or {}).get("status") != "COMPLETED":
            time.sleep(0.02)
        assert repository.get_run("pause_run")["status"] == "COMPLETED"
        print("PASS pause at checkpoint + resume contract")
    finally:
        pass


if __name__ == "__main__":
    main()
