"""SQLite persistence for the S0-S3 backend slice.

SQLite replaces MySQL/Redis for local development. Tables preserve the
production boundaries: immutable plan topology, mutable node state, run
summary, checkpoint, and an append-only event history.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from domain import Plan


class Repository:
    def __init__(self, database_path: str | Path) -> None:
        self.database_path = str(database_path)
        self._lock = threading.RLock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path, check_same_thread=False)
        connection.row_factory = sqlite3.Row
        return connection

    def _init_schema(self) -> None:
        schema = """
        CREATE TABLE IF NOT EXISTS plans (
            plan_id TEXT PRIMARY KEY, version INTEGER NOT NULL, name TEXT NOT NULL,
            dag_json TEXT NOT NULL, validation_status TEXT NOT NULL, created_at REAL NOT NULL,
            archived INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS dag_versions (
            plan_id TEXT NOT NULL, version INTEGER NOT NULL, name TEXT NOT NULL,
            dag_json TEXT NOT NULL, validation_status TEXT NOT NULL, created_at REAL NOT NULL,
            PRIMARY KEY(plan_id, version)
        );
        CREATE TABLE IF NOT EXISTS runs (
            run_id TEXT PRIMARY KEY, plan_id TEXT NOT NULL, plan_version INTEGER NOT NULL,
            status TEXT NOT NULL, cancelled INTEGER NOT NULL DEFAULT 0,
            pause_requested INTEGER NOT NULL DEFAULT 0, parameters_json TEXT,
            workspace_base_commit TEXT, workspace_head_commit TEXT,
            created_at REAL NOT NULL, updated_at REAL NOT NULL, completed_at REAL
        );
        CREATE TABLE IF NOT EXISTS node_io_state (
            run_id TEXT NOT NULL, node_id TEXT NOT NULL, node_attempt_id TEXT,
            execution_status TEXT NOT NULL, disposition TEXT NOT NULL DEFAULT 'none',
            attempt_count INTEGER NOT NULL DEFAULT 0, input_json TEXT, output_json TEXT,
            workspace_commit TEXT, started_at REAL, ended_at REAL, updated_at REAL NOT NULL,
            PRIMARY KEY (run_id, node_id)
        );
        CREATE TABLE IF NOT EXISTS checkpoints (
            checkpoint_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, plan_id TEXT NOT NULL,
            plan_version INTEGER NOT NULL, node_id TEXT NOT NULL, node_status TEXT NOT NULL,
            node_output_json TEXT, next_nodes_json TEXT NOT NULL, created_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS runtime_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, event_type TEXT NOT NULL,
            payload_json TEXT NOT NULL, created_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS hitl_requests (
            request_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, node_id TEXT NOT NULL,
            status TEXT NOT NULL, prompt TEXT NOT NULL, comment TEXT,
            spec_json TEXT, submission_json TEXT, assignee TEXT,
            submitter TEXT, submitted_at REAL,
            created_at REAL NOT NULL, decided_at REAL,
            UNIQUE(run_id, node_id)
        );
        CREATE TABLE IF NOT EXISTS dead_letters (
            dlq_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, node_id TEXT NOT NULL,
            plan_id TEXT NOT NULL, node_name TEXT, fail_policy TEXT NOT NULL,
            attempts INTEGER NOT NULL, error_type TEXT, message TEXT,
            context_json TEXT, status TEXT NOT NULL DEFAULT 'PARKED',
            created_at REAL NOT NULL, requeued_at REAL,
            UNIQUE(run_id, node_id)
        );
        CREATE TABLE IF NOT EXISTS artifacts (
            artifact_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, node_id TEXT NOT NULL,
            path TEXT NOT NULL, type TEXT NOT NULL DEFAULT 'blob', commit_sha TEXT,
            description TEXT, size INTEGER NOT NULL DEFAULT 0, content TEXT NOT NULL,
            created_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS run_repairs (
            repair_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, node_id TEXT NOT NULL,
            before_json TEXT NOT NULL, after_json TEXT NOT NULL, diff_json TEXT NOT NULL,
            mode TEXT NOT NULL, save_as_plan INTEGER NOT NULL DEFAULT 0,
            modified_by TEXT NOT NULL DEFAULT 'operator', created_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS recovery_attempts (
            attempt_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, mode TEXT NOT NULL,
            snapshot_node_id TEXT, rerun_json TEXT NOT NULL, reuse_json TEXT NOT NULL,
            modified_json TEXT NOT NULL, status TEXT NOT NULL, created_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS run_node_overrides (
            run_id TEXT NOT NULL, node_id TEXT NOT NULL, patch_json TEXT NOT NULL,
            created_at REAL NOT NULL, PRIMARY KEY(run_id, node_id)
        );
        """
        with self._connect() as connection:
            connection.executescript(schema)
            self._migrate_schema(connection)

    def _migrate_schema(self, connection: sqlite3.Connection) -> None:
        """Bring older prototype DBs up to date without dropping data.

        Only additive migrations: new columns default NULL, so existing rows and
        queries stay valid. Idempotent — checks for column presence first."""
        cursor = connection.execute("PRAGMA table_info(runs)")
        columns = {row[1] for row in cursor.fetchall()}
        if "workspace_base_commit" not in columns:
            connection.execute("ALTER TABLE runs ADD COLUMN workspace_base_commit TEXT")
        if "workspace_head_commit" not in columns:
            connection.execute("ALTER TABLE runs ADD COLUMN workspace_head_commit TEXT")
        if "pause_requested" not in columns:
            connection.execute("ALTER TABLE runs ADD COLUMN pause_requested INTEGER NOT NULL DEFAULT 0")
        if "parameters_json" not in columns:
            connection.execute("ALTER TABLE runs ADD COLUMN parameters_json TEXT")
        node_columns = {
            row[1] for row in connection.execute("PRAGMA table_info(node_io_state)").fetchall()
        }
        if node_columns and "started_at" not in node_columns:
            connection.execute("ALTER TABLE node_io_state ADD COLUMN started_at REAL")
        if node_columns and "ended_at" not in node_columns:
            connection.execute("ALTER TABLE node_io_state ADD COLUMN ended_at REAL")
        repair_columns = {
            row[1] for row in connection.execute("PRAGMA table_info(run_repairs)").fetchall()
        }
        if repair_columns and "modified_by" not in repair_columns:
            connection.execute(
                "ALTER TABLE run_repairs ADD COLUMN modified_by TEXT NOT NULL DEFAULT 'operator'"
            )

        cursor = connection.execute("PRAGMA table_info(plans)")
        plan_columns = {row[1] for row in cursor.fetchall()}
        if "archived" not in plan_columns:
            connection.execute("ALTER TABLE plans ADD COLUMN archived INTEGER NOT NULL DEFAULT 0")
        connection.execute(
            """INSERT OR IGNORE INTO dag_versions(plan_id,version,name,dag_json,validation_status,created_at)
               SELECT plan_id,version,name,dag_json,validation_status,created_at FROM plans"""
        )

        cursor = connection.execute("PRAGMA table_info(hitl_requests)")
        hitl_cols = {row[1] for row in cursor.fetchall()}
        for column, ddl in (
            ("spec_json",       "ALTER TABLE hitl_requests ADD COLUMN spec_json TEXT"),
            ("submission_json", "ALTER TABLE hitl_requests ADD COLUMN submission_json TEXT"),
            ("assignee",        "ALTER TABLE hitl_requests ADD COLUMN assignee TEXT"),
            ("submitter",       "ALTER TABLE hitl_requests ADD COLUMN submitter TEXT"),
            ("submitted_at",    "ALTER TABLE hitl_requests ADD COLUMN submitted_at REAL"),
        ):
            if column not in hitl_cols:
                connection.execute(ddl)

    def set_workspace_commits(
        self,
        run_id: str,
        base_commit: str | None = None,
        head_commit: str | None = None,
    ) -> None:
        """Record the Run's workspace pointers (§6.1) so Checkpoint / Trace can
        reference them without re-shelling out to git."""
        with self._lock, self._connect() as connection:
            connection.execute(
                """UPDATE runs SET
                       workspace_base_commit=COALESCE(?, workspace_base_commit),
                       workspace_head_commit=COALESCE(?, workspace_head_commit),
                       updated_at=? WHERE run_id=?""",
                (base_commit, head_commit, time.time(), run_id),
            )

    def set_node_workspace_commit(self, run_id: str, node_id: str, commit_sha: str) -> None:
        """Persist a node's ``workspace_commit`` (§4.1) so the field is queryable
        even when the node output has been folded into an artifact ref."""
        with self._lock, self._connect() as connection:
            connection.execute(
                "UPDATE node_io_state SET workspace_commit=?, updated_at=? WHERE run_id=? AND node_id=?",
                (commit_sha, time.time(), run_id, node_id),
            )

    def save_plan(self, plan: Plan) -> list[str]:
        errors = plan.validate()
        validation_status = "VALID" if not errors else "INVALID"
        with self._lock, self._connect() as connection:
            now = time.time()
            dag_json = json.dumps(plan.to_dict(), ensure_ascii=False)
            existing = connection.execute(
                "SELECT dag_json FROM dag_versions WHERE plan_id=? AND version=?",
                (plan.plan_id, plan.version),
            ).fetchone()
            if existing:
                if existing["dag_json"] != dag_json:
                    raise ValueError(
                        f"DAG version collision: {plan.plan_id} v{plan.version} already exists"
                    )
                return errors
            connection.execute(
                """INSERT INTO dag_versions
                   (plan_id,version,name,dag_json,validation_status,created_at)
                   VALUES(?,?,?,?,?,?)""",
                (plan.plan_id, plan.version, plan.name, dag_json, validation_status, now),
            )
            connection.execute(
                """INSERT INTO plans(plan_id,version,name,dag_json,validation_status,created_at,archived)
                   VALUES(?,?,?,?,?,?,0)
                   ON CONFLICT(plan_id) DO UPDATE SET version=excluded.version,
                   name=excluded.name,dag_json=excluded.dag_json,
                   validation_status=excluded.validation_status,archived=0""",
                (plan.plan_id, plan.version, plan.name, dag_json, validation_status, now),
            )
        return errors

    def get_plan(self, plan_id: str) -> Plan | None:
        with self._connect() as connection:
            row = connection.execute("SELECT dag_json FROM plans WHERE plan_id=?", (plan_id,)).fetchone()
        return Plan.from_dict(json.loads(row["dag_json"])) if row else None

    def get_plan_version(self, plan_id: str, version: int) -> Plan | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT dag_json FROM dag_versions WHERE plan_id=? AND version=?",
                (plan_id, int(version)),
            ).fetchone()
        return Plan.from_dict(json.loads(row["dag_json"])) if row else None

    def create_run(self, run_id: str, plan: Plan, parameters: dict[str, Any] | None = None) -> None:
        now = time.time()
        with self._lock, self._connect() as connection:
            connection.execute(
                """INSERT INTO runs(run_id,plan_id,plan_version,status,parameters_json,created_at,updated_at)
                   VALUES(?,?,?,?,?,?,?)""",
                (run_id, plan.plan_id, plan.version, "PENDING",
                 json.dumps(parameters or {}, ensure_ascii=False), now, now),
            )
            connection.executemany(
                """INSERT INTO node_io_state(run_id,node_id,execution_status,updated_at)
                   VALUES(?,?,?,?)""",
                [(run_id, node.node_id, "PENDING", now) for node in plan.nodes],
            )

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            run = connection.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if not run:
                return None
            nodes = connection.execute(
                "SELECT * FROM node_io_state WHERE run_id=? ORDER BY node_id", (run_id,)
            ).fetchall()
        result = dict(run)
        result["cancelled"] = bool(result["cancelled"])
        result["pause_requested"] = bool(result.get("pause_requested"))
        try:
            result["parameters"] = json.loads(result.pop("parameters_json") or "{}")
        except (TypeError, ValueError):
            result["parameters"] = {}
        result["nodes"] = [self._node_row(row) for row in nodes]
        for node in result["nodes"]:
            node["artifacts"] = self.list_artifacts(run_id, node["node_id"])
            node["workspace_branch"] = (
                (node.get("output") or {}).get("meta", {}).get("workspace_branch")
                or f"{run_id}/{node['node_id']}"
            )
        return result

    def list_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                """SELECT runs.*, plans.name AS plan_name
                   FROM runs JOIN plans ON plans.plan_id = runs.plan_id
                   ORDER BY runs.created_at DESC LIMIT ?""",
                (limit,),
            ).fetchall()
            run_ids = [row["run_id"] for row in rows]
            states = {}
            if run_ids:
                placeholders = ",".join("?" for _ in run_ids)
                state_rows = connection.execute(
                    f"""SELECT run_id,node_id,execution_status,attempt_count,updated_at
                        FROM node_io_state WHERE run_id IN ({placeholders})
                        ORDER BY updated_at DESC""",
                    run_ids,
                ).fetchall()
                for state in state_rows:
                    states.setdefault(state["run_id"], []).append(dict(state))
        result = []
        for row in rows:
            item = dict(row)
            node_states = states.get(item["run_id"], [])
            active = next(
                (state for state in node_states
                 if state["execution_status"] in {"RUNNING", "WAITING_HUMAN", "FAILED", "PAUSED"}),
                node_states[0] if node_states else None,
            )
            item["current_node"] = active["node_id"] if active else None
            item["current_node_status"] = active["execution_status"] if active else None
            item["failed_node"] = next(
                (state["node_id"] for state in node_states if state["execution_status"] == "FAILED"),
                None,
            )
            result.append(item)
        return result

    def list_plans(self, limit: int = 50) -> list[dict[str, Any]]:
        """Overview list for the "计划管理" page: plan metadata + node/edge
        counts + how many runs it has spawned so the user can quickly pick or
        clone an existing DAG."""
        with self._connect() as connection:
            plans = connection.execute(
                """SELECT plan_id, version, name, validation_status, created_at, dag_json
                   FROM plans WHERE archived=0 ORDER BY created_at DESC LIMIT ?""",
                (limit,),
            ).fetchall()
            run_counts = {
                row["plan_id"]: row["cnt"] for row in connection.execute(
                    "SELECT plan_id, COUNT(*) AS cnt FROM runs GROUP BY plan_id"
                ).fetchall()
            }
        result = []
        for row in plans:
            try:
                dag = json.loads(row["dag_json"]) if row["dag_json"] else {}
            except json.JSONDecodeError:
                dag = {}
            nodes = dag.get("nodes") or []
            edges = dag.get("edges") or []
            result.append({
                "plan_id": row["plan_id"],
                "version": row["version"],
                "name": row["name"],
                "validation_status": row["validation_status"],
                "created_at": row["created_at"],
                "node_count": len(nodes),
                "edge_count": len(edges),
                "human_nodes": sum(1 for n in nodes if (n.get("node_type") == "HUMAN")),
                "run_count": run_counts.get(row["plan_id"], 0),
            })
        return result

    def list_recoverable_runs(self) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                """SELECT * FROM runs
                   WHERE status IN ('PENDING','RUNNING','WAITING_HUMAN','PAUSED')
                   AND cancelled=0
                   ORDER BY created_at ASC"""
            ).fetchall()
        return [dict(row) for row in rows]

    def set_run_status(self, run_id: str, status: str) -> None:
        completed_at = time.time() if status in {"COMPLETED", "FAILED", "CANCELLED"} else None
        with self._lock, self._connect() as connection:
            connection.execute(
                "UPDATE runs SET status=?,updated_at=?,completed_at=COALESCE(?,completed_at) WHERE run_id=?",
                (status, time.time(), completed_at, run_id),
            )

    def request_pause(self, run_id: str) -> bool:
        with self._lock, self._connect() as connection:
            result = connection.execute(
                """UPDATE runs SET pause_requested=1,updated_at=?
                   WHERE run_id=? AND status IN ('PENDING','RUNNING','WAITING_HUMAN')""",
                (time.time(), run_id),
            )
        return result.rowcount == 1

    def clear_pause(self, run_id: str) -> bool:
        with self._lock, self._connect() as connection:
            result = connection.execute(
                "UPDATE runs SET pause_requested=0,updated_at=? WHERE run_id=?",
                (time.time(), run_id),
            )
        return result.rowcount == 1

    def is_pause_requested(self, run_id: str) -> bool:
        with self._connect() as connection:
            row = connection.execute("SELECT pause_requested FROM runs WHERE run_id=?", (run_id,)).fetchone()
        return bool(row and row["pause_requested"])

    def request_cancel(self, run_id: str) -> bool:
        with self._lock, self._connect() as connection:
            result = connection.execute(
                "UPDATE runs SET cancelled=1, updated_at=? WHERE run_id=? AND status NOT IN ('COMPLETED','FAILED','CANCELLED')",
                (time.time(), run_id),
            )
        return result.rowcount == 1

    def is_cancelled(self, run_id: str) -> bool:
        with self._connect() as connection:
            row = connection.execute("SELECT cancelled FROM runs WHERE run_id=?", (run_id,)).fetchone()
        return bool(row and row["cancelled"])

    def prepare_resume(self, run_id: str) -> bool:
        """Make interrupted node attempts schedulable without replaying completed work."""
        with self._lock, self._connect() as connection:
            run = connection.execute(
                """SELECT status,cancelled FROM runs WHERE run_id=?""", (run_id,)
            ).fetchone()
            if not run or run["cancelled"] or run["status"] in {"COMPLETED", "FAILED", "CANCELLED"}:
                return False
            connection.execute(
                """UPDATE node_io_state
                   SET execution_status='PENDING', disposition='recovered_after_restart',
                       updated_at=?
                   WHERE run_id=? AND execution_status='RUNNING'""",
                (time.time(), run_id),
            )
        return True

    def update_node(
        self,
        run_id: str,
        node_id: str,
        status: str,
        disposition: str = "none",
        attempt_id: str | None = None,
        output: dict[str, Any] | None = None,
        increment_attempt: bool = False,
    ) -> None:
        with self._lock, self._connect() as connection:
            now = time.time()
            connection.execute(
                """UPDATE node_io_state SET node_attempt_id=COALESCE(?,node_attempt_id),
                   execution_status=?, disposition=?, output_json=COALESCE(?,output_json),
                   attempt_count=attempt_count+?,
                   started_at=CASE WHEN ?='RUNNING' THEN COALESCE(started_at,?) ELSE started_at END,
                   ended_at=CASE WHEN ? IN ('SUCCEEDED','FAILED','SKIPPED','CANCELLED') THEN ? ELSE ended_at END,
                   updated_at=? WHERE run_id=? AND node_id=?""",
                (
                    attempt_id,
                    status,
                    disposition,
                    json.dumps(output, ensure_ascii=False) if output is not None else None,
                    1 if increment_attempt else 0,
                    status, now, status, now, now,
                    run_id,
                    node_id,
                ),
            )

    def get_node_output(self, run_id: str, node_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT output_json FROM node_io_state WHERE run_id=? AND node_id=?", (run_id, node_id)
            ).fetchone()
        return json.loads(row["output_json"]) if row and row["output_json"] else None

    # -- Artifact store (§4.1 大内容引用化 / §10 独立存储) -------------------- #
    def save_artifact(
        self,
        artifact_id: str,
        run_id: str,
        node_id: str,
        path: str,
        content: str,
        artifact_type: str = "blob",
        commit_sha: str = "",
        description: str = "",
    ) -> dict[str, Any]:
        """Persist a large body out-of-line and return its ArtifactRef dict.

        Node outputs keep only the returned ``ref`` (``state://run/node/path``)
        instead of inlining the body, so default context stays lean and the full
        content is fetched on demand via ``get_artifact``/``context_get``.
        """
        ref = f"state://{run_id}/{node_id}/{path}"
        size = len(content)
        with self._lock, self._connect() as connection:
            connection.execute(
                """INSERT INTO artifacts(artifact_id,run_id,node_id,path,type,commit_sha,
                   description,size,content,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (artifact_id, run_id, node_id, path, artifact_type, commit_sha,
                 description, size, content, time.time()),
            )
        return {
            "path": path,
            "type": artifact_type,
            "ref": ref,
            "commit_sha": commit_sha,
            "description": description,
            "size": size,
        }

    def get_artifact(self, run_id: str, node_id: str, path: str) -> dict[str, Any] | None:
        """Fetch a stored artifact body + metadata (the ``context_get`` backend)."""
        with self._connect() as connection:
            row = connection.execute(
                """SELECT artifact_id,path,type,commit_sha,description,size,content,created_at
                   FROM artifacts WHERE run_id=? AND node_id=? AND path=?
                   ORDER BY created_at DESC LIMIT 1""",
                (run_id, node_id, path),
            ).fetchone()
        return dict(row) if row else None

    def get_artifact_by_ref(self, ref: str) -> dict[str, Any] | None:
        """Resolve a ``state://run_id/node_id/path`` locator to its stored body."""
        if not ref.startswith("state://"):
            return None
        remainder = ref[len("state://"):]
        parts = remainder.split("/", 2)
        if len(parts) != 3:
            return None
        run_id, node_id, path = parts
        return self.get_artifact(run_id, node_id, path)

    def list_artifacts(self, run_id: str, node_id: str | None = None) -> list[dict[str, Any]]:
        """List artifact metadata (no bodies) for a run, optionally one node."""
        with self._connect() as connection:
            if node_id:
                rows = connection.execute(
                    """SELECT artifact_id,node_id,path,type,commit_sha,description,size,created_at
                       FROM artifacts WHERE run_id=? AND node_id=? ORDER BY created_at DESC""",
                    (run_id, node_id),
                ).fetchall()
            else:
                rows = connection.execute(
                    """SELECT artifact_id,node_id,path,type,commit_sha,description,size,created_at
                       FROM artifacts WHERE run_id=? ORDER BY created_at DESC""",
                    (run_id,),
                ).fetchall()
        return [dict(row) for row in rows]

    def save_checkpoint(
        self, checkpoint_id: str, run_id: str, plan: Plan, node_id: str, status: str, output: dict[str, Any], next_nodes: list[str]
    ) -> None:
        with self._lock, self._connect() as connection:
            connection.execute(
                """INSERT INTO checkpoints(checkpoint_id,run_id,plan_id,plan_version,node_id,node_status,
                   node_output_json,next_nodes_json,created_at) VALUES(?,?,?,?,?,?,?,?,?)""",
                (checkpoint_id, run_id, plan.plan_id, plan.version, node_id, status,
                 json.dumps(output, ensure_ascii=False), json.dumps(next_nodes), time.time()),
            )

    def append_event(self, run_id: str, event_type: str, payload: dict[str, Any]) -> None:
        with self._lock, self._connect() as connection:
            connection.execute(
                "INSERT INTO runtime_events(run_id,event_type,payload_json,created_at) VALUES(?,?,?,?)",
                (run_id, event_type, json.dumps(payload, ensure_ascii=False), time.time()),
            )

    def save_run_repair(
        self,
        repair_id: str,
        run_id: str,
        node_id: str,
        before: dict[str, Any],
        after: dict[str, Any],
        diff: dict[str, Any],
        mode: str,
        save_as_plan: bool = False,
        modified_by: str = "operator",
    ) -> None:
        with self._lock, self._connect() as connection:
            connection.execute(
                """INSERT INTO run_repairs
                   (repair_id,run_id,node_id,before_json,after_json,diff_json,mode,save_as_plan,modified_by,created_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (
                    repair_id, run_id, node_id,
                    json.dumps(before, ensure_ascii=False),
                    json.dumps(after, ensure_ascii=False),
                    json.dumps(diff, ensure_ascii=False),
                    mode, int(save_as_plan), modified_by, time.time(),
                ),
            )

    def record_recovery_attempt(
        self,
        attempt_id: str,
        run_id: str,
        mode: str,
        snapshot_node_id: str | None,
        rerun: list[str],
        reuse: list[str],
        modified: list[str],
        status: str = "STARTED",
    ) -> None:
        with self._lock, self._connect() as connection:
            connection.execute(
                """INSERT INTO recovery_attempts
                   (attempt_id,run_id,mode,snapshot_node_id,rerun_json,reuse_json,modified_json,status,created_at)
                   VALUES(?,?,?,?,?,?,?,?,?)""",
                (
                    attempt_id, run_id, mode, snapshot_node_id,
                    json.dumps(rerun), json.dumps(reuse), json.dumps(modified),
                    status, time.time(),
                ),
            )

    def list_run_repairs(self, run_id: str) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM run_repairs WHERE run_id=? ORDER BY created_at",
                (run_id,),
            ).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            for key in ("before_json", "after_json", "diff_json"):
                item[key[:-5]] = json.loads(item.pop(key))
            item["save_as_plan"] = bool(item["save_as_plan"])
            result.append(item)
        return result

    def list_recovery_attempts(self, run_id: str) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM recovery_attempts WHERE run_id=? ORDER BY created_at",
                (run_id,),
            ).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            for key in ("rerun_json", "reuse_json", "modified_json"):
                item[key[:-5]] = json.loads(item.pop(key))
            result.append(item)
        return result

    def save_run_node_override(self, run_id: str, node_id: str, patch: dict[str, Any]) -> None:
        with self._lock, self._connect() as connection:
            connection.execute(
                """INSERT INTO run_node_overrides(run_id,node_id,patch_json,created_at)
                   VALUES(?,?,?,?)
                   ON CONFLICT(run_id,node_id) DO UPDATE SET
                   patch_json=excluded.patch_json,created_at=excluded.created_at""",
                (run_id, node_id, json.dumps(patch, ensure_ascii=False), time.time()),
            )

    def get_run_node_overrides(self, run_id: str) -> dict[str, dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT node_id,patch_json FROM run_node_overrides WHERE run_id=?",
                (run_id,),
            ).fetchall()
        return {row["node_id"]: json.loads(row["patch_json"]) for row in rows}

    def list_exception_nodes(self, limit: int = 200) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                """SELECT run_id,event_type,payload_json,created_at
                   FROM runtime_events
                   WHERE event_type IN ('exception.raised','node.dead_lettered','run.failed')
                   ORDER BY id DESC LIMIT ?""",
                (limit,),
            ).fetchall()
        result = []
        seen: set[tuple[str, str]] = set()
        for row in rows:
            payload = json.loads(row["payload_json"])
            node_id = payload.get("node_id") or ""
            key = (row["run_id"], node_id)
            if key in seen:
                continue
            seen.add(key)
            node_name = node_id
            run = self.get_run(row["run_id"])
            if run:
                plan = self.get_plan(run.get("plan_id"))
                if plan:
                    node = next((item for item in plan.nodes if item.node_id == node_id), None)
                    if node:
                        node_name = node.name
            result.append({
                "run_id": row["run_id"],
                "node_id": node_id,
                "node_name": node_name,
                "error_type": payload.get("error_type") or row["event_type"],
                "message": payload.get("message") or payload.get("fail_policy") or row["event_type"],
                "event_type": row["event_type"],
                "created_at": row["created_at"],
                "status": "OPEN",
            })
        return result

    def list_events(self, run_id: str, limit: int = 100) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                """SELECT event_type,payload_json,created_at FROM runtime_events
                   WHERE run_id=? ORDER BY id DESC LIMIT ?""", (run_id, limit)
            ).fetchall()
        return [
            {"event_type": row["event_type"], "payload": json.loads(row["payload_json"]), "created_at": row["created_at"]}
            for row in reversed(rows)
        ]

    def sum_tokens_since(self, since_epoch: float) -> dict[str, int]:
        """Aggregate token.usage events since ``since_epoch`` for dashboards.

        Kept as a targeted SQL scan over the append-only event log so the read
        never competes with the scheduler for in-memory state.
        """
        with self._connect() as connection:
            rows = connection.execute(
                """SELECT payload_json FROM runtime_events
                   WHERE event_type='token.usage' AND created_at>=?""",
                (since_epoch,),
            ).fetchall()
        totals = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
        for row in rows:
            payload = json.loads(row["payload_json"])
            for key in totals:
                totals[key] += int(payload.get(key, 0) or 0)
        return totals

    def create_hitl_request(
        self,
        request_id: str,
        run_id: str,
        node_id: str,
        prompt: str,
        spec: dict[str, Any] | None = None,
        assignee: str | None = None,
    ) -> None:
        spec_json = json.dumps(spec, ensure_ascii=False) if spec else None
        with self._lock, self._connect() as connection:
            connection.execute(
                """INSERT INTO hitl_requests(
                       request_id,run_id,node_id,status,prompt,
                       spec_json,submission_json,assignee,submitter,submitted_at,
                       created_at
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(run_id,node_id) DO UPDATE SET
                       request_id=excluded.request_id,status='PENDING',
                       prompt=excluded.prompt,comment=NULL,
                       spec_json=excluded.spec_json,submission_json=NULL,
                       assignee=excluded.assignee,submitter=NULL,submitted_at=NULL,
                       created_at=excluded.created_at,decided_at=NULL""",
                (
                    request_id, run_id, node_id, "PENDING", prompt,
                    spec_json, None, assignee, None, None,
                    time.time(),
                ),
            )

    def submit_hitl(
        self,
        run_id: str,
        node_id: str,
        submission: dict[str, Any],
        submitter: str = "",
    ) -> bool:
        """把人的一次结构化提交写入请求,状态转为 SUBMITTED,由调度器负责采纳。

        SUBMITTED 是"决策已下,产物已就位"的稳定态。调度器的 poll 循环会读到它,
        通过 ``normalize/validate/to_output`` 转成 NodeOutput,再把请求置为 CONSUMED。
        这样人的产物与 AI Agent 的产物走同一条 checkpoint / trace / artifact 通路。
        """
        with self._lock, self._connect() as connection:
            result = connection.execute(
                """UPDATE hitl_requests
                   SET status='SUBMITTED', submission_json=?, submitter=?,
                       submitted_at=?, comment=COALESCE(?,comment)
                   WHERE run_id=? AND node_id=? AND status='PENDING'""",
                (
                    json.dumps(submission, ensure_ascii=False),
                    submitter or "",
                    time.time(),
                    str(submission.get("summary") or "")[:2000],
                    run_id,
                    node_id,
                ),
            )
        return result.rowcount == 1

    def mark_hitl_consumed(self, run_id: str, node_id: str) -> None:
        """调度器采纳完人的提交后调用,把请求置为 CONSUMED 便于事后审计。"""
        with self._lock, self._connect() as connection:
            connection.execute(
                """UPDATE hitl_requests SET status='CONSUMED', decided_at=?
                   WHERE run_id=? AND node_id=? AND status='SUBMITTED'""",
                (time.time(), run_id, node_id),
            )

    def list_pending_hitl(self, run_id: str | None = None) -> list[dict[str, Any]]:
        parameters: tuple[Any, ...] = ()
        condition = "WHERE hitl_requests.status='PENDING'"
        if run_id:
            condition += " AND hitl_requests.run_id=?"
            parameters = (run_id,)
        with self._connect() as connection:
            rows = connection.execute(
                f"""SELECT hitl_requests.*, plans.name AS plan_name
                    FROM hitl_requests
                    JOIN runs ON runs.run_id=hitl_requests.run_id
                    JOIN plans ON plans.plan_id=runs.plan_id
                    {condition}
                    ORDER BY hitl_requests.created_at ASC""",
                parameters,
            ).fetchall()
        return [self._hitl_row(row) for row in rows]

    def resolve_hitl(
        self, run_id: str, node_id: str, decision: str, comment: str = ""
    ) -> bool:
        """审批语义兼容层:approve/reject → 一个只含 decision 的 submission。

        新代码应直接使用 ``submit_hitl``;这个方法留着让老前端(旧 /decision 路由)
        继续工作,并把 approve/reject 表达成同一个契约。"""
        submission = {
            "values": {"decision": decision},
            "summary": comment or ("同意" if decision == "approve" else "驳回"),
            "warnings": [] if decision == "approve" else [comment or "被驳回"],
        }
        return self.submit_hitl(run_id, node_id, submission, submitter="reviewer")

    def get_hitl_request(self, run_id: str, node_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT * FROM hitl_requests WHERE run_id=? AND node_id=?",
                (run_id, node_id),
            ).fetchone()
        return self._hitl_row(row) if row else None

    @staticmethod
    def _hitl_row(row: sqlite3.Row) -> dict[str, Any]:
        value = dict(row)
        if value.get("spec_json"):
            try:
                value["spec"] = json.loads(value["spec_json"])
            except (TypeError, ValueError):
                value["spec"] = None
        else:
            value["spec"] = None
        if value.get("submission_json"):
            try:
                value["submission"] = json.loads(value["submission_json"])
            except (TypeError, ValueError):
                value["submission"] = None
        else:
            value["submission"] = None
        value.pop("spec_json", None)
        value.pop("submission_json", None)
        return value

    # --- Dead-letter queue (failure-governance L4) --------------------------

    def add_dead_letter(
        self,
        dlq_id: str,
        run_id: str,
        node_id: str,
        plan_id: str,
        node_name: str,
        fail_policy: str,
        attempts: int,
        error_type: str,
        message: str,
        context: dict[str, Any] | None = None,
    ) -> None:
        """Park an exhausted node in the DLQ, preserving enough context to replay.

        Keyed by ``(run_id, node_id)`` so re-failing the same node updates the
        existing entry (and re-arms it as PARKED) instead of duplicating rows.
        """
        with self._lock, self._connect() as connection:
            connection.execute(
                """INSERT INTO dead_letters(
                       dlq_id,run_id,node_id,plan_id,node_name,fail_policy,attempts,
                       error_type,message,context_json,status,created_at
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(run_id,node_id) DO UPDATE SET
                       dlq_id=excluded.dlq_id,attempts=excluded.attempts,
                       error_type=excluded.error_type,message=excluded.message,
                       context_json=excluded.context_json,fail_policy=excluded.fail_policy,
                       status='PARKED',created_at=excluded.created_at,requeued_at=NULL""",
                (
                    dlq_id, run_id, node_id, plan_id, node_name, fail_policy, attempts,
                    error_type, message, json.dumps(context or {}, ensure_ascii=False),
                    "PARKED", time.time(),
                ),
            )

    def list_dead_letters(self, run_id: str | None = None, include_requeued: bool = False) -> list[dict[str, Any]]:
        conditions: list[str] = []
        parameters: list[Any] = []
        if not include_requeued:
            conditions.append("dead_letters.status='PARKED'")
        if run_id:
            conditions.append("dead_letters.run_id=?")
            parameters.append(run_id)
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        with self._connect() as connection:
            rows = connection.execute(
                f"""SELECT dead_letters.*, plans.name AS plan_name
                    FROM dead_letters
                    JOIN plans ON plans.plan_id=dead_letters.plan_id
                    {where}
                    ORDER BY dead_letters.created_at DESC""",
                tuple(parameters),
            ).fetchall()
        result = []
        for row in rows:
            value = dict(row)
            value["context"] = json.loads(value.pop("context_json")) if value.get("context_json") else {}
            result.append(value)
        return result

    def get_dead_letter(self, run_id: str, node_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT * FROM dead_letters WHERE run_id=? AND node_id=? AND status='PARKED'",
                (run_id, node_id),
            ).fetchone()
        if not row:
            return None
        value = dict(row)
        value["context"] = json.loads(value.pop("context_json")) if value.get("context_json") else {}
        return value

    def requeue_dead_letter(self, run_id: str, node_id: str) -> dict[str, Any] | None:
        """Reset a dead-lettered node (and its downstream) to PENDING for replay.

        Reuses ``rollback_run`` for the state reset so a DLQ replay behaves
        exactly like a manual rollback from the parked node, then flips the DLQ
        row to REQUEUED for audit.
        """
        entry = self.get_dead_letter(run_id, node_id)
        if not entry:
            return None
        reset = self.rollback_run(run_id, node_id)
        if reset is None:
            return None
        with self._lock, self._connect() as connection:
            connection.execute(
                "UPDATE dead_letters SET status='REQUEUED', requeued_at=? WHERE run_id=? AND node_id=?",
                (time.time(), run_id, node_id),
            )
        reset["dlq_id"] = entry["dlq_id"]
        return reset

    def update_plan_node(self, plan_id: str, node_id: str, patch: dict[str, Any]) -> Plan | None:
        """Edit an editable field on a single node and bump the plan version.

        Plan topology stays immutable in spirit: we only mutate a whitelisted
        set of node attributes (name/role/prompt/durations/fail policy) and
        persist a new plan version, never rewriting edges or node ids.
        """
        editable = {
            "name", "role", "node_type", "prompt", "system_prompt",
            "mock_duration_ms", "fail_policy", "mock_result", "condition",
            "max_retries", "retry_backoff_ms", "critical", "mock_fail_times",
        }
        current = self.get_plan(plan_id)
        if not current:
            return None
        dag = current.to_dict()
        target = next((node for node in dag["nodes"] if node["node_id"] == node_id), None)
        if target is None:
            return None
        for key, value in patch.items():
            if key in editable:
                target[key] = value
        dag["version"] = int(current.version) + 1
        plan = Plan.from_dict(dag)
        self.save_plan(plan)
        return plan

    def copy_plan(self, plan_id: str, version: int | None = None) -> Plan | None:
        """Duplicate a plan into a new plan_id, keeping same nodes/edges.

        Mints ``plan_{uuid4[:12]}``, resets ``version=1``, appends " (副本)" to
        the display name, and persists it. Returns the new ``Plan`` object, or
        ``None`` when the source plan does not exist.
        """
        with self._lock, self._connect() as connection:
            if version is None:
                row = connection.execute(
                    "SELECT dag_json FROM plans WHERE plan_id=?", (plan_id,)
                ).fetchone()
            else:
                row = connection.execute(
                    "SELECT dag_json FROM dag_versions WHERE plan_id=? AND version=?",
                    (plan_id, version),
                ).fetchone()
            if not row:
                return None
            try:
                dag = json.loads(row["dag_json"])
            except (TypeError, ValueError):
                return None
            new_plan_id = f"plan_{uuid.uuid4().hex[:12]}"
            dag["plan_id"] = new_plan_id
            dag["version"] = 1
            base_name = str(dag.get("name") or plan_id)
            dag["name"] = f"{base_name} (副本)"
            plan = Plan.from_dict(dag)
            errors = plan.validate()
            connection.execute(
                """INSERT INTO plans(plan_id, version, name, dag_json, validation_status, created_at)
                   VALUES(?,?,?,?,?,?)""",
                (
                    plan.plan_id, plan.version, plan.name,
                    json.dumps(plan.to_dict()),
                    "VALID" if not errors else "INVALID", time.time(),
                ),
            )
            connection.execute(
                """INSERT INTO dag_versions(plan_id,version,name,dag_json,validation_status,created_at)
                   VALUES(?,?,?,?,?,?)""",
                (
                    plan.plan_id, plan.version, plan.name,
                    json.dumps(plan.to_dict(), ensure_ascii=False),
                    "VALID" if not errors else "INVALID", time.time(),
                ),
            )
        return plan

    def plan_versions(self, plan_id: str) -> list[dict[str, Any]] | None:
        """Return version history for a plan.

        Versions are immutable snapshots. The plans table is only the latest
        pointer retained for compatibility with the existing UI.
        """
        with self._connect() as connection:
            rows = connection.execute(
                """SELECT version, name, created_at, validation_status, dag_json
                   FROM dag_versions WHERE plan_id=? ORDER BY version""",
                (plan_id,),
            ).fetchall()
        if not rows:
            return None
        return [{
            "version": row["version"], "name": row["name"],
            "created_at": row["created_at"],
            "validation_status": row["validation_status"],
            "dag": json.loads(row["dag_json"]),
        } for row in rows]

    def archive_plan(self, plan_id: str, archived: bool = True) -> bool:
        with self._lock, self._connect() as connection:
            result = connection.execute(
                "UPDATE plans SET archived=? WHERE plan_id=?",
                (1 if archived else 0, plan_id),
            )
        return result.rowcount == 1

    def rollback_run(self, run_id: str, node_id: str) -> dict[str, Any] | None:
        """Roll a run back to (and including) ``node_id``: reset that node and
        every node reachable from it to PENDING so a resume re-executes them.

        Returns the set of nodes that were reset, or ``None`` when the run/plan
        or node cannot be found. The upstream (already-successful) work is kept.
        """
        run = self.get_run(run_id)
        if not run:
            return None
        plan = self.get_plan(run["plan_id"])
        if not plan or node_id not in {node.node_id for node in plan.nodes}:
            return None

        successors: dict[str, list[str]] = {node.node_id: [] for node in plan.nodes}
        for edge in plan.edges:
            successors[edge.source].append(edge.target)
        reset: set[str] = set()
        frontier = [node_id]
        while frontier:
            current = frontier.pop()
            if current in reset:
                continue
            reset.add(current)
            frontier.extend(successors.get(current, []))

        now = time.time()
        with self._lock, self._connect() as connection:
            connection.executemany(
                """UPDATE node_io_state
                   SET execution_status='PENDING', disposition='rolled_back',
                       output_json=NULL, node_attempt_id=NULL, updated_at=?
                   WHERE run_id=? AND node_id=?""",
                [(now, run_id, target) for target in reset],
            )
            # Rolling back re-opens the run; drop any resolved HITL on reset nodes.
            connection.executemany(
                "DELETE FROM hitl_requests WHERE run_id=? AND node_id=?",
                [(run_id, target) for target in reset],
            )
            connection.execute(
                "UPDATE runs SET status='PENDING', cancelled=0, completed_at=NULL, updated_at=? WHERE run_id=?",
                (now, run_id),
            )
        return {"run_id": run_id, "from_node": node_id, "reset_nodes": sorted(reset)}

    def mark_recovery_dispositions(
        self,
        run_id: str,
        rerun: list[str],
        reuse: list[str],
        modified: list[str],
        unaffected: list[str],
    ) -> None:
        values = (
            [(node_id, "will_rerun") for node_id in rerun]
            + [(node_id, "reuse_original") for node_id in reuse]
            + [(node_id, "modified") for node_id in modified]
            + [(node_id, "unaffected") for node_id in unaffected]
        )
        with self._lock, self._connect() as connection:
            connection.executemany(
                "UPDATE node_io_state SET disposition=?,updated_at=? WHERE run_id=? AND node_id=?",
                [(disposition, time.time(), run_id, node_id) for node_id, disposition in values],
            )

    @staticmethod
    def _node_row(row: sqlite3.Row) -> dict[str, Any]:
        value = dict(row)
        value["input"] = json.loads(value.pop("input_json")) if value["input_json"] else None
        value["output"] = json.loads(value.pop("output_json")) if value["output_json"] else None
        return value
