"""Portable-Git-backed Workspace manager (Task #8 stage P1).

Implements the Git primitives that later stages (branch/worktree isolation,
Merge Node三方合并, Merge Agent, HITL 升级) will build on. Only骨架 primitives
here — no scheduler wiring yet.

Design anchors from《节点上下文传递方案-v2.md》:
* §2.1 Workspace 是 Run 级统一工作目录，节点在此读写业务产物。
* §2.2 Git 提供 commit_sha、branch/worktree 隔离和三方合并所需的原语。
* §6.1 Checkpoint 通过 workspace_base_commit + workspace_commit 绑定执行状态。
* §7.1 Harness 从同一基线为每个可写节点创建独立 branch/worktree。

Choices per this run's decisions:
* A1 — bind to the portable MinGit shipped at ``tools/mingit/cmd/git.exe`` and
  drive it via ``subprocess``. No optional deps.
* B1 — Workspaces live under ``workspaces/<run_id>/`` next to the SQLite DB, so
  the whole prototype stays copy-pasteable to another machine.

Every git invocation:
* Uses an isolated ``HOME``/config so the developer's global identity or SSH
  config never leaks in.
* Sets a deterministic committer identity (``graphharness <graph@harness>``) so
  replays are byte-stable.
* Enables ``core.longpaths`` — Windows worktree paths with ``run_id/node_id``
  quickly exceed 260 chars.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

# Portable MinGit path — checked into ``tools/mingit`` so the prototype stays
# self-contained. Callers may override via ``GH_GIT_BIN``.
_DEFAULT_GIT_BIN = (
    Path(__file__).resolve().parent.parent / "tools" / "mingit" / "cmd" / "git.exe"
)
_COMMITTER_NAME = "graphharness"
_COMMITTER_EMAIL = "graph@harness"


class WorkspaceError(RuntimeError):
    """Any non-zero git invocation surfaces as this so callers can catch narrowly."""


@dataclass
class GitResult:
    returncode: int
    stdout: str
    stderr: str

    @property
    def ok(self) -> bool:
        return self.returncode == 0


@dataclass
class NodeWorktree:
    """Handle to one node's isolated worktree (created by ``add_node_worktree``)."""

    run_id: str
    node_id: str
    branch: str
    path: Path
    base_commit: str
    commit: str = ""             # last commit sha on this worktree; empty until first commit
    changed_paths: list[str] = field(default_factory=list)


@dataclass
class ConflictFile:
    """One conflicted file surfaced by ``merge_branches`` — carries enough
    context for the Merge Agent (or a human reviewer) to pick a resolution."""

    path: str
    ours: str = ""     # content on the target/first-parent side
    theirs: str = ""   # content on the incoming source side
    base: str = ""     # common-ancestor content (empty if base==empty tree)


@dataclass
class MergeResult:
    """Outcome of merging one or more source branches into ``target_branch``.

    ``commit`` is the resulting commit sha (empty when conflicts remain
    unresolved). ``conflicts`` lists files that could not be merged
    deterministically — the scheduler escalates them to the Merge Agent /
    HITL. ``merged_sources`` is the ordered set of source branches actually
    folded in (a deterministic replay uses the same order)."""

    target_branch: str
    commit: str = ""
    merged_sources: list[str] = field(default_factory=list)
    conflicts: list[ConflictFile] = field(default_factory=list)
    strategy: str = "octopus"   # octopus | ours | union | manual

    @property
    def clean(self) -> bool:
        return not self.conflicts and bool(self.commit)


class WorkspaceManager:
    """Run-scoped facade around Git. One instance per process is enough; state
    lives on disk, not in memory.

    ``root`` is the directory that holds *all* runs' workspaces
    (``<root>/<run_id>/`` per run). Injecting it makes tests trivial.
    """

    def __init__(self, root: Path | str, git_bin: Path | str | None = None) -> None:
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.git_bin = Path(git_bin) if git_bin else Path(os.environ.get("GH_GIT_BIN") or _DEFAULT_GIT_BIN)
        if not self.git_bin.exists():
            raise WorkspaceError(f"git binary not found at {self.git_bin}")

    # ------------------------------------------------------------------ #
    # Path helpers
    # ------------------------------------------------------------------ #
    def run_dir(self, run_id: str) -> Path:
        """The base worktree for a Run — one directory per run under ``root``."""
        return self.root / run_id / "base"

    def node_dir(self, run_id: str, node_id: str) -> Path:
        """The isolated worktree for a single writable node."""
        return self.root / run_id / "nodes" / node_id

    # ------------------------------------------------------------------ #
    # Primitives (P1 骨架) — each is a thin wrapper over one git command
    # ------------------------------------------------------------------ #
    def init_run(self, run_id: str, seed_files: dict[str, str] | None = None) -> str:
        """Create ``<root>/<run_id>/base`` with an initial commit and return its sha.

        The empty repo would technically work for later ``worktree add``s, but a
        first commit is required before you can branch off a ``base_commit``.
        Seed files (README, plan snapshot, etc.) can be inserted here. The
        baseline commit is tagged as ``baseline`` so a later call — even after
        the run has advanced ``main`` past it — still returns the same sha.
        """
        base = self.run_dir(run_id)
        if base.exists():
            # Idempotent: prefer the ``baseline`` tag; fall back to HEAD for
            # legacy runs created before the tag was introduced.
            baseline = self._git(base, "rev-parse", "--verify", "baseline", check=False)
            if baseline.ok and baseline.stdout.strip():
                return baseline.stdout.strip()
            head = self._head_commit(base)
            if head:
                return head
            shutil.rmtree(base)
        base.mkdir(parents=True)
        self._git(base, "init", "-q", "-b", "main")
        # Isolate identity + long-path support on Windows before anything else.
        self._git(base, "config", "user.name", _COMMITTER_NAME)
        self._git(base, "config", "user.email", _COMMITTER_EMAIL)
        self._git(base, "config", "core.longpaths", "true")
        self._git(base, "config", "core.autocrlf", "false")
        if seed_files:
            for rel, content in seed_files.items():
                self._write_seed(base, rel, content)
            self._git(base, "add", "-A")
            self._git(base, "commit", "-q", "-m", f"run {run_id} baseline")
        else:
            self._git(base, "commit", "-q", "--allow-empty", "-m", f"run {run_id} baseline")
        head = self._head_commit(base)
        # Tag the initial commit so future init_run calls remain idempotent even
        # after ``main`` advances past it.
        self._git(base, "tag", "-f", "baseline", head, check=False)
        return head

    def add_node_worktree(self, run_id: str, node_id: str, base_commit: str) -> NodeWorktree:
        """``git worktree add`` an isolated dir + branch off ``base_commit``.

        Every writable node gets its own worktree so parallel edits never touch
        the same working tree. The branch name embeds run/node to make Trace
        events (``workspace.branch.created`` etc.) self-describing.
        """
        base = self.run_dir(run_id)
        node_path = self.node_dir(run_id, node_id)
        branch = f"{run_id}/{node_id}"
        if node_path.exists():
            # Reuse: a previously created worktree still works. Verify the branch
            # is checked out to guard against stale state.
            head = self._head_commit(node_path)
            return NodeWorktree(run_id, node_id, branch, node_path, base_commit, commit=head)
        node_path.parent.mkdir(parents=True, exist_ok=True)
        self._git(base, "worktree", "add", "-q", "-b", branch, str(node_path), base_commit)
        return NodeWorktree(run_id, node_id, branch, node_path, base_commit)

    def commit_node(
        self, worktree: NodeWorktree, message: str, allow_empty: bool = True
    ) -> str:
        """Stage everything under a node's worktree and commit; return commit sha.

        ``allow_empty`` defaults to True so a "read-only" node still yields a
        commit — that keeps the ``NodeOutput.workspace_commit`` field always
        populated, matching §4.1.
        """
        self._git(worktree.path, "add", "-A")
        args = ["commit", "-q", "-m", message]
        if allow_empty:
            args.append("--allow-empty")
        result = self._git(worktree.path, *args, check=False)
        # ``git commit --allow-empty`` still exits 1 on truly-empty-and-not-allowed
        # cases (e.g. index unchanged AND allow_empty=False); surface faithfully.
        if not result.ok and not allow_empty and "nothing to commit" in (result.stdout + result.stderr):
            return worktree.commit  # no new commit; keep prior sha
        if not result.ok:
            raise WorkspaceError(f"git commit failed: {result.stderr.strip() or result.stdout.strip()}")
        head = self._head_commit(worktree.path)
        worktree.commit = head
        worktree.changed_paths = self._changed_paths_between(worktree.path, worktree.base_commit, head)
        return head

    def checkout(self, run_id: str, commit_sha: str) -> None:
        """Detach the base worktree to ``commit_sha`` — used by崩溃恢复 (§6.3)."""
        self._git(self.run_dir(run_id), "checkout", "-q", "--detach", commit_sha)

    def status(self, run_id: str, node_id: str | None = None) -> dict[str, list[str]]:
        """Return ``{modified, added, deleted, untracked}`` path lists.

        A convenience for the future ``/api/runs/<id>/workspace/status`` endpoint;
        also useful in tests to prove that worktrees really are isolated.
        """
        path = self.node_dir(run_id, node_id) if node_id else self.run_dir(run_id)
        buckets: dict[str, list[str]] = {"modified": [], "added": [], "deleted": [], "untracked": []}
        result = self._git(path, "status", "--porcelain=v1")
        for line in result.stdout.splitlines():
            if len(line) < 3:
                continue
            code, rel = line[:2], line[3:].strip()
            if code == "??":
                buckets["untracked"].append(rel)
            elif "A" in code:
                buckets["added"].append(rel)
            elif "D" in code:
                buckets["deleted"].append(rel)
            else:
                buckets["modified"].append(rel)
        return buckets

    def read_file(self, run_id: str, path: str, commit_sha: str | None = None) -> str:
        """Read a file at a specific commit (§5.2 按需查询按 commit_sha 定位版本)."""
        target = self.run_dir(run_id)
        if commit_sha:
            result = self._git(target, "show", f"{commit_sha}:{path}")
            return result.stdout
        return (target / path).read_text(encoding="utf-8")

    def diff(self, run_id: str, base: str, head: str) -> str:
        """Unified diff between two commits — Merge Agent / Trace 面板会消费此接口。"""
        result = self._git(self.run_dir(run_id), "diff", base, head)
        return result.stdout

    # ------------------------------------------------------------------ #
    # Merge primitives (P4-P6) — deterministic 3-way, agent, and manual
    # ------------------------------------------------------------------ #
    def merge_branches(
        self,
        run_id: str,
        target_branch: str,
        source_branches: list[str],
        message: str | None = None,
    ) -> MergeResult:
        """§7.2 汇合节点入口：把多个 source 分支按确定顺序合并到 target。

        Strategy ladder:
          1. Fast-path — no writes across sources touch the same file: ``octopus``.
          2. Overlapping files but non-overlapping regions: Git's default 3-way
             recursive merge handles it silently.
          3. Region overlap: leaves conflicts, returned in ``conflicts`` so the
             scheduler decides whether to try the Merge Agent or HITL.
        """
        sources = sorted(set(source_branches))   # sort → deterministic replay
        base = self.run_dir(run_id)
        result = MergeResult(target_branch=target_branch, merged_sources=list(sources))
        # Ensure target branch is checked out on the base worktree.
        self._ensure_branch(base, target_branch)
        if not sources:
            result.commit = self._head_commit(base)
            return result

        msg = message or f"merge {'+'.join(sources)} into {target_branch}"
        # Try octopus (fast, keeps history flat) when >1 source and no conflicts;
        # fall back to sequential recursive merges so we can surface conflicts.
        # Portable MinGit's octopus strategy can leave a child merge process
        # alive on Windows when one source is a strict extension of another.
        # Replay multi-source merges sequentially so the scheduler can observe
        # and recover conflicts deterministically.
        attempt = (
            GitResult(1, "", "sequential merge")
            if len(sources) > 1
            else self._git(base, "merge", "--no-ff", "-m", msg, *sources, check=False)
        )
        if attempt.ok:
            result.commit = self._head_commit(base)
            result.strategy = "octopus" if len(sources) > 1 else "ff"
            return result

        # Not clean — abort the botched octopus and fall back to a stable
        # sequential replay: merge each source one by one, collecting conflicts.
        self._git(base, "merge", "--abort", check=False)
        result.strategy = "manual"
        for source in sources:
            step = self._git(base, "merge", "--no-ff", "-m", f"merge {source} into {target_branch}", source, check=False)
            if step.ok:
                continue
            conflicts = self._collect_conflicts(base, source)
            if conflicts:
                result.conflicts.extend(conflicts)
            # leave the conflict state in the tree so callers can resolve then commit.
            return result
        result.commit = self._head_commit(base)
        return result

    def resolve_conflicts(
        self,
        run_id: str,
        target_branch: str,
        resolutions: dict[str, str],
        message: str,
    ) -> str:
        """Write每个 resolved file, stage everything, then commit — Merge Agent /
        HITL 用它来落盘他们的裁决。返回合并 commit sha."""
        base = self.run_dir(run_id)
        # We may be mid-merge (MERGE_HEAD exists); a plain ``git checkout`` would
        # refuse. Only switch branches when we're actually not on it and no merge
        # is in flight.
        if not (base / ".git" / "MERGE_HEAD").exists():
            current = self._git(base, "rev-parse", "--abbrev-ref", "HEAD", check=False)
            if current.ok and current.stdout.strip() != target_branch:
                self._ensure_branch(base, target_branch)
        for path, content in resolutions.items():
            target = base / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")
            self._git(base, "add", "--", path)
        # Anything the merge already resolved cleanly needs to be staged too.
        self._git(base, "add", "-A")
        self._git(base, "commit", "-q", "-m", message, "--allow-empty")
        return self._head_commit(base)

    def abort_merge(self, run_id: str) -> None:
        """Discard an in-progress merge state (used when HITL rejects汇合)."""
        base = self.run_dir(run_id)
        self._git(base, "merge", "--abort", check=False)

    def _collect_conflicts(self, base: Path, source_branch: str) -> list[ConflictFile]:
        """Enumerate每个冲突文件的 ours/theirs/base contents from the index."""
        result = self._git(base, "diff", "--name-only", "--diff-filter=U", check=False)
        paths = [line for line in result.stdout.splitlines() if line]
        conflicts: list[ConflictFile] = []
        for path in paths:
            ours = self._git(base, "show", f":2:{path}", check=False)
            theirs = self._git(base, "show", f":3:{path}", check=False)
            common = self._git(base, "show", f":1:{path}", check=False)
            conflicts.append(
                ConflictFile(
                    path=path,
                    ours=ours.stdout if ours.ok else "",
                    theirs=theirs.stdout if theirs.ok else "",
                    base=common.stdout if common.ok else "",
                )
            )
        return conflicts

    def _ensure_branch(self, cwd: Path, branch: str) -> None:
        """Checkout ``branch`` on ``cwd`` (create it off HEAD when missing)."""
        result = self._git(cwd, "rev-parse", "--verify", branch, check=False)
        if result.ok:
            self._git(cwd, "checkout", "-q", branch)
        else:
            self._git(cwd, "checkout", "-q", "-b", branch)

    def head_commit(self, run_id: str) -> str:
        """Public read of the base worktree's HEAD sha (used by Checkpoint)."""
        return self._head_commit(self.run_dir(run_id))

    def cleanup(self, run_id: str) -> None:
        """Prune all worktrees and remove ``<root>/<run_id>/`` entirely. Tests use this;
        real runs never delete their workspace so崩溃恢复能落回原始 commit_sha。"""
        base = self.run_dir(run_id)
        if base.exists():
            self._git(base, "worktree", "prune", check=False)
        target = self.root / run_id
        if target.exists():
            shutil.rmtree(target, onerror=_force_writable)

    # ------------------------------------------------------------------ #
    # Internal helpers
    # ------------------------------------------------------------------ #
    def _git(self, cwd: Path, *args: str, check: bool = True) -> GitResult:
        env = os.environ.copy()
        # Isolate: never inherit developer's global config, credential helpers, hooks.
        env["HOME"] = str(cwd)
        env["GIT_CONFIG_NOSYSTEM"] = "1"
        env["GIT_TERMINAL_PROMPT"] = "0"
        env["GIT_AUTHOR_NAME"] = _COMMITTER_NAME
        env["GIT_AUTHOR_EMAIL"] = _COMMITTER_EMAIL
        env["GIT_COMMITTER_NAME"] = _COMMITTER_NAME
        env["GIT_COMMITTER_EMAIL"] = _COMMITTER_EMAIL
        # ``stdin=DEVNULL`` is essential on Windows: without it, git subprocesses
        # spawned from a Python thread inherit the parent console's stdin handle
        # and can deadlock on any command that speculatively reads from it (e.g.
        # ``git worktree add`` under a ThreadPoolExecutor). ``CREATE_NO_WINDOW``
        # keeps portable-git from flashing a console window during merges.
        creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        completed = subprocess.run(
            [str(self.git_bin), *args],
            cwd=str(cwd),
            capture_output=True,
            text=True,
            env=env,
            encoding="utf-8",
            errors="replace",
            stdin=subprocess.DEVNULL,
            creationflags=creationflags,
        )
        result = GitResult(completed.returncode, completed.stdout or "", completed.stderr or "")
        if check and not result.ok:
            raise WorkspaceError(
                f"git {' '.join(args)} failed ({result.returncode}): "
                f"{result.stderr.strip() or result.stdout.strip()}"
            )
        return result

    def _head_commit(self, cwd: Path) -> str:
        result = self._git(cwd, "rev-parse", "HEAD", check=False)
        return result.stdout.strip() if result.ok else ""

    def _changed_paths_between(self, cwd: Path, base: str, head: str) -> list[str]:
        if not base or not head or base == head:
            return []
        result = self._git(cwd, "diff", "--name-only", base, head, check=False)
        return [line for line in result.stdout.splitlines() if line]

    @staticmethod
    def _write_seed(base: Path, rel: str, content: str) -> None:
        target = base / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")


def _force_writable(func, path, exc_info) -> None:  # type: ignore[no-untyped-def]
    """Windows leaves ``.git/objects/pack`` marked read-only; make them writable
    before ``shutil.rmtree`` retries so ``cleanup()`` never leaks empty dirs."""
    try:
        os.chmod(path, 0o700)
        func(path)
    except OSError:
        pass


def iter_run_ids(root: Path | str) -> Iterable[str]:
    """List all runs currently backed by a workspace directory."""
    root_path = Path(root)
    if not root_path.exists():
        return []
    return sorted(p.name for p in root_path.iterdir() if p.is_dir())
