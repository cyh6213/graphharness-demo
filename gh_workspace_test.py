"""P1 骨架测试：验证 WorkspaceManager 的 Git 原语行为符合预期。

只覆盖 P1 阶段（init/worktree/commit/checkout/status/diff/read_file/cleanup）。
更复杂的 MERGE/冲突流程在后续阶段的测试里加。
"""

from __future__ import annotations

import sys
import tempfile
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from workspace import WorkspaceManager, WorkspaceError


def _line(msg: str) -> None:
    print(msg)


def _fresh_manager() -> tuple[WorkspaceManager, Path]:
    root = Path(tempfile.mkdtemp(prefix=f"gh_ws_{uuid.uuid4().hex[:6]}_"))
    return WorkspaceManager(root=root), root


def test_init_run_creates_baseline_commit() -> None:
    mgr, root = _fresh_manager()
    run_id = "run_init"
    try:
        commit = mgr.init_run(run_id, seed_files={"README.md": "hello"})
        assert commit and len(commit) >= 7, "init_run must return a real commit sha"
        assert (mgr.run_dir(run_id) / "README.md").read_text(encoding="utf-8") == "hello"
        # idempotent — same run_id must not double-init or lose HEAD.
        again = mgr.init_run(run_id)
        assert again == commit, "re-init must return the existing HEAD"
        _line("PASS  init_run: 基线 commit + 幂等")
    finally:
        mgr.cleanup(run_id)


def test_add_node_worktree_isolates_writes() -> None:
    mgr, root = _fresh_manager()
    run_id = "run_iso"
    try:
        base = mgr.init_run(run_id, seed_files={"shared.txt": "v0\n"})
        wt_a = mgr.add_node_worktree(run_id, "node_a", base)
        wt_b = mgr.add_node_worktree(run_id, "node_b", base)
        (wt_a.path / "shared.txt").write_text("A\n", encoding="utf-8")
        (wt_b.path / "shared.txt").write_text("B\n", encoding="utf-8")
        # Writes must not bleed across worktrees — that's the whole point of §7.1.
        assert (wt_a.path / "shared.txt").read_text(encoding="utf-8") == "A\n"
        assert (wt_b.path / "shared.txt").read_text(encoding="utf-8") == "B\n"
        # Base still shows v0 because neither commit landed on it yet.
        assert (mgr.run_dir(run_id) / "shared.txt").read_text(encoding="utf-8") == "v0\n"
        _line("PASS  add_node_worktree: 并行节点写操作互不影响")
    finally:
        mgr.cleanup(run_id)


def test_commit_node_records_commit_and_changed_paths() -> None:
    mgr, root = _fresh_manager()
    run_id = "run_commit"
    try:
        base = mgr.init_run(run_id, seed_files={"a.txt": "0"})
        wt = mgr.add_node_worktree(run_id, "n1", base)
        (wt.path / "a.txt").write_text("1", encoding="utf-8")
        (wt.path / "b.txt").write_text("new", encoding="utf-8")
        sha = mgr.commit_node(wt, "n1 done")
        assert sha and sha != base, "commit_node must advance HEAD off the baseline"
        assert wt.commit == sha
        assert set(wt.changed_paths) == {"a.txt", "b.txt"}, \
            f"changed_paths must reflect real diff, got {wt.changed_paths}"
        _line("PASS  commit_node: 记录 commit_sha + 变更路径")
    finally:
        mgr.cleanup(run_id)


def test_status_reports_dirty_state() -> None:
    mgr, root = _fresh_manager()
    run_id = "run_status"
    try:
        base = mgr.init_run(run_id, seed_files={"a.txt": "0"})
        wt = mgr.add_node_worktree(run_id, "n1", base)
        (wt.path / "a.txt").write_text("changed", encoding="utf-8")
        (wt.path / "new.txt").write_text("brand new", encoding="utf-8")
        status = mgr.status(run_id, "n1")
        assert "a.txt" in status["modified"], f"expected modified a.txt, got {status}"
        assert "new.txt" in status["untracked"], f"expected untracked new.txt, got {status}"
        _line("PASS  status: modified/untracked 桶正确分类")
    finally:
        mgr.cleanup(run_id)


def test_read_file_at_commit_and_diff() -> None:
    mgr, root = _fresh_manager()
    run_id = "run_read"
    try:
        base = mgr.init_run(run_id, seed_files={"doc.md": "v0"})
        wt = mgr.add_node_worktree(run_id, "n1", base)
        (wt.path / "doc.md").write_text("v1", encoding="utf-8")
        head = mgr.commit_node(wt, "n1 update")
        # read_file at HEAD-of-branch commit must return the new content.
        assert mgr.read_file(run_id, "doc.md", commit_sha=head) == "v1"
        # ...and at base_commit still returns the original.
        assert mgr.read_file(run_id, "doc.md", commit_sha=base) == "v0"
        diff = mgr.diff(run_id, base, head)
        assert "-v0" in diff and "+v1" in diff, f"diff must show +/- lines, got:\n{diff}"
        _line("PASS  read_file/diff: 按 commit_sha 定位历史版本")
    finally:
        mgr.cleanup(run_id)


def test_checkout_moves_base_to_prior_commit() -> None:
    mgr, root = _fresh_manager()
    run_id = "run_recover"
    try:
        base = mgr.init_run(run_id, seed_files={"a.txt": "0"})
        wt = mgr.add_node_worktree(run_id, "n1", base)
        (wt.path / "a.txt").write_text("1", encoding="utf-8")
        mgr.commit_node(wt, "n1")
        # simulate §6.3 崩溃恢复：把 base 复位到某个 checkpoint 绑定的 commit_sha。
        mgr.checkout(run_id, base)
        assert (mgr.run_dir(run_id) / "a.txt").read_text(encoding="utf-8") == "0", \
            "checkout must materialize the baseline content in base worktree"
        _line("PASS  checkout: 恢复到 checkpoint 绑定的 commit_sha")
    finally:
        mgr.cleanup(run_id)


def test_missing_git_binary_raises() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        try:
            WorkspaceManager(root=tmp, git_bin=Path(tmp) / "nope.exe")
        except WorkspaceError as e:
            assert "not found" in str(e).lower()
            _line("PASS  WorkspaceError: git 缺失时构造失败")
            return
    raise AssertionError("missing git binary should raise WorkspaceError")


if __name__ == "__main__":
    test_init_run_creates_baseline_commit()
    test_add_node_worktree_isolates_writes()
    test_commit_node_records_commit_and_changed_paths()
    test_status_reports_dirty_state()
    test_read_file_at_commit_and_diff()
    test_checkout_moves_base_to_prior_commit()
    test_missing_git_binary_raises()
    print("\nALL WORKSPACE P1 TESTS PASSED")
