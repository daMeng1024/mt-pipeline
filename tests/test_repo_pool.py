"""仓库池分配、脏工作区拦截与安全切分支测试。"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from mt_pipeline.config import AppConfig, RepoPoolEntry
from mt_pipeline.db import Database
from mt_pipeline.repo_pool import (
    RepoPoolError,
    RepoPoolManager,
    build_branch_name,
    inspect_repo,
)


def _init_temp_git_repo(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(path), "init", "-b", "master"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(path), "config", "user.email", "test@local"], check=True)
    subprocess.run(["git", "-C", str(path), "config", "user.name", "Test"], check=True)
    (path / "README.md").write_text("init\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(path), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(path), "commit", "-m", "init"], check=True, capture_output=True)


def test_repo_pool_skips_dirty_and_ignores_claude_md(tmp_path: Path) -> None:
    repo1 = tmp_path / "trade_cloud"
    repo2 = tmp_path / "trade_cloud2"
    _init_temp_git_repo(repo1)
    _init_temp_git_repo(repo2)

    # repo1 有真实业务脏改动，应被跳过
    (repo1 / "dirty.java").write_text("class A {}", encoding="utf-8")
    # repo2 只有被忽略的本机 CLAUDE.md 和已跟踪子模块下的 .playwright-cli/，应判定为干净
    (repo2 / "module-a").mkdir(parents=True, exist_ok=True)
    (repo2 / "module-a" / "keep.txt").write_text("tracked\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo2), "add", "module-a/keep.txt"], check=True)
    subprocess.run(["git", "-C", str(repo2), "commit", "-m", "add module-a"], check=True, capture_output=True)
    (repo2 / "CLAUDE.md").write_text("# local\n", encoding="utf-8")
    sub_pw = repo2 / "module-a" / ".playwright-cli"
    sub_pw.mkdir(parents=True, exist_ok=True)
    (sub_pw / "trace.log").write_text("ok\n", encoding="utf-8")

    cfg = AppConfig(
        repo_pool=[
            RepoPoolEntry(name="trade_cloud", project="trade_cloud", path=str(repo1)),
            RepoPoolEntry(name="trade_cloud2", project="trade_cloud", path=str(repo2)),
        ]
    )
    cfg.git.ignored_untracked.append(".playwright-cli/")
    db = Database(tmp_path / "test.db")
    db.sync_repo_slots(cfg.repo_pool)
    mgr = RepoPoolManager(cfg, db)

    t1 = db.create_task(
        zentao_id="18001",
        item_type="task",
        zentao_url="http://zt/18001",
        title="测试任务1",
        project="trade_cloud",
    )
    chosen = mgr.acquire_slot(task_id=t1["id"], project="trade_cloud")
    assert chosen["name"] == "trade_cloud2"

    # 再来一个任务时，唯一剩下的 repo1 是脏的，自动分配必须拒绝以保护工作现场
    t2 = db.create_task(
        zentao_id="18002",
        item_type="task",
        zentao_url="http://zt/18002",
        title="测试任务2",
        project="trade_cloud",
    )
    with pytest.raises(RepoPoolError, match="未提交改动"):
        mgr.acquire_slot(task_id=t2["id"], project="trade_cloud")


def test_prepare_branch_creates_and_protects_dirty(tmp_path: Path) -> None:
    repo = tmp_path / "trade_cloud"
    _init_temp_git_repo(repo)
    cfg = AppConfig(
        repo_pool=[RepoPoolEntry(name="trade_cloud", project="trade_cloud", path=str(repo))]
    )
    db = Database(tmp_path / "test.db")
    mgr = RepoPoolManager(cfg, db)

    br = build_branch_name(
        author="devuser", item_type="bug", zentao_id="20096", title="入库单重复审核"
    )
    assert br == "hotfix/devuser/bug-20096-入库单重复审核"

    res = mgr.prepare_branch(
        repo_path=repo,
        base_branch="master",
        target_branch=br,
        use_existing_branch=False,
        fetch_remote=False,
    )
    assert res["branch"] == br
    live = inspect_repo(repo, cfg.git.ignored_untracked)
    assert live["branch"] == br

    # 验证新增子目录及中文文件名不折叠、不被八进制转义成乱码
    sub = repo / "src" / "新增目录"
    sub.mkdir(parents=True, exist_ok=True)
    (sub / "测试文件.java").write_text("// ok\n", encoding="utf-8")
    from mt_pipeline.repo_pool import list_changed_relative_paths

    changed = list_changed_relative_paths(repo, cfg.git.ignored_untracked)
    paths = [c["path"] for c in changed]
    assert "src/新增目录/测试文件.java" in paths
