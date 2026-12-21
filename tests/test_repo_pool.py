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


def test_mr_completed_auto_releases_clean_slot_and_protects_dirty_slot(
    tmp_path: Path, monkeypatch
) -> None:
    """验证关联 MR 全部完结时：干净槽位自动切回 master 并释放锁；脏工作区拒绝自动释放以保护未提交代码；启动巡检自动回收存量完结单。"""
    from mt_pipeline.config import MrWatchConfig, NotificationsConfig, PathsConfig
    from mt_pipeline.mr_watch import MrReviewPoller

    repo_clean = tmp_path / "trade_cloud_clean"
    repo_dirty = tmp_path / "trade_cloud_dirty"
    _init_temp_git_repo(repo_clean)
    _init_temp_git_repo(repo_dirty)

    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "auto_rel.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
        ),
        notifications=NotificationsConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        repo_pool=[
            RepoPoolEntry(name="slot_clean", project="trade_cloud", path=str(repo_clean)),
            RepoPoolEntry(name="slot_dirty", project="trade_cloud", path=str(repo_dirty)),
        ],
    )
    db = Database(cfg.paths.db_path)
    db.sync_repo_slots(cfg.repo_pool)
    pool = RepoPoolManager(cfg, db)

    # 切到任务开发分支
    pool.prepare_branch(
        repo_path=repo_clean,
        base_branch="master",
        target_branch="feature/mengtian/task-19009",
        fetch_remote=False,
    )
    pool.prepare_branch(
        repo_path=repo_dirty,
        base_branch="master",
        target_branch="feature/mengtian/task-19010",
        fetch_remote=False,
    )
    # 在 dirty 仓制造一个未提交改动
    (repo_dirty / "README.md").write_text("uncommitted local edit\n", encoding="utf-8")

    t1 = db.create_task(
        zentao_id="19009",
        item_type="task",
        zentao_url="https://zentao.example.com/task-19009.html",
        title="移除爬虫无用代码",
        project="trade_cloud",
        repo_slot="slot_clean",
        branch_name="feature/mengtian/task-19009",
    )
    db.lock_repo_slot("slot_clean", t1["id"])
    db.update_task(
        t1["id"],
        status="DELIVERED",
        current_stage="deliver",
        repo_path=str(repo_clean),
        extra_context={
            "mr_watch": {
                "enabled": True,
                "project_path": "root/trade_cloud",
                "mrs": [
                    {"iid": 44504, "target": "dev", "state": "opened", "web_url": "https://gl/44504"},
                    {"iid": 44503, "target": "master", "state": "opened", "web_url": "https://gl/44503"},
                ],
            }
        },
    )

    t2 = db.create_task(
        zentao_id="19010",
        item_type="task",
        zentao_url="https://zentao.example.com/task-19010.html",
        title="存在未提交文件的任务",
        project="trade_cloud",
        repo_slot="slot_dirty",
        branch_name="feature/mengtian/task-19010",
    )
    db.lock_repo_slot("slot_dirty", t2["id"])
    db.update_task(
        t2["id"],
        status="DELIVERED",
        current_stage="deliver",
        repo_path=str(repo_dirty),
        extra_context={
            "mr_watch": {
                "enabled": True,
                "project_path": "root/trade_cloud",
                "mrs": [
                    {"iid": 44601, "target": "master", "state": "opened", "web_url": "https://gl/44601"},
                ],
            }
        },
    )

    sent_msgs: list[str] = []

    class _DummyRunner:
        repo_pool = pool

        def is_running(self, _tid: int) -> bool:
            return False

    class _DummyNotifier:
        def send(self, text: str):
            sent_msgs.append(text)
            return True, "ok"

    poller = MrReviewPoller(cfg, db, _DummyRunner(), _DummyNotifier(), repo_pool=pool)
    monkeypatch.setattr(poller, "_get_self_username", lambda hostname="": "mengtian")
    monkeypatch.setattr(
        "mt_pipeline.mr_watch.fetch_mr_review_comments",
        lambda proj, mrs, **kw: (
            [{**m, "state": "merged"} for m in mrs],
            [],
        ),
    )

    # 1) 干净槽位：两个 MR 均 merged -> 自动切回 master + 解锁 repo_slots + 清空 task.repo_slot
    res1 = poller.poll_task(t1["id"])
    assert res1["slot_auto_released"] is True
    assert db.get_repo_slot("slot_clean")["lock_task_id"] is None  # type: ignore[index]
    t1_after = db.get_task(t1["id"])
    assert t1_after is not None
    assert t1_after["repo_slot"] is None
    assert t1_after["current_stage"] == "release"
    assert t1_after["extra_context"]["released_repo_slot"] == "slot_clean"
    assert inspect_repo(repo_clean, cfg.git.ignored_untracked)["branch"] == "master"
    assert any("仓库已自动释放" in m and "slot_clean" in m for m in sent_msgs)

    # 2) 脏槽位：检测到未提交文件 -> 拒绝自动释放，保留锁与现场
    sent_msgs.clear()
    res2 = poller.poll_task(t2["id"])
    assert res2["slot_auto_released"] is False
    assert db.get_repo_slot("slot_dirty")["lock_task_id"] == t2["id"]  # type: ignore[index]
    assert db.get_task(t2["id"])["repo_slot"] == "slot_dirty"  # type: ignore[index]
    assert any("未自动释放" in m and "未提交改动" in m for m in sent_msgs)

    # 3) 当用户清理完未提交改动后，后台巡检 reconcile_completed_slots 自动回收存量已完结槽位
    subprocess.run(["git", "-C", str(repo_dirty), "checkout", "--", "README.md"], check=True)
    reclaimed = poller.reconcile_completed_slots()
    assert reclaimed == ["slot_dirty"]
    assert db.get_repo_slot("slot_dirty")["lock_task_id"] is None  # type: ignore[index]
    assert db.get_task(t2["id"])["repo_slot"] is None  # type: ignore[index]
