from pathlib import Path

from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import AppConfig, NotificationsConfig, PathsConfig, RepoPoolEntry, StageEngineConfig
from mt_pipeline.workspace import TaskWorkspace
from tests.test_pipeline_e2e import _init_temp_git_repo


def test_bug_and_task_workspaces_are_separate(tmp_path: Path) -> None:
    repo = tmp_path / "mock"
    _init_temp_git_repo(repo)
    root = tmp_path / "ws"
    app = create_app(AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "db"), log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(root),
        ),
        notifications=NotificationsConfig(enabled=False),
        engines={k: StageEngineConfig(engine="mock") for k in ("clarify", "analyze")},
        repo_pool=[RepoPoolEntry(name="mock", project="trade_cloud", path=str(repo))],
    ))
    client = TestClient(app)
    ctx = app.state.ctx
    for kind in ("bug", "task"):
        resp = client.post("/api/tasks", json={
            "zentao_ref": f"{kind}-20394", "project": "trade_cloud",
            "skip_zentao_fetch": True, "manual_title": "同号测试", "auto_start": True,
        })
        tid = resp.json()["task"]["id"]
        ctx.runner.wait_for_idle(tid, timeout=10)
        task = ctx.db.get_task(tid)
        assert task["status"] == "WAIT_PLAN_APPROVAL"
        path = root / f"{kind}s" / "20394-同号测试"
        assert Path(task["workspace_dir"]) == path
        assert (path / "docs" / "plan.md").is_file()

    find = ctx.master_release._find_local_task_and_workspace
    for kind in ("task", "bug"):
        task, path = find("20394", kind)
        assert task["item_type"] == kind
        assert path == root / f"{kind}s" / "20394-同号测试"

    # 未接单时上传附件会提前建目录，按类型复用本单已有目录。
    resp = client.post("/api/tasks", json={
        "zentao_ref": "bug-20395", "project": "trade_cloud", "auto_start": False,
    })
    tid = resp.json()["task"]["id"]
    upload = client.post(f"/api/tasks/{tid}/attachments", json={"data_url": "aGVsbG8="})
    assert upload.status_code == 200
    directory = Path(ctx.db.get_task(tid)["workspace_dir"])
    assert directory.parent == root / "bugs"
    assert client.get(upload.json()["url"]).content == b"hello"
    assert find("20395")[1] == directory
    assert TaskWorkspace.ensure(
        root, item_type="bug", zentao_id="20395", title="更新标题", project="trade_cloud",
    ).dir == directory

    # 未录入本地数据库的外部单号也只能在对应类型目录查上线资料。
    external = root / "bugs" / "20396-外部"
    external.mkdir()
    assert find("20396", "bug") == (None, external)
    assert find("20396", "task") == (None, None)


def test_legacy_bug_keeps_bound_directory(tmp_path: Path) -> None:
    old = tmp_path / "tasks" / "20394-旧目录"
    (old / "docs").mkdir(parents=True)
    (old / "docs" / "plan.md").write_text("旧方案", encoding="utf-8")
    ws = TaskWorkspace.ensure(
        tmp_path, item_type="bug", zentao_id="20394", title="旧Bug",
        project="trade_cloud", existing_dir=str(old),
    )
    assert ws.read_text(ws.plan_path) == "旧方案"
    assert not (tmp_path / "bugs").exists()
