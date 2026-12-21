"""自测打包/本地服务日志尾部只读接口 tests。"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    DingTalkControlConfig,
    MrWatchConfig,
    NotificationsConfig,
    PathsConfig,
    ProductQAConfig,
    RepoPoolEntry,
    StageEngineConfig,
)


def _make_client(tmp_path: Path, log_root: Path):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init", "-b", "master"], check=True, capture_output=True)
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "mt.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            service_log_root=str(log_root),
            templates_dir=str(tmp_path / "no-tpl"),
        ),
        notifications=NotificationsConfig(enabled=False),
        product_qa=ProductQAConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        dingtalk_control=DingTalkControlConfig(enabled=False),
        engines={
            k: StageEngineConfig(engine="mock", readonly=(k != "implement"))
            for k in ("clarify", "analyze", "implement", "selftest", "review", "draft_mr")
        },
        repo_pool=[RepoPoolEntry(name="slot1", project="trade_cloud", path=str(repo))],
    )
    app = create_app(cfg)
    client = TestClient(app)
    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-19036",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "日志查看测试",
            "manual_desc": "x",
            "auto_start": False,
        },
    )
    assert resp.status_code == 200
    return client, resp.json()["task"]["id"]


def test_service_logs_empty_listing_tail_and_traversal_guard(tmp_path: Path) -> None:
    log_root = tmp_path / "svc-logs"
    client, tid = _make_client(tmp_path, log_root)

    # 目录不存在时平稳返回空
    r0 = client.get(f"/api/tasks/{tid}/service-logs")
    assert r0.status_code == 200
    assert r0.json()["exists"] is False and r0.json()["files"] == []

    # 写入两个日志文件（固定 mtime，最新优先）+ 非 .log 忽略
    tdir = log_root / "task-19036"
    tdir.mkdir(parents=True)
    gw = tdir / "gateway-1.log"
    lms = tdir / "lms-2.log"
    env_f = tdir / "wsl-runtime-state.env"
    gw.write_text("gw-line-1\ngw-line-2\n", encoding="utf-8")
    env_f.write_text("PID=123\n", encoding="utf-8")
    # 构造 >64KB 日志验证按 EOF 截取且保留最新行
    big_lines = [f"L{i:04d} " + ("x" * 90) for i in range(900)]
    lms.write_text("\n".join(big_lines) + "\n", encoding="utf-8")
    os.utime(gw, (1000, 1000))
    os.utime(lms, (2000, 2000))

    r1 = client.get(f"/api/tasks/{tid}/service-logs?tail=30")
    assert r1.status_code == 200
    d1 = r1.json()
    assert [f["name"] for f in d1["files"]] == ["lms-2.log", "gateway-1.log"]
    assert d1["selected"] == "lms-2.log"
    out_lines = d1["content"].splitlines()
    assert len(out_lines) == 30
    assert out_lines[-1].startswith("L0899 ")
    assert "tail -f " in d1["tail_cmd"]

    # 指定旧文件切换查看
    r2 = client.get(f"/api/tasks/{tid}/service-logs?file=gateway-1.log&tail=20")
    assert r2.status_code == 200
    assert r2.json()["selected"] == "gateway-1.log"
    assert "gw-line-2" in r2.json()["content"]

    # 路径穿越与非法后缀一律 400 拦截
    assert client.get(f"/api/tasks/{tid}/service-logs?file=../secret.log").status_code == 400
    assert client.get(f"/api/tasks/{tid}/service-logs?file=wsl-runtime-state.env").status_code == 400
    assert client.get(f"/api/tasks/{tid}/service-logs?file=a/b.log").status_code == 400
