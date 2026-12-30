"""OpenSpec 分析基线：参考仓更新和编码前核对。临时 Git 仓加本地远端，不访问网络。"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from mt_pipeline import code_baseline as cb
from mt_pipeline import openspec_flow as flow
from tests.test_openspec_flow import pipeline, simulated, start  # noqa: F401


def git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def upstream(tmp_path, request):
    """给流水线的仓库配上远端，返回“别人往主干提交”的方法。"""
    request.getfixturevalue("pipeline")
    repo, bare, other = tmp_path / "repo", tmp_path / "origin.git", tmp_path / "other"
    subprocess.run(["git", "clone", "-q", "--bare", str(repo), str(bare)], check=True)
    git(repo, "remote", "add", "origin", str(bare))
    subprocess.run(["git", "clone", "-q", str(bare), str(other)], check=True)
    git(other, "config", "user.email", "o@e.cn")
    git(other, "config", "user.name", "o")

    def push(name: str) -> str:
        path = other / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"{path.read_text() if path.exists() else ''}x\n")
        git(other, "add", name)
        git(other, "commit", "-qm", name)
        git(other, "push", "-q", "origin", "master")
        return git(other, "rev-parse", "HEAD")

    return repo, push


def events(ctx, tid) -> dict:
    return {e["event_type"]: e["message"] for e in ctx.db.list_events(tid)}


def approve(client, ctx, tid, task):
    response = client.post(f"/api/tasks/{tid}/approve-plan", json={"spec_version": flow.current(task)["version"]})
    ctx.runner.wait_for_idle(tid)
    return response, ctx.db.get_task(tid)


def test_analysis_starts_from_latest_master(simulated, upstream):
    client, ctx, *_ = simulated
    repo, push = upstream
    latest = push("Other.java")
    tid, task, _ = start(client, ctx)
    assert git(repo, "rev-parse", "HEAD") == latest == flow.current(task)["baseline"]
    assert "补齐 1 个提交" in events(ctx, tid)["REFERENCE_REPO_SYNC"]


def test_unrelated_commits_after_analysis_do_not_block_coding(simulated, upstream):
    client, ctx, tid, task, _ = simulated
    repo, push = upstream
    latest = push("Other.java")
    response, task = approve(client, ctx, tid, task)
    assert response.status_code == 200, response.text
    assert task["status"] != "FAILED", task["error_message"]
    assert "SPEC_BASELINE_OK" in events(ctx, tid)
    assert git(repo, "rev-parse", "HEAD") == latest  # 编码分支用的是最新主干


def test_changed_plan_file_blocks_approval_then_revision_passes(simulated, upstream, monkeypatch):
    client, ctx, tid, task, _ = simulated
    _, push = upstream
    latest = push("module/src/Foo.java")
    response, task = approve(client, ctx, tid, task)
    assert response.status_code == 409 and "module/src/Foo.java" in response.json()["detail"]
    assert task["status"] == "WAIT_PLAN_APPROVAL" and not ctx.db.list_task_locked_slots(tid)

    prompts, execute = [], ctx.runner._execute_ai_step
    monkeypatch.setattr(ctx.runner, "_execute_ai_step", lambda **kw: prompts.append(kw["prompt"]) or execute(**kw))
    client.post(f"/api/tasks/{tid}/chat-plan", json=dict(
        spec_version=flow.current(task)["version"], message="按最新代码更新", action="revise"))
    ctx.runner.wait_for_idle(tid)
    task = ctx.db.get_task(tid)
    assert flow.current(task)["baseline"] == latest and "module/src/Foo.java" in prompts[0]
    response, task = approve(client, ctx, tid, task)
    assert response.status_code == 200 and task["status"] != "FAILED", task["error_message"]


def test_plan_file_changed_right_after_approval_is_still_caught(simulated, upstream, monkeypatch):
    client, ctx, tid, task, _ = simulated
    _, push = upstream
    push("Foo.java")
    monkeypatch.setattr(cb, "fetch_base", lambda *_: False)  # 批准时没拉到，编码前切分支才拿到
    response, task = approve(client, ctx, tid, task)
    assert response.status_code == 200 and task["status"] == "FAILED"
    assert "Foo.java" in task["error_message"]
    assert "implement" not in [r["stage"] for r in ctx.db.list_step_runs(tid)]


def test_reference_repo_is_left_alone_when_unsafe(upstream):
    repo, push = upstream
    before, refs = git(repo, "rev-parse", "HEAD"), cb.ReferenceRepos()
    push("Other.java")

    def read(**kw):
        return refs.reading(repo, {"base_branch": "master"}, ignored=[], **{"update": True, **kw})

    with read(update=False) as note:
        assert note == ""
        with read() as nested:  # 别的任务正在读
            assert "其他任务正在读取" in nested
    (repo / "README.md").write_text("本地改动")
    with read() as note:
        assert note == ""
    git(repo, "checkout", "-q", "README.md")
    git(repo, "checkout", "-qb", "feature/x")
    with read() as note:
        assert note == ""
    git(repo, "checkout", "-q", "master")
    assert git(repo, "rev-parse", "HEAD") == before
    git(repo, "commit", "-q", "--allow-empty", "-m", "本地提交")
    local = git(repo, "rev-parse", "HEAD")
    with read() as note:
        assert "无法快进" in note
    assert git(repo, "rev-parse", "HEAD") == local


def test_drift_refuses_to_guess(upstream):
    repo, _ = upstream
    base = git(repo, "rev-parse", "HEAD")
    assert cb.plan_drift(repo, base, "HEAD", "没有写文件") == []  # 提交一致不需要判断
    git(repo, "commit", "-q", "--allow-empty", "-m", "x")
    with pytest.raises(ValueError, match="没有写明"):
        cb.plan_drift(repo, base, "HEAD", "没有写文件")
    with pytest.raises(ValueError, match="无法核对"):
        cb.plan_drift(repo, "0" * 40, "HEAD", "改 `Foo.java`")
