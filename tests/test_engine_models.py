"""引擎模型目录、思考强度透传、每轮提示词落盘查看。"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    NotificationsConfig,
    PathsConfig,
    ProductQAConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.engine_models import (
    EngineModelCatalog,
    parse_agy_models,
    parse_codex_models,
)
from mt_pipeline.engines import build_engine_command
from mt_pipeline.trace import prompt_file_path

AGY_OUT = (
    "Fetching available models...\n"
    "gemini-4-neon-high\tGemini 4 Neon (High)\n"
    "claude-opus-5-5-low\tClaude Opus 5.5 (Low)\n"
)
CODEX_OUT = json.dumps(
    {
        "models": [
            {
                "slug": "gpt-5.6-sol",
                "display_name": "gpt-5.6-sol",
                "default_reasoning_level": "high",
                "supported_reasoning_levels": [{"effort": "low"}, {"effort": "high"}],
            },
            {
                "slug": "deepseek-v4-pro",
                "supported_reasoning_levels": [{"effort": "none"}, {"effort": "high"}],
            },
        ]
    }
)


def test_parse_agy_and_codex_models():
    agy = parse_agy_models(AGY_OUT)
    assert [m["id"] for m in agy] == ["gemini-4-neon-high", "claude-opus-5-5-low"]
    assert agy[0]["name"] == "Gemini 4 Neon (High)"
    cx = parse_codex_models(CODEX_OUT)
    assert [m["id"] for m in cx["models"]] == ["gpt-5.6-sol", "deepseek-v4-pro"]
    assert cx["models"][0]["default_effort"] == "high"
    assert cx["efforts"] == ["low", "high", "none"]


def test_catalog_cache_refresh_and_error_fallback():
    calls = []
    now = [1000.0]

    def runner(cmd, timeout):
        calls.append(cmd[0])
        if cmd[0] == "codex":
            raise RuntimeError("boom")
        return AGY_OUT

    cat = EngineModelCatalog(ttl_sec=600, runner=runner, clock=lambda: now[0])
    d = cat.get()
    assert len(d["agy"]["models"]) == 2 and d["agy"]["error"] == ""
    assert d["codex"]["models"] == [] and "boom" in d["codex"]["error"]
    assert d["codex"]["efforts"]  # 拉取失败仍给默认强度
    assert [m["id"] for m in d["claude"]["models"]][:2] == ["opus", "sonnet"]
    assert len(calls) == 2

    cat.get()
    assert len(calls) == 2  # 命中缓存
    now[0] += 601
    cat.get()
    assert len(calls) == 4  # 过期重拉
    cat.get(refresh=True)
    assert len(calls) == 6


def test_effort_passed_to_each_engine(tmp_path):
    c = build_engine_command(
        StageEngineConfig(engine="claude", model="opus", effort="high"), prompt="p", cwd=tmp_path
    ).cmd
    assert c[c.index("--effort") + 1] == "high"

    a = build_engine_command(
        StageEngineConfig(engine="agy", effort="xhigh", readonly=False), prompt="p", cwd=tmp_path
    ).cmd
    assert a[a.index("--effort") + 1] == "xhigh"

    x = build_engine_command(
        StageEngineConfig(engine="codex", effort="max"), prompt="p", cwd=tmp_path
    ).cmd
    assert x[x.index("-c") + 1] == "model_reasoning_effort=max"
    xr = build_engine_command(
        StageEngineConfig(engine="codex", effort="low"), prompt="p", cwd=tmp_path,
        resume_session_id="sid",
    ).cmd
    assert "model_reasoning_effort=low" in xr

    # 空值不传；非法值丢弃防注入
    for eff in ("", "high; rm -rf /"):
        for eng in ("claude", "agy", "codex"):
            cmd = build_engine_command(
                StageEngineConfig(engine=eng, effort=eff), prompt="p", cwd=tmp_path
            ).cmd
            assert "--effort" not in cmd
            assert not any("model_reasoning_effort" in s for s in cmd)


def test_prompt_file_path():
    assert prompt_file_path("/x/logs/task-1-implement-9.log") == Path(
        "/x/logs/task-1-implement-9.prompt.md"
    )


def _make_client(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init", "-b", "master"], check=True, capture_output=True)
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "pipeline.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            templates_dir=str(tmp_path / "no-templates"),
        ),
        notifications=NotificationsConfig(enabled=False),
        product_qa=ProductQAConfig(enabled=False),
        engines={
            k: StageEngineConfig(engine="mock", readonly=(k != "implement"))
            for k in ("clarify", "analyze", "implement", "selftest", "review", "draft_mr")
        },
        repo_pool=[RepoPoolEntry(name="repo_mock", project="trade_cloud", path=str(repo))],
    )
    app = create_app(cfg)
    client = TestClient(app)
    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-90001",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "引擎强度测试",
            "manual_desc": "x",
            "auto_start": False,
        },
    )
    assert resp.status_code == 200
    return app, client, resp.json()["task"]["id"]


def test_budget_api_saves_effort_and_rejects_invalid(tmp_path):
    app, client, tid = _make_client(tmp_path)
    r = client.post(
        f"/api/tasks/{tid}/budget",
        json={"stage_engines": {"implement": {"engine": "codex", "model": "gpt-5.6-sol", "effort": "High"}}},
    )
    assert r.status_code == 200, r.text
    sb = client.get(f"/api/tasks/{tid}").json()["budget"]["stage_budgets"]["implement"]
    assert sb["engine"] == "codex" and sb["model"] == "gpt-5.6-sol" and sb["effort"] == "high"
    assert sb["overridden"] is True
    eff = app.state.ctx.runner.resolve_stage_engine(app.state.ctx.db.get_task(tid), "implement")
    assert eff.effort == "high"

    bad = client.post(
        f"/api/tasks/{tid}/budget",
        json={"stage_engines": {"implement": {"engine": "codex", "effort": "high --x"}}},
    )
    assert bad.status_code == 400


def test_run_prompt_endpoint(tmp_path):
    app, client, tid = _make_client(tmp_path)
    db = app.state.ctx.db
    run_id = db.create_step_run(task_id=tid, stage="implement", engine="agy", model="")
    log = tmp_path / "logs" / f"task-{tid}-implement-{run_id}.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text("log", encoding="utf-8")
    db.update_step_run(run_id, log_path=str(log))

    r = client.get(f"/api/tasks/{tid}/runs/{run_id}/prompt")
    assert r.status_code == 200 and "未保存提示词" in r.text

    prompt_file_path(log).write_text("## 补充说明\n用户附加要求", encoding="utf-8")
    r = client.get(f"/api/tasks/{tid}/runs/{run_id}/prompt")
    assert "用户附加要求" in r.text
    assert client.get(f"/api/tasks/{tid}/runs/999999/prompt").status_code == 404


def test_execute_ai_step_persists_prompt(tmp_path):
    app, client, tid = _make_client(tmp_path)
    runner = app.state.ctx.runner
    task = app.state.ctx.db.get_task(tid)
    ws = runner._load_workspace(task)
    run_id, _ = runner._execute_ai_step(
        task_id=tid,
        stage="analyze",
        eng_cfg=StageEngineConfig(engine="mock", readonly=True),
        prompt="完整提示词-ABC",
        repo_path=tmp_path / "repo",
        task=task,
        workspace=ws,
    )
    r = client.get(f"/api/tasks/{tid}/runs/{run_id}/prompt")
    assert r.text == "完整提示词-ABC"
