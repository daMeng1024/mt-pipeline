"""公共测试环境验收只用模拟引擎和浏览器，禁止访问真实站点。"""

import json
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from mt_pipeline import acceptance
from mt_pipeline.app import create_app
from mt_pipeline.config import AppConfig, StageEngineConfig
from mt_pipeline.engines import EngineResult, build_engine_command
from mt_pipeline.workspace import TaskWorkspace


@pytest.fixture
def setup(tmp_path):
    cfg = AppConfig(
        paths={"db_path": str(tmp_path / "db"), "log_dir": str(tmp_path / "logs"),
               "agent_workspace_root": str(tmp_path)},
        notifications={"enabled": False}, mr_watch={"enabled": False}, product_qa={"enabled": False},
        engines={"selftest": StageEngineConfig(engine="mock")},
    )
    app = create_app(cfg)
    ctx = app.state.ctx
    ws = TaskWorkspace(tmp_path, tmp_path / "task")
    ws.write_text(ws.selftest_report_path, "原本地报告")
    task = ctx.db.create_task(zentao_id="19053", item_type="task", zentao_url="", title="配货包装", project="trade")
    tid = task["id"]
    ctx.db.update_task(tid, status="DELIVERED", current_stage="deliver", workspace_dir=str(ws.dir))
    return TestClient(app), ctx, ws, tid, f"/api/tasks/{tid}/acceptance"


def test_acceptance_gate_and_mock(setup, monkeypatch):
    client, ctx, ws, tid, url = setup
    monkeypatch.setattr(acceptance, "open_browser", lambda *_: pytest.fail("mock 禁止打开浏览器"))
    assert client.get("/api/health").json()["features"]["acceptance_preview"] is True
    assert client.post(url, json={}).status_code == 422
    assert client.post(url, json={"deployed": "yes"}).status_code == 422
    assert client.post(url, json={"deployed": False}).status_code == 400
    ctx.db.update_task(tid, status="WAIT_MR_APPROVAL")
    assert client.post(url, json={"deployed": True}).status_code == 409
    assert not ctx.db.list_step_runs(tid)
    ctx.db.update_task(tid, status="DELIVERED")
    assert client.post(url, json={"deployed": True}).status_code == 202
    ctx.runner.wait_for_idle(tid, 5)
    detail = client.get(f"/api/tasks/{tid}").json()
    assert detail["task"]["status"] == "DELIVERED"
    assert detail["task"]["current_stage"] == "deliver"
    assert "mock" in detail["artifacts"]["acceptance_md"]
    assert "原本地报告" in detail["artifacts"]["selftest_report_md"]
    assert "acceptance" not in detail["task"]["session_map"]
    assert detail["step_runs"][0]["status"] == "FAILED"
    assert client.get(f"/api/tasks/{tid}/docs/acceptance?raw=true").status_code == 200


def test_embedded_browser_without_display(monkeypatch, tmp_path):
    calls = []
    def fake(cmd, **kw):
        calls.append(cmd)
        assert kw["env"]["MT_ACCEPT_PREVIEW"] == str(tmp_path / "frame.jpg")
        config = json.loads(Path(cmd[-1].split("=", 1)[1]).read_text())
        assert config["browser"]["launchOptions"]["headless"]
        assert config["browser"]["initPage"][-1].endswith("acceptance_preview.cjs")
        return SimpleNamespace(returncode=0, stdout="Page URL: https://test.epean.cn/lms/index.html")
    monkeypatch.delenv("DISPLAY", raising=False)
    monkeypatch.setattr(acceptance, "CLI", Path(__file__))
    monkeypatch.setattr(acceptance.subprocess, "run", fake)
    acceptance.open_browser("test", False, tmp_path / "frame.jpg")
    assert calls[0][1:4] == ["-s=test", "open", "https://test.epean.cn/lms/index.html"]
    assert "--headed" not in calls[0]


def test_acceptance_browser_run_and_retry(setup, monkeypatch):
    client, ctx, ws, tid, url = setup
    ctx.config.engines["selftest"] = StageEngineConfig(engine="claude")
    calls = []
    def browser(session, *args, allow_scan=False, preview=None):
        if args[0] == "open":
            assert allow_scan and preview.name == "frame.jpg"
        calls.append((session, args[0]))
        if args[0] == "screenshot":
            Path(args[1].split("=", 1)[1]).write_bytes(b"test")
        return "Page URL: https://test.epean.cn/lms/index.html#/warehouse"
    monkeypatch.setattr(acceptance, "browser", browser)
    def engine(cfg, **kw):
        assert kw["cwd"] == ws.dir and kw["stage"] == "acceptance"
        assert "允许用清单" in kw["prompt"] and "发货计划" in kw["prompt"]
        kw["on_session"]("acceptance-session")
        return EngineResult(0, "验收结论：通过\n发货计划切换筛选后，仅展示 0 库存。", "fake", "", tool_calls=2)
    monkeypatch.setattr("mt_pipeline.runner.run_engine", engine)
    assert client.post(url, json={"deployed": True, "allow_scan": True, "note": "核对发货计划"}).status_code == 202
    ctx.runner.wait_for_idle(tid, 5)
    run = ctx.db.list_step_runs(tid)[0]
    assert run["status"] == "SUCCESS" and run["stage"] == "acceptance"
    assert len({s for s, _ in calls}) == 1
    assert [a for _, a in calls] == ["open", "eval", "screenshot", "close"]
    assert (ws.evidence_dir / f"acceptance-{run['id']}.png").exists()
    previous = ws.read_text(ws.acceptance_path)
    assert "验收结论：通过" in previous
    def failed(*args):
        raise RuntimeError("无法连接测试环境")
    monkeypatch.setattr(acceptance, "open_browser", failed)
    client.post(url, json={"deployed": True})
    ctx.runner.wait_for_idle(tid, 5)
    latest = ctx.db.list_step_runs(tid)[0]
    assert latest["status"] == "FAILED" and "无法连接测试环境" in latest["summary"]
    assert ctx.db.get_task(tid)["status"] == "DELIVERED"
    assert ws.read_text(ws.acceptance_path) == previous


def test_acceptance_prevents_duplicate_and_honors_stop(setup, monkeypatch):
    client, ctx, ws, tid, url = setup
    ctx.config.engines["selftest"] = StageEngineConfig(engine="claude")
    ready, release = threading.Event(), threading.Event()
    def opening(session, allow_scan, preview):
        assert not allow_scan
        ready.set()
        release.wait(5)
    monkeypatch.setattr(acceptance, "open_browser", opening)
    closed = []
    monkeypatch.setattr(acceptance, "browser", lambda session, action: closed.append(action))
    monkeypatch.setattr(ctx.runner, "_execute_ai_step", lambda **kw: pytest.fail("中止后不能调用 AI"))
    assert client.post(url, json={"deployed": True}).status_code == 202
    try:
        assert ready.wait(3)
        run_id = ctx.db.list_step_runs(tid)[0]["id"]
        preview_url = f"{url}/{run_id}/preview"
        assert client.get(preview_url).status_code == 204
        frame = ctx.runner.acceptance_previews[(tid, run_id)]
        frame.write_bytes(b"frame1")
        response = client.get(preview_url)
        assert response.content == b"frame1" and response.headers["content-type"] == "image/jpeg"
        assert "no-store" in response.headers["cache-control"]
        frame.write_bytes(b"frame2")
        assert client.get(preview_url).content == b"frame2"
        assert client.get(f"/api/tasks/{tid+1}/acceptance/{run_id}/preview").status_code == 404
        assert client.get(f"{url}/{run_id+1}/preview").status_code == 404
        assert client.post(url, json={"deployed": True}).status_code == 409
        assert ctx.runner.stop_task(tid)
    finally:
        release.set()
    ctx.runner.wait_for_idle(tid, 5)
    assert "中止" in ctx.db.list_step_runs(tid)[0]["summary"]
    assert ctx.db.get_task(tid)["status"] == "DELIVERED"

    assert closed == ["close"]
    assert client.get(preview_url).status_code == 404
    assert not frame.parent.exists()


def test_permission_denied_keeps_evidence_but_blocks_pass(setup, monkeypatch):
    client, ctx, ws, tid, url = setup
    ctx.config.engines["selftest"] = StageEngineConfig(engine="claude")

    def browser(session, action, *args, **kwargs):
        if action == "screenshot":
            Path(args[0].split("=", 1)[1]).write_bytes(b"final")
        return "Page URL: https://test.epean.cn/lms/index.html#/warehouse"

    monkeypatch.setattr(acceptance, "browser", browser)
    monkeypatch.setattr("mt_pipeline.runner.run_engine", lambda cfg, **kw: EngineResult(
        0, "验收结论：通过\n已核对列表。", "fake", "", tool_calls=2, permission_denials=["Bash"]))
    assert client.post(url, json={"deployed": True}).status_code == 202
    ctx.runner.wait_for_idle(tid, 5)
    detail = client.get(f"/api/tasks/{tid}").json()
    run = detail["step_runs"][0]
    assert run["status"] == "FAILED" and "1 次工具调用被拒" in run["summary"]
    report = detail["artifacts"]["acceptance_md"]
    assert "验收结论：阻塞" in report and "已核对列表" in report and "验收结论：通过" not in report
    assert f"acceptance-{run['id']}.png" in detail["artifacts"]["evidence_files"]
    assert detail["task"]["status"] == "DELIVERED"
    assert not ctx.runner.acceptance_previews


@pytest.mark.parametrize("selftest,expected", [
    ({"engine": "codex", "model": "gpt-6.3-astra", "effort": "high"}, ("claude", "", "")),
    ({"engine": "agy", "model": "gemini-helium-high"}, ("claude", "", "")),
    ({"engine": "claude", "model": "sonnet", "effort": "low"}, ("claude", "sonnet", "low")),
])
def test_acceptance_keeps_claude_whitelist_when_selftest_engine_changes(setup, monkeypatch, selftest, expected):
    client, ctx, ws, tid, url = setup
    ctx.config.engines["selftest"] = StageEngineConfig(**selftest, max_budget_usd=5, max_tool_calls=180)

    def browser(session, action, *args, **kwargs):
        if action == "screenshot":
            Path(args[0].split("=", 1)[1]).write_bytes(b"final")
        return "Page URL: https://test.epean.cn/lms/index.html#/warehouse"

    used = []
    def engine(cfg, **kw):
        used.append(cfg)
        return EngineResult(0, "验收结论：通过\n已核对列表。", "fake", "", tool_calls=1)

    monkeypatch.setattr(acceptance, "browser", browser)
    monkeypatch.setattr("mt_pipeline.runner.run_engine", engine)
    assert client.post(url, json={"deployed": True}).status_code == 202
    ctx.runner.wait_for_idle(tid, 5)
    run = ctx.db.list_step_runs(tid)[0]
    assert run["status"] == "SUCCESS" and run["engine"] == "claude"
    cfg = used[0]
    assert (cfg.engine, cfg.model, cfg.effort) == expected
    assert (cfg.max_budget_usd, cfg.max_tool_calls) == (5, 180)
    cmd = build_engine_command(cfg, prompt="p", cwd=ws.dir).cmd
    allowed = cmd[cmd.index("--allowedTools") + 1]
    assert allowed.startswith(f"Read,Glob,Grep,Bash({acceptance.CLI} -s=mt-accept-{tid}-")
