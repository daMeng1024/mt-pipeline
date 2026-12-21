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
    resolve_model_in_catalog,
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


def test_cross_engine_switch_clears_old_model_and_effort(tmp_path):
    app, client, tid = _make_client(tmp_path)
    runner = app.state.ctx.runner
    # 让 review 默认配置为 agy + 专属模型/思考强度
    runner.config.engines["review"] = StageEngineConfig(
        engine="agy",
        model="Gemini 4 Neon (High)",
        effort="high",
    )

    # 1. 仅传 engine="claude" 时，不应继承 agy 的 model / effort
    r = client.post(
        f"/api/tasks/{tid}/budget",
        json={"stage_engines": {"review": {"engine": "claude"}}},
    )
    assert r.status_code == 200, r.text
    sb = client.get(f"/api/tasks/{tid}").json()["budget"]["stage_budgets"]["review"]
    assert sb["engine"] == "claude"
    assert sb["model"] == ""
    assert sb["effort"] == ""

    # 2. 即使数据库里遗留了只含 {"engine": "claude"} 的覆盖，resolve_stage_engine 也不得继承 agy 模型
    eff = runner.resolve_stage_engine({"engine_overrides": {"review": {"engine": "claude"}}}, "review")
    assert eff.engine == "claude"
    assert eff.model == ""
    assert eff.effort == ""


def test_full_modal_save_prunes_unchanged_defaults_and_resets_overridden(tmp_path):
    app, client, tid = _make_client(tmp_path)
    runner = app.state.ctx.runner
    runner.config.engines["review"] = StageEngineConfig(
        engine="agy",
        model="Gemini 4 Neon (High)",
        max_budget_usd=1.0,
        max_tool_calls=50,
        readonly=True,
    )
    stages = ("clarify", "analyze", "implement", "selftest", "review", "draft_mr")

    # 模拟前端弹窗全量提交 6 个阶段，但仅修改 review 为 claude，其余全部保持各自默认值
    det0 = client.get(f"/api/tasks/{tid}").json()["budget"]
    payload = {
        "max_task_cost_usd": det0["default_limit_usd"],
        "stage_budgets": {st: det0["stage_budgets"][st]["default_usd"] for st in stages},
        "stage_tool_calls": {st: det0["stage_budgets"][st]["default_tool_calls"] for st in stages},
        "stage_engines": {
            st: {
                "engine": "claude" if st == "review" else det0["stage_budgets"][st]["default_engine"],
                "model": "" if st == "review" else det0["stage_budgets"][st]["default_model"],
                "effort": det0["stage_budgets"][st]["default_effort"],
            }
            for st in stages
        },
    }
    r1 = client.post(f"/api/tasks/{tid}/budget", json=payload)
    assert r1.status_code == 200, r1.text

    det1 = client.get(f"/api/tasks/{tid}").json()
    sbs1 = det1["budget"]["stage_budgets"]
    assert sbs1["review"]["overridden"] is True
    for st in stages:
        if st != "review":
            assert sbs1[st]["overridden"] is False, f"{st} 未改动却被标为已定制"
    task1 = app.state.ctx.db.get_task(tid)
    assert list(task1["engine_overrides"].keys()) == ["review"]
    assert "max_task_cost_usd_override" not in (task1.get("extra_context") or {})
    assert det1["events"][0]["event_type"] == "ENGINE_CHANGED"

    # 同引擎下主动清空默认非空模型（review 仍为 agy，但 model=""）应保留定制状态
    payload["stage_engines"]["review"] = {"engine": "agy", "model": "", "effort": ""}
    assert client.post(f"/api/tasks/{tid}/budget", json=payload).status_code == 200
    sbs_blank = client.get(f"/api/tasks/{tid}").json()["budget"]["stage_budgets"]
    assert sbs_blank["review"]["engine"] == "agy"
    assert sbs_blank["review"]["model"] == ""
    assert sbs_blank["review"]["overridden"] is True

    # 恢复默认引擎与默认模型后保存，所有阶段的 overridden 均应消除，engine_overrides 归空
    payload["stage_engines"]["review"] = {
        "engine": "agy",
        "model": "Gemini 4 Neon (High)",
        "effort": "",
    }
    assert client.post(f"/api/tasks/{tid}/budget", json=payload).status_code == 200
    sbs2 = client.get(f"/api/tasks/{tid}").json()["budget"]["stage_budgets"]
    assert all(sbs2[st]["overridden"] is False for st in stages)
    assert app.state.ctx.db.get_task(tid)["engine_overrides"] == {}


def test_resolve_model_normalizes_display_and_legacy_names_and_blocks_retired():
    agy_live = parse_agy_models(
        "gemini-4-neon-high\tGemini Neon (High)\n"
        "gemini-helium-high\tGemini Helium (High)\n"
        "claude-opus-5-5-high\tClaude Opus 5.5 (High)\n"
    )
    # 1. 稳定 ID 原样通过
    r_id = resolve_model_in_catalog("agy", "gemini-4-neon-high", agy_live)
    assert r_id["ok"] is True and r_id["resolved_model"] == "gemini-4-neon-high"
    assert r_id["matched_by"] == "id"

    # 2. 当前显示名（含忽略大小写）归一为稳定 ID
    r_name = resolve_model_in_catalog("agy", "Gemini Neon (High)", agy_live)
    assert r_name["ok"] is True and r_name["resolved_model"] == "gemini-4-neon-high"
    assert r_name["matched_by"] == "name"

    # 3. 历史带版本号显示名 "Gemini 4 Neon (High)" 对齐到底层稳定 ID "gemini-4-neon-high"
    r_legacy = resolve_model_in_catalog("agy", "Gemini 4 Neon (High)", agy_live)
    assert r_legacy["ok"] is True and r_legacy["resolved_model"] == "gemini-4-neon-high"
    assert r_legacy["matched_by"] == "legacy_slug"

    # 4. 底层无版本号的同系显示名 "Gemini 4 Helium (High)" -> "gemini-helium-high"
    r_helium = resolve_model_in_catalog("agy", "Gemini 4 Helium (High)", agy_live)
    assert r_helium["ok"] is True and r_helium["resolved_model"] == "gemini-helium-high"
    assert r_helium["matched_by"] == "legacy_alias"

    # 5. 跨代下线模型（如 4.5 vs 5.5、3 vs 4）严禁静默换代，必须快速失败阻断并列出可用模型
    r_old_opus = resolve_model_in_catalog("agy", "Claude Opus 4.5 (High)", agy_live)
    assert r_old_opus["ok"] is False
    assert "未自动切换模型" in r_old_opus["error"]
    assert "claude-opus-5-5-high" in r_old_opus["error"]

    r_old_gem = resolve_model_in_catalog("agy", "Gemini 3 Neon (High)", agy_live)
    assert r_old_gem["ok"] is False


def test_catalog_resolve_model_auto_refreshes_stale_cache_once():
    calls = [0]
    now = [1000.0]

    def runner(cmd, timeout):
        if cmd[0] == "codex":
            return CODEX_OUT
        calls[0] += 1
        if calls[0] == 1:
            return "gemini-4-neon-high\tGemini Neon (High)\n"
        return (
            "gemini-4-neon-high\tGemini Neon (High)\n"
            "gemini-5-nova-high\tGemini Nova (High)\n"
        )

    cat = EngineModelCatalog(ttl_sec=600, runner=runner, clock=lambda: now[0])
    # 先热缓存
    assert cat.resolve_model("agy", "gemini-4-neon-high")["ok"] is True
    assert calls[0] == 1
    # 缓存未过期时遇到新上线模型：自动强刷 1 次即可识别
    res_new = cat.resolve_model("agy", "gemini-5-nova-high")
    assert res_new["ok"] is True and res_new["resolved_model"] == "gemini-5-nova-high"
    assert calls[0] == 2


def test_execute_ai_step_preflight_blocks_unknown_model(tmp_path):
    import pytest

    app, client, tid = _make_client(tmp_path)
    runner = app.state.ctx.runner
    runner.model_catalog = EngineModelCatalog(
        ttl_sec=600,
        runner=lambda cmd, t: (
            "gemini-4-neon-high\tGemini Neon (High)\n"
            if cmd[0] != "codex"
            else CODEX_OUT
        ),
    )
    task = app.state.ctx.db.get_task(tid)
    ws = runner._load_workspace(task)

    run_id, res = runner._execute_ai_step(
        task_id=tid,
        stage="review",
        eng_cfg=StageEngineConfig(engine="agy", model="Retired Model 99", readonly=True),
        prompt="review it",
        repo_path=tmp_path / "repo",
        task=task,
        workspace=ws,
    )
    assert res.exit_code == 2
    assert "Retired Model 99" in res.error_summary
    assert "gemini-4-neon-high" in res.error_summary
    assert "gemini-4-neon-high" in Path(res.log_path).read_text(encoding="utf-8")

    with pytest.raises(RuntimeError, match="Retired Model 99"):
        runner._assert_ai_stage_ok(
            stage="review",
            run_id=run_id,
            result=res,
            report_text="",
        )
    runs = app.state.ctx.db.list_step_runs(tid)
    matched = [r for r in runs if r["id"] == run_id][0]
    assert matched["status"] == "FAILED"
    assert "Retired Model 99" in matched["summary"]
