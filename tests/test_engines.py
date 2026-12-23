"""多引擎命令拼装与禅道链接解析测试。"""

from __future__ import annotations

from pathlib import Path

from mt_pipeline.config import StageEngineConfig
from mt_pipeline.engines import (
    _clean_engine_env,
    _extract_engine_text,
    build_engine_command,
    format_takeover_command,
    parse_stream_line,
)
from mt_pipeline.zentao import parse_zentao_ref, render_zentao_markdown


def test_parse_zentao_refs() -> None:
    assert parse_zentao_ref("https://zentao.example.com/zentao/bug-view-20096.html")[:2] == (
        "bug",
        "20096",
    )
    assert parse_zentao_ref("https://zentao.example.com/zentao/task-view-18760.html")[:2] == (
        "task",
        "18760",
    )
    assert parse_zentao_ref("bug-20143")[:2] == ("bug", "20143")
    assert parse_zentao_ref("18760")[:2] == ("task", "18760")
    assert parse_zentao_ref("18760", explicit_type="bug")[:2] == ("bug", "18760")


def test_render_zentao_nested_wrapper() -> None:
    payload = {
        "status": "success",
        "task": {
            "id": 16320,
            "name": "优化海外仓入库单查询",
            "status": "doing",
            "pri": 2,
            "desc": "<p>支持按仓库筛选</p>",
            "assignedTo": {"account": "devuser", "realname": "开发甲"},
        },
        "actions": [
            {"actor": "pm", "date": "2026-12-01", "comment": "<p>补充导出字段</p>"}
        ],
    }
    title, md = render_zentao_markdown(
        item_type="task",
        zentao_id="16320",
        zentao_url="https://zentao.example.com/zentao/task-view-16320.html",
        data=payload,
    )
    assert title == "优化海外仓入库单查询"
    assert "支持按仓库筛选" in md
    assert "补充导出字段" in md
    assert "状态：doing" in md


def test_build_engine_commands(tmp_path: Path) -> None:
    ws_dir = tmp_path / "ws"
    # claude 只读 -> plan 模式 + stream-json + verbose + allowedTools + add-dir
    c1 = build_engine_command(
        StageEngineConfig(engine="claude", model="opus", readonly=True),
        prompt="hello",
        cwd=tmp_path,
        add_dirs=[ws_dir],
    )
    assert c1.cmd[:5] == ["claude", "-p", "hello", "--output-format", "stream-json"]
    assert "--verbose" in c1.cmd
    assert "--permission-mode" in c1.cmd and "plan" in c1.cmd
    read_tools = c1.cmd[c1.cmd.index("--allowedTools") + 1].split(",")
    assert "Bash(codegraph *)" in read_tools
    assert [tool for tool in read_tools if tool.startswith("mcp__")] == ["mcp__codegraph__*"]
    assert "--add-dir" in c1.cmd and str(ws_dir) in c1.cmd

    # claude 写阶段 -> acceptEdits + 完整 Bash/Edit/Write 放行
    c1w = build_engine_command(
        StageEngineConfig(engine="claude", readonly=False),
        prompt="code it",
        cwd=tmp_path,
        add_dirs=[ws_dir],
    )
    assert "acceptEdits" in c1w.cmd
    assert c1w.cmd[c1w.cmd.index("--allowedTools") + 1] == "Read,Edit,Write,Glob,Grep,Bash,mcp__codegraph__*"

    # agy 关键约束：带 --dangerously-skip-permissions、--output-format stream-json、--print 在最后
    c2 = build_engine_command(
        StageEngineConfig(engine="agy", model="gemini-4-neon-high", readonly=True),
        prompt="review diff",
        cwd=tmp_path,
    )
    assert "--dangerously-skip-permissions" in c2.cmd
    assert "--output-format" in c2.cmd and "stream-json" in c2.cmd
    assert c2.cmd[-2:] == ["--print", "review diff"]
    assert "--model" in c2.cmd and "gemini-4-neon-high" in c2.cmd

    # codex exec
    c3 = build_engine_command(
        StageEngineConfig(engine="codex", model="gpt-5", readonly=False),
        prompt="fix bug",
        cwd=tmp_path,
    )
    assert c3.cmd[:2] == ["codex", "exec"]
    assert "workspace-write" in c3.cmd
    assert c3.cmd[-1] == "-" and "fix bug" not in c3.cmd and "--json" in c3.cmd


def test_claude_custom_allowed_tools_stay_restricted(tmp_path: Path) -> None:
    for readonly in (True, False):
        command = build_engine_command(
            StageEngineConfig(engine="claude", readonly=readonly, allowed_tools="Read,Glob,Grep"),
            prompt="check",
            cwd=tmp_path,
        )
        assert command.cmd[command.cmd.index("--allowedTools") + 1] == "Read,Glob,Grep"


def test_parse_stream_line() -> None:
    tool_ev = '{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Read","input":{"file_path":"Foo.java"}}]}}'
    p1 = parse_stream_line("claude", tool_ev)
    assert "Read(file_path=Foo.java)" in p1["progress"]

    res_ev = '{"type":"result","result":"# 方案正文","permission_denials":[{"tool_name":"Bash","tool_input":{"command":"build-queue.sh status"}}]}'
    p2 = parse_stream_line("claude", res_ev)
    assert p2["final_text"] == "# 方案正文"
    assert len(p2["denials"]) == 1
    assert "build-queue.sh status" in p2["denials"][0]

    agy_denied = '{"status":"SUCCESS","response":"","denied_actions":[{"action":"command","display_name":"Bash"}]}'
    p3 = parse_stream_line("agy", agy_denied)
    assert p3["final_text"] == ""
    assert p3["denials"] == ["agy:Bash"]

    # agy stream-json: init + step_update(工具) + nested result
    agy_init = '{"event":"init","conversation_id":"conv-agy-1","init":{"permission_mode":"auto"}}'
    p4 = parse_stream_line("agy", agy_init)
    assert p4["session_id"] == "conv-agy-1" and p4["trace_kind"] == "system"

    agy_step = '{"event":"step_update","step_update":{"conversation_id":"conv-agy-1","step_index":3,"state":"ACTIVE","step_type":"tool","tool_name":"read_file","tool_info":{"name":"read_file","parameters":{"Path":"/repo/Foo.java","StartLine":1}}}}'
    p5 = parse_stream_line("agy", agy_step)
    assert p5["trace_kind"] == "tool_use"
    assert "read_file(Path=/repo/Foo.java)" in p5["log_line"]

    agy_step_done = '{"event":"step_update","step_update":{"conversation_id":"conv-agy-1","step_index":3,"state":"DONE","step_type":"tool","tool_name":"read_file","duration_seconds":0.4,"tool_info":{"name":"read_file","parameters":{"Path":"/repo/Foo.java"},"output":"66 lines, 5336 bytes"}}}'
    p5d = parse_stream_line("agy", agy_step_done)
    assert p5d["trace_kind"] == "tool_result"
    assert "read_file → 66 lines, 5336 bytes (0.4s)" in p5d["log_line"]

    agy_res = '{"event":"result","result":{"conversation_id":"conv-agy-1","status":"SUCCESS","response":"# 完整审查结论","duration_seconds":12.3}}'
    p6 = parse_stream_line("agy", agy_res)
    assert p6["session_id"] == "conv-agy-1"
    assert p6["final_text"] == "# 完整审查结论"
    assert p6["trace_kind"] == "result"

    # agy 人话轨迹：update_steps 提取 in_progress，run_command 优先 toolSummary + 场景标签
    agy_steps = (
        '{"event":"step_update","step_update":{"conversation_id":"conv-agy-1","state":"ACTIVE","step_type":"tool",'
        '"tool_name":"update_steps","tool_info":{"name":"update_steps","parameters":{"steps":['
        '{"status":"done","title":"检查环境"},{"status":"in_progress","title":"DT50真机验证英文页面"},{"status":"pending","title":"生成报告"}'
        ']}}}}'
    )
    p7 = parse_stream_line("agy", agy_steps)
    assert "进度 1/3" in p7["progress"] and "DT50真机验证英文页面" in p7["progress"]

    agy_pda_cmd = (
        '{"event":"step_update","step_update":{"conversation_id":"conv-agy-1","state":"ACTIVE","step_type":"tool",'
        '"tool_name":"run_command","tool_info":{"name":"run_command","parameters":{'
        '"CommandLine":"dt50-adb -s DEV123 exec-out screencap -p > a.png",'
        '"toolSummary":"截取 DT50 订单组包英文页面"}}}}'
    )
    p8 = parse_stream_line("agy", agy_pda_cmd)
    assert "[PDA真机 · DT50]" in p8["progress"] and "截取 DT50 订单组包英文页面" in p8["progress"]

    agy_pc_cmd = (
        '{"event":"step_update","step_update":{"conversation_id":"conv-agy-1","state":"ACTIVE","step_type":"tool",'
        '"tool_name":"run_command","tool_info":{"name":"run_command","parameters":{'
        '"CommandLine":"npx playwright test spec.ts",'
        '"toolSummary":"验证 PC 自拍图列表页面"}}}}'
    )
    p9 = parse_stream_line("agy", agy_pc_cmd)
    assert "[PC浏览器]" in p9["progress"] and "验证 PC 自拍图列表页面" in p9["progress"]


def test_detect_quota_error_and_plan_protection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from mt_pipeline.engines import EngineResult, detect_quota_or_rate_limit_error

    assert detect_quota_or_rate_limit_error("You've hit your 5-hour limit · resets 4pm (Asia/Shanghai)")
    assert detect_quota_or_rate_limit_error("rate_limit_error: Too many requests")
    assert not detect_quota_or_rate_limit_error("# 实施方案\n\n## 1. 限流策略\nYou've hit your 5-hour limit 示例文案")

    # 验证即使 AI 进程 exit_code=0 返回限额报错，也绝不会覆盖已有 docs/plan.md
    from mt_pipeline.app import create_app
    from mt_pipeline.config import AppConfig, DingTalkControlConfig, MrWatchConfig, NotificationsConfig, PathsConfig, ProductQAConfig, QuotaConfig, RepoPoolEntry, StageEngineConfig

    repo = tmp_path / "repo_q"
    repo.mkdir()
    import subprocess
    subprocess.run(["git", "-C", str(repo), "init", "-b", "master"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "dev"], check=True)
    (repo / "a.txt").write_text("x\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "a.txt"], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "init"], check=True, capture_output=True)

    cfg = AppConfig(
        paths=PathsConfig(agent_workspace_root=str(tmp_path / "ws"), db_path=str(tmp_path / "d.db"), log_dir=str(tmp_path / "logs")),
        notifications=NotificationsConfig(enabled=False),
        dingtalk_control=DingTalkControlConfig(enabled=False),
        product_qa=ProductQAConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        quotas=QuotaConfig(enabled=False),
        repo_pool=[RepoPoolEntry(name="s1", project="p1", path=str(repo))],
        engines={st: StageEngineConfig(engine="mock", readonly=(st in ("analyze", "review", "draft_mr"))) for st in ("analyze", "implement", "selftest", "review", "draft_mr")},
    )
    app = create_app(cfg)
    ctx = app.state.ctx
    t = ctx.db.create_task(
        zentao_id="9901", item_type="task", zentao_url="https://z/1", title="防覆盖测试", project="p1",
        extra_context={"skip_zentao_fetch": True, "manual_title": "防覆盖测试", "manual_desc": "desc"},
    )
    tid = t["id"]
    ctx.runner.start_to_plan_gate(tid, sync=True)
    ws = ctx.runner._load_workspace(ctx.db.get_task(tid))
    orig_plan = ws.read_text(ws.plan_path)
    assert "实施方案" in orig_plan

    def fake_exec_quota(*args, **kwargs):
        rid = ctx.db.create_step_run(task_id=tid, stage="analyze", engine="claude", model="")
        return rid, EngineResult(
            exit_code=0,
            output_text="You've hit your 5-hour limit · resets 4pm (Asia/Shanghai)",
            command_display="claude",
            log_path="",
        )

    monkeypatch.setattr(ctx.runner, "_execute_ai_step", fake_exec_quota)
    ctx.runner.chat_plan(tid, message="继续补充", fresh_session=False, sync=True)
    assert ctx.db.get_task(tid)["status"] == "FAILED"
    assert "额度/限流" in ctx.db.get_task(tid)["error_message"]
    assert ws.read_text(ws.plan_path) == orig_plan  # 原方案丝毫未损！


def test_extract_engine_text() -> None:
    assert (
        _extract_engine_text("agy", '{"status":"SUCCESS","response":"审查通过"}')
        == "审查通过"
    )
    assert (
        _extract_engine_text("claude", '{"type":"result","result":"方案正文"}')
        == "方案正文"
    )


def test_resume_commands_and_takeover(tmp_path: Path) -> None:
    c_res = build_engine_command(
        StageEngineConfig(engine="claude", readonly=True),
        prompt="按确认项更新方案",
        cwd=tmp_path,
        resume_session_id="sid-123",
    )
    assert "--resume" in c_res.cmd and "sid-123" in c_res.cmd

    a_res = build_engine_command(
        StageEngineConfig(engine="agy", readonly=True),
        prompt="复查",
        cwd=tmp_path,
        resume_session_id="conv-456",
    )
    assert "--conversation" in a_res.cmd and "conv-456" in a_res.cmd

    x_res = build_engine_command(
        StageEngineConfig(engine="codex", readonly=False),
        prompt="继续修",
        cwd=tmp_path,
        resume_session_id="cx-789",
    )
    assert x_res.cmd[:2] == ["codex", "exec"] and "resume" in x_res.cmd
    assert "cx-789" in x_res.cmd

    tk = format_takeover_command("claude", tmp_path, "sid-123")
    assert "claude --resume sid-123" in tk


def test_infer_project_from_title() -> None:
    from mt_pipeline.zentao import infer_project_from_title

    assert infer_project_from_title("【PDA仓储管理】订单组包外语化") == "mobile-app"
    assert infer_project_from_title("海外仓配货包装录像优化") == "print-agent"
    assert infer_project_from_title("web 入库异常处理页") == "web-app"
    assert infer_project_from_title("【物流面单】把面单保存时长配置到枚举") == "backend-service"


def test_load_zentao_api_module_preserves_stdout_across_reloads(tmp_path: Path) -> None:
    """外部 zentao_api.py 顶层重包 sys.stdout 时，多次加载绝不能破坏或关闭进程真实 stdout。"""
    import io
    import sys
    from mt_pipeline.zentao import _ZENTAO_MOD_CACHE, _load_zentao_api_module

    fake_script = tmp_path / "fake_zentao_api.py"
    fake_script.write_text(
        "import io, os, sys\n"
        "sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')\n"
        "ZENTAO_URL = os.environ.get('ZENTAO_URL', '')\n"
        "LOADED_COUNT = 1\n",
        encoding="utf-8",
    )
    orig = sys.stdout
    probe_buf = io.BytesIO()
    probe_stdout = io.TextIOWrapper(probe_buf, encoding="utf-8")
    sys.stdout = probe_stdout
    try:
        m1 = _load_zentao_api_module(fake_script)
        assert sys.stdout is probe_stdout
        assert not probe_stdout.closed
        probe_stdout.write("ok1\n")
        probe_stdout.flush()

        # 再次调用命中缓存且仍不关闭 stdout
        m2 = _load_zentao_api_module(fake_script)
        assert m2 is m1
        assert sys.stdout is probe_stdout
        assert not probe_stdout.closed
        probe_stdout.write("ok2\n")
        probe_stdout.flush()
        assert probe_buf.getvalue().decode("utf-8") == "ok1\nok2\n"
    finally:
        sys.stdout = orig
        _ZENTAO_MOD_CACHE.pop(str(fake_script.resolve()), None)


def test_clean_engine_env_strips_outer_virtualenv() -> None:
    """AI 子进程环境应剥离外层 uv run 注入的 VIRTUAL_ENV 与 .venv/bin，保留宿主机 PATH。"""
    raw_env = {
        "VIRTUAL_ENV": "/home/epean/code/epean/mt/.venv/",
        "PATH": "/home/epean/code/epean/mt/.venv/bin:/home/epean/.local/bin:/usr/bin",
        "ZENTAO_URL": "https://zentao.example.com\r\n",
        "HOME": "/home/epean",
    }
    cleaned = _clean_engine_env(raw_env)
    assert "VIRTUAL_ENV" not in cleaned
    assert cleaned["PATH"] == "/home/epean/.local/bin:/usr/bin"
    assert cleaned["ZENTAO_URL"] == "https://zentao.example.com"
    assert cleaned["HOME"] == "/home/epean"

    c_ro = build_engine_command(
        StageEngineConfig(engine="claude", readonly=True),
        prompt="check db",
        cwd=Path("/tmp"),
    )
    allowed_idx = c_ro.cmd.index("--allowedTools") + 1
    assert "Bash(python3 *)" in c_ro.cmd[allowed_idx]
    assert "Bash(python *)" in c_ro.cmd[allowed_idx]


def test_summarize_stderr_error_preserves_root_cause_over_long_model_list() -> None:
    from mt_pipeline.engines import summarize_stderr_error

    stderr_lines = [
        'error: invalid model selection (--model "Gemini 4 Neon (High)" --effort ""): model Gemini 4 Neon (High) is not recognized as a known model or custom model in settings',
        "Available models:",
        "  Gemini Neon (High)",
        "  Gemini Neon (XHigh)",
        "  Gemini Neon (Medium)",
        "  Gemini Neon (Low)",
        "  Gemini Carbon (Medium)",
        "  Gemini Carbon (High)",
        "  Gemini Carbon (Low)",
        "  Gemini Helium (High)",
        "  Orchestrator (Neon)",
        "  Claude Opus 5.5 (Medium)",
        "  Claude Opus 5.5 (High)",
        "  Claude Sonnet 5.5 (Low)",
        "  Claude Sonnet 5.5 (Medium)",
        "  Claude Sonnet 5.5 (High)",
    ]
    summary = summarize_stderr_error(stderr_lines)
    assert summary.startswith('error: invalid model selection (--model "Gemini 4 Neon (High)"')
    assert "Available models:" in summary
    assert "Gemini Neon (High)" in summary
    assert "省略中间" in summary
    assert "Claude Sonnet 5.5 (High)" in summary

    tb_lines = [
        "Traceback (most recent call last):",
        '  File "a.py", line 1, in <module>',
        '  File "b.py", line 2, in f1',
        '  File "c.py", line 3, in f2',
        '  File "d.py", line 4, in f3',
        '  File "e.py", line 5, in f4',
        '  File "f.py", line 6, in f5',
        "ValueError: bad config value",
    ]
    tb_summary = summarize_stderr_error(tb_lines)
    assert "Traceback (most recent call last):" in tb_summary
    assert "ValueError: bad config value" in tb_summary
