"""多引擎命令拼装与禅道链接解析测试。"""

from __future__ import annotations

from pathlib import Path

from mt_pipeline.config import StageEngineConfig
from mt_pipeline.engines import (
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
    assert "--allowedTools" in c1.cmd
    assert "--add-dir" in c1.cmd and str(ws_dir) in c1.cmd

    # claude 写阶段 -> acceptEdits + 完整 Bash/Edit/Write 放行
    c1w = build_engine_command(
        StageEngineConfig(engine="claude", readonly=False),
        prompt="code it",
        cwd=tmp_path,
        add_dirs=[ws_dir],
    )
    assert "acceptEdits" in c1w.cmd
    assert "Read,Edit,Write,Glob,Grep,Bash,mcp__*" in c1w.cmd

    # agy 关键约束：带 --dangerously-skip-permissions、--output-format json、--print 在最后
    c2 = build_engine_command(
        StageEngineConfig(engine="agy", model="Gemini 4 Neon (High)", readonly=True),
        prompt="review diff",
        cwd=tmp_path,
    )
    assert "--dangerously-skip-permissions" in c2.cmd
    assert c2.cmd[-2:] == ["--print", "review diff"]
    assert "--model" in c2.cmd and "Gemini 4 Neon (High)" in c2.cmd

    # codex exec
    c3 = build_engine_command(
        StageEngineConfig(engine="codex", model="gpt-5", readonly=False),
        prompt="fix bug",
        cwd=tmp_path,
    )
    assert c3.cmd[:2] == ["codex", "exec"]
    assert "workspace-write" in c3.cmd
    assert c3.cmd[-1] == "fix bug"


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
    assert x_res.cmd[:3] == ["codex", "exec", "resume"]
    assert "cx-789" in x_res.cmd

    tk = format_takeover_command("claude", tmp_path, "sid-123")
    assert "claude --resume sid-123" in tk


def test_infer_project_from_title() -> None:
    from mt_pipeline.zentao import infer_project_from_title

    assert infer_project_from_title("【PDA仓储管理】订单组包外语化") == "mobile-app"
    assert infer_project_from_title("海外仓配货包装录像优化") == "print-agent"
    assert infer_project_from_title("web 入库异常处理页") == "web-app"
    assert infer_project_from_title("【物流面单】把面单保存时长配置到枚举") == "backend-service"
