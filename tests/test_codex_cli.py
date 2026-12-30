"""使用临时 CLI 回放 JSONL 和额度协议，不调用真实 AI。"""

import json
import os
from datetime import datetime, timezone

import pytest

from mt_pipeline.codex_cli import CodexStream
from mt_pipeline.config import QuotaConfig, StageEngineConfig
from mt_pipeline.cron_ai import CronAdminError, default_analyze_runner, default_exec_runner
from mt_pipeline.engine_models import parse_codex_models
from mt_pipeline.engines import build_engine_command, format_takeover_command, is_missing_session_error, run_engine
from mt_pipeline.quotas import fetch_codex_quota, parse_codex_quota_payload
from mt_pipeline.trace import TraceWriter, read_trace_entries
from mt_pipeline.workspace import TaskWorkspace


@pytest.fixture
def cli(tmp_path, monkeypatch):
    binary = tmp_path / "codex"
    binary.write_text('''#!/usr/bin/env python3
import json, sys
def emit(**event):
    print(json.dumps(event), flush=True)
if sys.argv[1] == "app-server":
    assert json.loads(input())["method"] == "initialize"
    emit(id=1, result={})
    assert json.loads(input())["method"] == "initialized"
    assert json.loads(input())["method"] == "account/rateLimits/read"
    emit(method="notification")
    emit(id=2, result={"rateLimits": {"secondary":{"windowDurationMins":10080,"usedPercent":10}}})
    sys.exit()
assert sys.argv[1] == "exec" and "--json" in sys.argv and sys.argv[-1] == "-"
prompt = sys.stdin.read()
assert prompt and prompt not in sys.argv
if "resume" in sys.argv:
    assert sys.argv[-2] == "thread-1"
emit(type="thread.started", thread_id="thread-1")
emit(type="turn.started")
emit(type="item.completed", item={"type":"agent_message","text":"阶段进度"})
emit(type="item.started", item={"id":"1","type":"command_execution","command":"private-data"})
emit(type="item.completed", item={"id":"1","type":"command_execution","aggregated_output":"private-data"})
emit(type="item.completed", item={"id":"2","type":"file_change","changes":[]})
if prompt == "fail":
    emit(type="turn.failed", error={"message":"thread old not found"})
elif prompt != "truncated":
    emit(type="item.completed", item={"type":"agent_message","text":"最终报告 " + str(len(prompt))})
    emit(type="turn.completed", usage={"input_tokens":10,"cached_input_tokens":3,"output_tokens":2})
''')
    binary.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    return tmp_path


def test_codex_sandbox_and_resume(tmp_path):
    for sid in (None, "thread-1"):
        for readonly in (True, False):
            cmd = build_engine_command(
                StageEngineConfig(engine="codex", readonly=readonly, model="model", effort="ultra"),
                prompt="private", cwd=tmp_path, add_dirs=[tmp_path, tmp_path / "other"],
                resume_session_id=sid,
            ).cmd
            assert cmd[cmd.index("--sandbox") + 1] == ("read-only" if readonly else "workspace-write")
            assert cmd.count("--add-dir") == (0 if readonly else 1)
            assert "--skip-git-repo-check" in cmd and "--json" in cmd
            assert "model_reasoning_effort=ultra" in cmd and "model" in cmd
            if sid:
                assert cmd.index("--sandbox") < cmd.index("resume") and cmd[-2] == sid
    assert "codex resume thread-1" in format_takeover_command("codex", tmp_path, "thread-1")


def execute(root, prompt, *, limit=10, sid=None):
    trace = TraceWriter(task_id=1, run_id=1, stage="implement", trace_path=root / "events.jsonl")
    sessions = []
    result = run_engine(
        StageEngineConfig(engine="codex", readonly=False, max_tool_calls=limit),
        stage="implement", prompt=prompt, cwd=root, log_file=root / "run.log",
        workspace=TaskWorkspace(root, root), task={}, trace_writer=trace,
        resume_session_id=sid, on_session=sessions.append,
    )
    return result, sessions


def test_codex_session_long_prompt_and_trace(cli):
    result, sessions = execute(cli, "长" * 150000)
    assert result.exit_code == 0 and sessions == ["thread-1"]
    assert result.output_text == "最终报告 150000" and result.tool_calls == 2
    assert "private-data" not in (cli / "run.log").read_text()
    events = read_trace_entries(cli / "events.jsonl")
    assert [e["kind"] for e in events].count("tool_use") == 2
    assert "缓存 3" in events[-1]["title"]
    resumed, _ = execute(cli, "继续", sid=result.session_id)
    assert resumed.exit_code == 0 and resumed.output_text == "最终报告 2"


@pytest.mark.parametrize("prompt", ["fail", "truncated"])
def test_codex_incomplete_protects_artifacts(cli, prompt):
    result, _ = execute(cli, prompt)
    assert result.exit_code != 0 and not result.output_text
    if prompt == "fail":
        assert is_missing_session_error(result.error_summary)
    with pytest.raises(CronAdminError):
        default_analyze_runner(StageEngineConfig(engine="codex"), prompt, cli, [])


def test_codex_tool_fuse_and_cron(cli):
    result, _ = execute(cli, "limit", limit=1)
    assert result.budget_exceeded and result.exit_code == 125 and not result.output_text
    # 熔断或超时后保留中途文字供人查看，正常结束时不带
    assert result.partial_text == "阶段进度"
    assert not execute(cli, "ok")[0].partial_text
    cfg = StageEngineConfig(engine="codex", readonly=False)
    rc, report = default_exec_runner(cfg, "run", cli, [], lambda _: None, cli / "cron.log")
    assert rc == 0 and report == "最终报告 3"
    assert "private-data" not in (cli / "cron.log").read_text()
    assert default_analyze_runner(cfg, "plan", cli, []) == "最终报告 4"
    assert default_exec_runner(cfg, "fail", cli, [], lambda _: None, cli / "cron.log")[0] != 0


def test_codex_protocol_reconnect_denial_and_empty_turn():
    stream = CodexStream()
    stream.feed('{"type":"error","message":"reconnecting"}')
    denied = stream.feed('{"type":"item.completed","item":{"id":"t","type":"mcp_tool_call","status":"denied"}}')
    assert denied["denials"]
    refused = stream.feed(json.dumps({"type": "item.completed", "item": {
        "id": "c", "type": "command_execution", "status": "declined",
        "command": "curl -H 'Authorization: Bearer abc123' --cookie sid=xyz789 http://127.0.0.1:18051/order"}}))
    shown = "".join(map(str, refused["denials"]))
    assert "127.0.0.1:18051/order" in shown and "abc123" not in shown and "xyz789" not in shown
    stream.feed('{"type":"item.completed","item":{"type":"agent_message","phase":"commentary","text":"中途"}}')
    assert not stream.feed('{"type":"turn.completed"}')["final_text"]
    assert stream.failure(0)
    stream = CodexStream()
    stream.feed('{"type":"error","message":"reconnecting"}')
    stream.feed('{"type":"item.completed","item":{"type":"agent_message","text":"最终"}}')
    assert stream.feed('{"type":"turn.completed"}')["final_text"] == "最终"
    assert not stream.failure(0)


def test_codex_quota_rpc(cli):
    data = fetch_codex_quota(QuotaConfig(timeout_sec=3))
    bucket = data["groups"][0]["buckets"][0]
    assert bucket["label"] == "7d" and bucket["remaining_pct"] == 90


def test_codex_quota_windows_and_model_visibility():
    main = {"limitId": "codex", "primary": {"usedPercent": 88, "windowDurationMins": 300, "resetsAt": 1800003600}}
    data = parse_codex_quota_payload(
        {"rateLimits": main, "rateLimitsByLimitId": {"codex": main, "other": {
            "secondary": {"windowDurationMins": 15, "usedPercent": 0}}}},
        now=datetime.fromtimestamp(1800000000, timezone.utc),
    )
    first, other = data["groups"]
    assert first["buckets"][0]["status"] == "critical"
    assert first["buckets"][0]["reset_in_text"] == "1小时"
    assert other["buckets"][0]["label"] == "15m"
    with pytest.raises(RuntimeError):
        parse_codex_quota_payload({"rateLimits": {}})
    models = parse_codex_models(json.dumps({"models": [{"slug": "old", "visibility": "hide"}, {"slug": "new"}]}))
    assert [m["id"] for m in models["models"]] == ["new"]
