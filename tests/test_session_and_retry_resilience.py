"""针对跨引擎会话串用防护、MR 定向修复重跑保上下文与 agy 退避重试的单元测试。"""

from __future__ import annotations

import io
import json
import subprocess
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest

from mt_pipeline import engines as engines_mod
from mt_pipeline import runner as runner_mod
from mt_pipeline.config import (
    AppConfig,
    MrWatchConfig,
    NotificationsConfig,
    PathsConfig,
    PipelineBehaviorConfig,
    ProductQAConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.db import Database
from mt_pipeline.engines import EngineResult, is_missing_session_error, run_engine
from mt_pipeline.notifier import ShaniuNotifier
from mt_pipeline.repo_pool import RepoPoolManager
from mt_pipeline.runner import PipelineRunner
from mt_pipeline.trace import TaskEventBus
from mt_pipeline.workspace import TaskWorkspace


def _init_git_repo(repo_dir: Path) -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(repo_dir), "init", "-b", "master"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "t@e.cn"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "t"], check=True)
    (repo_dir / "README.md").write_text("init\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)


def _make_runner(tmp_path: Path, repo_dir: Path) -> tuple[Database, PipelineRunner, TaskWorkspace, Dict[str, Any]]:
    _init_git_repo(repo_dir)
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "mt.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            mr_create_script=str(tmp_path / "fake-mr.sh"),
        ),
        notifications=NotificationsConfig(enabled=False),
        product_qa=ProductQAConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        pipeline=PipelineBehaviorConfig(max_task_cost_usd=20.0),
        engines={
            k: StageEngineConfig(engine="claude", readonly=(k in ("analyze", "review", "draft_mr")))
            for k in ("analyze", "implement", "selftest", "review", "draft_mr")
        },
        repo_pool=[RepoPoolEntry(name="slot1", project="trade_cloud", path=str(repo_dir))],
    )
    db = Database(cfg.paths.db_path)
    repo_pool = RepoPoolManager(cfg, db)
    bus = TaskEventBus()
    notifier = ShaniuNotifier(cfg)
    runner = PipelineRunner(cfg, db, repo_pool, notifier, bus)

    ws = TaskWorkspace(cfg.paths.agent_workspace_root, tmp_path / "ws" / "tasks" / "18972-test-task")
    ws.docs_dir.mkdir(parents=True, exist_ok=True)
    ws.write_text(ws.plan_path, "# 初始方案\n\n- 修改 Foo.java\n")
    ws.write_text(ws.mr_triage_path, "# 核实结论\n\n- 评论 #101 确认需改\n")

    task = db.create_task(
        zentao_id="18972",
        item_type="task",
        zentao_url="https://zentao.example.com/task-view-18972.html",
        title="测试任务",
        project="trade_cloud",
        branch_name="master",
    )
    task = db.update_task(
        task["id"],
        repo_slot="slot1",
        repo_path=str(repo_dir),
        workspace_dir=str(ws.dir),
    )
    return db, runner, ws, task


class _FakePopen:
    def __init__(self, stdout_lines: List[str], stderr_lines: List[str], returncode: int) -> None:
        self.pid = 43210
        self.stdout = io.StringIO("\n".join(stdout_lines) + ("\n" if stdout_lines else ""))
        self.stderr = io.StringIO("\n".join(stderr_lines) + ("\n" if stderr_lines else ""))
        self.returncode: Optional[int] = returncode
        self._done = True

    def poll(self) -> Optional[int]:
        return self.returncode if self._done else None

    def wait(self, timeout: Optional[float] = None) -> int:
        self._done = True
        return int(self.returncode or 0)

    def terminate(self) -> None:
        self._done = True

    def kill(self) -> None:
        self._done = True


def test_codex_analyze_persists_session_and_preserves_plan_on_failure(tmp_path, monkeypatch):
    db, runner, ws, task = _make_runner(tmp_path, tmp_path / "repo")
    tid = task["id"]
    db.update_task(tid, engine_overrides={"analyze": {"engine": "codex"}})
    popen = subprocess.Popen
    commands = []

    def fake_codex(cmd, *args, **kwargs):
        if cmd[0] != "codex":
            return popen(cmd, *args, **kwargs)
        commands.append(cmd)
        assert "read-only" in cmd and "--add-dir" not in cmd
        assert kwargs["stdin"].read()
        events = [
            {"type": "thread.started", "thread_id": "codex-1"},
            {"type": "item.completed", "item": {"type": "agent_message", "text": f"# 方案第{len(commands)}轮"}},
            {"type": "turn.completed"} if len(commands) < 3 else
            {"type": "turn.failed", "error": {"message": "quota exceeded"}},
        ]
        return _FakePopen([json.dumps(e) for e in events], [], 0)

    monkeypatch.setattr(engines_mod.subprocess, "Popen", fake_codex)
    runner._stage_analyze(tid)
    assert db.get_task(tid)["session_map"]["analyze"] == "codex-1"
    runner._stage_analyze(tid, feedback="更新", resume=True)
    assert "resume" not in commands[0] and commands[1][-2:] == ["codex-1", "-"]
    assert "resume" in commands[1]
    plan = ws.read_text(ws.plan_path)
    assert "# 方案第2轮" in plan
    with pytest.raises(RuntimeError, match="quota exceeded"):
        runner._stage_analyze(tid, feedback="再更新", resume=True)
    assert ws.read_text(ws.plan_path) == plan
    assert all(r["status"] != "RUNNING" for r in db.list_step_runs(tid))


def test_agy_transient_eof_uses_backoff_and_recovers_on_5th_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = TaskWorkspace(tmp_path / "ws", tmp_path / "ws" / "tasks" / "18813-eof")
    ws.docs_dir.mkdir(parents=True, exist_ok=True)
    attempts = {"n": 0}
    slept: List[int] = []

    def fake_popen(*args: Any, **kwargs: Any) -> _FakePopen:
        attempts["n"] += 1
        if attempts["n"] < 5:
            return _FakePopen(
                stdout_lines=[
                    json.dumps(
                        {
                            "event": "result",
                            "result": {
                                "error": 'Eligibility check failed: Get "https://www.googleapis.com/oauth2/v2/userinfo": EOF'
                            },
                        }
                    )
                ],
                stderr_lines=[
                    'error: Eligibility check failed: Get "https://www.googleapis.com/oauth2/v2/userinfo": EOF'
                ],
                returncode=1,
            )
        return _FakePopen(
            stdout_lines=[
                json.dumps({"event": "init", "conversation_id": "agy-ok-1", "init": {"permission_mode": "auto"}}),
                json.dumps({"event": "result", "result": {"status": "SUCCESS", "response": "完成修复"}}),
            ],
            stderr_lines=[],
            returncode=0,
        )

    monkeypatch.setattr(engines_mod.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(
        engines_mod.time,
        "sleep",
        lambda sec: slept.append(int(sec)) if sec >= 1 else None,
    )

    res = run_engine(
        StageEngineConfig(engine="agy", readonly=False, timeout_sec=60),
        stage="implement",
        prompt="fix bug",
        cwd=tmp_path,
        log_file=tmp_path / "agy.log",
        task={"zentao_id": "18813", "title": "t"},
        workspace=ws,
    )
    assert res.exit_code == 0
    assert res.output_text == "完成修复"
    assert attempts["n"] == 5
    assert slept == [5, 10, 20, 30]


def test_agy_backoff_wait_aborts_immediately_on_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = TaskWorkspace(tmp_path / "ws", tmp_path / "ws" / "tasks" / "18813-cancel")
    ws.docs_dir.mkdir(parents=True, exist_ok=True)
    cancel_ev = threading.Event()
    attempts = {"n": 0}

    def fake_popen(*args: Any, **kwargs: Any) -> _FakePopen:
        attempts["n"] += 1
        cancel_ev.set()
        return _FakePopen(
            stdout_lines=[],
            stderr_lines=['error: Eligibility check failed: Get "https://www.googleapis.com/oauth2/v2/userinfo": EOF'],
            returncode=1,
        )

    monkeypatch.setattr(engines_mod.subprocess, "Popen", fake_popen)
    res = run_engine(
        StageEngineConfig(engine="agy", readonly=False, timeout_sec=60),
        stage="implement",
        prompt="fix bug",
        cwd=tmp_path,
        log_file=tmp_path / "agy-cancel.log",
        task={"zentao_id": "18813", "title": "t"},
        workspace=ws,
        cancel_event=cancel_ev,
    )
    assert attempts["n"] == 1
    assert res.cancelled is True
    assert res.exit_code == 130


def test_cross_engine_switch_mid_run_does_not_pollute_session_map_and_self_heals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db, runner, ws, task = _make_runner(tmp_path, tmp_path / "repo")
    tid = task["id"]

    # 场景 1：analyze 以 claude 启动，运行期间人工切为 agy，旧进程退出不得把 claude session_id 写回 session_map
    def fake_claude_run(*args: Any, **kwargs: Any) -> EngineResult:
        on_session = kwargs.get("on_session")
        if on_session:
            on_session("claude-sid-001")
        # 模拟用户在执行中途把 analyze 切到了 agy，同时清掉了 session_map["analyze"]
        db.update_task(
            tid,
            engine_overrides={"analyze": {"engine": "agy", "model": ""}},
            session_map={},
        )
        return EngineResult(
            exit_code=0,
            output_text="# 新方案\n\n- 调整逻辑\n",
            command_display="claude ...",
            log_path="",
            session_id="claude-sid-001",
        )

    monkeypatch.setattr(runner_mod, "run_engine", fake_claude_run)
    runner._stage_analyze(tid, feedback="", resume=False)

    after_mid_switch = db.get_task(tid)
    assert after_mid_switch is not None
    assert "analyze" not in (after_mid_switch.get("session_map") or {})

    # 场景 2：复现历史脏数据（像 #18972）：step_runs 有 claude SUCCESS + agy FAILED 共用旧 sid，session_map 仍指向旧 claude sid
    bad_run_id = db.create_step_run(task_id=tid, stage="analyze", engine="agy", model="")
    db.finish_step_run(
        bad_run_id,
        status="FAILED",
        exit_code=1,
        summary='error: conversation "claude-sid-001" not found',
        session_id="claude-sid-001",
    )
    db.save_stage_session(tid, "analyze", "claude-sid-001")

    seen_calls: List[Dict[str, Any]] = []

    def fake_agy_chat(*args: Any, **kwargs: Any) -> EngineResult:
        seen_calls.append(
            {
                "engine": args[0].engine,
                "resume_session_id": kwargs.get("resume_session_id"),
                "prompt": kwargs.get("prompt", ""),
            }
        )
        return EngineResult(
            exit_code=0,
            output_text="# 更新方案\n\n- 已按意见调整\n",
            command_display="agy ...",
            log_path="",
            session_id="agy-sid-new-999",
        )

    monkeypatch.setattr(runner_mod, "run_engine", fake_agy_chat)
    runner._stage_analyze(tid, feedback="请说人话并重排问题", resume=True)

    assert len(seen_calls) == 1
    assert seen_calls[0]["engine"] == "agy"
    assert seen_calls[0]["resume_session_id"] is None
    assert "请说人话并重排问题" in seen_calls[0]["prompt"]
    updated = db.get_task(tid)
    assert updated is not None
    assert (updated.get("session_map") or {}).get("analyze") == "agy-sid-new-999"


def test_missing_session_error_triggers_automatic_fresh_session_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db, runner, ws, task = _make_runner(tmp_path, tmp_path / "repo")
    tid = task["id"]
    db.update_task(tid, engine_overrides={"analyze": {"engine": "agy", "model": ""}})
    # 模拟同引擎但本地会话文件已被删的情况
    ok_run = db.create_step_run(task_id=tid, stage="analyze", engine="agy", model="")
    db.finish_step_run(ok_run, status="SUCCESS", exit_code=0, session_id="agy-gone-123")
    db.save_stage_session(tid, "analyze", "agy-gone-123")

    calls: List[Optional[str]] = []

    def fake_run(*args: Any, **kwargs: Any) -> EngineResult:
        rsid = kwargs.get("resume_session_id")
        calls.append(rsid)
        if rsid == "agy-gone-123":
            return EngineResult(
                exit_code=1,
                output_text="",
                command_display="agy --conversation agy-gone-123 ...",
                log_path="",
                error_summary='error: conversation "agy-gone-123" not found',
            )
        return EngineResult(
            exit_code=0,
            output_text="# 兜底恢复方案\n\n- 已重建会话\n",
            command_display="agy ...",
            log_path="",
            session_id="agy-fresh-456",
        )

    monkeypatch.setattr(runner_mod, "run_engine", fake_run)
    assert is_missing_session_error('error: conversation "agy-gone-123" not found')
    runner._stage_analyze(tid, feedback="补充确认项", resume=True)

    assert calls == ["agy-gone-123", None]
    runs = db.list_step_runs(tid)
    assert all(r["status"] != "RUNNING" for r in runs)
    assert (db.get_task(tid) or {}).get("session_map", {}).get("analyze") == "agy-fresh-456"


def test_mr_fix_failure_preserves_fix_prompt_on_stage_retry_and_clears_after_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db, runner, ws, task = _make_runner(tmp_path, tmp_path / "repo")
    tid = task["id"]
    seen_prompts: List[str] = []
    call_count = {"n": 0}

    def fake_implement_run(*args: Any, **kwargs: Any) -> EngineResult:
        call_count["n"] += 1
        seen_prompts.append(str(kwargs.get("prompt") or ""))
        if call_count["n"] == 1:
            return EngineResult(
                exit_code=1,
                output_text="",
                command_display="agy ...",
                log_path="",
                error_summary='error: Eligibility check failed: Get "https://www.googleapis.com/oauth2/v2/userinfo": EOF',
            )
        ws.write_text(ws.implement_report_path, "# 修复报告\n\n- 已修复 MR 评审意见 #101\nIMPL_STATUS: COMPLETE\n")
        return EngineResult(
            exit_code=0,
            output_text="已修复 MR 评审意见 #101",
            command_display="agy ...",
            log_path="",
            session_id="agy-impl-ok",
        )

    monkeypatch.setattr(runner_mod, "run_engine", fake_implement_run)
    monkeypatch.setattr(runner, "_continue_from_build_test", lambda _tid: None)

    # 第 1 次：MR 定向修复因网络 EOF 失败
    runner._run_mr_comments_fix(
        tid,
        comments_text="1. [note#101] 请修复已完成环节仍计入超期的判断",
        note_ids=[101],
        extra_note="只修这一条",
        fresh_session=True,
    )
    t_failed = db.get_task(tid)
    assert t_failed is not None
    assert t_failed["status"] == "FAILED"
    pending_retry = (t_failed.get("extra_context") or {}).get("pending_implement_retry")
    assert isinstance(pending_retry, dict)
    assert "请修复已完成环节仍计入超期的判断" in pending_retry["prompt"]

    # 第 2 次：用户手动点击「重跑 implement」（不填 feedback），必须沿用 MR 定向修复上下文
    runner.retry_from_stage(tid, stage="implement", feedback="", resume_session=True, sync=True)
    assert len(seen_prompts) == 2
    assert "请修复已完成环节仍计入超期的判断" in seen_prompts[1]
    assert "GitLab MR 审核人评审意见" in seen_prompts[1]

    # 成功后应自动清空 pending_implement_retry，不污染后续操作
    t_ok = db.get_task(tid)
    assert t_ok is not None
    assert "pending_implement_retry" not in (t_ok.get("extra_context") or {})


def test_build_queue_resource_block_fast_fails_without_burning_autofix_rounds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """复现 #18972 根因：build-queue.sh 因 RUN 租约互斥返回 EXIT=3 时，必须零额度快速失败且不消耗任何 AI 自动修复轮次。"""
    from mt_pipeline.gates import BuildTestGateResult, parse_build_queue_resource_block

    raw_out = (
        "task-resource: blocked request_task=task-18972 mode=run "
        "holder_task=18906 services=trade-task-18906-gateway.service,trade-task-18906-lms.service"
    )
    parsed = parse_build_queue_resource_block(raw_out, 3)
    assert parsed == (
        "18906",
        "trade-task-18906-gateway.service,trade-task-18906-lms.service",
    )

    db, runner, _ws, task = _make_runner(tmp_path, tmp_path / "repo")
    tid = task["id"]
    ai_fix_calls = {"n": 0}

    def fake_gate(*args: Any, **kwargs: Any) -> BuildTestGateResult:
        return BuildTestGateResult(
            passed=False,
            skipped=False,
            command_display="build-queue.sh run ...",
            exit_code=3,
            summary="全局构建锁冲突：任务 #18906 的本地服务正在占用 RUN 租约",
            output_tail=raw_out,
            report_markdown="# 编译与单测硬门禁报告\n\n- 结论：**BLOCKED 资源锁占用**\n",
            resource_blocked=True,
            holder_task_id="18906",
            holder_services="trade-task-18906-gateway.service",
        )

    def forbidden_ai_run(*args: Any, **kwargs: Any) -> EngineResult:
        ai_fix_calls["n"] += 1
        raise AssertionError("环境锁冲突禁止调用编码 AI 消耗回炉轮次！")

    monkeypatch.setattr(runner_mod, "run_build_and_test_gate", fake_gate)
    monkeypatch.setattr(runner_mod, "run_engine", forbidden_ai_run)

    with pytest.raises(RuntimeError, match="全局构建锁冲突"):
        runner._stage_build_test_with_autofix(tid)

    assert ai_fix_calls["n"] == 0
    events = db.list_events(tid)
    assert any(e["event_type"] == "BUILD_TEST_RESOURCE_BLOCKED" for e in events)


def test_retry_implement_after_build_test_failure_auto_attaches_build_error_tail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """当 build_test 真实编译失败中断后，点击回 implement 重跑（即使不填文字或刚切了引擎）也自动带上最新报错尾段。"""
    repo_dir = tmp_path / "repo_git"
    repo_dir.mkdir(parents=True, exist_ok=True)
    import subprocess as sp

    sp.run(["git", "init", str(repo_dir)], check=True, capture_output=True)
    db, runner, ws, task = _make_runner(tmp_path, repo_dir)
    tid = task["id"]

    err_line = "WinitExceptionServiceRefBizTest.java:[251,27] error: incompatible types: int cannot be converted to Long"
    ws.write_text(
        ws.build_test_report_path,
        f"# 编译与单测硬门禁报告（BUILD_TEST）\n\n- 结论：**FAILED 未通过**\n\n```text\n[ERROR] {err_line}\n```\n",
    )
    db.update_task(
        tid,
        status="FAILED",
        current_stage="build_test",
        error_message="[build_test] 构建/单测未通过",
    )

    seen_calls: List[Tuple[Optional[str], str]] = []

    def fake_impl_run(*args: Any, **kwargs: Any) -> EngineResult:
        seen_calls.append((kwargs.get("resume_session_id"), str(kwargs.get("prompt") or "")))
        ws.write_text(ws.implement_report_path, "# 编码修复报告\n- 已加 L 后缀修复 Long 类型\nIMPL_STATUS: COMPLETE\n")
        return EngineResult(
            exit_code=0,
            output_text="已修复",
            command_display="claude ...",
            log_path="",
            session_id="sid-fixed",
        )

    monkeypatch.setattr(runner_mod, "run_engine", fake_impl_run)
    monkeypatch.setattr(runner, "_continue_from_build_test", lambda _tid: None)

    # 场景 A：无可用同引擎旧会话（如刚从 agy 切到 claude），不填 feedback 直接重跑 implement -> 自动走 Fresh Context 带上报错
    runner.retry_from_stage(tid, stage="implement", feedback="", resume_session=True, sync=True)
    assert len(seen_calls) == 1
    assert seen_calls[0][0] is None
    assert err_line in seen_calls[0][1]

    # 场景 B：有同引擎旧会话，不填 feedback 直接点「带此报错回 4.编码 修复」-> 自动续聊该会话并带上报错
    run_prev = db.create_step_run(task_id=tid, stage="implement", engine="claude", model="")
    db.finish_step_run(run_prev, status="SUCCESS", exit_code=0, session_id="claude-sid-1")
    db.save_stage_session(tid, "implement", "claude-sid-1")
    db.update_task(tid, status="FAILED", current_stage="build_test")

    runner.retry_from_stage(tid, stage="implement", feedback="", resume_session=True, sync=True)
    assert len(seen_calls) == 2
    assert seen_calls[1][0] == "claude-sid-1"
    assert err_line in seen_calls[1][1]


REVIEW_PASS = 'PASS\n# 代码没有新增问题\n```review-verdict\n{"verdict":"PASS","issues":[]}\n```'


@pytest.fixture
def rework_runner(tmp_path, monkeypatch):
    db, runner, ws, task = _make_runner(tmp_path, tmp_path / "repo")
    for cfg in runner.config.engines.values():
        cfg.engine = "mock"
    runner.config.pipeline.parallel_prep_test_data = False
    monkeypatch.setattr(runner_mod, "stop_task_local_services", lambda *a, **kw: [])
    monkeypatch.setattr(runner, "_stage_build_test_with_autofix", lambda tid: None)
    return db, runner, ws, task["id"]


def _mock_result(text):
    return EngineResult(exit_code=0, output_text=text, command_display="mock", log_path="", session_id="mock-op")


@pytest.mark.parametrize(("marker", "rounds"), [
    ("IMPL_STATUS: PARTIAL | 尚缺导出", 3),
    ("IMPL_STATUS: BLOCKED | 等待业务确认", 1),
    ("只有摘要，没有完成度", 1),
])
def test_incomplete_implementation_never_enters_build(rework_runner, monkeypatch, marker, rounds):
    db, runner, ws, tid = rework_runner
    ws.write_text(ws.implement_report_path, "IMPL_STATUS: COMPLETE")
    calls = []

    def engine(cfg, **kw):
        calls.append((kw["stage"], kw["resume_session_id"]))
        return _mock_result(marker + "\nTEST_DATA_DELTA: NONE")

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    runner._run_mr_comments_fix(tid, comments_text="修复导出", note_ids=[11], extra_note="", fresh_session=True)
    task = db.get_task(tid)
    assert task["status"] == "FAILED" and task["current_stage"] == "implement"
    assert calls == [("implement", None)] + [("implement", "mock-op")] * (rounds - 1)
    assert all(r["status"] == "FAILED" for r in db.list_step_runs(tid))


def test_partial_completion_then_ui_retest_and_missing_verdict(rework_runner, monkeypatch):
    from mt_pipeline.rework import snapshot
    from mt_pipeline.selftest_progress import load_progress, set_item

    db, runner, ws, tid = rework_runner
    ws.write_text(ws.plan_path, "方案" * 4700 + "后段验收场景")
    ws.write_text(ws.selftest_report_path, "上轮主流程 traceUUID=baseline")
    set_item(ws.selftest_progress_path, "1.1", "pass", title="主流程")
    set_item(ws.selftest_progress_path, "2.1", "pass", title="表单回填")
    set_item(ws.selftest_progress_path, "3.1", "pass", title="无关页面")
    ws.write_text(ws.build_test_report_path, "PASS 通过")
    build = db.create_step_run(task_id=tid, stage="build_test", engine="mock")
    db.finish_step_run(build, status="SUCCESS", exit_code=0)
    task = db.get_task(tid)
    (Path(task["repo_path"]) / "order.js").write_text("const title = '旧提示';\n")
    before = snapshot(task, [], ws.read_text(ws.plan_path))
    db.mutate_extra_context(tid, lambda extra: extra.update(
        selftest_gate={"status": "pass", "detail": "上轮通过", "fingerprint": before.fingerprint},
    ))
    calls = []

    def engine(cfg, **kw):
        stage = kw["stage"]
        calls.append(stage)
        if stage == "implement":
            assert "IMPL_STATUS" in kw["prompt"]
            if len(calls) == 1:
                assert "后段验收场景" in kw["prompt"]
                return _mock_result("IMPL_STATUS: PARTIAL | 还有一处提示")
            assert kw["resume_session_id"] == "mock-op"
            assert "还有一处提示" in kw["prompt"]
            (kw["cwd"] / "order.js").write_text("const title = '确认';\n")
            return _mock_result("已修改提示\nRETEST_CASES: 2.1\nIMPL_STATUS: COMPLETE\nTEST_DATA_DELTA: NONE")
        if stage == "selftest":
            assert "修复表单回填文案" in kw["prompt"] and "定向回归：" in kw["prompt"]
            assert "一次主流程冒烟" in kw["prompt"] and "后段验收场景" in kw["prompt"]
            items = load_progress(ws.selftest_progress_path)["items"]
            assert [(i["id"], i["status"]) for i in items] == [("1.1", "todo"), ("2.1", "todo")]
            set_item(ws.selftest_progress_path, "1.1", "pass", "主流程冒烟")
            set_item(ws.selftest_progress_path, "2.1", "pass", "表单已回填")
            return _mock_result("复测通过 traceUUID=ui-test")
        if stage == "draft_mr":
            return _mock_result("{}")
        assert stage == "review" and "review-verdict" in kw["prompt"] and "后段验收场景" in kw["prompt"]
        return _mock_result("工具受限，未完成审查")

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    runner._run_mr_comments_fix(tid, comments_text="修复表单回填文案", note_ids=[5], extra_note="", fresh_session=True)
    assert db.get_task(tid)["status"] == "WAIT_REVIEW_DECISION", db.get_task(tid)["error_message"]
    assert calls == ["implement", "implement", "review"], "审查没有结论时先停下，不开始自测"
    assert db.get_task(tid)["extra_context"]["selftest_gate"]["status"] == "pending"
    runner.handle_review_decision(tid, decision="ignore", note="按正文核对过", sync=True)
    assert calls[3:5] == ["selftest", "draft_mr"], db.get_task(tid)["error_message"]


def test_no_review_when_all_business_checks_skipped(rework_runner, monkeypatch):
    from mt_pipeline.selftest_progress import set_item

    db, runner, ws, tid = rework_runner
    calls = []

    def engine(cfg, **kw):
        calls.append(kw["stage"])
        set_item(ws.selftest_progress_path, "0.1", "pass", "登录成功")
        set_item(ws.selftest_progress_path, "1.1", "skip", "预算不足")
        return _mock_result("登录 HTTP 200，其余跳过")

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    runner.retry_from_stage(tid, stage="selftest", sync=True)
    assert calls == ["selftest"]
    assert db.get_task(tid)["status"] == "FAILED"
    assert db.get_task(tid)["current_stage"] == "selftest"
    assert db.list_step_runs(tid)[0]["status"] == "FAILED"


@pytest.mark.parametrize("project,engine,resume,expected", [
    ("epean_trade_print", "codex", False, True),
    ("epean_trade_print", "codex", True, True),
    ("epean_trade_print", "mock", False, False),
    ("trade_cloud", "codex", False, False),
])
def test_windows_preflight_only_for_real_print_selftest(rework_runner, monkeypatch, project, engine, resume, expected):
    from mt_pipeline.selftest_progress import init_progress, set_item

    db, runner, ws, tid = rework_runner
    db.update_task(tid, project=project, selftest_mode="auto_local")
    runner.config.engines["selftest"].engine = engine
    if resume:
        init_progress(ws.selftest_progress_path, [{"id": "1.1", "scenario": "打印", "title": "启动"}])
        set_item(ws.selftest_progress_path, "1.1", "blocked", "上轮未调用 Windows")
    calls = []
    monkeypatch.setattr(runner_mod.print_windows, "probe", lambda template, run: calls.append(run) or {"blockers": []})

    def capture(**kw):
        assert ("print 自动自测" in kw["prompt"]) is expected
        assert ("严禁执行 `selftest_progress.py init`" in kw["prompt"]) is resume
        raise RuntimeError("已捕获自测提示")

    monkeypatch.setattr(runner, "_execute_ai_step", capture)
    with pytest.raises(RuntimeError, match="已捕获自测提示"):
        runner._stage_selftest(tid, resume=resume)
    assert len(calls) == int(expected)
    assert len(list(ws.evidence_dir.glob("mt-print-*.json"))) == int(expected)


def test_schema_acknowledgement_does_not_bypass_readonly_check(rework_runner, monkeypatch):
    from mt_pipeline.selftest_progress import set_item

    db, runner, ws, tid = rework_runner
    db.mutate_extra_context(tid, lambda extra: extra.update(test_schema_ready=True))
    (ws.sql_pending_dir / "feature.sql").write_text("ALTER TABLE t ADD code VARCHAR(16);")

    def engine(cfg, **kw):
        assert "审批时已确认" in kw["prompt"] and "feature.sql" in kw["prompt"]
        assert "0.ddl" in kw["prompt"] and "不执行变更" in kw["prompt"]
        set_item(ws.selftest_progress_path, "1.1", "pass")
        return _mock_result("HTTP 200")

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    with pytest.raises(RuntimeError, match="测试库表结构尚未核实"):
        runner._stage_selftest(tid)


def test_business_failure_gets_one_readonly_review_then_requires_retest(rework_runner, monkeypatch):
    from mt_pipeline.selftest_progress import load_progress, set_item
    from mt_pipeline.stage_results import selftest_blocker

    db, runner, ws, tid = rework_runner
    calls = []
    drafts = []
    monkeypatch.setattr(runner, "_stage_draft_mr", drafts.append)
    status = "fail"

    def engine(cfg, **kw):
        stage = kw["stage"]
        calls.append(stage)
        if stage == "selftest":
            set_item(ws.selftest_progress_path, "1.1", "pass", title="主流程")
            set_item(ws.selftest_progress_path, "3.4", status, "旧页面保存", title="不能删除重装结果")
            return _mock_result("业务验证 traceUUID=mock-test")
        assert stage == "review" and cfg.readonly
        if status == "fail":
            assert "3.4 不能删除重装结果" in kw["prompt"]
        return _mock_result(REVIEW_PASS)

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    runner.retry_from_stage(tid, stage="selftest", sync=True)
    task = db.get_task(tid)
    assert task["status"] == "WAIT_REVIEW_DECISION", task["error_message"]
    assert calls == ["selftest", "review"] and drafts == []
    assert "3.4" in selftest_blocker(task, ws)
    review, test = db.list_step_runs(tid)
    assert test["exit_code"] == 0 and test["status"] == "FAILED"
    assert "自测未通过" in review["summary"]
    runner.handle_review_decision(tid, decision="ignore", sync=True)
    assert not drafts and "review_acceptances" not in db.get_task(tid)["extra_context"]
    status = "skip"
    runner.retry_from_stage(tid, stage="selftest", sync=True)
    assert db.get_task(tid)["status"] == "FAILED" and calls.count("review") == 1
    assert "3.4" in selftest_blocker(db.get_task(tid), ws)
    status = "pass"
    runner.retry_from_stage(tid, stage="selftest", resume_session=True, sync=True)
    assert not selftest_blocker(db.get_task(tid), ws)
    assert all(i["status"] == "pass" for i in load_progress(ws.selftest_progress_path)["items"])
    assert drafts == [tid] and calls.count("review") == 1, "代码没变，补测后不重复审查"


@pytest.mark.parametrize("missing", [False, True])
def test_short_feedback_restores_context_for_engine_change_or_expired_session(rework_runner, monkeypatch, missing):
    db, runner, ws, tid = rework_runner
    ws.write_text(ws.plan_path, "已批准的原方案" + "文" * 12500 + "尾部约束")
    ws.write_text(ws.review_report_path, "NEEDS_FIX\n- [P1 高风险] 上轮发现的缺陷")
    db.mutate_extra_context(tid, lambda extra: extra.update(
        review_acceptances=["保留原校验时点"], approval_notes="按产品确认的入口",
    ))
    (Path(db.get_task(tid)["repo_path"]) / "README.md").write_text("待核对的工作树修改")
    run = db.create_step_run(task_id=tid, stage="implement", engine="mock" if missing else "claude")
    db.finish_step_run(run, status="SUCCESS", exit_code=0, session_id="old-session")
    db.save_stage_session(tid, "implement", "old-session")
    calls = []

    def engine(cfg, **kw):
        calls.append(kw["resume_session_id"])
        if kw["resume_session_id"]:
            return EngineResult(exit_code=1, output_text="", log_path="", command_display="mock",
                                error_summary='error: conversation "old-session" not found')
        for expected in ("尾部约束", "待核对的工作树修改", "保留原校验时点", "按产品确认的入口",
                         "上轮发现的缺陷", "核实旧页面", "IMPL_STATUS"):
            assert expected in kw["prompt"]
        return _mock_result("IMPL_STATUS: COMPLETE")

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    runner._stage_implement(tid, resume_prompt="核实旧页面", retest_target="核实旧页面")
    assert calls == (["old-session", None] if missing else [None])


@pytest.mark.parametrize("docs_only", [False, True])
def test_reuse_only_for_proven_baseline_and_no_code_change(rework_runner, monkeypatch, docs_only):
    from mt_pipeline.stage_results import selftest_proof

    db, runner, ws, tid = rework_runner
    ws.write_text(ws.build_test_report_path, "PASS 通过")
    build = db.create_step_run(task_id=tid, stage="build_test", engine="mock")
    db.finish_step_run(build, status="SUCCESS", exit_code=0)
    runner._stage_selftest(tid)
    ws.write_text(ws.review_report_path, REVIEW_PASS)
    ws.write_mr_draft({"commit_message": "原草稿"})
    db.update_task(tid, status="WAIT_MR_APPROVAL", current_stage="draft_mr")
    stages = []

    def engine(cfg, **kw):
        stages.append(kw["stage"])
        if docs_only:
            (kw["cwd"] / "README.md").write_text("补充说明")
        return _mock_result("核实完毕\nIMPL_STATUS: COMPLETE\nTEST_DATA_DELTA: NONE")

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    monkeypatch.setattr(runner, "_stage_build_test_with_autofix", lambda tid: stages.append("build"))
    monkeypatch.setattr(runner, "_stage_draft_mr", lambda tid: stages.append("draft"))
    runner.submit_code_feedback(tid, feedback="核实说明", sync=True)
    task = db.get_task(tid)
    assert stages == (["implement", "draft"] if docs_only else ["implement"]), task["error_message"]
    assert task["extra_context"]["selftest_gate"]["reused"]
    assert selftest_proof(task, ws)[0] == "pass"
    if not docs_only:
        assert task["status"] == "WAIT_MR_APPROVAL" and ws.read_mr_draft()["commit_message"] == "原草稿"


def _key_cases_plan(ws):
    ws.write_text(ws.plan_path, """## 5. 自测验证清单
| 编号 | 场景 | 操作与预期 |
|---|---|---|
| 1.1 | 主流程 | 提交成功 |
| 2.1 | [关键] 推送 | 三方收到新单号 |
| 3.1 | 筛选 | 只显示匹配项 |
""")


def test_skipped_key_case_waits_for_human_then_is_not_asked_again(rework_runner, monkeypatch):
    from mt_pipeline.rework import plan_cases
    from mt_pipeline.selftest_progress import load_progress, set_item

    db, runner, ws, tid = rework_runner
    _key_cases_plan(ws)
    cases = plan_cases(ws.read_text(ws.plan_path))
    db.mutate_extra_context(tid, lambda extra: extra.update(validation_cases=cases))
    calls, drafts, started = [], [], []
    monkeypatch.setattr(runner, "_stage_draft_mr", drafts.append)

    def engine(cfg, **kw):
        calls.append(kw["stage"])
        if kw["stage"] == "selftest":
            started.append({i["id"]: i["status"] for i in load_progress(ws.selftest_progress_path)["items"]})
            set_item(ws.selftest_progress_path, "1.1", "pass")
            set_item(ws.selftest_progress_path, "2.1", "skip", "未授权外部 API")
            set_item(ws.selftest_progress_path, "3.1", "pass")
            return _mock_result("主流程 traceUUID=mock-test")
        return _mock_result(REVIEW_PASS)

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    runner.retry_from_stage(tid, stage="selftest", sync=True)
    task = db.get_task(tid)
    assert task["status"] == "WAIT_REVIEW_DECISION", task["error_message"]
    assert task["extra_context"]["selftest_gate"]["key_skipped"] == ["2.1"] and not drafts

    # 续测会重新打开关键场景，已通过的不重做。
    runner.retry_from_stage(tid, stage="selftest", resume_session=True, sync=True)
    assert started[-1] == {"1.1": "pass", "2.1": "todo", "3.1": "pass"}
    assert db.get_task(tid)["status"] == "WAIT_REVIEW_DECISION" and not drafts

    runner.handle_review_decision(tid, decision="ignore", note="联调时再验", sync=True)
    extra = db.get_task(tid)["extra_context"]
    assert drafts == [tid] and extra["accepted_skips"] == ["2.1"]
    assert "接受关键场景 2.1 未验证" in extra["review_acceptances"][-1]
    assert "key_skipped" not in extra["selftest_gate"]

    runner.retry_from_stage(tid, stage="selftest", sync=True)
    assert drafts == [tid, tid], "已接受的关键场景不再重复询问"


def test_manual_retest_scope_overrides_system_decision(rework_runner, monkeypatch):
    from mt_pipeline.rework import plan_cases
    from mt_pipeline.selftest_progress import load_progress, set_item

    db, runner, ws, tid = rework_runner
    _key_cases_plan(ws)
    cases = plan_cases(ws.read_text(ws.plan_path))
    db.mutate_extra_context(tid, lambda extra: extra.update(validation_cases=cases))
    monkeypatch.setattr(runner, "_stage_draft_mr", lambda tid: None)
    tested = []

    def engine(cfg, **kw):
        if kw["stage"] == "implement":
            (kw["cwd"] / "Order.java").write_text("class Order {}\n")
            return _mock_result("已修改\nIMPL_STATUS: COMPLETE\nTEST_DATA_DELTA: NONE")
        if kw["stage"] == "selftest":
            ids = [i["id"] for i in load_progress(ws.selftest_progress_path)["items"]]
            tested.append(ids)
            for key in ids:
                set_item(ws.selftest_progress_path, key, "pass")
            return _mock_result("复测通过 traceUUID=mock-test")
        return _mock_result(REVIEW_PASS)

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    runner.submit_code_feedback(tid, feedback="修正推送字段", retest_ids=["2.1"], sync=True)
    task = db.get_task(tid)
    assert tested == [["2.1"]], task["error_message"]
    policy = task["extra_context"]["retest"]
    assert policy["scope"] == "manual" and "人工指定复测 2.1" in policy["reason"]

    # 下一次没有指定时恢复由系统判断。
    runner.submit_code_feedback(tid, feedback="再改一处", sync=True)
    assert db.get_task(tid)["extra_context"]["retest_ids"] == []
    assert db.get_task(tid)["extra_context"]["retest"]["scope"] != "manual"


def test_review_prompt_stays_within_argument_limit(rework_runner, monkeypatch):
    db, runner, ws, tid = rework_runner
    repo = Path(db.get_task(tid)["repo_path"])
    for n in range(7):
        (repo / f"Page{n}.java").write_text("中文注释说明" * 1000)
    ws.write_text(ws.plan_path, "方案" * 6000)
    seen = []

    def engine(cfg, **kw):
        seen.append(kw["prompt"])
        return _mock_result(REVIEW_PASS)

    monkeypatch.setattr(runner_mod, "run_engine", engine)
    monkeypatch.setattr(runner, "_stage_draft_mr", lambda tid: None)
    runner._stage_review(tid)
    assert len(seen[0].encode()) <= runner_mod.PROMPT_ARG_MAX_BYTES
    assert "以下文件未完整展示" in seen[0] and "`Page6.java`" in seen[0]


def test_large_repo_gets_budget_left_by_small_repo(rework_runner, tmp_path):
    db, runner, ws, tid = rework_runner
    small, large = tmp_path / "small", tmp_path / "large"
    for path in (small, large):
        _init_git_repo(path)
    (small / "a.txt").write_text("小改动\n")
    for n in range(5):
        (large / f"L{n}.txt").write_text(f"L{n}" * 1500)
    db.mutate_extra_context(tid, lambda extra: extra.update(bound_repos=[
        dict(project="trade_cloud", repo_path=str(large), repo_slot="cloud1", branch_name="master"),
        dict(project="trade-web", repo_path=str(small), repo_slot="web1", branch_name="master"),
    ]))
    _, diff, _ = runner._collect_task_review_bundle(db.get_task(tid), max_chars=20_000)
    assert "小改动" in diff and "未完整展示" not in diff
    assert all(f"L{n}" * 1500 in diff for n in range(5))


def test_fix_prompts_carry_whole_review_report_once(rework_runner):
    from mt_pipeline.prompts import build_fix_review_resume_prompt, rework_context

    db, _, ws, tid = rework_runner
    report = "NEEDS_FIX\n" + "\n".join(f"- [P1 高风险] 第{n}条问题：" + "说明" * 60 for n in range(80))
    ws.write_text(ws.review_report_path, report)
    task = db.get_task(tid)
    prompt = build_fix_review_resume_prompt(workspace=ws, review_md=ws.read_text(ws.review_report_path))
    assert "第79条问题" in prompt
    assert "第79条问题" not in rework_context(task, ws, prompt=prompt)
    assert "第79条问题" in rework_context(task, ws)
