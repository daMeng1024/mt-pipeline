"""交付与审查闭环四大优化专项测试：
1. REVIEW：.jsp 及 foo.jsp/js 简写提取、已确认口径 [偏离] 假阳性豁免、MR 返工产品口径注入提示词；
2. DRAFT_MR / DELIVER：仅清理本次新增行尾空白与文件尾多余空行、提交前失败与重跑自动安全退回闸门 B；
3. SELFTEST / BUILD_TEST：离开自测（成功或失败）自动停本槽位受管服务（严禁误停其他槽位）、撞 EXIT=3 自动排队等锁释放开编、返工切换自测模式。
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any, Dict, List

import pytest
from fastapi.testclient import TestClient

import mt_pipeline.runner as runner_mod
from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    MrWatchConfig,
    NotificationsConfig,
    PathsConfig,
    PipelineBehaviorConfig,
    ProductQAConfig,
)
from mt_pipeline.db import Database
from mt_pipeline.engines import EngineResult
from mt_pipeline.trace import TaskEventBus
from mt_pipeline.gates import (
    BuildTestGateResult,
    check_scope_drift,
    evaluate_proof_of_work,
    extract_mentioned_files,
    parse_review_verdict,
    query_build_queue_status,
    stop_task_local_services,
)
from mt_pipeline.models import TaskStatus
from mt_pipeline.mr_deliver import check_worktree_whitespace
from mt_pipeline.notifier import ShaniuNotifier
from mt_pipeline.prompts import CODE_COMMENT_RULE, build_review_prompt
from mt_pipeline.repo_pool import RepoPoolManager
from mt_pipeline.workspace import TaskWorkspace


def _init_git_repo(repo_dir: Path) -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(repo_dir), "init"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "dev@test.local"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Dev"], check=True)
    (repo_dir / "README.md").write_text("# init\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)


def _make_runner_env(tmp_path: Path, repo_dir: Path, **pipeline_kw: Any):
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "test.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
        ),
        notifications=NotificationsConfig(enabled=False),
        product_qa=ProductQAConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        pipeline=PipelineBehaviorConfig(**pipeline_kw),
    )
    db = Database(cfg.paths.db_path)
    bus = TaskEventBus()
    pool = RepoPoolManager(cfg, db)
    notifier = ShaniuNotifier(cfg)
    runner = runner_mod.PipelineRunner(cfg, db, pool, notifier, bus)
    ws = TaskWorkspace(cfg.paths.agent_workspace_root, tmp_path / "ws" / "tasks" / "18972-海外仓配货包装")
    ws.docs_dir.mkdir(parents=True, exist_ok=True)
    ws.evidence_dir.mkdir(parents=True, exist_ok=True)
    task = db.create_task(
        zentao_id="18972",
        item_type="task",
        zentao_url="",
        title="海外仓配货包装",
        project="trade_cloud",
        user_notes="",
        selftest_mode="auto_local",
        test_command="",
    )
    db.update_task(
        task["id"],
        repo_path=str(repo_dir),
        repo_slot="trade_cloud5",
        workspace_dir=str(ws.dir),
        branch_name="feature/test/task-18972",
    )
    return cfg, db, runner, ws, db.get_task(task["id"])


def test_extract_mentioned_files_supports_jsp_and_slash_shorthand() -> None:
    plan_md = (
        "- 前端：配货包装页 `matchchannel.js/jsp`，异常处理页 `exceptionhandler.jsp/js`。\n"
        "- 单独提及：`WEB-INF/view/jsp/wyt/warehouse/detail.jsp` 与 `style/main.css`。\n"
    )
    files = extract_mentioned_files(plan_md)
    assert "matchchannel.js" in files
    assert "matchchannel.jsp" in files
    assert "exceptionhandler.jsp" in files
    assert "exceptionhandler.js" in files
    assert "WEB-INF/view/jsp/wyt/warehouse/detail.jsp" in files
    assert "style/main.css" in files

    drift = check_scope_drift(
        plan_md,
        [
            "trade-module/lms/src/main/webapp/WEB-INF/view/jsp/wyt/warehouse/exceptionhandler.jsp",
            "trade-module/lms/src/main/webapp/static/js/wyt/warehouse/exceptionhandler.js",
            "trade-module/lms/src/main/webapp/WEB-INF/view/jsp/wyt/warehouse/matchchannel.jsp",
        ],
    )
    assert drift["out_of_scope_files"] == []


def test_parse_review_verdict_exempts_confirmed_deviation_and_blocks_real_missing() -> None:
    # 复刻 #18972 真实报告：首行 PASS_WITH_NOTES + 表格中 [偏离]（产品已确认，可接受）
    report_ok = """PASS_WITH_NOTES

# TASK-18972 推送前独立代码审查报告

## 需求覆盖对照
| # | 需求要点 | 结论 | 证据 |
|---|---|---|---|
| 21 | 导出增加异常来源列 | [已覆盖] | WinitExceptionExportDto |
| 22 | 2.6 自动异常判定口径 | [偏离]（产品已确认，可接受） | 已按 MR 评审产品确认口径简化为仅看 plan_no 为空 |

## 改动范围核对
- 无越界

## 代码审查问题清单
**[P0 阻断]**：无。
**[P1 高风险]**：无。
**[P2 建议]**
1. 建议在禅道备注写明口径变更。
"""
    v_ok = parse_review_verdict(report_ok)
    assert v_ok.verdict == "PASS_WITH_NOTES"
    assert v_ok.needs_decision is False
    assert v_ok.missing_req_count == 0
    assert v_ok.p2_count == 1

    # 真实 [缺失] 即使首行误写 PASS_WITH_NOTES 也必须严格阻断
    report_miss = report_ok.replace("[偏离]（产品已确认，可接受）", "[缺失] 未实现采购少货出库单生成")
    v_miss = parse_review_verdict(report_miss)
    assert v_miss.verdict == "NEEDS_FIX"
    assert v_miss.needs_decision is True
    assert v_miss.missing_req_count == 1


def test_build_review_prompt_injects_mr_watch_product_answers_and_fixing_notes(tmp_path: Path) -> None:
    repo_dir = tmp_path / "repo"
    _init_git_repo(repo_dir)
    cfg, db, _runner, ws, task = _make_runner_env(tmp_path, repo_dir)
    ws.write_text(ws.zentao_md_path, "原始需求：plan_no 为空且 ref_biz_type 为 1 或 2\n")
    ws.write_text(ws.plan_path, "初始方案\n")
    db.update_task(
        task["id"],
        extra_context={
            "mr_watch": {
                "product_answers": "产品答复：1、作废联动作废出库单；2、自动异常统一只看 plan_no 为空",
                "handled_comments": [
                    {
                        "note_id": 295181,
                        "author": "刘发明",
                        "file_path": "WinitExceptionService.java",
                        "body": "作废采购少货异常后，原盘点亏损单仍然有效",
                        "resolution_status": "fixing",
                        "triage": {"summary": "需按产品答复联动作废未审核亏损出库单"},
                    }
                ],
            }
        },
    )
    prompt = build_review_prompt(
        config=cfg,
        task=db.get_task(task["id"]),
        workspace=ws,
        repo_path=repo_dir,
        status_summary="M WinitExceptionService.java",
        diff_bundle="diff --git a/WinitExceptionService.java b/WinitExceptionService.java",
    )
    assert "MR 评审返工与产品最新确认口径" in prompt
    assert "自动异常统一只看 plan_no 为空" in prompt
    assert "作废采购少货异常后，原盘点亏损单仍然有效" in prompt


def test_check_worktree_whitespace_strips_only_added_lines_and_eof_blanks(tmp_path: Path) -> None:
    repo_dir = tmp_path / "repo"
    _init_git_repo(repo_dir)
    f_tracked = repo_dir / "legacy.js"
    # 历史遗留行带行尾空格（第 1 行），提交进 HEAD
    f_tracked.write_text("const legacy = 1;   \nconst keep = 2;\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "add", "legacy.js"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "add legacy"], check=True, capture_output=True)

    # 新增第 3 行带行尾空格 + 文件末尾多出两行空白行；同时新建 untracked jsp 带行尾空格
    f_tracked.write_text(
        "const legacy = 1;   \nconst keep = 2;\nconst added = 3;   \t\n\n\n",
        encoding="utf-8",
    )
    f_untracked = repo_dir / "view.jsp"
    f_untracked.write_text("<div>ok</div>   \n\n", encoding="utf-8")

    rc_pre, err_pre, _ = check_worktree_whitespace(
        repo_dir, ["legacy.js", "view.jsp"], auto_fix=False
    )
    assert rc_pre != 0 and "trailing whitespace" in err_pre

    rc_fix, err_fix, fixed = check_worktree_whitespace(
        repo_dir, ["legacy.js", "view.jsp"], auto_fix=True
    )
    assert rc_fix == 0 and err_fix == ""
    assert set(fixed) == {"legacy.js", "view.jsp"}
    # 历史第 1 行的行尾空格必须原封不动，仅新增第 3 行与 EOF 空行被清理
    assert f_tracked.read_text(encoding="utf-8") == "const legacy = 1;   \nconst keep = 2;\nconst added = 3;\n"
    assert f_untracked.read_text(encoding="utf-8") == "<div>ok</div>\n"


def test_deliver_precommit_failure_and_retry_return_to_gate_b(tmp_path: Path) -> None:
    repo_dir = tmp_path / "repo"
    _init_git_repo(repo_dir)
    fake_mr = tmp_path / "fake-mr-create.sh"
    fake_mr.write_text(
        "#!/usr/bin/env bash\necho 'ERROR: 模拟提交前预检拦截' >&2\nexit 1\n",
        encoding="utf-8",
    )
    fake_mr.chmod(0o755)

    cfg, db, runner, ws, task = _make_runner_env(tmp_path, repo_dir)
    cfg.paths.mr_create_script = str(fake_mr)
    tid = task["id"]

    (repo_dir / "README.md").write_text("# changed\n", encoding="utf-8")
    ws.write_mr_draft(
        {
            "mr_title": "feat(#18972): test",
            "commit_message": "feat(#18972): test",
            "mr_description": "desc",
            "zentao_note": "【需人工处理】无\n【测试】ok\n【MR】x",
        }
    )

    runner._run_deliver(tid, files=["README.md"], write_zentao_note=True)
    t_after = db.get_task(tid)
    # HEAD 未变，必须自动退回 WAIT_MR_APPROVAL（闸门 B）而不是死锁在 FAILED(deliver)
    assert t_after["status"] == TaskStatus.WAIT_MR_APPROVAL.value
    assert t_after["current_stage"] == "draft_mr"
    assert any(e["event_type"] == "DELIVER_PRECOMMIT_BLOCKED" for e in db.list_events(tid))

    # 若任务历史残留 FAILED + current_stage=deliver，调用 retry_from_stage("deliver") 同样安全退回闸门 B
    db.update_task(tid, status=TaskStatus.FAILED.value, current_stage="deliver", error_message="old err")
    runner.retry_from_stage(tid, stage="deliver", sync=True)
    t_retried = db.get_task(tid)
    assert t_retried["status"] == TaskStatus.WAIT_MR_APPROVAL.value
    assert t_retried["current_stage"] == "draft_mr"

    # Proof of Work：当 mr-draft.json 存在残余 whitespace_check_error 时标红
    ws.write_mr_draft({"whitespace_check_error": "foo.java:12: space before tab in indent."})
    pow_res = evaluate_proof_of_work(t_retried, ws)
    assert pow_res["has_blocking_issues"] is True
    assert any(it["key"] == "whitespace_check" and it["status"] == "fail" for it in pow_res["items"])


def test_stop_task_local_services_strictly_isolates_by_repo_path_and_selftest_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo_my = tmp_path / "trade_cloud5"
    repo_other = tmp_path / "trade_cloud4"
    _init_git_repo(repo_my)
    _init_git_repo(repo_other)

    stop_log = tmp_path / "stopped.log"
    fake_local_sh = tmp_path / "trade-cloud-local.sh"
    fake_local_sh.write_text(
        f"#!/usr/bin/env bash\necho \"$*\" >> {stop_log}\necho 'TRADE_CLOUD_STOPPED'\n",
        encoding="utf-8",
    )
    fake_local_sh.chmod(0o755)

    log_root = tmp_path / "trade-logs"
    (log_root / "task-task-18972").mkdir(parents=True)
    (log_root / "task-task-18972" / "wsl-runtime-state.env").write_text(
        f"SCHEMA_VERSION=1\nTRADE_ROOT={repo_my}\nTASK_ID=task-18972\n",
        encoding="utf-8",
    )
    (log_root / "task-18906").mkdir(parents=True)
    (log_root / "task-18906" / "wsl-runtime-state.env").write_text(
        f"SCHEMA_VERSION=1\nTRADE_ROOT={repo_other}\nTASK_ID=18906\n",
        encoding="utf-8",
    )

    cfg, db, runner, _ws, task = _make_runner_env(tmp_path, repo_my)
    cfg.paths.trade_cloud_local_script = str(fake_local_sh)
    monkeypatch.setenv("TRADE_LOG_ROOT", str(log_root))

    # 仅允许停 trade_cloud5 (task-18972)，绝不能停 trade_cloud4 (18906)
    stopped = stop_task_local_services(cfg, task=task, repo_path=repo_my)
    assert stopped == ["trade-cloud-local.sh(task=task-18972)"]
    lines = stop_log.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    assert "task-18972" in lines[0] and "18906" not in lines[0]

    # 验证 _stage_selftest 即使引擎超时/失败，finally 也一定会释放本槽位服务
    stop_log.write_text("", encoding="utf-8")

    def failing_selftest_ai(*args: Any, **kwargs: Any) -> EngineResult:
        return EngineResult(
            exit_code=124,
            output_text="",
            command_display="agy ...",
            log_path=str(tmp_path / "st.log"),
            error_summary="模拟自测超时",
        )

    monkeypatch.setattr(runner_mod, "run_engine", failing_selftest_ai)
    with pytest.raises(RuntimeError):
        runner._stage_selftest(task["id"])

    assert "task-18972" in stop_log.read_text(encoding="utf-8")
    assert any(e["event_type"] == "SELFTEST_SERVICES_STOPPED" for e in db.list_events(task["id"]))


def _fake_service_env(tmp_path: Path, repo: Path, other: Path) -> tuple[Path, Path, Path]:
    """仿真停止脚本和协调器：状态文件归属不符就拒绝停止，停掉后协调器输出空闲文本。"""
    held = tmp_path / "held.json"
    held.write_text(json.dumps({"mode": "run", "reservations": [
        {"workdir": str(repo), "units": ["trade-task-bug-1-lms.service"]}]}), encoding="utf-8")
    queue = tmp_path / "build-queue.sh"
    queue.write_text(f'if [ -f {held} ]; then cat {held}; else echo "build-queue: idle"; fi\n', encoding="utf-8")
    stop = tmp_path / "trade-cloud-local.sh"
    stop.write_text(
        'state="$TRADE_LOG_ROOT/task-$5/wsl-runtime-state.env"\n'
        'grep -qx "TRADE_ROOT=$3" "$state" || { echo "runtime state belongs to another worktree" >&2; exit 1; }\n'
        f'rm -f {held} "$state"; echo TRADE_CLOUD_STOPPED\n', encoding="utf-8")
    log_root = tmp_path / "trade-logs"
    stale = log_root / "task-bug-1" / "wsl-runtime-state.env"
    stale.parent.mkdir(parents=True)
    stale.write_text(f"TRADE_ROOT={other}\nTASK_ID=bug-1\n", encoding="utf-8")
    return stop, queue, log_root


@pytest.mark.parametrize("custom_dir", ["below", "elsewhere", ""])
def test_selftest_cleanup_finds_custom_log_dir_or_reports_unstopped_services(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest, custom_dir: str
) -> None:
    repo, other = tmp_path / "trade_cloud2", tmp_path / "trade_cloud3"
    _init_git_repo(repo)
    _init_git_repo(other)
    stop, queue, log_root = _fake_service_env(tmp_path, repo, other)
    stale = log_root / "task-bug-1" / "wsl-runtime-state.env"
    if custom_dir:  # 自测换了日志目录，默认目录里只剩别的仓库的同名旧状态
        root = log_root / "selftest-1224" if custom_dir == "below" else tmp_path / "st-logs"
        state = root / "task-bug-1" / "wsl-runtime-state.env"
        state.parent.mkdir(parents=True)
        state.write_text(f"TRADE_ROOT={repo}\nTASK_ID=bug-1\n", encoding="utf-8")
    if custom_dir == "elsewhere":  # 不在默认目录下，只能从运行中的进程反查
        with (state.parent / "lms.log").open("w") as log:
            service = subprocess.Popen(["sleep", "60"], stdout=log)
        request.addfinalizer(lambda: (service.kill(), service.wait()))
        held = tmp_path / "held.json"
        held.write_text(json.dumps({**json.loads(held.read_text()), "active_units": [
            {"unit": "trade-task-bug-1-lms.service", "task_id": "bug-1", "pid": service.pid}]}))
    cfg, db, runner, _ws, task = _make_runner_env(tmp_path, repo)
    cfg.paths.trade_cloud_local_script = str(stop)
    cfg.paths.build_queue_script = str(queue)
    monkeypatch.setenv("TRADE_LOG_ROOT", str(log_root))
    sent: list[str] = []
    monkeypatch.setattr(runner, "_notify", lambda _tid, text: sent.append(text))
    monkeypatch.setattr(runner_mod, "run_engine", lambda *a, **kw: EngineResult(
        exit_code=124, output_text="", command_display="x", log_path=str(tmp_path / "st.log"), error_summary="超时"))
    with pytest.raises(RuntimeError):
        runner._stage_selftest(task["id"])

    events = {e["event_type"]: e["message"] for e in db.list_events(task["id"])}
    warned = [t for t in sent if "本地服务未停止" in t]
    assert stale.exists()  # 别的仓库的状态文件始终不动
    if custom_dir:
        assert "SELFTEST_SERVICES_STOPPED" in events and "SELFTEST_SERVICES_STOP_WARN" not in events
        assert warned == [] and query_build_queue_status(cfg) == {"mode": "idle"}
    else:
        assert "SELFTEST_SERVICES_STOPPED" not in events and len(warned) == 1
        assert "bug-1" in events["SELFTEST_SERVICES_STOP_WARN"]
        assert "another worktree" in events["SELFTEST_SERVICES_STOP_WARN"]


def test_every_coding_round_is_told_not_to_compile_or_block_on_the_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _cfg, _db, runner, ws, task = _make_runner_env(tmp_path, repo)
    ws.write_text(ws.plan_path, "# 方案\n")
    prompts: list[str] = []

    def fake_engine(*args: Any, **kwargs: Any) -> EngineResult:
        prompts.append(kwargs["prompt"])
        return EngineResult(exit_code=0, output_text="已改完\nIMPL_STATUS: COMPLETE\nTEST_DATA_DELTA: NONE",
                            command_display="x", log_path=str(tmp_path / "i.log"))

    monkeypatch.setattr(runner_mod, "run_engine", fake_engine)
    runner._stage_implement(task["id"], resume_prompt="按 MR 评审意见修复", skip_branch_prepare=True)
    assert "按 MR 评审意见修复" in prompts[0]
    assert "编译和单测由流水台在本阶段结束后统一执行" in prompts[0]
    assert "构建锁被占用而写 PARTIAL 或 BLOCKED" in prompts[0]


@pytest.mark.parametrize("round_args", [
    {},
    {"resume_prompt": "按 MR 评审意见修复", "fresh_session": True, "skip_branch_prepare": True},
    {"resume_prompt": "补一个判空", "skip_branch_prepare": True},
], ids=["first", "fresh_fix", "resume_fix"])
def test_every_coding_round_is_told_to_complete_comments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, round_args: Dict[str, Any]
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _cfg, _db, runner, ws, task = _make_runner_env(tmp_path, repo)
    ws.write_text(ws.plan_path, "# 方案\n")
    monkeypatch.setattr(runner._data_prep, "start_on_implement", lambda *a, **kw: None)
    monkeypatch.setattr(runner, "_ensure_bound_repos_for_implement", lambda tid, **kw: (
        runner.db.get_task(tid), [{"repo_slot": "trade_cloud5", "repo_path": str(repo), "project": "trade_cloud"}]))
    prompts: list[str] = []

    def fake_engine(*args: Any, **kwargs: Any) -> EngineResult:
        prompts.append(kwargs["prompt"])
        return EngineResult(exit_code=0, output_text="已改完\nIMPL_STATUS: COMPLETE\nTEST_DATA_DELTA: NONE",
                            command_display="x", log_path=str(tmp_path / "i.log"))

    monkeypatch.setattr(runner_mod, "run_engine", fake_engine)
    runner._stage_implement(task["id"], **round_args)
    assert len(prompts) == 1 and prompts[0].count(CODE_COMMENT_RULE) == 1


def test_build_test_waits_for_run_lock_release_without_consuming_autofix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo_dir = tmp_path / "repo"
    _init_git_repo(repo_dir)
    cfg, db, runner, _ws, task = _make_runner_env(
        tmp_path, repo_dir, build_lock_wait_timeout_min=30, build_lock_poll_sec=10
    )
    tid = task["id"]

    gate_calls = {"n": 0}
    status_seq = [
        {"mode": "run", "task_ids": ["18906"]},
        {"mode": "run", "task_ids": ["18906"]},
        {"mode": "idle", "task_ids": []},
    ]

    def fake_gate(*args: Any, **kwargs: Any) -> BuildTestGateResult:
        gate_calls["n"] += 1
        if gate_calls["n"] == 1:
            return BuildTestGateResult(
                passed=False,
                skipped=False,
                command_display="build-queue.sh run ...",
                exit_code=3,
                summary="全局构建锁冲突：任务 #18906 正在占用 RUN 租约",
                output_tail="EXIT=3",
                report_markdown="# BLOCKED\n",
                resource_blocked=True,
                holder_task_id="18906",
                holder_services="trade-task-18906-lms.service",
            )
        return BuildTestGateResult(
            passed=True,
            skipped=False,
            command_display="build-queue.sh run ...",
            exit_code=0,
            tests_run=12,
            summary="编译与单测通过（Tests run=12）",
            output_tail="BUILD SUCCESS",
            report_markdown="# 编译与单测硬门禁报告\n- 结论：**PASS 通过**\n",
        )

    fake_now = {"t": 100.0}

    def fake_wait(_task_id: int, sec: float) -> bool:
        fake_now["t"] += sec
        return False

    monkeypatch.setattr(runner_mod, "run_build_and_test_gate", fake_gate)
    monkeypatch.setattr(
        runner_mod,
        "query_build_queue_status",
        lambda _cfg: status_seq.pop(0) if status_seq else {"mode": "idle"},
    )
    monkeypatch.setattr(runner, "_clock", lambda: fake_now["t"])
    monkeypatch.setattr(runner, "_wait_or_cancelled", fake_wait)
    monkeypatch.setattr(
        runner_mod,
        "run_engine",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("不得消耗 AI 自动修复轮次")),
    )

    runner._stage_build_test_with_autofix(tid)
    assert gate_calls["n"] == 2
    ev_types = [e["event_type"] for e in db.list_events(tid)]
    assert "BUILD_TEST_WAITING_LOCK" in ev_types
    assert "BUILD_TEST_LOCK_RELEASED" in ev_types
    assert "BUILD_TEST_PASSED" in ev_types


def test_review_decision_and_mr_fix_can_switch_selftest_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo_dir = tmp_path / "repo"
    _init_git_repo(repo_dir)
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "api.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
        ),
    )
    app = create_app(cfg)
    client = TestClient(app)
    ctx = app.state.ctx

    ws = TaskWorkspace(cfg.paths.agent_workspace_root, tmp_path / "ws" / "tasks" / "18999-切换自测模式")
    ws.docs_dir.mkdir(parents=True, exist_ok=True)
    task = ctx.db.create_task(
        zentao_id="18999",
        item_type="task",
        zentao_url="",
        title="切换自测模式",
        project="trade_cloud",
        user_notes="",
        selftest_mode="auto_local",
        test_command="",
    )
    tid = task["id"]
    ctx.db.update_task(
        tid,
        status=TaskStatus.WAIT_REVIEW_DECISION.value,
        current_stage="review",
        repo_path=str(repo_dir),
        workspace_dir=str(ws.dir),
    )
    monkeypatch.setattr(ctx.runner, "handle_review_decision", lambda *a, **kw: None)
    r1 = client.post(
        f"/api/tasks/{tid}/review-decision",
        json={"decision": "fix", "note": "仅补注释", "selftest_mode": "unit_only"},
    )
    assert r1.status_code == 200
    assert ctx.db.get_task(tid)["selftest_mode"] == "unit_only"

    ctx.db.update_task(
        tid,
        status=TaskStatus.DELIVERED.value,
        current_stage="deliver",
        selftest_mode="auto_local",
        extra_context={
            "mr_watch": {
                "enabled": True,
                "pending_comments": [
                    {"note_id": 1001, "mr_iid": 1, "author": "reviewer", "body": "补一行注释"}
                ],
                "handled_comments": [],
                "fix_rounds": 0,
            }
        },
    )
    monkeypatch.setattr(ctx.runner, "fix_mr_comments", lambda *a, **kw: None)
    r2 = client.post(
        f"/api/tasks/{tid}/mr-watch/fix",
        json={"note_ids": [1001], "selftest_mode": "unit_only"},
    )
    assert r2.status_code == 200
    assert ctx.db.get_task(tid)["selftest_mode"] == "unit_only"
