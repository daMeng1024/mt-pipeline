"""自测「按打卡续期」超时策略与断点续测集成测试。"""

from __future__ import annotations

import os
from pathlib import Path

from mt_pipeline.config import AppConfig, ProjectHarnessConfig
from mt_pipeline.prompts import PDA_DEVICE_RULE, build_selftest_prompt, build_selftest_resume_prompt
from mt_pipeline.selftest_progress import init_progress, load_progress, prepare_resume_progress, set_item
from mt_pipeline.selftest_timeout import SelftestTimeoutPolicy
from mt_pipeline.stage_results import assess_selftest
from mt_pipeline.workspace import TaskWorkspace


class _Clock:
    def __init__(self, t: float) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def _touch(f: Path, ts: float) -> None:
    os.utime(f, (ts, ts))


def test_timeout_policy_renews_on_checkpoint_and_alerts_hourly(tmp_path):
    prog = tmp_path / "selftest-progress.json"
    rep = tmp_path / "selftest-report.md"
    clock = _Clock(10_000.0)
    long_alerts = []
    pol = SelftestTimeoutPolicy(
        prog,
        idle_kill_min=15,
        long_run_alert_min=60,
        report_path=rep,
        on_long_run=lambda mins, s: long_alerts.append((mins, s["done"])),
        clock=clock,
    )

    # 启动后 14 分钟未打卡：不终止
    clock.t = 10_000 + 14 * 60
    assert pol(14 * 60) is None

    # 持续每 10 分钟打卡一次，跑过 30 分钟和 65 分钟都不被杀，满 60 分钟告警一次
    init_progress(prog, [{"id": "1.1", "scenario": "S", "title": "A"}, {"id": "2.1", "scenario": "S", "title": "B"}])
    for step_min in (14, 24, 34, 44, 54, 64):
        _touch(prog, 10_000 + step_min * 60)
        clock.t = 10_000 + (step_min + 1) * 60
        assert pol((step_min + 1) * 60) is None
    assert long_alerts == [(60, 0)]

    # 同一轮不再重复告警；但停滞满 15 分钟后判定卡住终止
    set_item(prog, "1.1", "pass", "ok")
    _touch(prog, 10_000 + 65 * 60)
    clock.t = 10_000 + 80 * 60
    reason = pol(80 * 60)
    assert reason is not None and "15 分钟" in reason and "1/2" in reason


def test_timeout_policy_resume_ignores_stale_mtime_and_counts_report_write(tmp_path):
    prog = tmp_path / "selftest-progress.json"
    rep = tmp_path / "selftest-report.md"
    init_progress(prog, [{"id": "1.1", "scenario": "S", "title": "A"}])
    set_item(prog, "1.1", "pass", "ok")
    # 上一轮遗留文件的 mtime 比本轮启动早 1 小时，本轮刚启动不能误杀
    _touch(prog, 5_000.0)
    clock = _Clock(10_000.0)
    pol = SelftestTimeoutPolicy(prog, idle_kill_min=15, report_path=rep, clock=clock)
    clock.t = 10_000 + 10 * 60
    assert pol(10 * 60) is None

    # 第 12 分钟落盘最终报告，续期生效
    rep.write_text("# report\n", encoding="utf-8")
    _touch(rep, 10_000 + 12 * 60)
    clock.t = 10_000 + 20 * 60
    assert pol(20 * 60) is None


def test_build_selftest_resume_prompt_lists_only_remaining_todo(tmp_path):
    cfg = AppConfig()
    ws = TaskWorkspace.ensure(tmp_path, zentao_id="18972", title="配货包装", project="trade_cloud")
    init_progress(
        ws.selftest_progress_path,
        [
            {"id": "1.1", "scenario": "自动包装", "title": "默认数封顶"},
            {"id": "2.1", "scenario": "改数量", "title": "等于入库数不自动结束"},
        ],
    )
    set_item(ws.selftest_progress_path, "1.1", "pass", "封顶=1", evidence=["07.jpg"])
    set_item(ws.selftest_progress_path, "2.1", "doing", "测到一半超时")
    resumed = prepare_resume_progress(ws.selftest_progress_path)
    assert resumed is not None

    p = build_selftest_resume_prompt(
        config=cfg,
        task={"zentao_id": "18972", "item_type": "task", "project": "trade_cloud", "branch_name": "feat/18972"},
        workspace=ws,
        repo_path=tmp_path,
        progress_data=resumed,
        feedback="只跑 2.1",
        is_same_session=False,
    )
    assert "已完成 1/2 项，剩余 1 项待补测" in p
    assert "[PASS] [1.1]" in p
    assert "[TODO] [2.1]" in p
    assert "严禁执行 `selftest_progress.py init`" in p
    assert "只跑 2.1" in p


def test_resume_existing_session_refreshes_print_build_rules(tmp_path):
    project = "epean_trade_print"
    cfg = AppConfig(projects={project: ProjectHarnessConfig(rules=["print 直接构建，不申请构建锁"])})
    ws = TaskWorkspace.ensure(tmp_path, zentao_id="20444", title="打印插件", project=project)
    prompt = build_selftest_resume_prompt(
        config=cfg, task={"zentao_id": "20444", "item_type": "bug", "project": project},
        workspace=ws, repo_path=tmp_path, progress_data={"items": []},
        feedback="", is_same_session=True,
    )
    assert prompt.count("print 直接构建，不申请构建锁") == 1


def test_dt40_pass_lets_dt50_item_skip_and_leave_selftest(tmp_path):
    ws = TaskWorkspace.ensure(tmp_path, zentao_id="20394", title="报错展示", project="trade_cloud")
    cases = [
        {"id": "1.1", "scenario": "主流程", "title": "保存成功"},
        {"id": "8.1", "scenario": "DT40 报错展示", "title": "长提示完整可读"},
        {"id": "8.2", "scenario": "DT50 报错展示", "title": "长提示完整可读"},
    ]
    path = ws.selftest_progress_path
    init_progress(path, cases)
    set_item(path, "1.1", "pass", "ok")
    set_item(path, "8.1", "blocked", "DT40 未连接")
    set_item(path, "8.2", "blocked", "未授权装包")
    resumed = prepare_resume_progress(path, required=cases)
    assert [i["id"] for i in resumed["items"] if i["status"] == "todo"] == ["8.1", "8.2"]
    task = {"zentao_id": "20394", "item_type": "bug", "title": "报错展示", "project": "trade_cloud"}
    common = {"config": AppConfig(), "task": task, "workspace": ws, "repo_path": tmp_path}
    assert PDA_DEVICE_RULE in build_selftest_resume_prompt(progress_data=resumed, **common)
    assert PDA_DEVICE_RULE in build_selftest_prompt(**common)

    # 规则要求的说明必须让自测放行，再次续测时也不会把 DT50 重新打开
    note = "明确排除：DT40 已覆盖"
    assert note in PDA_DEVICE_RULE
    set_item(path, "8.1", "pass", "提示完整")
    set_item(path, "8.2", "skip", note)
    gate = assess_selftest(load_progress(path), "报告", cases)
    assert gate["status"] == "warn" and "key_skipped" not in gate
    again = prepare_resume_progress(path, required=cases)
    assert all(i["status"] != "todo" for i in again["items"])
