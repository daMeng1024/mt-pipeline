"""全项目详细时间点（YYYY-MM-DD HH:MM:SS）与阶段报告更新时间确定性注入测试。"""

from __future__ import annotations

import re
from pathlib import Path
from unittest.mock import MagicMock

from mt_pipeline.config import AppConfig
from mt_pipeline.db import Database
from mt_pipeline.dingtalk_bot import DingTalkControlPoller
from mt_pipeline.engines import _ts as engine_ts
from mt_pipeline.gates import parse_review_verdict
from mt_pipeline.mr_watch import parse_mr_triage_markdown
from mt_pipeline.prompts import build_analyze_prompt, build_plan_chat_resume_prompt
from mt_pipeline.selftest_data_prep import extract_test_data_delta
from mt_pipeline.trace import _ts as trace_ts
from mt_pipeline.workspace import TaskWorkspace, stamp_markdown_updated_at

FULL_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")


def test_trace_and_engine_ts_include_full_date_and_time() -> None:
    assert FULL_TS_RE.match(trace_ts())
    assert FULL_TS_RE.match(engine_ts())


def test_stamp_markdown_updated_at_idempotent_and_parser_compatible() -> None:
    # 1. Markdown 标题首行：插在标题紧下方，多次更新幂等覆盖不叠加
    doc1 = stamp_markdown_updated_at("# 实施方案\n\n## 1. 摘要\n正文\n", "2026-12-21 09:30:01")
    assert doc1.splitlines()[0] == "# 实施方案"
    assert "> 更新时间：2026-12-21 09:30:01" in doc1

    doc2 = stamp_markdown_updated_at(doc1, "2026-12-21 10:15:59")
    assert doc2.count("更新时间：") == 1
    assert "> 更新时间：2026-12-21 10:15:59" in doc2
    assert "09:30:01" not in doc2

    # 2. code-review.md 首行结论标签兼容性
    rev_raw = "PASS\n\n## 需求覆盖对照\n- [已覆盖] 货件列表展示\n\n## 代码审查问题清单\n无\n"
    rev_stamped = stamp_markdown_updated_at(rev_raw, "2026-12-21 10:20:00")
    assert rev_stamped.splitlines()[0] == "PASS"
    verdict = parse_review_verdict(rev_stamped)
    assert verdict.verdict == "PASS"
    assert not verdict.needs_decision

    # 3. implement-report.md 末尾 TEST_DATA_DELTA 提取兼容性
    impl_raw = "# 编码实现报告\n\n- 修改 FooService.java\n\nTEST_DATA_DELTA: 新增 US低价 站点测试货件\n"
    impl_stamped = stamp_markdown_updated_at(impl_raw, "2026-12-21 10:21:00")
    assert extract_test_data_delta(impl_stamped) == "新增 US低价 站点测试货件"

    # 4. mr-triage.md 末尾 JSON 分流块解析兼容性
    triage_raw = (
        "### 1. 核实结论总览\n- 1. [建议改] 判空补齐\n\n"
        "```mr-triage-json\n"
        '{"items": [{"index": 1, "note_id": 8801, "decision": "fix", "summary": "补判空"}]}\n'
        "```\n"
    )
    triage_stamped = stamp_markdown_updated_at(triage_raw, "2026-12-21 10:22:00")
    parsed_triage = parse_mr_triage_markdown(
        triage_stamped, comments=[{"note_id": 8801, "body": "请补判空"}]
    )
    assert parsed_triage[8801]["decision"] == "fix"


def test_workspace_stamps_only_stage_reports_not_git_mr_payloads(tmp_path: Path) -> None:
    ws = TaskWorkspace.ensure(
        tmp_path,
        zentao_id="18980",
        title="FBA Prime 时间采集",
        project="trade_cloud",
        branch="feature/mengtian/task-18980",
    )
    report_paths = [
        ws.zentao_md_path,
        ws.requirement_path,
        ws.plan_path,
        ws.implement_report_path,
        ws.build_test_report_path,
        ws.selftest_data_path,
        ws.selftest_report_path,
        ws.review_report_path,
        ws.mr_triage_path,
        ws.mr_draft_md_path,
        ws.master_release_md_path,
    ]
    for p in report_paths:
        ws.write_text(p, f"# {p.name}\n\n内容\n", updated_at="2026-12-21 10:05:06")
        saved = ws.read_text(p)
        assert "> 更新时间：2026-12-21 10:05:06" in saved, f"{p.name} 未自动注入更新时间"

    # MR 描述、Commit、禅道备注、README.md 绝不能被注入 `> 更新时间：`
    ws.write_mr_draft(
        {
            "commit_message": "feat(#18980): FBA预计时间采集",
            "mr_title": "feat(#18980): FBA预计时间采集",
            "mr_description": "## 变更内容\n- 新增两个预计时间字段",
            "zentao_note": "【需人工处理】\n无\n【测试】\n通过\n【MR】\ndev：x",
        }
    )
    assert "更新时间：" not in ws.read_text(ws.mr_desc_path)
    assert "更新时间：" not in ws.read_text(ws.mr_commit_path)
    assert "更新时间：" not in ws.read_text(ws.zentao_note_path)
    assert "更新时间：" not in ws.read_text(ws.readme_path)
    assert "> 更新时间：" in ws.read_text(ws.mr_draft_md_path)


def test_analyze_and_resume_prompts_inject_exact_timestamps(tmp_path: Path) -> None:
    cfg = AppConfig()
    ws = TaskWorkspace.ensure(
        tmp_path,
        zentao_id="18980",
        title="FBA Prime 时间采集",
        project="trade_cloud",
    )
    ws.write_text(ws.zentao_md_path, "# 需求\n正文")
    task = {
        "item_type": "task",
        "zentao_id": "18980",
        "zentao_url": "https://zentao.example.com/zentao/task-view-18980.html",
        "title": "FBA Prime 时间采集",
        "project": "trade_cloud",
    }

    p_analyze = build_analyze_prompt(
        config=cfg,
        task=task,
        workspace=ws,
        repo_path=tmp_path,
        feedback="走 Feign 批量回写",
        feedback_at="2026-12-21 09:10:42",
    )
    assert "2026-12-21 09:10:42" in p_analyze
    assert "YYYY-MM-DD HH:MM:SS" in p_analyze

    p_resume = build_plan_chat_resume_prompt(
        workspace=ws,
        user_message="第一次写入也记日志",
        message_at="2026-12-21 09:32:18",
        history_messages=[
            {
                "stage": "analyze",
                "role": "user",
                "created_at": "2026-12-18 17:59:24",
                "content": "需求按 3 步做",
            }
        ],
    )
    assert "时间：2026-12-21 09:32:18" in p_resume
    assert "[2026-12-18 17:59:24]" in p_resume
    assert "YYYY-MM-DD HH:MM:SS" in p_resume


def test_dingtalk_status_card_keeps_full_event_timestamp(tmp_path: Path) -> None:
    cfg = AppConfig()
    db = Database(tmp_path / "test.db")
    created_task = db.create_task(
        zentao_id="18980",
        item_type="task",
        zentao_url="https://zentao.example.com/task-view-18980.html",
        title="测试单",
        project="trade_cloud",
        selftest_mode="unit_only",
    )
    tid = int(created_task["id"])
    db.add_event(tid, "WAIT_PLAN_APPROVAL", "方案已生成")
    ev = db.list_events(tid, limit=1)[0]
    assert FULL_TS_RE.match(ev["created_at"])

    runner = MagicMock()
    runner.is_running.return_value = False
    runner.resolve_stage_engine.return_value = MagicMock(engine="claude")
    bot = DingTalkControlPoller(
        cfg, db, runner, MagicMock(), MagicMock(), MagicMock()
    )
    status_card = bot._cmd_task_status(db.get_task(tid))
    assert f"[{ev['created_at']}]" in status_card
