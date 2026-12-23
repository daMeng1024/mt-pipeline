"""历史审查格式、编码完成度与自测实证的回归样本（去除业务正文）。"""
import os

import pytest

from mt_pipeline.gates import parse_review_verdict
from mt_pipeline.prompts import build_retest_context
from mt_pipeline.rework import Snapshot, retest_scope
from mt_pipeline.selftest_progress import init_progress, prepare_resume_progress, set_item
from mt_pipeline.stage_results import (
    implementation_result,
    pending_schema_files,
    selftest_proof,
    selftest_result,
)
from mt_pipeline.workspace import TaskWorkspace


@pytest.fixture
def ws(tmp_path):
    return TaskWorkspace(tmp_path, tmp_path / "task")


@pytest.mark.parametrize(("report", "verdict"), [
    ("NEEDS_FIX\n# 推送前独立审查\n[P1 高风险] 兼容性缺陷", "NEEDS_FIX"),  # 68
    ("PASS_WITH_NOTES\n# 推送前独立审查\n[P1 高风险] 需关注", "PASS_WITH_NOTES"),  # 87
    ("PASS_WITH_NOTES\n# 审查\n**[P0 阻断]** 无。", "PASS_WITH_NOTES"),  # 132
    ("PASS_WITH_NOTES\n# 审查\n[P2 建议] 简化", "PASS_WITH_NOTES"),  # 137
    ('```review-verdict\n{"verdict":"PASS"}\n```', "PASS"),
    ('PASS\n[P0 阻断] 丢失更新\n```review-verdict\n{"verdict":"PASS"}\n```', "NEEDS_FIX"),
    ('PASS\n```review-verdict\n{"verdict":"NEEDS_FIX"}\n```', "NEEDS_FIX"),
    ("PASS\n```review-verdict\n{", "NEEDS_FIX"),
    ("复述模板 PASS / NEEDS_FIX，尚未读取 diff", "NEEDS_FIX"),
    ("审查被中断", "NEEDS_FIX"),
])
def test_review_conclusion(report, verdict):
    result = parse_review_verdict(report)
    assert result.verdict == verdict
    assert result.needs_decision == (verdict == "NEEDS_FIX")


def test_only_last_implementation_result_counts():
    assert implementation_result("IMPL_STATUS: COMPLETE\n新的未完成报告")[0] == "BLOCKED"
    assert implementation_result("IMPL_STATUS: PARTIAL")[0] == "BLOCKED"
    assert implementation_result("IMPL_STATUS: COMPLETE\n\nTEST_DATA_DELTA: NONE") == ("COMPLETE", "")
    assert implementation_result("IMPL_STATUS: COMPLETE\nIMPL_STATUS: PARTIAL | 补导出") == ("PARTIAL", "补导出")


def test_all_skipped_reopens_retryable_items_and_drops_old_evidence(ws):
    path = ws.selftest_progress_path
    init_progress(path, [{"id": str(i)} for i in range(14)])
    for i in range(14):
        set_item(path, str(i), "skip", "预算不足" if i else "外部接口未授权", evidence=["old.jpg"])
    assert selftest_result(ws, "未执行，见证据截图")[0] == "fail"
    resumed = prepare_resume_progress(path)
    excluded, *todo = resumed["items"]
    assert excluded["status"] == "skip"
    assert len(todo) == 13 and all(it["status"] == "todo" and not it["evidence"] for it in todo)


def test_evidence_must_belong_to_current_run(ws):
    path = ws.selftest_progress_path
    ws.evidence_dir.mkdir(exist_ok=True, parents=True)
    proof = ws.evidence_dir / "ok.jpg"
    proof.write_bytes(b"mock")
    os.utime(proof, (1, 1))
    assert selftest_proof({}, ws)[0] == "fail"
    set_item(path, "0.1", "pass", "服务就绪")
    ws.write_text(ws.selftest_report_path, "见截图 evidence/ok.jpg")
    set_item(path, "1.1", "skip", "测试库未就绪")
    assert selftest_proof({}, ws)[0] == "fail"
    set_item(path, "1.1", "pass", "回填成功", evidence=["ok.jpg"])
    assert selftest_proof({}, ws)[0] == "warn"
    proof.write_bytes(b"mock-new")
    assert selftest_proof({}, ws)[0] == "pass"
    set_item(path, "1.2", "fail", "另一场景失败")
    assert selftest_proof({}, ws)[0] == "fail"
    set_item(path, "1.2", "skip", "缺数据")
    assert selftest_proof({}, ws)[0] == "warn"
    set_item(path, "1.2", "doing")
    assert selftest_proof({}, ws)[0] == "fail"
    set_item(path, "1.2", "pass")
    os.utime(ws.selftest_report_path, (1, 1))
    assert selftest_proof({}, ws)[0] == "fail"


def test_ddl_requires_readonly_confirmation_in_addition_to_business_pass(ws):
    root = ws.sql_pending_dir
    (root / "空.sql").write_text("-- ALTER TABLE t DROP COLUMN c;\nSELECT 'CREATE TABLE';")
    (root / "rollback.sql").write_text("DROP TABLE t")
    (root / "测试库.sql").write_text("/* 本次需求 */ ALTER TABLE t ADD c INT;")
    assert pending_schema_files(ws) == ["测试库.sql"]
    path = ws.selftest_progress_path
    set_item(path, "1.1", "pass")
    assert selftest_result(ws, "已验证", require_schema=True)[0] == "fail"
    set_item(path, "0.ddl", "pass", "已核对字段")
    assert selftest_result(ws, "已验证", require_schema=True)[0] == "pass"
    assert (root / "测试库.sql").read_text().endswith("ADD c INT;")


def test_resume_needs_business_checklist_and_unchanged_implementation(ws):
    path = ws.selftest_progress_path
    set_item(path, "0.ddl", "fail", "缺少字段")
    assert prepare_resume_progress(path) is None
    set_item(path, "1.1", "pass")
    ws.write_text(ws.implement_report_path, "新一轮代码")
    later = path.stat().st_mtime + 10
    os.utime(ws.implement_report_path, (later, later))
    assert prepare_resume_progress(path, implementation=ws.implement_report_path) is None
    ws.write_text(ws.selftest_report_path, "traceUUID=stale")
    assert selftest_proof({}, ws)[0] == "fail"


@pytest.mark.parametrize(("target", "files", "passed"), [
    ("调整文案", ["src/Order.vue", "src/Service.java"], True),
    ("库存展示", ["src/order.js"], True),
    ("调整文案", ["src/shared/msg.ts"], True),
    ("状态流转展示", ["src/order.js"], True),
    ("调整文案", [], True),
    ("修复表单回填", ["order.jsp"], False),
])
def test_no_narrowing_when_risky_or_missing_baseline(target, files, passed):
    before = Snapshot({}, {f"web::{f}": b"old" for f in files}, {}, "old") if files else None
    after = Snapshot({}, {f"web::{f}": b"new" for f in files}, {}, "new") if files else None
    policy = retest_scope(before, after, baseline="old" if passed else "", cases=[{"id": "1.1"}],
                          target=target, report="RETEST_CASES: 1.1")
    assert policy["scope"] == "full"
    prompt = build_retest_context({"extra_context": {"retest": policy}}, resume=False)
    assert "完整回归：" in prompt and "定向回归：" not in prompt
