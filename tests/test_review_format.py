"""审查报告固定格式：程序只读 review-verdict 的 issues，正文怎么写都不影响判断。"""
import json
import re

import pytest

from mt_pipeline.config import AppConfig
from mt_pipeline.gates import parse_review_verdict
from mt_pipeline.prompts import build_review_prompt
from mt_pipeline.workspace import TaskWorkspace

BODY = """> 未发现 `[P0 阻断]` 或 `[P1 高风险]` 缺陷
## 上轮问题核对
- `[P1 高风险]` 旧页面误删新箱：已解决
- 第 7 条 `[偏离]`：已解决
## 需求覆盖对照
- 本轮没有 [缺失]，也没有 [P0] 问题
"""


def issue(level="P2", source="本次新增", title="清理临时单测", file=""):
    return {"level": level, "source": source, "title": title, "file": file}


def report(issues, verdict="PASS_WITH_NOTES", first=None):
    data = json.dumps({"verdict": verdict, "issues": issues}, ensure_ascii=False)
    return f"{first or verdict}\n{BODY}```review-verdict\n{data}\n```\n"


def parse(text):
    return parse_review_verdict(text, require_issues=True)


def test_body_labels_are_never_counted():
    result = parse(report([issue(file="A.java:3")]))
    assert (result.verdict, result.needs_decision) == ("PASS_WITH_NOTES", False)
    assert result.issues == ["[P2] [本次新增] 清理临时单测（A.java:3）"]
    assert parse(report([], "PASS")).verdict == "PASS"
    # P1 只提示不阻断，结论写 PASS 时改为有备注
    assert parse(report([issue("P1")], "PASS")).verdict == "PASS_WITH_NOTES"


@pytest.mark.parametrize("row", [
    issue("P0"), issue("需求缺失"), issue("越界"), issue("P2", "历史关联"),
])
def test_blocking_issue_overrides_pass(row):
    result = parse(report([issue(), row], "PASS_WITH_NOTES"))
    assert result.verdict == "NEEDS_FIX" and result.needs_decision
    assert len(result.issues) == 2
    assert not all(i.startswith("[P2]") for i in result.issues)  # 页面默认勾选阻断项


@pytest.mark.parametrize("text", [
    report([issue("P3")]),
    report([issue(source="上轮")]),
    report([issue(title=" ")]),
    report(["清理临时单测"]),
    report({"P0": 1}),
    report([], "PASS", first="NEEDS_FIX"),
    'PASS\n```review-verdict\n{"verdict":"PASS"}\n```',
    'PASS\n```review-verdict\n{"verdict":"PASS","issues":[}\n```',
    report([], "PASS") + "补充说明",
    "PASS\n没有代码块",
])
def test_invalid_format_stops_and_says_why(text):
    result = parse(text)
    assert result.verdict == "NEEDS_FIX" and result.needs_decision
    assert result.issues[0] == result.summary and "重跑审查" in result.summary


def test_needs_fix_without_issue_still_stops():
    assert parse(report([], "NEEDS_FIX")).needs_decision


def test_old_report_without_issues_is_still_readable():
    old = '```review-verdict\n{"verdict":"PASS_WITH_NOTES"}\n```'
    result = parse_review_verdict(f"PASS_WITH_NOTES\n- [P2 建议] 改名\n{old}")
    assert not result.needs_decision and result.issues == ["[P2] 改名"]


def test_prompt_example_is_accepted_by_parser(tmp_path):
    ws = TaskWorkspace.ensure(tmp_path, zentao_id="1", title="t", project="trade_cloud")
    prompt = build_review_prompt(
        config=AppConfig(), task={"zentao_id": "1", "item_type": "bug", "title": "t", "project": "trade_cloud"},
        workspace=ws, repo_path=tmp_path, status_summary="", diff_bundle="",
    )
    example = re.search(r"(?ms)^```review-verdict\n.*?^```", prompt)[0]
    result = parse("PASS_WITH_NOTES\n" + example)
    assert result.verdict == "PASS_WITH_NOTES" and result.p2_count == 1
