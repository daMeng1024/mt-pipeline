"""只比较返工这一轮的实际差异，整个测试只读写临时仓库。"""
import subprocess

import pytest

from mt_pipeline.gates import parse_review_verdict
from mt_pipeline.rework import append_cases, external_api_notes, plan_cases, retest_scope, snapshot
from mt_pipeline.selftest_progress import init_progress, prepare_resume_progress, set_item
from mt_pipeline.stage_results import assess_selftest


PLAN = """## 5. 自测验证清单
| 编号 | 场景 | 操作与预期 |
|---|---|---|
| 1.1 | 主流程 | 提交成功 |
| 2.1 | 筛选 | 只显示匹配项 |
| 3.1 | 导出 | 记录数相符 |
## 6. 其他
| 4.1 | 忽略 | 不是验收点 |
"""


def test_freeze_original_cases_and_extend_without_replacing():
    cases = plan_cases(PLAN)
    assert [c["id"] for c in cases] == ["1.1", "2.1", "3.1"]
    with pytest.raises(ValueError, match="重复"):
        plan_cases(PLAN.replace("2.1", "1.1"))
    progress = {"items": [dict(c, status="pass") for c in cases]}
    progress["items"].extend([
        {"id": "0.1", "status": "pass"},
        {"id": "3.2", "scenario": "导出", "title": "空列表", "status": "pass"},
    ])
    assert assess_selftest(progress, "HTTP 200", cases)["status"] == "pass"
    extended = append_cases(cases, progress)
    assert len(extended) == 4 and extended[-1]["added"] and extended[:3] == cases
    assert append_cases(extended, progress) == extended
    progress["items"][1]["title"] = "替换预期"
    assert assess_selftest(progress, "报告", cases)["status"] == "blocked"
    progress["items"].pop(1)
    assert "2.1" in assess_selftest(progress, "报告", cases)["detail"]


@pytest.mark.parametrize(("statuses", "expected"), [
    (["pass", "fail", "skip"], "fail"), (["fail"], "fail"),
    (["pass", "skip"], "warn"), (["skip", "skip"], "blocked"),
    (["pass", "blocked"], "blocked"), (["pass", "doing"], "blocked"),
    (["pass", "pass"], "pass"),
])
def test_business_gate(statuses, expected):
    items = [{"id": f"{n}.1", "status": status} for n, status in enumerate(statuses, 1)]
    items.insert(0, {"id": "0.ddl", "status": "pass"})
    gate = assess_selftest({"items": items}, "报告")
    assert gate["status"] == expected
    if expected == "warn":
        assert "2.1" in gate["detail"]
        assert assess_selftest({"items": items}, "报告", failed_ids=["2.1"])["status"] == "blocked"


def test_resume_restores_missing_and_changed_items_and_keeps_valid_proof(tmp_path):
    path = tmp_path / "progress.json"
    cases = plan_cases(PLAN)
    init_progress(path, cases[:2])
    set_item(path, "1.1", "pass", evidence=["original.jpg"])
    set_item(path, "2.1", "pass", title="换成容易通过的检查", evidence=["wrong.jpg"])
    items = prepare_resume_progress(path, required=cases)["items"]
    assert [i["title"] for i in items] == [c["title"] for c in cases]
    assert [i["status"] for i in items] == ["pass", "todo", "todo"]
    assert [i["evidence"] for i in items] == [["original.jpg"], [], []]


def test_partial_budget_interruption_and_inconsistent_report_stay_in_selftest():
    progress = {"items": [{"id": "1.1", "status": "pass"}, {"id": "2.1", "status": "skip", "note": "预算不足"}]}
    assert assess_selftest(progress, "HTTP 200")["status"] == "blocked"
    progress["items"][1]["status"] = "pass"
    assert assess_selftest(progress, "- 结论：**不通过**")["status"] == "blocked"


@pytest.mark.parametrize(("issue", "blocks"), [
    ("- [P1 高风险] [历史关联] 旧页可覆盖新版本", True),
    ("- [历史关联] 重复保存", True),
    ("- [历史无关] 日志过长", False),
    ("- [P2 建议] [优化建议] 改名", False),
    ("- [已确认] 沿用旧口径", False),
    ("- [P0 阻断] [本次新增] 丢失更新", True),
    ("- [缺失] 方案已批准的导出入口", True),
    ("- [历史关联] 无", False),
])
def test_review_sources(issue, blocks):
    assert parse_review_verdict("PASS_WITH_NOTES\n" + issue).needs_decision is blocks


def test_review_recap_before_sections_is_not_this_round():
    recap = """> **上轮问题核对**
> - `[P1 高风险]` 旧页面误删新箱：**已解决**
> - 上轮第 7 条 `[偏离]`：**已解决**
> **本轮结论**：未发现 `[P0 阻断]` 或 `[P1 高风险]` 缺陷
"""
    sections = """## 需求覆盖对照
- `[已覆盖]` 改量拦截
## 改动范围核对
无
## 代码审查问题清单
### [P0 阻断]
{p0}
### [P2 建议]
1. 清理临时单测
"""
    passed = parse_review_verdict(f"PASS_WITH_NOTES\n{recap}{sections.format(p0='无')}")
    assert (passed.verdict, passed.needs_decision) == ("PASS_WITH_NOTES", False)
    assert passed.issues == ["[P2] 清理临时单测"]
    # 小节内的真实问题、报告自己的 NEEDS_FIX、缺少问题清单的报告都不能放行
    assert parse_review_verdict(f"PASS_WITH_NOTES\n{recap}{sections.format(p0='1. 丢失更新')}").p0_count == 1
    missing = sections.format(p0="无").replace("[已覆盖]", "[缺失]")
    assert parse_review_verdict(f"PASS_WITH_NOTES\n{recap}{missing}").needs_decision
    assert parse_review_verdict(f"NEEDS_FIX\n{recap}{sections.format(p0='无')}").needs_decision
    assert parse_review_verdict("PASS_WITH_NOTES\n- [P0 阻断] 丢失更新").needs_decision


@pytest.fixture
def repo(tmp_path):
    subprocess.run(["git", "init", "-q", "-b", "main", str(tmp_path)], check=True)
    (tmp_path / "Item.java").write_text("class Item {}\n")
    subprocess.run(["git", "add", "Item.java"], cwd=tmp_path, check=True)
    subprocess.run(["git", "-c", "user.email=test@example.org", "-c", "user.name=test",
                    "commit", "-qm", "fixture"], cwd=tmp_path, check=True)
    return {"repo_path": str(tmp_path), "repo_slot": "slot", "selftest_mode": "auto_local"}


def classify(before, after, target="修复筛选", report="RETEST_CASES: 2.1"):
    return retest_scope(before, after, baseline=before.fingerprint, cases=plan_cases(PLAN),
                        target=target, report=report)


def test_dirty_file_content_selects_scope_and_requires_real_baseline(repo, tmp_path):
    source = tmp_path / "Item.java"
    source.write_text("class Item { int limit = 1; }\n")
    before = snapshot(repo, [], PLAN)
    assert classify(before, snapshot(repo, [], PLAN))["scope"] == "unchanged"
    source.write_text("class Item { int limit = 2; }\n")
    after = snapshot(repo, [], PLAN)
    assert before.fingerprint != after.fingerprint
    result = classify(before, after)
    assert (result["scope"], result["ids"], result["files"]) == ("local", ["2.1"], ["slot::Item.java"])
    for report in ("", "RETEST_CASES: 9.9", "RETEST_CASES: ALL\nRETEST_CASES: 2.1",
                   "RETEST_CASES: 2.1\nTEST_DATA_DELTA: 新订单"):
        assert classify(before, after, report=report)["scope"] == "full"
    assert classify(before, after, "修复装箱并发校验")["scope"] == "full"
    assert classify(before, None)["scope"] == "full"
    assert classify(before, snapshot(repo, [], PLAN + "补充要求"))["scope"] == "full"
    source.write_text("class Item { int stock = 2; }\n")
    assert classify(before, snapshot(repo, [], PLAN))["scope"] == "full"


def test_unchanged_docs_comments_and_ambiguous_files(repo, tmp_path):
    before = snapshot(repo, [], PLAN)
    source = tmp_path / "Item.java"
    source.write_text("// 说明\nclass Item {}\n")
    (tmp_path / "README.md").write_text("说明")
    assert classify(before, snapshot(repo, [], PLAN))["scope"] == "docs"
    source.write_text("// 说明\nclass Item { int id; }\n")
    assert classify(before, snapshot(repo, [], PLAN))["scope"] == "full"
    source.unlink()
    assert classify(before, snapshot(repo, [], PLAN))["scope"] == "full"
    subprocess.run(["git", "add", "Item.java"], cwd=tmp_path, check=True)
    assert snapshot(repo, [], PLAN) is None


def test_multi_repo_unchanged_backend_does_not_expand_frontend_retest(repo, tmp_path):
    web = tmp_path.parent / (tmp_path.name + "-web")
    subprocess.run(["git", "clone", "-q", str(tmp_path), str(web)], check=True)
    task = {"extra_context": {"bound_repos": [repo, {"repo_slot": "web", "repo_path": str(web)}]}}
    (tmp_path / "Stock.java").write_text("class Stock {}")
    view = web / "Item.vue"
    view.write_text("<label>旧文案</label>")
    before = snapshot(task, [], PLAN)
    view.write_text("<label>新文案</label>")
    after = snapshot(task, [], PLAN)
    result = classify(before, after, "调整展示文案")
    assert result["files"] == ["web::Item.vue"] and result["scope"] == "ui"
    assert result["ids"] == ["1.1", "2.1"]
    view.write_text("<button @click=\"submit()\">新文案</button>")
    assert classify(before, snapshot(task, [], PLAN), "调整展示文案")["scope"] == "full"


@pytest.mark.parametrize(("line", "notes"), [
    ("⚠️ 涉及外部 API：Winit 出库单查询", ["Winit 出库单查询"]),
    ("- **⚠️ 涉及外部 API**：调用 `queryOrder`", ["调用 `queryOrder`"]),
    ("⚠ 涉及外部三方API: 虾皮面单", ["虾皮面单"]),
    ("⚠️ 涉及外部 API", ["方案未写明范围"]),
    ("⚠️ 涉及外部 API：无", []),
    ("⚠️ 涉及外部 API：不涉及。", []),
    ("⚠️ 涉及外部 API：无头件查询接口", ["无头件查询接口"]),
    ("本次不涉及外部 API", []),
])
def test_external_api_notes_only_count_marked_calls(line, notes):
    assert external_api_notes(f"## 4. 自测\n{line}\n其他说明") == notes


def test_skipped_key_case_is_reported_until_accepted():
    cases = [
        {"id": "1.1", "scenario": "主流程", "title": "提交成功"},
        {"id": "2.1", "scenario": "推送", "title": "[关键] 三方收到新单号"},
        {"id": "3.1", "scenario": "筛选", "title": "只显示匹配项"},
    ]

    def gate(statuses, **kw):
        items = [dict(c, status=s, note="未授权外部 API") for c, s in zip(cases, statuses)]
        return assess_selftest({"items": items}, "报告", cases, **kw)

    got = gate(["pass", "skip", "skip"])
    assert got["status"] == "warn" and got["key_skipped"] == ["2.1"]
    assert "关键场景 2.1 未验证，不算自测通过" in got["detail"]
    assert gate(["skip", "pass", "pass"])["key_skipped"] == ["1.1"]
    assert "key_skipped" not in gate(["pass", "pass", "skip"])
    accepted = gate(["pass", "skip", "pass"], accepted_skips=["2.1"])
    assert accepted["status"] == "warn" and "key_skipped" not in accepted


def test_reopen_retests_key_case_even_if_skipped_for_authorization(tmp_path):
    path = tmp_path / "progress.json"
    init_progress(path, [{"id": i, "title": i} for i in ("1.1", "2.1", "3.1")])
    set_item(path, "1.1", "pass", "HTTP 200")
    for key in ("2.1", "3.1"):
        set_item(path, key, "skip", "未授权外部 API")
    kept = {i["id"]: i["status"] for i in prepare_resume_progress(path)["items"]}
    assert kept == {"1.1": "pass", "2.1": "skip", "3.1": "skip"}
    opened = {i["id"]: i["status"] for i in prepare_resume_progress(path, reopen=["2.1"])["items"]}
    assert opened == {"1.1": "pass", "2.1": "todo", "3.1": "skip"}


def test_review_diff_lists_every_file_not_fully_shown(tmp_path):
    from mt_pipeline.gates import collect_review_diff_bundle

    def git(*args):
        subprocess.run(["git", "-C", str(tmp_path), *args], check=True, capture_output=True)

    git("init", "-b", "master")
    git("config", "user.email", "t@e.cn")
    git("config", "user.name", "t")
    for name in ("a.py", "b.py", "c.py"):
        (tmp_path / name).write_text("old\n")
    git("add", ".")
    git("commit", "-m", "init")
    for name in ("a.py", "b.py", "c.py"):
        (tmp_path / name).write_text(f"{name}\n" * 200)
    _, full = collect_review_diff_bundle(tmp_path, [], max_chars=60_000)
    assert "未完整展示" not in full
    _, cut = collect_review_diff_bundle(tmp_path, [], max_chars=2000)
    listed = cut.split("以下文件未完整展示")[1]
    assert "`a.py`" not in listed and "`b.py`" in listed and "`c.py`" in listed
    (tmp_path / "big.py").write_text("x" * 7000)
    _, big = collect_review_diff_bundle(tmp_path, [], max_chars=60_000)
    assert "`big.py`" in big.split("以下文件未完整展示")[1]
