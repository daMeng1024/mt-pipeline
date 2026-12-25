"""先审查、再自测，以及按改动大小分级返工。AI 一律用假引擎，只记录调用了哪些步骤。"""
import subprocess
from pathlib import Path

import pytest

import mt_pipeline.runner as runner_mod
from mt_pipeline.rework import merge_scope, plan_cases, retest_scope, snapshot
from mt_pipeline.selftest_progress import load_progress, set_item
from mt_pipeline.stage_results import ignore_review_blocker, selftest_blocker, unit_only_blocker
from tests.test_rework import PLAN, repo  # noqa: F401
from tests.test_session_and_retry_resilience import REVIEW_PASS, _mock_result, rework_runner  # noqa: F401

REVIEW_BLOCK = ('NEEDS_FIX\n```review-verdict\n{"verdict":"NEEDS_FIX","issues":'
                '[{"level":"P0","source":"本次新增","title":"丢失更新","file":"Order.java:1"}]}\n```')
TEST_FILE = "component/src/test/java/OrderTest.java"


class Flow:
    """按顺序记录步骤，审查结论、自测结果和编码改动由各测试指定。"""

    def __init__(self, db, runner, ws, tid, monkeypatch):
        self.db, self.runner, self.ws, self.tid = db, runner, ws, tid
        self.calls, self.prompts, self.tested = [], {}, []
        self.review, self.status, self.edit, self.report = REVIEW_PASS, {}, None, ""
        self.during_selftest = self.during_build = None
        ws.write_text(ws.plan_path, PLAN)
        cases = plan_cases(PLAN)
        db.mutate_extra_context(tid, lambda extra: extra.update(validation_cases=cases))
        monkeypatch.setattr(runner_mod, "run_engine", self._engine)
        monkeypatch.setattr(runner, "_stage_build_test_with_autofix", self._build)
        monkeypatch.setattr(runner, "_stage_draft_mr", self._draft)

    @property
    def repo(self):
        return Path(self.task["repo_path"])

    @property
    def task(self):
        return self.db.get_task(self.tid)

    @property
    def extra(self):
        return self.task["extra_context"]

    def write(self, rel, text):
        path = self.repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def _build(self, tid):
        self.calls.append("build")
        self.db.update_task(tid, status="BUILDING_TESTING", current_stage="build_test")
        self.ws.write_text(self.ws.build_test_report_path, "PASS 通过")
        run = self.db.create_step_run(task_id=tid, stage="build_test", engine="mock")
        self.db.finish_step_run(run, status="SUCCESS", exit_code=0)
        if self.during_build:
            self.during_build()

    def _draft(self, tid):
        assert not selftest_blocker(self.db.get_task(tid))
        self.calls.append("draft")
        self.db.update_task(tid, status="WAIT_MR_APPROVAL", current_stage="draft_mr")

    def _engine(self, cfg, **kw):
        stage = kw["stage"]
        self.calls.append(stage)
        self.prompts[stage] = kw["prompt"]
        if stage == "implement":
            if self.edit:
                self.edit()
            return _mock_result(f"已修改\n{self.report}\nIMPL_STATUS: COMPLETE\nTEST_DATA_DELTA: NONE")
        if stage == "review":
            return _mock_result(self.review)
        ids = [i["id"] for i in load_progress(self.ws.selftest_progress_path)["items"]]
        self.tested.append(ids)
        for key in ids:
            set_item(self.ws.selftest_progress_path, key, self.status.get(key, "pass"), "说明")
        if self.during_selftest:
            self.during_selftest()
        return _mock_result("业务验证 traceUUID=mock-test")

    def step(self, fn, *args, **kw):
        """执行一次操作，返回本次跑了哪些步骤。"""
        self.calls.clear()
        self.tested.clear()
        fn(self.tid, *args, sync=True, **kw)
        return list(self.calls)

    def feedback(self, edit=None, report="", text="修正筛选条件", **kw):
        self.edit, self.report = edit, report
        return self.step(self.runner.submit_code_feedback, feedback=text, **kw)

    def decide(self, decision, edit=None, report=""):
        self.edit, self.report = edit, report
        return self.step(self.runner.handle_review_decision, decision=decision, note="修正筛选条件")

    def retry(self, stage, **kw):
        return self.step(self.runner.retry_from_stage, stage=stage, **kw)


@pytest.fixture
def flow(rework_runner, monkeypatch):  # noqa: F811
    db, runner, ws, tid = rework_runner
    flow = Flow(db, runner, ws, tid, monkeypatch)
    flow.write("Order.java", "class Order { int limit = 1; }\n")
    return flow


@pytest.fixture
def passed(flow):
    """已完整验证过一轮，停在闸门 B。"""
    assert flow.feedback() == ["implement", "build", "review", "selftest", "draft"], flow.task["error_message"]
    assert flow.tested == [["1.1", "2.1", "3.1"]]
    return flow


def edit_logic(flow, value):
    return lambda: flow.write("Order.java", f"class Order {{ int limit = {value}; }}\n")


# ---------- 一、审查提前 ----------

def test_blocked_review_stops_before_selftest_then_ignore_runs_it(flow):
    flow.review = REVIEW_BLOCK
    assert flow.feedback() == ["implement", "build", "review"]
    assert flow.task["status"] == "WAIT_REVIEW_DECISION"
    assert flow.extra["selftest_gate"]["status"] == "pending"
    assert "自测安排在审查之后" in flow.prompts["review"]
    assert "还没自测" in selftest_blocker(flow.task)
    assert not ignore_review_blocker(flow.task) and not unit_only_blocker(flow.task)

    assert flow.decide("ignore") == ["selftest", "draft"]
    assert "丢失更新" in flow.extra["review_acceptances"][-1]


def test_blocked_review_fix_reviews_again_before_selftest(flow):
    flow.review = REVIEW_BLOCK
    flow.feedback()
    flow.review = REVIEW_PASS
    assert flow.decide("fix", edit_logic(flow, 2)) == ["implement", "build", "review", "selftest", "draft"]


@pytest.mark.parametrize(("status", "label"), [("fail", "[自测失败]"), ("skip", "[关键场景未验证]")])
def test_selftest_problem_waits_with_existing_review(flow, monkeypatch, status, label):
    notices = []
    monkeypatch.setattr(flow.runner, "_notify", lambda tid, text: notices.append(text))
    flow.status = {"1.1": status}
    flow.review = REVIEW_PASS.replace('"issues":[]', '"issues":[{"level":"P2","source":"优化建议","title":"改名","file":""}]')
    assert flow.feedback() == ["implement", "build", "review", "selftest"], "自测有问题时不再跑审查"
    assert flow.task["status"] == "WAIT_REVIEW_DECISION" and flow.task["current_stage"] == "review"
    assert "【自测与审查待决策】" in notices[-1] and label in notices[-1] and "改名" in notices[-1]

    ignored = flow.decide("ignore")
    assert ignored == ([] if status == "fail" else ["draft"]), "失败不能忽略，跳过的关键场景可以接受"
    if status == "fail":
        flow.status = {}
        assert flow.retry("selftest", resume_session=True) == ["selftest", "draft"]


def test_code_changed_during_selftest_is_reviewed_again(flow):
    flow.during_selftest = edit_logic(flow, 9)
    assert flow.feedback() == ["implement", "build", "review", "selftest", "review", "draft"]


def test_undecided_review_is_kept_when_user_runs_selftest_first(flow):
    flow.review = REVIEW_BLOCK
    flow.feedback()
    assert flow.retry("selftest") == ["selftest"]
    assert flow.task["status"] == "WAIT_REVIEW_DECISION", "自测通过也不能绕过没放行的审查"
    assert flow.decide("ignore") == ["draft"]


def test_retry_entries_only_do_what_is_missing(passed):
    assert passed.retry("review") == ["review", "draft"]
    assert passed.retry("selftest") == ["selftest", "draft"]
    # 重跑编译后代码没变，审查结论仍有效，自测重新来过。
    assert passed.retry("build_test") == ["build", "selftest", "draft"]


def test_blocked_selftest_can_resume_without_new_review(flow):
    flow.status = {"2.1": "blocked"}
    flow.feedback()
    assert flow.task["status"] == "FAILED" and flow.task["current_stage"] == "selftest"
    flow.status = {}
    assert flow.retry("selftest", resume_session=True) == ["selftest", "draft"]


def test_unit_only_still_reviewed_and_cannot_hide_old_failure(flow):
    flow.db.update_task(flow.tid, selftest_mode="unit_only")
    assert flow.feedback() == ["implement", "build", "review", "draft"]
    flow.db.update_task(flow.tid, selftest_mode="auto_local")
    flow.status = {"2.1": "fail"}
    flow.retry("selftest")
    flow.review = REVIEW_BLOCK
    flow.decide("fix", edit_logic(flow, 2))
    # 本轮还没自测，但上轮的失败仍记着。
    gate = flow.extra["selftest_gate"]
    assert (gate["status"], gate["was"], gate["failed_ids"]) == ("pending", "fail", ["2.1"])
    assert "2.1" in unit_only_blocker(flow.task)
    assert "上一轮未通过的场景 2.1" in flow.prompts["review"]


def test_manual_selftest_comes_after_review(flow):
    flow.db.update_task(flow.tid, selftest_mode="manual_local")
    assert flow.feedback() == ["implement", "build", "review"]
    assert flow.task["status"] == "WAIT_MANUAL_SELFTEST"
    assert flow.step(flow.runner.confirm_manual_selftest, evidence_note="页面正常", passed=True) == ["draft"]


def test_ignore_before_review_is_refused(flow):
    flow.review = REVIEW_BLOCK
    flow.feedback()
    flow.db.update_task(flow.tid, status="FAILED", current_stage="build_test")
    assert "还没进行到审查" in ignore_review_blocker(flow.task)
    assert flow.decide("ignore") == []


@pytest.mark.parametrize("tested", ["pass", "fail"])
def test_task_waiting_since_before_upgrade(flow, tested):
    """升级前停在审查决策的任务已经自测过，也没有审查记录。"""
    flow.ws.write_text(flow.ws.review_report_path, REVIEW_BLOCK)
    flow.db.mutate_extra_context(flow.tid, lambda extra: extra.update(
        selftest_gate={"status": tested, "detail": "升级前结果", "fingerprint": "old", "failed_ids": []}, retest={}))
    flow.db.update_task(flow.tid, status="WAIT_REVIEW_DECISION", current_stage="review")
    assert flow.decide("ignore") == (["draft"] if tested == "pass" else [])


# ---------- 二、返工分级 ----------

def test_level_1_reuses_everything(passed):
    assert passed.feedback(lambda: passed.write("README.md", "说明")) == ["implement", "draft"]


def test_level_2_only_builds(passed):
    edit = lambda: passed.write(TEST_FILE, "class OrderTest {}\n")  # noqa: E731
    assert passed.feedback(edit) == ["implement", "build", "draft"]
    assert passed.extra["retest"]["scope"] == "tests" and passed.extra["selftest_gate"]["reused"]
    # 连续两次只改测试，仍然沿用。
    edit = lambda: passed.write(TEST_FILE, "class OrderTest { int n; }\n")  # noqa: E731
    assert passed.feedback(edit) == ["implement", "build", "draft"]


def test_level_2_rebuild_after_lock_timeout_stays_in_same_round(passed):
    def timeout():
        raise RuntimeError("[build_test] 等待全局构建锁释放超时")

    passed.during_build = timeout
    edit = lambda: passed.write(TEST_FILE, "class OrderTest {}\n")  # noqa: E731
    assert passed.feedback(edit) == ["implement", "build"] and passed.task["status"] == "FAILED"
    passed.during_build = None
    assert passed.retry("build_test") == ["build", "draft"]
    # 已经沿用过一次，再点重跑就是要重新验证。
    assert passed.retry("build_test") == ["build", "selftest", "draft"]


def test_level_2_falls_back_when_build_changes_code(passed):
    passed.during_build = edit_logic(passed, 7)
    edit = lambda: passed.write(TEST_FILE, "class OrderTest {}\n")  # noqa: E731
    assert passed.feedback(edit) == ["implement", "build", "review", "selftest", "draft"]
    assert passed.tested == [["1.1", "2.1", "3.1"]]


def test_level_3_tests_affected_cases_and_merges_blocked_round(passed):
    passed.review = REVIEW_BLOCK
    assert passed.feedback(edit_logic(passed, 2), "RETEST_CASES: 2.1") == ["implement", "build", "review"]
    assert passed.extra["retest"]["scope"] == "local"
    # 审查打回后再改，两轮场景合并，不退回全部重测。
    passed.review = REVIEW_PASS
    assert passed.decide("fix", edit_logic(passed, 3), "RETEST_CASES: 3.1") == [
        "implement", "build", "review", "selftest", "draft"]
    assert passed.tested == [["2.1", "3.1"]], passed.extra["retest"]


def test_blocked_round_then_only_tests_is_still_reviewed_and_tested(passed):
    passed.review = REVIEW_BLOCK
    passed.feedback(edit_logic(passed, 2), "RETEST_CASES: 2.1")
    passed.review = REVIEW_PASS
    edit = lambda: passed.write(TEST_FILE, "class OrderTest {}\n")  # noqa: E731
    assert passed.decide("fix", edit) == ["implement", "build", "review", "selftest", "draft"]
    assert passed.tested == [["2.1"]]


def test_level_4_tests_everything(passed):
    assert passed.feedback(edit_logic(passed, 2)) == ["implement", "build", "review", "selftest", "draft"]
    assert passed.tested == [["1.1", "2.1", "3.1"]] and passed.extra["retest"]["scope"] == "full"


def test_first_round_never_tested_is_never_narrowed(flow):
    flow.review = REVIEW_BLOCK
    flow.feedback()
    flow.review = REVIEW_PASS
    edit = lambda: flow.write(TEST_FILE, "class OrderTest {}\n")  # noqa: E731
    assert flow.decide("fix", edit) == ["implement", "build", "review", "selftest", "draft"]
    assert flow.tested == [["1.1", "2.1", "3.1"]]


def test_only_test_sources_count_and_deletion_does_not(repo, tmp_path):  # noqa: F811
    def classify(before, report=""):
        after = snapshot(repo, [], PLAN)
        return retest_scope(before, after, baseline=before.fingerprint, cases=plan_cases(PLAN),
                            target="补单测", report=report)["scope"]

    path = tmp_path / TEST_FILE
    path.parent.mkdir(parents=True)
    before = snapshot(repo, [], PLAN)
    path.write_text("class OrderTest {}")
    assert classify(before) == "tests"
    assert classify(before, "TEST_DATA_DELTA: 新订单") == "full"
    (tmp_path / "README.md").write_text("说明")
    assert classify(before) == "tests"
    written = snapshot(repo, [], PLAN)
    (tmp_path / "Item.java").write_text("class Item { int id; }")
    assert classify(before) == "full"
    (tmp_path / "Item.java").write_text("class Item {}\n")
    path.unlink()
    assert classify(written) == "full"


@pytest.mark.parametrize(("prev", "now", "scope", "ids"), [
    ("docs", "tests", "tests", None), ("tests", "unchanged", "tests", None),
    ("local", "tests", "local", ["2.1"]), ("tests", "local", "local", ["2.1"]),
    ("ui", "local", "ui", ["2.1"]), ("manual", "ui", "manual", ["2.1"]),
    ("local", "full", "full", None),
])
def test_merge_scope(prev, now, scope, ids):
    def policy(name):
        return {"scope": name, "reason": "原因", "files": [name], "fingerprint": name,
                **({"ids": ["2.1"]} if name in ("ui", "local", "manual") else {})}

    result = merge_scope(policy(prev), policy(now))
    assert (result["scope"], result.get("ids"), result["fingerprint"]) == (scope, ids, now)


# ---------- 三、交付后沿用已验证的代码 ----------

@pytest.mark.parametrize(("extra_change", "kept"), [(False, True), (True, False)])
def test_delivery_keeps_verified_version_only_when_content_matches(passed, monkeypatch, extra_change, kept):
    local_test = "trade-module/multi_trade/component/src/test/java/TempTest.java"
    passed.feedback(lambda: passed.write(local_test, "import org.mockito.Mock;\nclass TempTest {}\n"))

    def deliver(*args, **kw):
        assert not (passed.repo / local_test).exists()
        if extra_change:
            passed.write("Order.java", "class Order { int limit = 99; }\n")
        for cmd in (["add", "Order.java"], ["-c", "user.email=t@example.org", "-c", "user.name=t", "commit", "-qm", "交付"]):
            subprocess.run(["git", *cmd], cwd=passed.repo, check=True)
        return 0, "mock", "完成"

    monkeypatch.setattr(runner_mod, "execute_multi_repo_mr_deliver", deliver)
    passed.runner._run_deliver(passed.tid, files=["Order.java"], write_zentao_note=False)
    assert passed.task["status"] == "DELIVERED", passed.task["error_message"]
    edit = lambda: passed.write(TEST_FILE, "class OrderTest {}\n")  # noqa: E731
    calls = passed.feedback(edit)
    assert calls == (["implement", "build", "draft"] if kept else ["implement", "build", "review", "selftest", "draft"])
