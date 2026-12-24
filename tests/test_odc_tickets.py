"""ODC 工单页与重新提单。ODC、GitLab、生产库和群消息全部用替身。"""
import shutil
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from mt_pipeline import master_release
from mt_pipeline.app import create_app
from mt_pipeline.odc_client import FAILED_STATUSES, IN_FLIGHT_STATUSES, SUCCEEDED_STATUSES, OdcTicketResult
from mt_pipeline.odc_tickets import OdcTicketDesk, classify, release_progress
from mt_pipeline.release_odc import needs_ticket_poll, ticket_views
from mt_pipeline.sql_risk import SqlReleasePlan
from mt_pipeline.workspace import TaskWorkspace
from mt_pipeline.xxl_job import FollowupError
from tests.test_code_feedback import _init_bare_and_slots, _make_app_cfg
from tests.test_master_release import _FakeOdc, _make_test_env
from tests.test_release_followup import JOB, flow, sql_flow  # noqa: F401  pytest 夹具

OFFICIAL = """CREATED APPROVING REJECTED APPROVAL_EXPIRED WAIT_FOR_EXECUTION WAIT_FOR_EXECUTION_EXPIRED
WAIT_FOR_CONFIRM EXECUTING EXECUTION_SUCCEEDED EXECUTION_ABNORMAL EXECUTION_FAILED EXECUTION_EXPIRED ROLLBACKING
ROLLBACK_FAILED ROLLBACK_SUCCEEDED CANCELLED COMPLETED PRE_CHECK_FAILED""".split()
UPDATE = "UPDATE sys_config SET cfg_value='1' WHERE cfg_key='a';"


class Odc(_FakeOdc):
    """记得每张工单状态的 ODC。per_db 时每个库单独一张。"""

    def __init__(self):
        super().__init__()
        self.flows, self.per_db = {}, False

    def add(self, status="APPROVING", desc="#18980 货件"):
        fid = 9001 + len(self.flows)
        self.flows[fid] = dict(status=status, desc=desc)
        return fid

    def _row(self, fid):
        status = self.flows[fid]["status"]
        return dict(id=fid, url=f"https://odc.example/{fid}", status=status)

    def get_flow_instance(self, fid, *, zentao_id):
        return self._row(fid)

    def find_related_flow_instances(self, zid, *, strict=False):
        assert strict
        return [dict(self._row(i), in_flight=f["status"] in IN_FLIGHT_STATUSES)
                for i, f in self.flows.items() if zid in f["desc"]]

    def list_recent_flow_instances(self):
        return [dict(self._row(i), description=f["desc"], strategy="AUTO", execution_ms=None,
                     create_ms=1798000000000, complete_ms=None) for i, f in self.flows.items()]

    def submit_sql_plan(self, plan, *, resolved_targets, **kwargs):
        self.submitted.append((plan, list(resolved_targets)))
        groups = [[e] for e in resolved_targets] if self.per_db else [list(resolved_targets)]
        out = []
        for envs in groups:
            fid = self.add()
            out.append(OdcTicketResult(env_keys=envs, flow_instance_ids=[fid], task_type="ASYNC",
                                       execution_strategy=plan.execution_strategy, scheduled_time_str="",
                                       database_summary="", ticket_urls=[f"https://odc.example/{fid}"]))
        return out


@pytest.fixture
def desk(sql_flow):  # noqa: F811
    f = sql_flow
    f.co.followups, f.co._row_counter = f.runner, lambda *_: 100
    f.client = Odc()
    f.desk, f.key = OdcTicketDesk(f.co), str(f.tid)

    def note(sql):
        f.co._collect_zentao_delivery_note.return_value = ("test", "【相关SQL】\n" + sql)

    def prod(rows):
        f.runner.query = lambda: lambda *_: rows

    def step(status="", fid=9001, minutes=5):
        if status:
            f.client.flows[fid]["status"] = status
        f.now += timedelta(minutes=minutes)
        f.runner.tick()
        return f.runner._get(f.tid)

    def row(**kwargs):
        view = f.desk.overview(**kwargs)
        return next(r for g in view["groups"] for r in g["rows"] if r["key"] == f.key)

    f.note, f.prod, f.step, f.row = note, prod, step, row
    f.confirm = lambda **kw: f.desk.resubmit(f.key, f.desk.preview(f.key)["fingerprint"], **kw)
    return f


# ---------- 状态 ----------


def test_every_official_status_is_classified_once():
    groups = (IN_FLIGHT_STATUSES, SUCCEEDED_STATUSES, FAILED_STATUSES)
    for status in OFFICIAL:
        assert sum(status in g for g in groups) == 1, status


@pytest.mark.parametrize("status", [
    "APPROVAL_EXPIRED", "EXECUTION_ABNORMAL", "EXECUTION_EXPIRED", "PRE_CHECK_FAILED", "ROLLBACK_SUCCEEDED"])
def test_newly_known_failures_stop_polling_and_notify_once(desk, status):
    f = desk
    f.run("release")
    s = f.step(status)
    assert s["tickets"][0]["notice"] == "已发送" and FAILED_STATUSES[status] in f.alert.call_args.args[-1]
    assert not needs_ticket_poll(s)
    view = ticket_views(s)[0]
    assert view["failed"] and view["terminal"] and view["label"] == FAILED_STATUSES[status]
    f.step(minutes=60)
    f.alert.assert_called_once()
    assert f.row()["group"] == "attention" and f.row()["can_resubmit"]


def _state(**kwargs):
    ticket = kwargs.pop("status", None)
    return dict(dict(tid="1", zid="18980", title="货件", sql_count=1, pending=1, odc_stage="submitted", strategy="AUTO",
                     mrs=[dict(project_path="root/app", mr_iid=3, already_merged=True)], reply="已发送", error="",
                     tickets=[dict(id=1, status=ticket)] if ticket else []), **kwargs)


@pytest.mark.parametrize("state, group, words", [
    (_state(sql_count=0, pending=0, odc_stage=""), None, ""),
    (_state(odc_stage="waiting", mrs=[dict(project_path="root/app", mr_iid=3)]), "waiting", "app!3"),
    (_state(odc_stage="waiting", reply=""), "waiting", "上线通知"),
    (_state(odc_stage="waiting"), "waiting", "即将提单"),
    (_state(odc_stage="waiting", error="SQL 与本次上线记录不一致"), "attention", "不一致"),
    (_state(odc_stage="submitting"), "attention", "待核实"),
    (_state(status="APPROVING"), "active", "审核通过后立即执行"),
    (_state(status="APPROVING", strategy="TIMER", scheduled="2026-12-24 22:00:00"), "active", "12-24 22:00 前审核通过"),
    (_state(status="WAIT_FOR_EXECUTION", strategy="TIMER", scheduled="2026-12-24 22:00:00"), "active", "自动执行"),
    (_state(status="APPROVING", strategy="TIMER", scheduled="2026-12-24 14:00:00"), "attention", "已过计划时间"),
    (_state(status="EXECUTING", strategy="TIMER", scheduled="2026-12-24 14:00:00"), "active", "执行中"),
    (_state(status="WAIT_FOR_CONFIRM"), "attention", "到 ODC 确认"),
    (_state(status="CANCELLED"), "attention", "重新提单"),
    (_state(status="CANCELLED", pending=0), "done", "生产核验已生效"),
    (_state(status="CANCELLED", pending=0, configured=True), "attention", "定时任务不会自动开启"),
    (_state(status="EXECUTION_SUCCEEDED"), "done", "人工确认"),
    (_state(status="EXECUTION_SUCCEEDED", pending=0), "done", "全部生效"),
    (_state(odc_stage=""), "attention", "没有工单"),
])
def test_group_and_next_step(state, group, words):
    info = classify(state, datetime(2026, 12, 24, 15))
    assert (info and info[0]) == group and words in " ".join(info or ())


def test_ledger_progress_is_not_done_until_merged_and_sql_settled():
    now = datetime(2026, 12, 24, 15)
    todo = [dict(project_path="root/app", mr_iid=3)]
    assert release_progress(_state(mrs=todo, odc_stage="waiting"), now)["label"] == "待合并"
    assert release_progress(_state(odc_stage="waiting"), now)["label"] == "SQL 即将提单"
    assert release_progress(_state(status="REJECTED"), now)["tone"] == "err"
    assert release_progress(_state(status="EXECUTION_SUCCEEDED", pending=0), now)["tone"] == "on"
    assert release_progress(_state(sql_count=0, pending=0, odc_stage=""), now)["label"] == "已合并"


# ---------- 汇总 ----------


def test_overview_merges_manual_tickets_and_sync_never_touches_ledger(desk):
    f = desk
    f.run("release")
    before = f.co._load_state()
    f.client.flows[9001]["status"] = "WAIT_FOR_EXECUTION"
    f.client.add("EXECUTION_FAILED", desc="18980 手工补字段")
    f.client.add("EXECUTING", desc="修 20261224 的数据")
    f.now += timedelta(minutes=1)
    view = f.desk.overview(sync=True)
    rows = {r["key"]: r for g in view["groups"] for r in g["rows"]}
    assert rows[f.key]["label"] == "等待执行" and rows[f.key]["tickets"][0]["envs"] == "EP、MX"
    # 手工单按开头的禅道号关联任务，失败也不算进“需处理”，日期不会被当成单号。
    assert rows["odc/9002"]["task_id"] == f.tid and rows["odc/9002"]["group"] == "done"
    assert rows["odc/9003"]["zid"] == "" and rows["odc/9003"]["group"] == "active"
    assert view["attention"] == 0 and view["synced_at"]
    assert f.co._load_state() == before
    f.alert.assert_not_called()
    # 状态变化通知没有被页面同步消费掉。
    f.step()
    assert "审核中 → 等待执行" in f.alert.call_args.args[-1] or "已提交 → 等待执行" in f.alert.call_args.args[-1]


def test_sync_failure_keeps_ledger_and_fresh_success_waits_for_verification(desk):
    f = desk
    f.run("release")
    f.now += timedelta(minutes=1)
    f.client.flows[9001]["status"] = "EXECUTION_SUCCEEDED"
    row = f.row(sync=True)
    assert row["group"] == "active" and "核验生产效果" in row["hint"]
    f.client.list_recent_flow_instances = Mock(side_effect=TimeoutError("超时"))
    view = f.desk.overview(sync=True)
    assert "同步失败" in view["sync_error"] and any(g["rows"] for g in view["groups"])


# ---------- 重新提单 ----------


def test_failed_ticket_is_replaced_once_and_tracked_to_the_end(desk):
    f = desk
    f.run("release")
    f.step("REJECTED")
    before = f.co._load_state()
    view = f.desk.preview(f.key)
    assert not view["blockers"] and view["new_ticket"] and not view["changed"]
    assert [x["env"] for x in view["sql"]] and "shipment_info" in view["sql"][0]["text"]
    assert f.co._load_state() == before and len(f.client.submitted) == 1
    with pytest.raises(FollowupError, match="已变化"):
        f.desk.resubmit(f.key, "0" * 64)
    result = f.desk.resubmit(f.key, view["fingerprint"])
    assert not result["error"] and len(f.client.submitted) == 2
    s = f.co._load_state()["release_followups"][f.key]
    assert [t["id"] for t in s["tickets"]] == [9002] and [t["id"] for t in s["superseded_tickets"]] == [9001]
    f.step()
    f.run("release")
    assert len(f.client.submitted) == 2 and len(f.sent) == 1
    f.prod([{"TABLE_NAME": "shipment_info"}])
    assert not f.step("EXECUTION_SUCCEEDED", 9002)["pending"]
    row = f.row()
    assert row["group"] == "done" and row["replaced"][0]["id"] == 9001 and not row["can_resubmit"]


def test_changed_sql_blocks_then_registers_new_version_and_waits_for_merge(desk):
    f = desk
    f.co.gitlab.get_mr_fresh.return_value["state"] = "opened"
    f.run("release")
    f.note("CREATE TABLE shipment_new (id bigint PRIMARY KEY);")
    f.step()
    assert f.row()["group"] == "attention" and "重新提单" in f.row()["hint"]
    view = f.desk.preview(f.key)
    assert view["changed"] and "trade_cloud!1" in view["summary"]
    f.confirm(strategy="TIMER")
    assert f.row()["group"] == "waiting" and not f.client.submitted
    f.co.gitlab.get_mr_fresh.return_value["state"] = "merged"
    f.step()
    plan = f.client.submitted[0][0]
    assert "shipment_new" in plan.build_sql_for_env("ep") and plan.execution_strategy == "TIMER"
    assert plan.scheduled_time_str == "2026-12-23 22:00:00"


def test_sql_changed_after_submission_is_pointed_out(desk):
    f = desk
    f.run("release")
    f.note("CREATE TABLE shipment_new (id bigint PRIMARY KEY);")
    f.run("refresh")
    row = f.row()
    assert row["label"] == "SQL 有变化" and "#9001" in row["hint"] and not row["can_resubmit"]
    f.step("CANCELLED")
    assert f.row()["can_resubmit"]
    f.confirm()
    assert "shipment_new" in f.client.submitted[-1][0].build_sql_for_env("mx")
    assert f.row()["group"] == "active"


def test_finished_release_reopens_only_for_sql_not_yet_effective(desk):
    f = desk
    f.run("release")
    f.prod([{"TABLE_NAME": "shipment_info"}])
    f.step("EXECUTION_SUCCEEDED")
    f.note("CREATE TABLE shipment_new (id bigint PRIMARY KEY);")
    f.run("refresh")  # 新 SQL 在生产也查得到，不打扰
    assert f.row()["group"] == "done"
    f.prod([])
    f.run("refresh")
    assert f.row()["group"] == "attention" and f.row()["can_resubmit"]
    f.confirm()
    assert [t["id"] for t in f.runner._get(f.tid)["tickets"]] == [9001, 9002]


def test_running_ticket_must_end_first(desk):
    f = desk
    f.run("release")
    view = f.desk.preview(f.key)
    assert len(view["blockers"]) == 1 and "还是「审核中」" in view["blockers"][0] and not view["summary"]
    with pytest.raises(FollowupError, match="撤销"):
        f.confirm()
    assert len(f.client.submitted) == 1 and f.runner._get(f.tid)["tickets"][0]["id"] == 9001


def test_manual_ticket_is_adopted_instead_of_submitting_again(desk):
    f = desk
    f.run("release")
    f.step("CANCELLED")
    f.client.add("APPROVING", desc="18980 手工重提")
    view = f.desk.preview(f.key)
    assert "接管" in view["summary"] and not view["new_ticket"]
    f.confirm()
    s = f.runner._get(f.tid)
    assert [t["id"] for t in s["tickets"]] == [9002] and s["odc_stage"] == "existing"
    assert len(f.client.submitted) == 1


@pytest.mark.parametrize("created", [True, False])
def test_unknown_submission_can_be_resolved_without_duplicate(desk, created):
    f = desk
    real = f.client.submit_sql_plan

    def lost(plan, **kwargs):
        if created:
            f.client.add()
        raise TimeoutError

    f.client.submit_sql_plan = lost
    f.run("release")
    assert f.row()["group"] == "attention" and "待核实" in f.row()["label"]
    f.client.submit_sql_plan = real
    f.confirm()
    s = f.runner._get(f.tid)
    assert s["odc_stage"] == ("existing" if created else "submitted")
    assert len(f.client.flows) == 1 and len(f.client.submitted) == (0 if created else 1)


def test_already_effective_sql_just_ends_tracking(desk):
    f = desk
    f.run("release")
    f.step("WAIT_FOR_EXECUTION_EXPIRED")
    f.prod([{"TABLE_NAME": "shipment_info"}])
    assert "不用再提单" in f.desk.preview(f.key)["summary"]
    f.confirm()
    s = f.runner._get(f.tid)
    assert s["odc_stage"] == "verified" and not s["pending"] and not s["tickets"]
    assert f.row()["group"] == "done" and len(f.client.submitted) == 1


def test_successful_data_change_is_never_executed_twice(desk):
    f = desk
    f.note(UPDATE)
    f.prod([{"diff_hit": 1}])  # 生产始终查到差异，自动核实不了
    f.run("release")
    assert not f.client.submitted  # 首次登记的是另一份 SQL，先拦住
    f.confirm()
    f.step("EXECUTION_SUCCEEDED")
    assert "人工确认" in f.row()["hint"]
    assert "不能重复执行" in f.desk.preview(f.key)["blockers"][0]
    with pytest.raises(FollowupError):
        f.confirm()
    # 接管来的工单没有提单指纹，同样不能重复执行。
    f.co._state["submitted_odc_fingerprints"].clear()
    assert "不能重复提单" in f.desk.preview(f.key)["blockers"][0]
    assert len(f.client.submitted) == 1


def test_only_failed_database_is_submitted_again(desk):
    f = desk
    f.client.per_db = True
    f.note(UPDATE)
    f.prod([{"diff_hit": 1}])
    f.run("release")
    f.confirm()
    f.client.flows[9001]["status"] = "EXECUTION_SUCCEEDED"
    f.step("EXECUTION_FAILED", 9002)
    view = f.desk.preview(f.key)
    assert [x["env"] for x in view["sql"]] == ["梦旋"] and "执行到一半失败" in view["warnings"][-1]
    f.confirm()
    assert f.client.submitted[-1][1] == ["mx"]
    s = f.runner._get(f.tid)
    assert [t["id"] for t in s["tickets"]] == [9001, 9003]
    envs = {t["id"]: t["envs"] for t in f.row()["tickets"]}
    assert envs == {9001: "EP", 9003: "MX"}


def test_partly_effective_or_missing_sql_cannot_be_submitted(desk):
    f = desk
    f.run("release")
    f.step("REJECTED")
    f.note("无")
    assert "没有可执行的 SQL" in f.desk.preview(f.key)["blockers"][0]
    f.client.find_related_flow_instances = Mock(side_effect=TimeoutError)
    with pytest.raises(FollowupError, match="暂时查不到 ODC"):
        f.desk.preview(f.key)


def test_overdue_job_starts_only_after_replacement_succeeds(desk):
    f = desk
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(non_sql_todos=[JOB]))
    f.run("release")
    assert f.configure()["auto_at"] == "2026-12-24 09:00:00"
    f.step("EXECUTION_FAILED")
    f.now = datetime(2026, 12, 24, 10)
    f.runner.tick()
    assert not any(j["running"] for j in f.jobs.values())
    assert not f.confirm()["error"]
    assert len(f.client.submitted) == 2 and not any(j["running"] for j in f.jobs.values())
    f.prod([{"TABLE_NAME": "shipment_info"}])
    f.step("EXECUTION_SUCCEEDED", 9002)
    assert all(j["running"] for j in f.jobs.values())


def test_sql_added_after_jobs_started_is_still_submitted(desk):
    f = desk
    f.run("release")
    f.prod([{"TABLE_NAME": "shipment_info"}])
    s = f.step("EXECUTION_SUCCEEDED")
    s["started_at"] = str(f.now)
    f.runner._save(s)
    f.prod([])
    f.note("CREATE TABLE shipment_new (id bigint PRIMARY KEY);")
    f.confirm()
    s = f.runner._get(f.tid)
    assert len(f.client.submitted) == 2 and [t["id"] for t in s["tickets"]] == [9001, 9002]


def test_release_again_picks_up_sql_added_later(desk):
    """第一次上线没有 SQL，补了 SQL 再提 master，以前会显示已生效却没有提单。"""
    f = desk
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(
        sql_count=0, pending_sql_count=0, sql_hashes={}, defer_odc=False, execution_strategy="NONE"))
    assert not f.run("release")["odc_stage"]
    s = f.runner._get(f.tid)
    plan = f.runner.latest_plan(s, lambda *_: [])
    assert f.run("release", plan=plan)["odc_stage"] == "submitted"
    assert len(f.client.submitted) == 1 and f.runner._get(f.tid)["pending"] == 1


def test_external_release_again_picks_up_new_sql(desk):
    f = desk
    f.co.gitlab.get_mr_fresh.return_value["state"] = "opened"
    rel = f.co.db.get_task(f.tid)["extra_context"]["master_release"]
    entry = dict(rel, zentao_id="20555", item_type="task", title="外部任务", sql_count=0, defer_odc=False)
    f.runner.track_external(entry, SqlReleasePlan(), {})
    key = "external/task/20555"
    assert not f.runner._get(key)["sql_count"]
    s = dict(f.runner._get(key))
    f.runner.track_external(entry, f.runner.latest_plan(s, lambda *_: []), {})
    s = f.runner._get(key)
    assert s["sql_count"] == 1 and s["odc_stage"] == "waiting" and not f.client.submitted


def test_external_release_uses_the_same_operation(desk):
    f = desk
    f.run("release")
    s = f.runner._get(f.tid)
    s["tid"] = "external/task/18980"
    f.co._state["release_followups"] = {}
    f.runner._save(s)
    f.client.flows[9001]["status"] = "CANCELLED"
    f.key = s["tid"]
    assert not f.confirm()["error"]
    assert [t["id"] for t in f.runner._get(f.key)["tickets"]] == [9002]


def test_api_reports_controlled_errors(tmp_path):
    from fastapi.testclient import TestClient
    from mt_pipeline.app import create_app

    cfg, _, _ = _make_test_env(tmp_path)
    client = TestClient(create_app(cfg))
    view = client.get("/api/odc/tickets").json()
    assert [g["key"] for g in view["groups"]] == ["attention", "waiting", "active", "done"] and not view["attention"]
    res = client.post("/api/odc/tickets/preview", json={"key": "external/task/1"})
    assert res.status_code == 409 and "没有找到" in res.json()["detail"]
    assert client.post("/api/odc/tickets/resubmit", json={"key": "1", "fingerprint": "x"}).status_code == 422


# ---------- 上线监听 ----------


@pytest.fixture
def group(flow, monkeypatch):  # noqa: F811
    f = flow
    f.co.config.master_release.notify_group_id = "orders"
    f.poller = master_release.MasterReleasePoller(f.co.config, f.co, f.co.notifier)
    f.poller._self_info = {"open_id": "me"}
    f.messages = [dict(openMessageId=f"m{i}", senderOpenDingTalkId="tester-open-id", sender="朱浩杰",
                       createTime=f"2026-12-24 09:23:3{i}", content=f"#{zid} 提master@孟田")
                  for i, zid in enumerate(("18980", "20407"))]

    def lookup(_cfg, args, **_kwargs):
        since = args[args.index("--time") + 1]
        return {"result": {"messages": [m for m in f.messages if m["createTime"] >= since]}}

    monkeypatch.setattr(master_release, "_run_dws", lookup)
    f.notice = Mock()
    monkeypatch.setattr(master_release, "send_block_notice", f.notice)
    f.co._state["since_time"] = "2026-12-24 09:00:00"
    return f


def test_temporary_failure_retries_and_does_not_lose_messages(group):
    f = group
    f.co.execute_release = Mock(side_effect=[TimeoutError("GitLab 超时"), Mock(ok=True), Mock(ok=True)])
    assert f.poller.poll_once()["handled"] == 1  # 第一条报错不影响第二条
    assert "下一轮重试" in f.poller.get_status()["last_error"]
    f.co._state = f.co._load_state()
    assert f.poller.poll_once()["handled"] == 1
    assert f.poller.poll_once()["handled"] == 0 and not f.poller.get_status()["last_error"]
    calls = [c.kwargs["zentao_id"] for c in f.co.execute_release.call_args_list]
    assert calls == ["18980", "20407", "18980"]
    assert "朱浩杰" in f.co.execute_release.call_args.kwargs["trigger_source"]
    assert not f.co._load_state()["release_history"] and not f.notice.called


def test_blocked_release_is_sent_to_work_group(group):
    f = group
    f.co.gitlab.get_current_username.return_value = "me"
    f.co._discover_target_master_mrs = Mock(return_value=([], []))
    f.co._collect_zentao_delivery_note = Mock(return_value=("", ""))
    assert f.poller.poll_once()["handled"] == 2
    assert f.poller.poll_once()["handled"] == 0
    states = [c.args[1] for c in f.notice.call_args_list]
    assert [s["zid"] for s in states] == ["18980", "20407"] and states[0]["origin"] == {"account": "me"}
    assert "未在受管 GitLab 仓库中找到" in f.notice.call_args.args[2]
    f.co.execute_release(zentao_id="18980", item_type="task")  # 手动操作的结果当场可见，不发群
    assert f.notice.call_count == 2
    f.notice.side_effect = FollowupError("群不可用")
    f.messages.append(dict(f.messages[0], openMessageId="m9", createTime="2026-12-24 09:30:00"))
    assert f.poller.poll_once()["handled"] == 1
    assert "通知没有发出" in f.poller.get_status()["last_error"]


def test_repeated_failure_is_recorded_in_ledger(group):
    f = group
    f.messages.pop()
    f.co.execute_release = Mock(side_effect=TimeoutError("GitLab 超时"))
    for _ in range(4):
        f.poller.poll_once()
    assert f.co.execute_release.call_count == 2
    entry, = f.co._load_state()["release_history"]
    assert not entry["ok"] and entry["title"] == "货件" and "GitLab 超时" in entry["blocked_reason"]
    assert not f.co._load_state()["deferred_quote_counts"]
    f.notice.assert_called_once()
    assert "GitLab 超时" not in f.notice.call_args.args[2]  # 异常原文不发到群里


def test_merged_task_is_not_called_online_before_sql_runs(desk):
    f = desk

    def label():
        return master_release.derive_task_release_status(f.co.db.get_task(f.tid))

    f.run("release")
    assert label() == ("merged", "已合并·待执行SQL")
    f.prod([{"TABLE_NAME": "shipment_info"}])
    f.step("EXECUTION_SUCCEEDED")
    assert label() == ("merged", "已上线")


def test_overview_marks_real_progress(desk):
    f = desk
    f.co.gitlab.get_mr_fresh.return_value["state"] = "opened"
    f.run("release")
    rel = f.co.db.get_task(f.tid)["extra_context"]["master_release"]
    f.co._state["release_history"] = [dict(ok=True, zentao_id="18980", item_type="task", mrs=rel["mrs"],
                                           trigger_source=f.runner._get(f.tid)["source"])]
    assert f.co.get_overview_state()["history"][0]["progress"]["label"] == "待合并"


def test_closed_mr_replaced_by_new_one_is_no_longer_awaited(desk):
    f = desk
    states = {1: "opened", 2: "opened"}
    f.co.gitlab.get_mr_fresh.side_effect = lambda _p, iid, **_: dict(state=states[iid], target_branch="master")
    f.run("release")
    states[1] = "closed"
    new = dict(project_path="root/trade_cloud", mr_iid=2, web_url="https://example.test/2")
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"]["mrs"].append(new))
    f.run("release")
    assert "trade_cloud!2" in f.row()["hint"] and "!1" not in f.row()["hint"]
    states[2] = "merged"
    f.step()
    assert len(f.client.submitted) == len(f.sent) == 1


def test_release_again_with_extra_mr_keeps_tracking(desk):
    """已提过 master 的任务又补了一个 MR 再提一次，以前上线记录对不上，工单跟踪和合并通知会悄悄停掉。"""
    f = desk
    f.run("release")
    gl, f.co._prod_query = f.co.gitlab, lambda *_: []
    gl.get_current_username.return_value = "me"
    late = dict(iid=2, title="fix(#18980): 补丁", web_url="https://example.test/2", source_branch="feature/18980-fix",
                target_branch="master", state="opened", draft=False, assignees=[dict(username="wupy")])
    gl.resolve_user_id.return_value = 7
    gl.list_project_master_mrs.side_effect = lambda project, *, state, **_: (
        [late] if project == "root/trade_cloud" and state == late["state"] == "opened" else [])
    gl.get_mr_fresh.side_effect = lambda _project, iid, **_: dict(late, iid=iid, state="merged" if iid == 1 else late["state"])
    report = f.co.execute_release(zentao_id="18980", item_type="task", trigger_source="再提一次")
    assert report.ok, report.blocked_reason
    s = f.step("WAIT_FOR_EXECUTION")
    assert [m["mr_iid"] for m in s["mrs"]] == [1, 2] and s["tickets"][0]["status"] == "WAIT_FOR_EXECUTION"
    assert len(f.sent) == 1 and not s["merged"]
    row = f.co.get_overview_state()["history"][0]
    assert row["trigger_source"] == "再提一次" and row["progress"]["label"] == "待合并"
    late["state"] = "merged"
    s = f.step()
    assert s["merged"] and len(f.sent) == 2 and "example.test/2" in f.sent[1]
    f.step("EXECUTING")
    assert "执行中" in f.alert.call_args.args[-1] and len(f.client.submitted) == 1


# ---------- 交付时确认执行方式 ----------

CREATE = "【相关SQL】\nCREATE TABLE shipment_info (id bigint PRIMARY KEY);"
DROP = "【相关SQL】\nALTER TABLE shipment_info DROP COLUMN old_name;"


def _confirm(f, note, strategy):
    return f.desk.confirm_delivery(f.co.db.get_task(f.tid), note, strategy)


def _release(f, note, override=""):
    """按给定备注走一遍正式上线，返回本次采用的执行方式。"""
    f.co._collect_zentao_delivery_note.return_value = ("test", note)
    f.co._prod_query = lambda *_: []
    f.co.gitlab.get_current_username.return_value = "me"
    report = f.co.execute_release(zentao_id="18980", item_type="task", dry_run=True, strategy_override=override)
    return report.sql_plan.execution_strategy


def test_delivery_panel_suggests_and_remembers_the_choice(desk):
    f = desk
    view = f.desk.delivery_sql(f.tid, CREATE)
    assert (view["count"], view["suggested"], view["strategy"], view["night"]) == (1, "AUTO", "AUTO", "22:00")
    assert view["items"][0]["risk"] == "新建表" and view["items"][0]["level"] == "LOW"
    assert _confirm(f, CREATE, "TIMER") == "晚上定时执行"
    view = f.desk.delivery_sql(f.tid, CREATE)
    assert (view["suggested"], view["strategy"]) == ("AUTO", "TIMER")
    assert f.desk.delivery_sql(f.tid, "补一句说明\n" + CREATE)["key"] == view["key"]  # 只改文字，SQL 不变
    assert f.desk.delivery_sql(f.tid, DROP)["strategy"] == "MANUAL"  # SQL 换了，不沿用上次的选择
    assert _confirm(f, "【相关SQL】\n无", "TIMER") == ""
    f.prod([{"TABLE_NAME": "shipment_info"}])
    assert f.desk.delivery_sql(f.tid, CREATE)["count"] == 0
    with pytest.raises(FollowupError):
        f.desk.delivery_sql(99999, CREATE)


def test_delivery_panel_skips_slow_checks_for_long_scripts(desk):
    f = desk
    f.runner.query = Mock(side_effect=AssertionError("不应逐条查生产库"))
    rows = "\n".join(f"INSERT INTO sys_i18n_text (id) VALUES ({i});" for i in range(31))
    assert f.desk.delivery_sql(f.tid, "【相关SQL】\n" + rows)["count"] == 31


def test_release_uses_confirmed_choice(desk):
    f = desk
    assert _release(f, CREATE) == "AUTO"
    _confirm(f, CREATE, "MANUAL")
    # 禅道回读的备注空白和说明不同，仍是同一份 SQL
    assert _release(f, "【相关SQL】\n用途：建表\nCREATE TABLE  `shipment_info`\n(id bigint PRIMARY KEY)\xa0;") == "MANUAL"
    assert _release(f, CREATE, "AUTO") == "AUTO"  # 当场指定的优先


@pytest.mark.parametrize("confirmed, note, used", [
    ("AUTO", DROP, "MANUAL"),  # 旧的“立即”不能放行后来加进来的删字段
    ("MANUAL", CREATE.replace("shipment_info", "shipment_new"), "MANUAL"),
])
def test_sql_changed_after_confirmation_takes_the_safer_way(desk, confirmed, note, used):
    f = desk
    _confirm(f, CREATE, confirmed)
    assert _release(f, note) == used


def test_manual_ticket_waits_for_the_human_and_says_so(desk):
    f = desk
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(execution_strategy="MANUAL"))
    f.run("release")
    plan = f.client.submitted[0][0]
    assert (plan.execution_strategy, plan.scheduled_time_ms) == ("MANUAL", None)
    assert "到 ODC 手动执行" in f.sent[0] and "手动执行" in f.row()["hint"] and f.row()["group"] == "active"
    f.step("WAIT_FOR_EXECUTION")
    assert "**处理：** 请到 ODC 手动执行" in f.alert.call_args.args[-1]
    assert (f.row()["group"], f.row()["label"]) == ("attention", "等你手动执行")


def test_drop_column_is_not_told_to_run_before_the_code_update(desk):
    f = desk
    f.run("release")
    assert f.row()["ddl"]  # 建表要赶在晚上更新前
    f.note(DROP.split("\n", 1)[1])
    f.run("refresh")
    f.step("CANCELLED")
    f.confirm()
    assert f.client.submitted[-1][0].execution_strategy == "MANUAL" and not f.row()["ddl"]


def test_approve_api_saves_choice_before_delivering(tmp_path, monkeypatch):
    slot, _ = _init_bare_and_slots(tmp_path)[1:]
    app = create_app(_make_app_cfg(tmp_path, slot, slot))
    ctx = app.state.ctx
    ws = TaskWorkspace(tmp_path / "ws", tmp_path / "ws" / "tasks" / "20001-sql")
    tid = ctx.db.create_task(zentao_id="20001", item_type="task", zentao_url="", title="加表", project="trade_cloud")["id"]
    ctx.db.update_task(tid, status="WAIT_MR_APPROVAL", current_stage="draft_mr", workspace_dir=str(ws.dir))
    deliver = Mock()
    monkeypatch.setattr(ctx.runner, "deliver_mr", deliver)
    client = TestClient(app)

    def approve(**extra):
        return client.post(f"/api/tasks/{tid}/approve-mr", json=dict(
            files=["a.java"], force_ignore_pow=True, zentao_note=CREATE, **extra))

    assert approve(sql_strategy="NOW").status_code == 422
    assert approve(sql_strategy="MANUAL", dry_run_only=True).status_code == 200
    assert "sql_strategy" not in ctx.db.get_task(tid)["extra_context"]
    assert approve(sql_strategy="MANUAL").status_code == 200
    assert ctx.db.get_task(tid)["extra_context"]["sql_strategy"]["strategy"] == "MANUAL" and deliver.call_count == 2
    approved = [e["message"] for e in ctx.db.list_events(tid) if e["event_type"] == "MR_APPROVED"]
    assert any("生产 SQL 审核通过后手动执行" in m for m in approved)


@pytest.mark.skipif(not shutil.which("node"), reason="需要 Node.js")
def test_delivery_panel_page():
    test = r"""
const assert = require('node:assert/strict');
const box = {innerHTML: ''};
globalThis.document = {getElementById: id => id === 'gateSql' ? box : null};
globalThis.state = {mainPage: 'workbench'};
globalThis.toast = () => {};
globalThis.esc = s => String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const calls = [];
let reply = async () => ({count: 2, suggested: 'TIMER', strategy: 'TIMER', night: '22:00', warnings: ['<b>w</b>'], items: [
  {type: 'INSERT', table: 'a', risk: '新增数据', level: 'LOW', envs: [{done: false}]},
  {type: 'UPDATE', table: '<img>', risk: '大表', level: 'HIGH', envs: [{done: false}]}]});
globalThis.api = (url, opts) => { calls.push([url, opts]); return reply(); };
require('node:vm').runInThisContext(require('node:fs').readFileSync(process.argv[1], 'utf8') + ';globalThis.gate = gateSql;');
(async () => {
  assert.ok(gateSqlBox(7, 'n1').includes('正在核对'));
  const picked = await gateSqlChoice(7, 'n1');
  assert.deepEqual(picked, {strategy: 'TIMER', tip: '\n\n生产 SQL 2 条，审核通过后晚上定时执行。'});
  assert.ok(calls.length === 1 && calls[0][1].background);
  assert.ok(!box.innerHTML.includes('<img>') && !box.innerHTML.includes('<b>w') && box.innerHTML.includes('22:00 执行（建议）'));
  assert.ok(box.innerHTML.indexOf('UPDATE') < box.innerHTML.indexOf('INSERT'));  // 需要留意的排前面
  pickGateSql('MANUAL');
  assert.match(gateSqlBox(7, 'n1'), /value="MANUAL" checked/);  // 页面重绘不丢选择
  assert.equal((await gateSqlChoice(7, 'n1')).strategy, 'MANUAL');
  reply = async () => ({count: 0, items: [], warnings: []});
  assert.deepEqual(await gateSqlChoice(7, 'n2'), {strategy: '', tip: ''});
  assert.ok(calls.length === 2 && box.innerHTML === '');
  reply = async () => { throw new Error('<超时>'); };
  assert.equal((await gateSqlChoice(8, 'n2')).strategy, '');
  assert.ok(box.innerHTML.includes('&lt;超时&gt;'));

  // 选好以后再改备注：SQL 没变就保留选择，SQL 变了取更谨慎的，换任务不沿用
  const plan = (key, strategy) => { reply = async () => ({key, count: 1, suggested: strategy, strategy, night: '22:00', warnings: [], items: []}); };
  const run = async (task, note) => (await gateSqlChoice(task, note)).strategy;
  plan('sql-1', 'TIMER');
  assert.equal(await run(9, 'a'), 'TIMER');
  pickGateSql('AUTO');
  assert.equal(await run(9, 'a 改了错别字'), 'AUTO');
  plan('sql-2', 'MANUAL');
  assert.equal(await run(9, 'b'), 'MANUAL');
  pickGateSql('TIMER');
  plan('sql-3', 'AUTO');
  assert.equal(await run(9, 'c'), 'TIMER');
  assert.equal(await run(10, 'c'), 'AUTO');
})().catch(e => { console.error(e); process.exit(1); });
"""
    script = Path(__file__).parents[1] / "web/static/odc.js"
    subprocess.run(["node", "-e", test, str(script)], check=True, timeout=10)


@pytest.mark.skipif(not shutil.which("node"), reason="需要 Node.js")
def test_page_escapes_descriptions_and_shows_each_ticket_once():
    test = r"""
const assert = require('node:assert/strict');
const badge = {style: {}};
globalThis.document = {getElementById: id => id === 'odcBadge' ? badge : null};
globalThis.state = {mainPage: 'workbench'};
globalThis.esc = s => String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
require('node:vm').runInThisContext(require('node:fs').readFileSync(process.argv[1], 'utf8'));
const row = {key: 'external/task/1', task_id: null, zid: '18980', title: '<img src=x onerror=alert(1)>', source: '流水线',
  group: 'attention', label: '审批驳回', hint: '', error: '', ddl: true, sql_count: 1, pending: 1, sql_types: ['DDL'],
  sql_rows: ['"x"'], strategy: 'TIMER', scheduled: '2026-12-24 22:00:00', can_resubmit: true, at: '',
  tickets: [{id: 1, url: 'https://odc.example/1', label: '审批驳回', envs: 'EP', tone: 'err', note: ''}], replaced: []};
const html = _odcRowHtml(row);
assert.ok(!html.includes('<img') && html.includes('data-key="external/task/1"') && html.includes('重新提单'));
assert.ok(html.includes('定时 12-24 22:00') && html.includes('统一更新前执行完'));
assert.ok(!_odcRowHtml({...row, can_resubmit: false, pending: 0, group: 'done'}).includes('<button'));
// 同一张工单以前在任务页最多显示三遍
const line = odcTicketLine({followup: {tickets: [{id: 1, url: 'u', label: '审核中'}]}, odc_stage: 'submitted',
  odc_tickets: [{flow_instance_ids: [1], ticket_urls: ['u']}], existing_odc_flows: [{id: 1, url: 'u'}]});
assert.equal(line.split('ODC #1').length, 2);
assert.ok(odcTicketLine({followup: {tickets: []}, odc_stage: 'waiting'}).includes('合并后自动提单'));
assert.equal(odcTicketLine({followup: {tickets: []}}), '');
_odcSetView({attention: 0, groups: []});
assert.equal(badge.style.display, 'none');
_odcSetView({attention: 2, groups: []});
assert.equal(badge.style.display, '');
"""
    script = Path(__file__).parents[1] / "web/static/odc.js"
    subprocess.run(["node", "-e", test, str(script)], check=True, timeout=10)
