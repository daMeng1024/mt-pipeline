from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from mt_pipeline import release_followup as follow, release_reply
from mt_pipeline.master_release import MasterReleaseCoordinator
from mt_pipeline.release_deployment import verify_handler
from mt_pipeline.sql_risk import build_sql_release_plan, remaining_release_todos
from mt_pipeline.xxl_job import ENVS, FollowupError, XxlAdmin, job_form, parse_job
from mt_pipeline.trace import TaskEventBus
from tests.test_master_release import _make_test_env

JOB = "定时任务配置：在 XXL-Job 调度中心为 trade-crawler 执行器新增定时任务，JobHandler 填 PrimeHandler，调度策略为每天执行一次；任务参数可留空使用默认间隔（0,23）。"
FULL = "定时任务配置：任务名称=[amazon]时间爬取；执行器=trade-crawler；JobHandler=PrimeHandler；执行时间=每天 09:30；路由=一致性HASH"
SQL = "数据库变更：在亿品与梦旋执行【相关SQL】中的 DDL 及导出字段 INSERT（文件已存档于 sql/pending/a.sql）。"
REF = dict(message="original", group="orders", sender="tester", account="me")


def test_only_remove_managed_duplicates():
    note = f"【相关SQL】\nALTER TABLE example ADD x int;\n【需人工处理】\n{SQL}\n{JOB}\nNacos：刷新配置"
    p = build_sql_release_plan(zentao_note_text=note, trigger_message="提master@孟田 定时任务 字段")
    assert SQL not in p.non_sql_todos and JOB in p.non_sql_todos
    assert remaining_release_todos(p.non_sql_todos, has_sql=True, managed_job=JOB) == ["Nacos：刷新配置"]
    assert remaining_release_todos([SQL], has_sql=False) == [SQL]
    mixed = [SQL + "另需手动授权", "测试群消息附带提醒：提master@孟田 定时任务 每天凌晨1点"]
    assert remaining_release_todos(mixed, has_sql=True, managed_job=JOB) == mixed


def test_parse_both_routes_confirm_time_and_default_form():
    assert parse_job([JOB])["time"] == ""
    assert parse_job([JOB])["handler"] == "PrimeHandler"
    assert parse_job([FULL, JOB]).get("blocked")
    assert parse_job([FULL.replace("每天", "仅亿品每天")]).get("blocked")
    assert parse_job(["测试群消息附带提醒：" + FULL]).get("blocked")
    spec = parse_job([FULL])
    assert spec["name"] == "[amazon]时间爬取"
    form = job_form(12, spec)
    assert form["scheduleConf"] == "0 30 9 * * ?" and form["triggerStatus"] == 0
    assert form["executorRouteStrategy"] == "CONSISTENT_HASH" and form["executorParam"] == ""
    assert parse_job([FULL.replace("一致性HASH", "分片广播")])["route"] == "SHARDING_BROADCAST"


def test_admin_checks_identity_and_uses_bulk_ids():
    api = object.__new__(XxlAdmin)
    api.spec, api.group, api.env = parse_job([FULL]), 12, "ep"
    api.form = job_form(12, api.spec)
    row = dict(api.form, id=28)
    def post(path, **form):
        if path.endswith("pageList"):
            return {"data": [row], "total": 1}
        assert path == "/jobinfo/start" and form == {"ids[]": 28}
        row["triggerStatus"] = 1
    api._post = post
    assert api.switch(28, True)["running"]
    with pytest.raises(FollowupError):
        api.read(29)
    row["scheduleConf"] = "0 40 9 * * ?"
    with pytest.raises(FollowupError):
        api.switch(28, True)


@pytest.fixture
def flow(tmp_path, monkeypatch):
    cfg, db, pool = _make_test_env(tmp_path)
    cfg.master_release.enabled = True
    task = db.create_task(zentao_id="18980", item_type="task", title="货件", project="trade_cloud", zentao_url="")
    rel = dict(ok=True, phase="promoted", sql_count=0, pending_sql_count=0, non_sql_todos=[JOB, "授权：保留"],
               mrs=[dict(project_path="root/trade_cloud", mr_iid=1, web_url="https://example.test/1")])
    (tmp_path / "docs").mkdir()
    db.update_task(task["id"], status="DELIVERED", workspace_dir=str(tmp_path), extra_context={"master_release": rel})
    gl = Mock()
    gl.get_mr_fresh.return_value = dict(state="merged", target_branch="master", merged_at="2026-12-23T00:00:00Z")
    gl.api.return_value = dict(target_branch="master", changes=[
        dict(new_path="trade-module/trade-crawler/src/main/java/Prime.java", diff='+ @XxlJob("PrimeHandler")')])
    co = MasterReleaseCoordinator(cfg, db, pool, Mock(), gitlab_client=gl, event_bus=TaskEventBus())
    f = SimpleNamespace(now=datetime(2026, 12, 23, 10), jobs={}, issued=[], fail=None, sent=[], co=co, tid=task["id"])

    class Client:
        def __init__(self, config, env, spec, query):
            self.env = env

        def read(self, expected=None):
            row = f.jobs.get(self.env)
            assert not expected or row["id"] == expected
            return dict(row) if row else None

        def create_paused(self):
            f.issued.append(self.env)
            f.jobs[self.env] = dict(id=1 + ENVS.index(self.env), running=False)
            return self.read()

        def online(self):
            return True

        def switch(self, job_id, active):
            if f.fail == self.env and active:
                raise TimeoutError
            f.jobs[self.env]["running"] = active
            return self.read()

        def first_run(self, job_id, since):
            return "失败" if self.env == "ep" else "成功"

    monkeypatch.setattr(follow, "verify_registration", lambda *_: None)
    monkeypatch.setattr(follow, "send_reply", lambda cfg, s: f.sent.append(release_reply.reply_text(s)))
    f.runner = follow.ReleaseFollowups(co, clock=lambda: f.now, admin=Client)
    f.run = lambda action, **kwargs: f.runner.run(f.tid, action, **kwargs)
    f.configure = lambda: f.run("configure", daily="09:30", name="[amazon]时间爬取", route="CONSISTENT_HASH")
    return f


def test_recovery_approval_live_report_and_first_run(flow, tmp_path):
    f = flow
    events = f.co.event_bus.subscribe(f.tid)
    assert not f.run("release", origin=REF)["configured"]
    assert events.get_nowait() == {"event": "state", "data": {
        "task_id": f.tid, "current_stage": "release", "status": "DELIVERED"}}
    assert not f.issued and not f.sent
    view = f.configure()
    assert view["auto_at"] == "2026-12-24 09:00:00" and not any(j["running"] for j in f.jobs.values())
    assert len(f.sent) == 1
    text = f.sent[0]
    assert all(t in text for t in ("一致性 HASH", "09:30", "2026-12-24 09:00", "EP、MX 已配置"))
    assert text.startswith("✅ 代码已合并至 **master**\n\n**任务：** [#18980]")
    assert "**名称：** PrimeHandler" in text.split("\n\n")
    assert "[查看 MR](https://example.test/1)" in text
    assert "**执行：** 每天 09:30（北京时间） | 一致性 HASH" in text
    assert all("\n" not in paragraph for paragraph in text.split("\n\n"))
    assert not any(t in text for t in ("时间爬取", "EP #1", "MX #2", "错过不补跑"))
    text = (tmp_path / "docs/master-release.md").read_text()
    assert JOB not in text and "授权：保留" in text
    f.co._state = f.co._load_state()
    f.run("refresh")
    f.run("reply")
    f.configure()
    assert f.issued == ["ep", "mx"] and len(f.sent) == 1
    f.now = datetime(2026, 12, 24, 8, 59)
    f.runner.tick()
    assert not any(j["running"] for j in f.jobs.values())
    f.now += timedelta(minutes=1)
    f.runner.tick()
    assert all(j["running"] for j in f.jobs.values())
    f.now += timedelta(minutes=35)
    f.runner.tick()
    f.runner.tick()
    f.co.notifier.send_to_control_group.assert_called_once()
    assert all(not j["running"] for j in f.run("pause")["jobs"].values())


def test_auto_create_explicit_daily_time_and_cancel(flow):
    f = flow
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(non_sql_todos=[FULL]))
    assert f.run("release", origin=REF)["configured"]
    assert not f.run("cancel")["auto_at"]
    f.now += timedelta(days=1)
    f.runner.tick()
    assert not any(j["running"] for j in f.jobs.values())
    assert all(j["running"] for j in f.run("start", deployed=True)["jobs"].values())


def test_duplicate_unknown_config_and_partial_switch(flow):
    f = flow
    f.jobs["mx"] = dict(id=92, running=False)
    assert "同名" in f.configure()["error"] and not f.issued
    f.jobs.clear()
    f.configure()
    f.fail = "mx"
    assert "未全部成功" in f.run("start", deployed=True)["error"]
    assert not any(j["running"] for j in f.jobs.values())


def test_unknown_deployment_or_unmerged_does_not_start(flow, monkeypatch):
    f = flow
    f.configure()
    f.co.gitlab.get_mr_fresh.return_value["state"] = "opened"
    assert "未全部合并" in f.run("start", deployed=True)["error"]
    f.co.gitlab.get_mr_fresh.return_value["state"] = "merged"
    monkeypatch.setattr(follow, "verify_registration", Mock(side_effect=FollowupError("注册未确认")))
    f.now += timedelta(days=1)
    f.runner.tick()
    assert not any(j["running"] for j in f.jobs.values())
    assert f.runner._get(f.tid)["auto_at"]
    f.co.notifier.send_to_control_group.assert_called_once()


def test_dry_run_no_action_and_reply_timeout_no_duplicate(flow, monkeypatch):
    f = flow
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(dry_run=True))
    with pytest.raises(FollowupError):
        f.configure()
    assert not f.issued
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(dry_run=False))
    reply = Mock(side_effect=TimeoutError)
    monkeypatch.setattr(follow, "send_reply", reply)
    f.run("release", origin=REF)
    assert "待核实" in f.configure()["reply"]
    f.co._state = f.co._load_state()
    f.run("reply")
    reply.assert_called_once()


def test_refresh_through_live_api_with_event_bus(tmp_path):
    from fastapi.testclient import TestClient
    from mt_pipeline.app import create_app
    cfg, _, _ = _make_test_env(tmp_path)
    app = create_app(cfg)
    ctx = app.state.ctx
    ctx.master_release.config.master_release.enabled = True
    task = ctx.db.create_task(zentao_id="18980", item_type="task", zentao_url="", title="测试",
                              project="trade_cloud")
    ctx.db.update_task(task["id"], status="DELIVERED", extra_context={"master_release": {
        "ok": True, "phase": "merged", "sql_count": 0, "pending_sql_count": 0,
        "non_sql_todos": [JOB], "mrs": []}})
    client = TestClient(app)
    url = f"/api/tasks/{task['id']}/release-followup"
    result = client.post(url, json={"action": "refresh"})
    assert result.status_code == 200
    assert result.json()["spec"]["handler"] == "PrimeHandler" and not result.json()["jobs"]
    assert client.post(url, json={"action": "configure", "daily": "25:00"}).status_code == 422
    assert client.post(url, json={"action": "tick"}).status_code == 422


def test_route_must_match_added_code(flow):
    f = flow
    f.run("refresh")
    state = f.runner._get(f.tid)
    state["spec"]["route"] = "SHARDING_BROADCAST"
    with pytest.raises(FollowupError, match="分片"):
        verify_handler(f.co, state)
    f.co.gitlab.api.return_value["changes"][0]["diff"] += "\n+getShardIndex(); getShardTotal();"
    verify_handler(f.co, state)


def test_refresh_old_ticket_requires_matching_sql_and_production(flow):
    f = flow
    note = "【相关SQL】\nCREATE TABLE shipment_info (id bigint PRIMARY KEY);"
    plan = build_sql_release_plan(zentao_note_text=note)
    ids = {"flow_ids": [123]}
    f.co._state["submitted_odc_fingerprints"] = {fp: ids for fp in follow.plan_hashes(f.co, "18980", plan).values()}
    f.co._collect_zentao_delivery_note = Mock(return_value=("test", note))
    f.co._odc_client_factory = Mock()
    url = "https://odc.example/#/task?taskId=123"
    f.co._odc_client_factory.return_value.find_related_flow_instances.return_value = [
        dict(id=123, url=url, status="EXECUTION_SUCCEEDED")]
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(
        sql_count=1, pending_sql_count=1, execution_strategy="AUTO",
        odc_tickets=[dict(flow_instance_ids=[123], ticket_urls=[url])]))
    f.runner.query = lambda: lambda env, sch, sql: [{"TABLE_NAME": "shipment_info"}] if env == "ep" else []
    assert "待复核" in f.run("refresh")["summary"][0]
    assert f.runner._get(f.tid)["pending"] == 1
    f.runner.query = lambda: lambda *_: [{"TABLE_NAME": "shipment_info"}]
    assert "全部生效" in f.run("refresh")["summary"][0]
    assert f.runner._get(f.tid)["pending"] == 0
    f.co._collect_zentao_delivery_note.return_value = ("test", note.replace("shipment_info", "other_table"))
    assert "不一致" in f.configure()["error"]
    assert not f.issued and not f.sent


@pytest.mark.parametrize("kind, label", [("task", "任务"), ("bug", "缺陷")])
def test_personal_markdown_links_and_timer(monkeypatch, kind, label):
    cfg = SimpleNamespace(paths=SimpleNamespace(zentao_base_url="https://zt.example/zentao/"))
    state = dict(zid="18980", kind=kind, title="核验装箱数量", sql_count=2, pending=1, sql_types=["DDL", "DML"],
                 tickets=[dict(id=12, url="https://odc.example/#/task?taskId=12", status="APPROVING")],
                 strategy="TIMER", scheduled="2026-12-23 22:00", mrs=[], origin=REF)
    text = release_reply.reply_text(state, base_url=cfg.paths.zentao_base_url)
    assert "DDL、DML" in text and "可能影响业务" in text and "22:00" in text
    url = f"https://zt.example/zentao/{kind}-view-18980.html"
    assert f"**{label}：** [#18980]({url}) 核验装箱数量" in text.split("\n\n")
    assert f"**链接：** [禅道详情]({url}) | [ODC #12]" in text
    assert "[ODC #12](https://odc.example/#/task?taskId=12)" in text
    assert "**影响：** 可能影响业务\n\n**处理：** 审核通过后定于 2026-12-23 22:00 执行" in text
    assert all("\n" not in paragraph for paragraph in text.split("\n\n"))
    send = Mock(return_value={"result": True})
    monkeypatch.setattr(release_reply, "_run_dws", send)
    monkeypatch.setattr(release_reply, "get_self_dingtalk_info", lambda _: {"open_id": "me"})
    release_reply.send_reply(cfg, state)
    args = send.call_args.args[1]
    assert args[:5] == ["chat", "message", "send", "--group", "orders"]
    assert args[args.index("--at-open-dingtalk-ids")+1] == "tester"
    assert args[args.index("--text")+1] == text + "\n\n<@tester>"
    assert "--uuid" in args
    release_reply.send_reply(cfg, state)
    assert args == send.call_args.args[1]
    state["origin"] = dict(REF, sender="me", group="personal")
    release_reply.send_reply(cfg, state)
    personal = send.call_args.args[1]
    assert "--at-open-dingtalk-ids" not in personal
    assert personal[personal.index("--text")+1] == text
    assert personal[personal.index("--uuid")+1] != args[args.index("--uuid")+1]
    state["tickets"][0]["status"] = "WAIT_FOR_CONFIRM"
    assert release_reply.reply_text(state).startswith("⚠️ **上线变更需要人工处理**")
    state["origin"] = dict(REF, account="other")
    with pytest.raises(FollowupError):
        release_reply.send_reply(cfg, state)


def test_release_card_compact_success_and_multiple_mrs():
    state = dict(
        zid="18980", kind="task", title="【FBA】爬虫获取店铺后台货件管理页面的符合Prime要求列的时间信息",
        sql_count=2, sql_types=["DDL", "DML"], pending=0, strategy="AUTO", hashes={"ep": "a", "mx": "b"},
        tickets=[dict(id=12, url="https://odc.example/#/task?taskId=12", status="EXECUTION_SUCCEEDED")],
        mrs=[dict(project_path="root/cloud", mr_iid=1, web_url="https://git.example/1")], merged=True,
        configured=True, spec=dict(name="[amazon]货件Prime时间爬取", handler="PrimeHandler",
                                   route="CONSISTENT_HASH", time="09:30"),
        jobs={"ep": {"running": False}, "mx": {"running": False}}, auto_at="2026-12-24 09:00:00")
    fields = release_reply.reply_text(state, base_url="https://zt.example").split("\n\n")
    assert len(fields) == 8 and all("\n" not in f and "•" not in f for f in fields)
    assert fields[1] == "**任务：** [#18980](https://zt.example/task-view-18980.html) 【FBA】货件 Prime 时间爬取"
    assert fields[2].count("](") == 3
    assert fields[3] == "**变更：** DDL、DML 已自动执行，EP、MX 已全部生效（评估不影响业务）"
    assert fields[5] == "**名称：** PrimeHandler"
    state["merged"] = False
    state["mrs"].append(dict(project_path="root/web", mr_iid=2, web_url="https://git.example/2"))
    text = release_reply.reply_text(state)
    assert "⏳" in text and "已合并" not in text
    assert "[cloud !1](https://git.example/1) | [web !2](https://git.example/2)" in text
