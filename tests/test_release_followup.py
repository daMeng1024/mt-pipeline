import json
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from mt_pipeline import master_release, release_followup as follow, release_reply
from mt_pipeline.master_release import MasterReleaseCoordinator
from mt_pipeline.release_deployment import verify_handler
from mt_pipeline.sql_risk import SqlReleasePlan, build_sql_release_plan, remaining_release_todos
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
    ticket = "SQL：发版前提工单，在亿品、梦旋生产库分别执行上方【相关SQL】中的 2 条 DDL"
    assert remaining_release_todos([ticket, "SQL：【相关SQL】执行后手动刷新缓存"], has_sql=True) == [
        "SQL：【相关SQL】执行后手动刷新缓存"]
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
    gl.list_project_master_mrs.return_value = []
    gl.get_mr_fresh.return_value = dict(state="merged", target_branch="master", merged_at="2026-12-23T00:00:00Z")
    gl.api.return_value = dict(target_branch="master", changes=[
        dict(new_path="trade-module/trade-crawler/src/main/java/Prime.java", diff='+ @XxlJob("PrimeHandler")')])
    co = MasterReleaseCoordinator(cfg, db, pool, Mock(), gitlab_client=gl, event_bus=TaskEventBus())
    f = SimpleNamespace(now=datetime(2026, 12, 23, 10), jobs={}, issued=[], fail=None, sent=[], rerun="失败",
                        co=co, tid=task["id"])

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

        def last_run(self, job_id, since):
            return f.rerun

    monkeypatch.setattr(follow, "verify_registration", lambda *_: None)
    f.alert = Mock()
    monkeypatch.setattr(follow, "send_work_message", f.alert)
    f.block = Mock()
    monkeypatch.setattr(follow, "send_block_notice", f.block)

    def send(cfg, state, *, started=False):
        assert state["merged"]
        render = release_reply.started_text if started else release_reply.reply_text
        f.sent.append(render(state))

    monkeypatch.setattr(follow, "send_reply", send)
    f.runner = follow.ReleaseFollowups(co, clock=lambda: f.now, admin=Client)
    f.run = lambda action, **kwargs: f.runner.run(f.tid, action, **kwargs)
    f.configure = lambda: f.run("configure", daily="09:30", name="[amazon]时间爬取", route="CONSISTENT_HASH")
    return f


@pytest.mark.parametrize("external", [False, True])
def test_stuck_release_is_reported_once_until_it_recovers(flow, external):
    f = flow
    good = f.co.gitlab.get_mr_fresh.return_value
    good["state"] = "opened"
    if external:
        entry = dict(item_type="task", zentao_id="555", title="外部", mrs=[
            dict(project_path="root/trade_cloud", mr_iid=5, web_url="https://example.test/5")], sql_count=0)
        f.runner.track_external(entry, SqlReleasePlan(), REF)
    else:
        f.run("release", origin=REF)

    def tick(error=None):
        f.co.gitlab.get_mr_fresh.side_effect = error
        f.now += timedelta(minutes=5)
        f.runner.tick()

    stuck = follow.FollowupError("SQL 与本次上线记录不一致")
    tick(TimeoutError())
    tick()
    tick(TimeoutError())
    tick(stuck)
    f.block.assert_not_called()  # 每次错误都不同或已恢复，是抖动
    f.block.side_effect = release_reply.WorkChatUnavailable("群不可用")
    tick(stuck)
    f.block.side_effect = None
    tick(stuck)  # 上次确认没发出去，补发
    f.co._state = f.co._load_state()
    tick(stuck)
    assert f.block.call_count == 2 and f.block.call_args.args[2] == str(stuck)
    tick()
    tick(stuck)
    tick(stuck)
    assert f.block.call_count == 3 and not f.alert.called and not f.sent


def test_old_error_is_not_reported_after_upgrade(flow):
    f = flow
    f.co.gitlab.get_mr_fresh.side_effect = follow.FollowupError("旧错误")
    f.run("release", origin=REF)
    del f.co._state["release_followups"][str(f.tid)]["alerted"]
    f.now += timedelta(minutes=5)
    f.runner.tick()
    f.block.assert_not_called()


def test_block_notice_does_not_need_merged_mrs(monkeypatch, tmp_path):
    cfg, *_ = _make_test_env(tmp_path)
    monkeypatch.setattr(release_reply, "_work_group", lambda *_: "g")
    monkeypatch.setattr(release_reply, "_work_robot", lambda *_: ("t", "s"))
    send = Mock(return_value=(True, ""))
    monkeypatch.setattr(release_reply.ShaniuNotifier, "send_robot_markdown", send)
    state = dict(zid="19036", kind="task", title="【海外仓】头程差异", mrs=[
        dict(project_path="root/trade_cloud", mr_iid=9, web_url="https://example.test/9")])
    release_reply.send_block_notice(cfg, state, "冲突自动消解失败\n请人工处理")
    title, text = send.call_args.args[2:]
    assert title == "Task #19036 上线被拦" and "**原因：** 冲突自动消解失败 请人工处理" in text
    assert "[trade_cloud !9](https://example.test/9)" in text
    with pytest.raises(follow.FollowupError):
        release_reply.send_work_message(cfg, state, "x", "y")  # 其余消息仍要求全部合并


def test_recovery_approval_live_report_and_first_run(flow, tmp_path):
    f = flow
    events = f.co.event_bus.subscribe(f.tid)
    f.co.gitlab.get_mr_fresh.return_value["state"] = "opened"
    assert not f.run("release", origin=REF)["configured"]
    assert events.get_nowait() == {"event": "state", "data": {
        "task_id": f.tid, "current_stage": "release", "status": "DELIVERED"}}
    assert not f.issued and not f.sent
    f.co.gitlab.get_mr_fresh.return_value["state"] = "merged"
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
    assert len(f.sent) == 2 and "EP、MX 定时任务已开启" in f.sent[1]
    assert all(t in f.sent[1] for t in ("#18980", "PrimeHandler", "2026-12-24 09:00", "每天 09:30"))
    f.co._state = f.co._load_state()
    f.now += timedelta(minutes=35)
    f.runner.tick()
    f.runner.tick()
    f.co.notifier.send_to_control_group.assert_not_called()
    f.alert.assert_called_once()
    assert all(not j["running"] for j in f.run("pause")["jobs"].values())
    assert len(f.sent) == 2


def test_auto_create_explicit_daily_time_and_cancel(flow):
    f = flow
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(non_sql_todos=[FULL]))
    assert f.run("release", origin=REF)["configured"]
    assert not f.run("cancel")["auto_at"]
    f.now += timedelta(days=1)
    f.runner.tick()
    assert not any(j["running"] for j in f.jobs.values())
    assert all(j["running"] for j in f.run("start", deployed=True)["jobs"].values())
    assert len(f.sent) == 2 and "定时任务已开启" in f.sent[1]
    f.run("start", deployed=True)
    f.run("pause")
    f.run("start", deployed=True)
    assert len(f.sent) == 2


def test_duplicate_unknown_config_and_partial_switch(flow):
    f = flow
    f.jobs["mx"] = dict(id=92, running=False)
    assert "同名" in f.configure()["error"] and not f.issued
    f.jobs.clear()
    f.configure()
    f.fail = "mx"
    assert "未全部成功" in f.run("start", deployed=True)["error"]
    assert len(f.sent) == 1 and not f.runner._get(f.tid).get("start_reply")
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
    f.co.notifier.send_to_control_group.assert_not_called()
    f.alert.assert_called_once()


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
    f.co._odc_client_factory.return_value.get_flow_instance.return_value = dict(
        id=123, url=url, status="EXECUTION_SUCCEEDED")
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
def test_personal_markdown_links_and_timer(tmp_path, monkeypatch, kind, label):
    cfg, _, _ = _make_test_env(tmp_path)
    cfg.paths.zentao_base_url = "https://zt.example/zentao/"
    chat = tmp_path / "agent-workspace/ongoing/xxl-job/chooseChat.json"
    chat.parent.mkdir(parents=True)
    group = dict(title="个人工作消息处理", openConversationId="private")
    chat.write_text(json.dumps(dict(method="chooseChat", success=True, result=group)))
    state = dict(zid="18980", kind=kind, title="核验装箱数量", sql_count=2, pending=1, sql_types=["DDL", "DML"],
                 tickets=[dict(id=12, url="https://odc.example/#/task?taskId=12", status="APPROVING")],
                 strategy="TIMER", scheduled="2026-12-23 22:00", high_risk=True, merged=True, origin=REF,
                 mrs=[dict(project_path="root/cloud", mr_iid=2, already_merged=True)])
    text = release_reply.reply_text(state, base_url=cfg.paths.zentao_base_url)
    assert "DDL、DML" in text and "可能影响业务" in text and "22:00" in text
    url = f"https://zt.example/zentao/{kind}-view-18980.html"
    assert f"**{label}：** [#18980]({url}) 核验装箱数量" in text.split("\n\n")
    assert f"**链接：** [禅道详情]({url}) | [ODC #12]" in text
    assert "[ODC #12](https://odc.example/#/task?taskId=12)" in text
    assert "**影响：** 可能影响业务\n\n**处理：** 审核通过后定于 2026-12-23 22:00 执行" in text
    assert all("\n" not in paragraph for paragraph in text.split("\n\n"))
    cfg.paths.agent_root_dir = str(tmp_path)
    path = tmp_path / "config/dingtalk/daily-review-webhook.json"
    path.parent.mkdir(parents=True)
    lookup = Mock(return_value={"result": {"groups": [group]}})
    send = Mock(return_value=(True, "ok"))
    monkeypatch.setattr(release_reply, "_run_dws", lookup)
    monkeypatch.setattr(release_reply, "get_self_dingtalk_info", lambda _: {"open_id": "me"})
    monkeypatch.setattr(release_reply.ShaniuNotifier, "send_robot_markdown", send)
    with pytest.raises(release_reply.WorkChatUnavailable, match="傻妞1号"):
        release_reply.send_reply(cfg, state)
    send.assert_not_called()
    path.write_text(json.dumps(dict(accessToken="work-test", secret="test")))
    cfg.notifications.enabled = False
    cfg.dingtalk_control.enabled = True
    cfg.paths.shaniu_config = str(tmp_path / "other.json")
    release_reply.send_reply(cfg, state)
    assert send.call_args.args[:2] == ("work-test", "test")
    assert send.call_args.args[3] == text and "orders" not in text and "tester" not in text
    state.update(spec=parse_job([FULL]), configured=True, started_at="2026-12-24 09:00:00",
                 jobs={"ep": {"running": True}, "mx": {"running": True}})
    release_reply.send_reply(cfg, state, started=True)
    assert "定时任务已开启" in send.call_args.args[3]
    send.return_value = (False, "未确认")
    with pytest.raises(FollowupError, match="未确认"):
        release_reply.send_reply(cfg, state)
    group["openConversationId"] = "another"
    with pytest.raises(FollowupError, match="未核实"):
        release_reply.send_reply(cfg, state)
    assert send.call_count == 3
    assert all(c.args[1] == ["chat", "+chat-search", "--keyword", "个人工作消息处理"] for c in lookup.call_args_list)
    group["openConversationId"] = "private"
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


def test_wait_all_repos_without_sql_or_jobs_and_resume_after_restart(flow):
    f = flow
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(
        non_sql_todos=[], mrs=[dict(project_path=p, mr_iid=1, web_url="https://example.test/1")
                              for p in ("root/trade_cloud", "root/app")]))
    status = {"root/trade_cloud": "merged", "root/app": "opened"}
    f.co.gitlab.get_mr_fresh.side_effect = lambda project, iid, **kw: dict(
        state=status[project], target_branch="master")
    assert not f.run("release", origin=REF)["can_reply"]
    assert not f.run("reply")["reply"] and not f.sent
    f.co._state = f.co._load_state()
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert not f.sent
    status["root/app"] = "merged"
    assert f.run("refresh")["merged"] and not f.sent
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert len(f.sent) == 1 and "已合并" in f.sent[0] and "待合并" not in f.sent[0]
    assert "trade_cloud !1" in f.sent[0] and "app !1" in f.sent[0]
    f.co._state = f.co._load_state()
    f.now += timedelta(minutes=10)
    f.runner.tick()
    f.run("reply")
    assert len(f.sent) == 1


def test_watch_other_repo_and_wrong_target_cannot_bypass_merge(flow):
    f = flow
    def setup(extra):
        extra["master_release"].update(non_sql_todos=[])
        extra["mr_watch"] = dict(mrs=[dict(project_path="root/app", iid=1, target="master"),
                                      dict(project_path="root/other", iid=2, target="dev")])
    f.co.db.mutate_extra_context(f.tid, setup)
    target = {"root/trade_cloud": "master", "root/app": "dev"}
    f.co.gitlab.get_mr_fresh.side_effect = lambda p, iid, **kw: dict(state="merged", target_branch=target[p])
    assert not f.run("release")["merged"] and not f.sent
    target["root/app"] = "master"
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert len(f.sent) == 1


def test_no_mr_no_send_and_refresh_alone_does_not_schedule(flow):
    f = flow
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(non_sql_todos=[]))
    assert f.run("refresh")["merged"]
    f.now += timedelta(minutes=10)
    f.runner.tick()
    assert not f.sent
    f.co._state["release_followups"].clear()
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(mrs=[]))
    assert not f.run("release")["merged"]
    assert not f.run("reply")["can_reply"] and not f.sent


def test_legacy_pending_notification_and_started_confirmation_are_independent(flow, monkeypatch):
    f = flow
    f.co.gitlab.get_mr_fresh.return_value["state"] = "opened"
    f.configure()
    state = f.runner._get(f.tid)
    state.pop("notify_on_merge")
    state.update(reply="已发送", origin=REF)
    f.runner._save(state)
    f.co.gitlab.get_mr_fresh.return_value["state"] = "merged"
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert len(f.sent) == 1
    state = f.runner._get(f.tid)
    state.pop("notify_on_merge")
    f.runner._save(state)
    attempt = Mock(side_effect=TimeoutError)
    monkeypatch.setattr(follow, "send_reply", attempt)
    view = f.run("start", deployed=True)
    assert view["reply"] == "已发送" and "待核实" in view["start_reply"]
    assert all(j["running"] for j in f.jobs.values())
    f.co._state = f.co._load_state()
    f.run("start", deployed=True)
    f.run("reply")
    attempt.assert_called_once()
    assert attempt.call_args.kwargs == dict(started=True)


def test_external_mrs_wait_without_configuring_jobs(flow):
    f = flow
    entry = dict(zentao_id="20555", item_type="bug", title="外部缺陷", sql_count=0, non_sql_todos=[FULL],
                 mrs=[dict(project_path="root/app", mr_iid=8, web_url="https://example.test/8")])
    f.co.gitlab.get_mr_fresh.return_value["state"] = "opened"
    plan = build_sql_release_plan()
    f.runner.track_external(entry, plan, {"account": "me"})
    assert not f.sent
    f.co._state = f.co._load_state()
    f.co.gitlab.get_mr_fresh.return_value["state"] = "merged"
    f.now += timedelta(minutes=5)
    f.runner.tick()
    f.runner.track_external(entry, plan, {"account": "me"})
    assert len(f.sent) == 1 and "#20555" in f.sent[0] and not f.issued


def test_poller_only_consumes_request_and_never_broadcasts_report(flow, monkeypatch):
    f = flow
    cfg = f.co.config
    cfg.master_release.notify_group_id = "orders"
    f.co.execute_release = Mock()
    poller = master_release.MasterReleasePoller(cfg, f.co, f.co.notifier)
    poller._self_info = {"open_id": "me"}
    msg = dict(openMessageId="m1", senderOpenDingTalkId="tester", senderName="测试",
               createTime="2026-12-23 09:23:38", content="https://zt.example/task-view-18980.html 提master@孟田")
    lookup = Mock(return_value={"result": {"messages": [msg]}})
    monkeypatch.setattr(master_release, "_run_dws", lookup)
    assert poller.poll_once()["handled"] == 1
    assert poller.poll_once()["handled"] == 0
    assert f.co.execute_release.call_args.kwargs["origin"] == {"account": "me"}
    f.co.notifier.send_to_control_group.assert_not_called()
    assert all(c.args[1][:3] == ["chat", "message", "list"] for c in lookup.call_args_list)


def test_late_mr_must_merge_not_just_disappear(flow):
    f = flow
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(non_sql_todos=[]))
    late = dict(iid=1, source_branch="feature/task-18980-more", web_url="https://example.test/extra")
    gl = f.co.gitlab
    gl.list_project_master_mrs.side_effect = lambda project, **kw: (
        [late] if project == "web/trade-web" and not kw.get("author_username") else [])
    assert not f.run("release")["merged"] and not f.sent
    assert f.runner._get(f.tid)["extra_mrs"][0]["project_path"] == "web/trade-web"
    gl.list_project_master_mrs.side_effect = None
    gl.get_mr_fresh.side_effect = lambda project, iid, **kw: dict(
        state="closed" if project == "web/trade-web" else "merged", target_branch="master")
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert not f.sent
    gl.get_mr_fresh.side_effect = None
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert len(f.sent) == 1 and "trade-web !1" in f.sent[0]


def test_refresh_after_start_never_sends_first_run_alert(flow):
    f = flow
    f.configure()
    f.run("start", deployed=True)
    f.run("refresh")
    f.alert.assert_not_called()
    f.now += timedelta(minutes=5)
    f.runner.tick()
    f.alert.assert_called_once()


def test_rerun_after_failed_first_run_updates_page_without_second_alert(flow):
    f = flow
    f.configure()
    f.run("start", deployed=True)
    for _ in range(2):
        f.now += timedelta(minutes=5)
        f.runner.tick()
    assert f.runner._get(f.tid)["jobs"]["ep"]["first"] == "失败"
    f.rerun = "成功"
    f.now += timedelta(minutes=5)
    f.runner.tick()
    s = f.runner._get(f.tid)
    assert s["jobs"]["ep"]["first"] == "失败，重跑后成功" and s["jobs"]["mx"]["first"] == "成功"
    f.alert.assert_called_once()
    checked = s["checked_at"]
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert f.runner._get(f.tid)["checked_at"] == checked  # 有定论后停止查询


def test_group_lookup_failure_is_safe_to_retry_before_send(flow, monkeypatch):
    f = flow
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(non_sql_todos=[]))
    send = Mock(side_effect=[release_reply.WorkChatUnavailable("无法核实群，未发送"), None])
    monkeypatch.setattr(follow, "send_reply", send)
    failed = f.run("release")
    assert not failed["reply"] and "未发送" in failed["error"]
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert send.call_count == 2 and f.runner._get(f.tid)["reply"] == "已发送"


def test_no_notification_on_incomplete_gitlab_read(flow):
    f = flow
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(non_sql_todos=[]))
    gl = f.co.gitlab
    gl.list_project_master_mrs.side_effect = TimeoutError()
    res = f.run("release")
    assert not res["merged"] and not res["reply"] and not f.sent
    gl.list_project_master_mrs.side_effect = None
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert len(f.sent) == 1


def test_open_master_search_includes_later_pages_and_rejects_repeat():
    gl = object.__new__(master_release.GitLabReleaseClient)
    full = [{"iid": i} for i in range(1, 51)]
    gl.api = Mock(side_effect=[full, [{"iid": 51}]])
    rows = gl.list_project_master_mrs("root/app", author_username="me")
    assert rows[-1]["iid"] == 51
    assert gl.api.call_args.kwargs["params"]["page"] == 2
    gl.api = Mock(side_effect=[full, full])
    with pytest.raises(master_release.MasterReleaseError, match="分页重复"):
        gl.list_project_master_mrs("root/app")
    gl.api = Mock(side_effect=[full, [{"iid": 51}, {"iid": 50}]])
    with pytest.raises(master_release.MasterReleaseError, match="分页重复"):
        gl.list_project_master_mrs("root/app")


def test_old_client_cannot_forward_report_to_control_group(tmp_path):
    from fastapi.testclient import TestClient
    from mt_pipeline.app import create_app
    from mt_pipeline.models import MasterReleaseRequest

    cfg, _, _ = _make_test_env(tmp_path)
    app = create_app(cfg)
    ctx = app.state.ctx
    ctx.notifier.send_to_control_group = Mock()
    task = ctx.db.create_task(zentao_id="12345", item_type="task", title="测试", project="trade_cloud", zentao_url="")
    ctx.master_release.execute_release = Mock(return_value=master_release.MasterReleaseReport(
        zentao_id="12345", item_type="task", title="测试", dry_run=False, trigger_source="Web",
        sql_plan=build_sql_release_plan()))
    client = TestClient(app)
    assert "notify_control_group" not in MasterReleaseRequest.model_fields
    for path in (f"/api/tasks/{task['id']}/master-release", "/api/master-release/12345"):
        result = client.post(path, json={"notify_control_group": True})
        assert result.status_code == 200 and result.json()["markdown"]
    ctx.notifier.send_to_control_group.assert_not_called()


@pytest.fixture
def sql_flow(flow):
    from tests.test_master_release import _FakeOdc

    f = flow
    f.client = _FakeOdc()
    f.co._odc_client_factory = lambda: f.client
    note = "【相关SQL】\nCREATE TABLE shipment_info (id bigint PRIMARY KEY);"
    plan = build_sql_release_plan(zentao_note_text=note)
    f.co._collect_zentao_delivery_note = Mock(return_value=("test", note))
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(
        sql_count=1, pending_sql_count=1, execution_strategy="AUTO", defer_odc=True,
        sql_hashes=follow.plan_hashes(f.co, "18980", plan), non_sql_todos=[]))
    f.runner.query = lambda: lambda *_: []
    return f


def test_wait_every_repo_then_notify_and_order_once(sql_flow):
    f = sql_flow
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"]["mrs"].append(
        dict(project_path="root/app", mr_iid=1, web_url="https://example.test/app/1")))
    opened = True
    f.co.gitlab.get_mr_fresh.side_effect = lambda project, *_a, **_k: dict(
        state="opened" if project == "root/app" and opened else "merged", target_branch="master")
    assert f.run("release")["odc_stage"] == "waiting"
    opened = False
    assert f.run("refresh")["merged"]
    assert not f.sent and not f.client.submitted
    f.co._state = f.co._load_state()
    f.now += timedelta(days=1)
    f.runner.tick()
    assert "通知后提单，审核通过后立即执行" in f.sent[0] and "已提交" not in f.sent[0]
    assert f.runner._get(f.tid)["odc_stage"] == "submitted"
    f.co._state = f.co._load_state()
    f.now += timedelta(days=1)
    f.runner.tick()
    assert len(f.sent) == len(f.client.submitted) == 1
    assert f.client.submitted[0][1]["generate_rollback_plan"] is True
    assert not f.issued and not f.runner._get(f.tid)["auto_at"]


def test_unknown_submission_persisted_before_request_and_never_replayed(sql_flow):
    f = sql_flow

    def timeout(*_a, **_k):
        assert f.co._load_state()["release_followups"][str(f.tid)]["odc_stage"] == "submitting"
        assert len(f.sent) == 1
        raise TimeoutError

    f.client.submit_sql_plan = Mock(side_effect=timeout)
    view = f.run("release")
    assert view["odc_stage"] == "submitting" and "未自动重复提单" in view["error"]
    f.co._state = f.co._load_state()
    f.now += timedelta(minutes=5)
    f.runner.tick()
    f.run("release")
    assert len(f.sent) == f.client.submit_sql_plan.call_count == 1


def test_no_orders_before_notification_or_when_in_flight(sql_flow, monkeypatch):
    f = sql_flow
    monkeypatch.setattr(follow, "send_reply", Mock(side_effect=[release_reply.WorkChatUnavailable("群待确认"), None]))
    assert f.run("release")["odc_stage"] == "waiting"
    assert not f.client.submitted
    lookup = Mock(return_value=[dict(id=8, status="APPROVING", url="url", in_flight=True)])
    f.client.find_related_flow_instances = lookup
    f.now += timedelta(minutes=5)
    f.runner.tick()
    lookup.assert_called_once_with("18980", strict=True)
    assert f.runner._get(f.tid)["odc_stage"] == "existing" and not f.client.submitted


def test_legacy_and_already_effective_sql_do_not_submit(sql_flow):
    f = sql_flow
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].pop("defer_odc"))
    assert not f.run("release")["odc_stage"]
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert not f.client.submitted


def test_recheck_executed_sql_before_order(sql_flow):
    f = sql_flow
    f.runner.query = lambda: lambda *_: [{"TABLE_NAME": "shipment_info"}]
    assert f.run("release")["odc_stage"] == "verified"
    assert not f.client.submitted and "全部生效" in f.sent[0]


def test_timer_recomputed_relative_to_merge(sql_flow):
    f = sql_flow
    f.co.db.mutate_extra_context(f.tid, lambda x: x["master_release"].update(
        execution_strategy="TIMER", scheduled_time_str="2026-12-23 22:00:00"))
    f.co.gitlab.get_mr_fresh.return_value["state"] = "opened"
    f.run("release")
    f.co.gitlab.get_mr_fresh.return_value["state"] = "merged"
    f.now = datetime(2026, 12, 24, 23)
    f.runner.tick()
    assert f.client.submitted[0][0].scheduled_time_str == "2026-12-25 22:00:00"
    assert "2026-12-25 22:00" in f.sent[0]


def test_job_waits_until_day_after_last_merge(flow):
    f = flow
    f.co.gitlab.get_mr_fresh.return_value["state"] = "opened"
    assert not f.configure()["auto_at"] and not f.sent
    f.now += timedelta(days=1)
    f.co.gitlab.get_mr_fresh.return_value["state"] = "merged"
    f.runner.tick()
    assert f.runner._get(f.tid)["auto_at"] == "2026-12-25 09:00:00"
    assert len(f.sent) == 1 and not any(j["running"] for j in f.jobs.values())
    f.now = datetime(2026, 12, 25, 9)
    f.runner.tick()
    assert len(f.sent) == 2 and all(j["running"] for j in f.jobs.values())


@pytest.fixture
def watching(sql_flow):
    f = sql_flow
    assert f.run("release")["odc_stage"] == "submitted"
    f.client.find_related_flow_instances = Mock(side_effect=AssertionError("按编号核验，禁止翻列表"))
    f.statuses = {9001: "APPROVING"}

    def get(fid, *, zentao_id):
        assert zentao_id == "18980"
        if isinstance(f.statuses[fid], Exception):
            raise f.statuses[fid]
        return dict(id=fid, url=f"https://odc.example/{fid}", status=f.statuses[fid])

    f.detail = f.client.get_flow_instance = Mock(side_effect=get)
    f.prod = Mock(return_value=[])
    f.runner.query = lambda: f.prod

    def step(minutes=5):
        f.now += timedelta(minutes=minutes)
        f.runner.tick()
        return f.runner._get(f.tid)

    f.step = step
    return f


def test_order_changes_independent_of_sql_and_stop_at_success(watching):
    f = watching
    f.step(4)
    f.detail.assert_not_called()
    assert f.step(1)["tickets"][0]["status"] == "APPROVING"
    f.alert.assert_not_called()
    f.prod.assert_not_called()
    s = f.runner._get(f.tid)
    s["pending"] = 0  # SQL 已生效也要继续等 ODC 状态
    f.runner._save(s)
    f.statuses[9001] = "WAIT_FOR_EXECUTION"
    f.step()
    f.alert.assert_called_once()
    msg = f.alert.call_args.args[-1]
    assert all(t in msg for t in ("审核中 → 等待执行", "#18980", "[#9001](https://odc.example/9001)", "EP、MX"))
    f.co._state = f.co._load_state()
    f.step()
    f.alert.assert_called_once()
    f.statuses[9001] = "EXECUTING"
    f.step()
    f.prod.assert_not_called()
    f.prod.return_value = [{"TABLE_NAME": "shipment_info"}]
    f.statuses[9001] = "EXECUTION_SUCCEEDED"
    done = f.step()
    assert not done["pending"] and f.prod.call_count == 2 and f.alert.call_count == 3
    assert "执行中 → 执行成功" in f.alert.call_args.args[-1]
    f.co._state = f.co._load_state()
    f.step(60)
    assert f.detail.call_count == 5 and f.alert.call_count == 3 and f.prod.call_count == 2
    f.client.find_related_flow_instances.assert_not_called()
    assert len(f.sent) == len(f.client.submitted) == 1


@pytest.mark.parametrize("terminal", ["EXECUTION_FAILED", "REJECTED", "CANCELLED", "WAIT_FOR_EXECUTION_EXPIRED"])
def test_terminal_order_stops_even_if_sql_pending_and_job_due(watching, terminal):
    f = watching
    s = f.runner._get(f.tid)
    s["auto_at"] = str(f.now + timedelta(minutes=5))
    f.runner._save(s)
    f.statuses[9001] = terminal
    s = f.step()
    assert s["pending"] and s["tickets"][0]["notice"] == "已发送"
    assert follow.status_label(terminal) in f.alert.call_args.args[-1]
    f.co._state = f.co._load_state()
    f.step(60)
    f.detail.assert_called_once()
    f.alert.assert_called_once()
    f.prod.assert_not_called()
    assert not f.jobs


def test_refresh_records_change_without_consuming_notice(watching):
    f = watching
    f.step()
    f.statuses[9001] = "REJECTED"
    assert f.run("refresh")["tickets"][0]["status"] == "REJECTED"
    f.alert.assert_not_called()
    f.co._state = f.co._load_state()
    f.step()
    f.step()
    assert f.detail.call_count == 2 and f.alert.call_count == 1
    assert "审核中 → 审批驳回" in f.alert.call_args.args[-1]


def test_order_timeouts_and_independent_terminal_tickets(watching):
    f = watching
    s = f.runner._get(f.tid)
    s["tickets"].append(dict(id=9002, url="https://odc.example/9002", status="APPROVING"))
    f.runner._save(s)
    f.statuses.update({9001: TimeoutError(), 9002: "EXECUTION_FAILED"})
    first = f.step()
    assert first["tickets"][0]["check_error"] and first["tickets"][0]["status"] == "已提交"
    assert "#9002" in f.alert.call_args.args[-1]
    f.statuses[9001] = "EXECUTION_SUCCEEDED"
    second = f.step()
    assert not second["tickets"][0].get("check_error")
    f.step()
    assert [c.args[0] for c in f.detail.call_args_list] == [9001, 9002, 9001]
    assert f.alert.call_count == 2 and "#9001" in f.alert.call_args.args[-1]


def test_terminal_notice_retry_only_before_dispatch(watching):
    f = watching
    f.statuses[9001] = "EXECUTION_FAILED"
    f.alert.side_effect = [release_reply.WorkChatUnavailable("群未核验"), TimeoutError()]
    assert "稍后重试" in f.step()["tickets"][0]["notice"]
    f.co._state = f.co._load_state()
    assert "待核实" in f.step()["tickets"][0]["notice"]
    f.co._state = f.co._load_state()
    f.step()
    assert f.alert.call_count == 2 and f.detail.call_count == 1


def test_existing_approval_is_baseline_even_across_restart(watching):
    f = watching
    s = f.runner._get(f.tid)
    s["tickets"][0]["status"] = "APPROVING"
    f.runner._save(s)
    f.co._state = f.co._load_state()
    f.step()
    f.alert.assert_not_called()
    f.statuses[9001] = "EXECUTING"
    f.now += timedelta(minutes=4)
    view = f.run("refresh")
    assert view["tickets"][0]["label"] == "执行中"
    f.alert.assert_not_called()
    f.step(1)
    f.alert.assert_called_once()
    assert "审核中 → 执行中" in f.alert.call_args.args[-1]
    f.co._state = f.co._load_state()
    f.step()
    f.alert.assert_called_once()


def test_external_order_stops_without_local_sql_or_scheduled_job(watching):
    f = watching
    s = f.runner._get(f.tid)
    s.update(tid="external/task/18980", pending=0)
    s["tickets"][0]["status"] = "APPROVING"
    f.runner._save(s)
    f.co._state["release_followups"].pop(str(f.tid))
    f.statuses[9001] = "CANCELLED"
    f.step()
    assert f.runner._get(s["tid"])["tickets"][0]["notice"] == "已发送"
    f.step()
    f.detail.assert_called_once()
    f.alert.assert_called_once()
    assert "审核中 → 已取消" in f.alert.call_args.args[-1]
    assert not f.jobs and len(f.client.submitted) == 1


def test_ticket_dispatch_record_survives_process_exit(watching):
    f = watching
    f.statuses[9001] = "EXECUTION_FAILED"
    f.alert.side_effect = SystemExit
    with pytest.raises(SystemExit):
        f.step()
    f.co._state = f.co._load_state()
    f.step()
    f.alert.assert_called_once()
    f.detail.assert_called_once()
    assert "勿重复" in f.runner._get(f.tid)["tickets"][0]["notice"]


def test_start_delivery_known_failure_retries_just_the_notice(flow, monkeypatch):
    f = flow
    f.configure()
    send = Mock(side_effect=[release_reply.WorkChatUnavailable("钉钉拒绝发送（errcode=130101）"), None])
    monkeypatch.setattr(follow, "send_reply", send)
    view = f.run("start", deployed=True)
    assert not view["start_reply"] and "130101" in view["error"]
    assert "130101" in f.run("refresh")["error"]
    f.co._state = f.co._load_state()
    monkeypatch.setattr(f.runner, "_switch", Mock(side_effect=AssertionError("不得再次启停任务")))
    f.now += timedelta(minutes=5)
    f.runner.tick()
    view = f.runner._get(f.tid)
    assert view["start_reply"] == "已发送" and not view["error"]
    assert send.call_count == 2 and all(c.kwargs["started"] for c in send.call_args_list)
    f.runner._switch.assert_not_called()
    assert f.issued == ["ep", "mx"]


def _started_message(f, s):
    return dict(sender="傻妞1号", openConversationId="private", openMessageId="id", messageType="markdown",
                createTime=str(f.now), markdownTitle="Task #18980 定时任务已开启",
                content=release_reply.started_text(s, base_url=f.co.config.paths.zentao_base_url))


def _readback(monkeypatch, *messages, more=False):
    monkeypatch.setattr(release_reply, "_work_group", lambda *_: "private")
    request = Mock(return_value=dict(success=True, result=dict(
        hasMore=more, retryable=False, messages=list(messages))))
    monkeypatch.setattr(release_reply, "_run_dws", request)
    return request


def test_existing_start_message_reconciled_after_first_run_and_restart(flow, monkeypatch):
    f = flow
    f.configure()
    f.run("start", deployed=True)
    s = f.runner._get(f.tid)
    s["start_reply"] = "发送结果待核实"
    for job in s["jobs"].values():
        job["first"] = "成功"
    f.runner._save(s)
    f.co._state = f.co._load_state()
    f.now += timedelta(minutes=31)
    msg = _started_message(f, s)
    lookup = _readback(monkeypatch, msg)
    f.runner.tick()
    view = f.co.db.get_task(f.tid)["extra_context"]["master_release"]["followup"]
    assert view["start_reply"] == "已发送" and view["start_reply_confirmed_at"] == msg["createTime"]
    assert "群消息时间" in " ".join(view["summary"])
    f.now += timedelta(minutes=5)
    f.runner.tick()
    lookup.assert_called_once()
    assert len(f.sent) == 2 and not f.alert.called


@pytest.mark.parametrize("uncertain", ["timeout", "crash"])
def test_lost_receipt_found_in_group_never_resends(flow, monkeypatch, uncertain):
    f = flow
    f.configure()
    send = Mock(side_effect=TimeoutError("private text") if uncertain == "timeout" else SystemExit)
    monkeypatch.setattr(follow, "send_reply", send)
    if uncertain == "timeout":
        view = f.run("start", deployed=True)
        assert "TimeoutError" in view["error"] and "private text" not in view["error"]
    else:
        with pytest.raises(SystemExit):
            f.run("start", deployed=True)
    f.co._state = f.co._load_state()
    msg = _started_message(f, f.runner._get(f.tid))
    _readback(monkeypatch, msg)
    f.now += timedelta(minutes=5)
    f.runner.tick()
    s = f.runner._get(f.tid)
    assert s["start_reply"] == "已发送" and not s["error"] and "start_reply_attempt" not in s
    send.assert_called_once()


@pytest.mark.parametrize("problem", [
    "more", "wrong_sender", "wrong_group", "partial", "missing_title", "invalid_time", "too_old", "no_response", "error",
])
def test_uncertain_group_history_never_causes_resend(flow, monkeypatch, problem):
    f = flow
    f.configure()
    send = Mock(side_effect=TimeoutError)
    monkeypatch.setattr(follow, "send_reply", send)
    f.run("start", deployed=True)
    msg = _started_message(f, f.runner._get(f.tid))
    if problem == "wrong_sender":
        msg["sender"] = "其他机器人"
    if problem == "wrong_group":
        msg["openConversationId"] = "control"
    if problem == "partial":
        msg["content"] = "摘要被截断"
    if problem == "missing_title":
        msg.update(markdownTitle="", content="摘要被截断")
    if problem == "invalid_time":
        msg.update(createTime="未知", markdownTitle="其他消息", content="其他内容")
    if problem == "too_old":
        msg["createTime"] = str(f.now - timedelta(days=1))
    lookup = _readback(monkeypatch, *([] if problem == "more" else [msg]), more=problem == "more")
    if problem == "no_response":
        lookup.return_value = {}
    if problem == "error":
        lookup.side_effect = TimeoutError
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert f.runner._get(f.tid)["start_reply"] == "发送结果待核实"
    send.assert_called_once()


def test_only_one_resend_after_complete_history_and_no_early_send_on_refresh(flow, monkeypatch):
    f = flow
    f.configure()
    send = Mock(side_effect=TimeoutError)
    monkeypatch.setattr(follow, "send_reply", send)
    f.run("start", deployed=True)
    _readback(monkeypatch)
    f.now += timedelta(minutes=4)
    assert "待核实" in f.run("refresh")["start_reply"]
    send.assert_called_once()
    f.now += timedelta(minutes=1)
    f.runner.tick()
    assert send.call_count == 2
    f.co._state = f.co._load_state()
    f.now += timedelta(minutes=5)
    f.runner.tick()
    assert send.call_count == 2 and "待核实" in f.runner._get(f.tid)["start_reply"]


def test_merge_message_receipt_unblocks_exactly_one_odc_order(sql_flow, monkeypatch):
    f = sql_flow
    send = Mock(side_effect=TimeoutError)
    monkeypatch.setattr(follow, "send_reply", send)
    assert f.run("release")["odc_stage"] == "waiting" and not f.client.submitted
    s = f.runner._get(f.tid)
    message = dict(sender="傻妞1号", openConversationId="private", openMessageId="id", messageType="markdown",
                   createTime=str(f.now), markdownTitle="Task #18980 Master 已合并",
                   content=release_reply.reply_text(s, base_url=f.co.config.paths.zentao_base_url))
    _readback(monkeypatch, message)
    assert f.run("refresh")["reply"] == "已发送" and not f.client.submitted
    f.now += timedelta(minutes=5)
    f.runner.tick()
    f.now += timedelta(minutes=5)
    f.runner.tick()
    send.assert_called_once()
    assert len(f.client.submitted) == 1
