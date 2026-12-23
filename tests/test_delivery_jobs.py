import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from mt_pipeline import delivery_jobs as jobs
from mt_pipeline import runner as runner_module
from mt_pipeline.runner import PipelineRunner
from mt_pipeline.workspace import TaskWorkspace
from mt_pipeline.xxl_job import ENVS, FollowupError, XxlAdmin, alarm_chat_id, parse_job
from tests.test_master_release import _make_test_env

CHAT = "chat" + "a" * 32
NOTE = "【需人工处理】\n1. 定时任务配置：任务名称=[amazon]时间爬取；执行器=trade-crawler；JobHandler=PrimeHandler；执行时间=每天 09:30；路由=一致性HASH"
DEV = "OK  https://gitlab.epean.cn/root/trade_cloud/-/merge_requests/22 target=dev draft=false"
MASTER = "OK  https://gitlab.epean.cn/root/trade_cloud/-/merge_requests/23 target=master draft=true"


@pytest.fixture
def ctx(tmp_path, monkeypatch):
    cfg, db, pool = _make_test_env(tmp_path)
    cfg.master_release.enabled = True
    cfg.paths.agent_root_dir = str(tmp_path)
    cfg.mr_watch.enabled = False
    root = Path(cfg.paths.agent_workspace_root)
    conf = root / "ongoing/xxl-job/chooseChat.json"
    conf.parent.mkdir(parents=True)
    conf.write_text(json.dumps(dict(method="chooseChat", success=True, result=dict(
        title="个人工作消息处理", chatId=CHAT, openConversationId="cid-other"))))
    login = tmp_path / "config/xxl-job/xxl-job-login.json"
    login.parent.mkdir(parents=True)
    login.write_text(json.dumps({"environments": {
        k: dict(url=f"https://{k}.epean.cn/xxl-job-admin/auth/login", username="", password="")
        for k in ("test", "ep", "mx")}}))
    ws = TaskWorkspace.ensure(root, zentao_id="18980", title="测试", project="trade_cloud")
    ws.zentao_note_path.write_text(NOTE)
    task = dict(project="trade_cloud", repo_slot="cloud", repo_path=str(tmp_path), branch_name="feature/test")
    diff = dict(target_branch="dev", source_branch=task["branch_name"], state="opened", changes=[dict(
        new_path="trade-module/trade-crawler/src/main/java/Prime.java", diff='+ @XxlJob("PrimeHandler")')])
    gl = Mock()
    gl.api.return_value = diff
    monkeypatch.setattr(jobs, "GitLabReleaseClient", Mock(return_value=gl))
    f = SimpleNamespace(cfg=cfg, db=db, pool=pool, task=task, conf=conf, ws=ws, gl=gl, diff=diff,
                        rows={}, writes=[], failures=set(), omit_alarm=False)
    f.run = lambda output=MASTER + "\n" + DEV: jobs.delivery_job_summary(cfg, task, ws, output)

    def query(env, database, sql):
        assert env in ("ep", "mx", "test")
        assert ("xxl_job21_test" if env == "test" else "xxl-job21") in sql
        app = "mttest" if "app_name='mttest'" in sql else "xxl-job-executor-trade-crawler"
        return [{"id": 21 if app == "mttest" else 20, "app_name": app}]

    f.query = query
    monkeypatch.setattr(jobs, "make_ep_mysql_query_runner", lambda: query)

    def post(self, path, **data):
        if path == "/auth/doLogin":
            assert self.url.startswith("https://test." if self.env not in ENVS else f"https://{self.env}.")
            return
        if path == "/jobgroup/pageList":
            return dict(data=[dict(appname=self.app, id=self.group)])
        if path == "/jobinfo/pageList":
            if self.env in f.failures:
                raise OSError("private response")
            row = f.rows.get(self.env)
            return dict(data=[row] if row else [], total=int(bool(row)))
        assert path == "/jobinfo/insert"
        f.writes.append((self.env, data))
        row = f.rows[self.env] = dict(data, id=1000 + self.group)
        if f.omit_alarm:
            row.pop("alarmDingtalkChatId")
        return row["id"]

    monkeypatch.setattr(XxlAdmin, "_post", post)
    return f


def test_existing_shared_job_untouched_missing_personal_created_once(ctx):
    original = dict(id=123, jobGroup=20, executorHandler="PrimeHandler", author="other",
                    executorRouteStrategy="FIRST", triggerStatus=1, scheduleConf="different")
    ctx.rows["test"] = dict(original)
    text = ctx.run(DEV + "\nOK https://gitlab.epean.cn/web/trade-web/-/merge_requests/42 target=dev")
    assert "#123 已存在" in text and "mttest #1021 已新建并暂停" in text
    assert ctx.rows["test"] == original
    assert ctx.gl.api.call_args.args[-1].endswith("/merge_requests/22/changes")
    assert ctx.run().count("已存在") == 2
    assert [k for k, _ in ctx.writes] == ["mttest"]
    form = ctx.writes[0][1]
    assert form["triggerStatus"] == 0 and form["scheduleConf"] == "0 30 9 * * ?"
    assert form["alarmDingtalkChatId"] == CHAT and form["alarmEmail"]
    assert form["executorRouteStrategy"] == "CONSISTENT_HASH"
    assert CHAT not in text and "cid-other" not in text


def test_missing_both_and_production_use_same_group_but_only_production_can_start(ctx):
    assert ctx.run().count("已新建并暂停") == 2
    spec = parse_job([NOTE.split("1. ")[1]])
    for env in ("test", "mttest"):
        with pytest.raises(FollowupError, match="不参与"):
            XxlAdmin(ctx.cfg, env, spec, ctx.query).switch(ctx.rows[env]["id"], True)
    assert ENVS == ("ep", "mx")
    for env in ENVS:
        assert not XxlAdmin(ctx.cfg, env, spec, ctx.query).create_paused()["running"]
    assert [k for k, _ in ctx.writes] == ["test", "mttest", "ep", "mx"]
    assert all(d["alarmDingtalkChatId"] == CHAT and d["triggerStatus"] == 0 for _, d in ctx.writes)


def test_missing_or_wrong_chat_is_not_replaced_by_open_id(ctx):
    payload = json.loads(ctx.conf.read_text())
    payload["result"]["chatId"] = ""
    ctx.conf.write_text(json.dumps(payload))
    assert ctx.run().count("chooseChat.json") == 2
    payload["result"].update(chatId=CHAT, title="个人测试")
    ctx.conf.write_text(json.dumps(payload))
    assert "chooseChat.json" in ctx.run()
    ctx.conf.unlink()
    with pytest.raises(FollowupError):
        alarm_chat_id(ctx.cfg.paths.agent_workspace_root)
    assert not ctx.writes


def test_independent_lookup_and_readback_failures_are_safe(ctx):
    ctx.failures.add("test")
    ctx.omit_alarm = True
    text = ctx.run()
    assert "private response" not in text and "OSError" in text
    assert "告警群或邮件回读不一致" in text and "已新建并暂停" not in text
    assert [k for k, _ in ctx.writes] == ["mttest"]
    assert "mttest #1021 已存在" in ctx.run()
    assert len(ctx.writes) == 1


@pytest.mark.parametrize("patch", [
    dict(target_branch="master"), dict(state="closed"), dict(source_branch="other"),
    dict(overflow=True), dict(changes=[]),
])
def test_unverified_dev_mr_never_creates_jobs(ctx, patch):
    ctx.diff.update(patch)
    assert "待核对" in ctx.run() and not ctx.writes


def test_no_dev_or_no_explicit_job_never_creates(ctx):
    assert "未能" in ctx.run(MASTER)
    ctx.ws.zentao_note_path.write_text(NOTE.replace("09:30", "待确认"))
    assert "待确认" in ctx.run()
    ctx.ws.zentao_note_path.write_text("【需人工处理】\n无")
    assert ctx.run() == ""
    ctx.gl.api.assert_not_called()
    assert not ctx.writes


def test_only_real_successful_delivery_runs_and_records_job_outcome(ctx, monkeypatch):
    task = ctx.db.create_task(zentao_id="18980", title="测试", project="trade_cloud",
                              item_type="task", zentao_url="")
    ctx.db.update_task(task["id"], workspace_dir=str(ctx.ws.dir), **ctx.task)
    runner = PipelineRunner(ctx.cfg, ctx.db, ctx.pool, Mock())
    monkeypatch.setattr(runner, "_notify", Mock())
    monkeypatch.setattr(runner_module, "execute_multi_repo_mr_deliver", Mock(return_value=(0, "mock", DEV)))
    runner._run_deliver(task["id"], files=[], write_zentao_note=False, dry_run_only=True)
    assert not ctx.writes
    ctx.failures.add("test")
    runner._run_deliver(task["id"], files=[], write_zentao_note=False)
    assert ctx.db.get_task(task["id"])["status"] == "DELIVERED"
    assert [k for k, _ in ctx.writes] == ["mttest"]
    result = ctx.ws.deliver_result_path.read_text()
    assert "mttest #1021" in result and "trade-crawler 待核对" in result
    assert any(e["event_type"] == "TEST_XXL_JOB" for e in ctx.db.list_events(task["id"]))
