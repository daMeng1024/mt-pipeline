"""多仓评审回归测试。仅使用临时 SQLite、本地工作区和模拟 GitLab。"""

from unittest.mock import Mock
from urllib.parse import unquote

import pytest

from mt_pipeline import mr_watch
from mt_pipeline.config import AppConfig
from mt_pipeline.db import Database
from mt_pipeline.master_release import derive_task_release_status
from mt_pipeline.prompts import build_fix_fresh_prompt, build_mr_triage_prompt
from mt_pipeline.workspace import TaskWorkspace

CLOUD = "root/trade_cloud"
WEB = "web/trade-web"
HOST = "gitlab.local"


@pytest.fixture
def review(tmp_path, monkeypatch):
    db = Database(tmp_path / "review.db")
    repos = [
        dict(project="trade_cloud", repo_path="/cloud", repo_slot="cloud1", branch_name="feat/cloud"),
        dict(project="trade-web", repo_path="/web", repo_slot="web1", branch_name="feat/web"),
    ]
    tid = db.create_task(
        zentao_id="19036", item_type="task", zentao_url="", title="双仓评审",
        project="trade_cloud", repo_slot="cloud1", branch_name="feat/cloud",
        extra_context={"bound_repos": repos},
    )["id"]
    db.update_task(tid, status="DELIVERED", repo_path="/cloud")
    runner = Mock()
    runner.is_running.return_value = False
    runner.repo_pool.auto_release_completed_task_slot.return_value = (True, "cloud1,web1", "")
    notifier = Mock()
    notifier.send.return_value = (True, "ok")
    poller = mr_watch.MrReviewPoller(AppConfig(), db, runner, notifier)
    paths = {"/cloud": CLOUD, "/web": WEB}
    monkeypatch.setattr(mr_watch, "_get_git_origin_url", lambda p: f"git@{HOST}:{paths[p]}.git")
    # 两个仓库刻意使用相同的 MR 编号和讨论串标识。
    states = {(p, i): "opened" for p in (CLOUD, WEB) for i in (1, 2)}
    failed = set()
    writes = []

    def gitlab(endpoint, *, hostname, method="GET", **kwargs):
        assert hostname == HOST
        if endpoint == "user":
            return {"username": "test"}
        _, path, _, *rest = endpoint.split("?")[0].split("/")
        project = unquote(path)
        if (project, "fetch" if rest else "discover") in failed:
            raise mr_watch.MrWatchError("暂时不可用")
        if not rest:
            assert ("feat%2Fweb" if project == WEB else "feat%2Fcloud") in endpoint
            return [dict(iid=i, state=s, target_branch="dev" if i == 1 else "master")
                    for (p, i), s in states.items() if p == project and s == "opened"]
        iid = int(rest[0])
        if len(rest) == 1:
            return dict(state=states[project, iid], target_branch="dev" if iid == 1 else "master")
        if method != "GET":
            writes.append((project, method, "/".join(rest), kwargs.get("raw_fields", {}).get("body")))
            return {"id": 800 + len(writes), "resolved": True}
        if iid != 1:
            return []
        nid = 201 if project == WEB else 101
        return [{"id": "thread", "notes": [
            {"id": nid, "resolvable": True, "body": "补判空", "position": {"new_path": "same.js"}},
        ]}]

    monkeypatch.setattr(mr_watch, "_run_glab_api", gitlab)
    return poller, tid, states, failed, writes


def test_poll_two_projects_with_same_iid_and_reply_to_original_thread(review):
    poller, tid, states, _, writes = review
    result = poller.poll_task(tid)
    watch = result["mr_watch"]
    assert len(watch["mrs"]) == 4
    assert result["new_count"] == 2
    assert {c["project_path"] for c in watch["pending_comments"]} == {CLOUD, WEB}
    assert poller.poll_task(tid)["new_count"] == 0
    assert poller.notifier.send.call_count == 1
    assert WEB in poller.notifier.send.call_args.args[0]
    states[CLOUD, 1] = states[CLOUD, 2] = "merged"
    pending = poller.poll_task(tid)["mr_watch"]["pending_comments"]
    assert [c["note_id"] for c in pending] == [201]
    assert derive_task_release_status(poller.db.get_task(tid))[0] == "review_fixes"
    poller.repo_pool.auto_release_completed_task_slot.assert_not_called()
    poller.reply_and_resolve_comments(tid, [{"note_id": 201, "reply_body": "前端说明"}])
    assert writes == [(WEB, "POST", "1/discussions/thread/notes", "前端说明"),
                      (WEB, "PUT", "1/discussions/thread", None)]
    states[WEB, 1] = states[WEB, 2] = "merged"
    assert poller.poll_task(tid)["slot_auto_released"]
    assert derive_task_release_status(poller.db.get_task(tid))[0] == "merged"


def test_poll_keeps_release_state_written_meanwhile(review, monkeypatch):
    poller, tid, states, *_ = review
    real = mr_watch.fetch_mr_review_comments

    def slow(*args, **kwargs):  # 拉取期间，上线轮询刚好更新了工单阶段
        poller.db.mutate_extra_context(tid, lambda x: x["master_release"].update(odc_stage="submitted"))
        return real(*args, **kwargs)

    monkeypatch.setattr(mr_watch, "fetch_mr_review_comments", slow)
    for state, phase in (("opened", "promoted"), ("merged", "merged")):
        poller.db.mutate_extra_context(tid, lambda x: x.update(
            master_release=dict(phase="promoted", odc_stage="waiting")))
        states.update(dict.fromkeys(states, state))
        poller.poll_task(tid)
        extra = poller.db.get_task(tid)["extra_context"]
        assert extra["master_release"] == dict(phase=phase, odc_stage="submitted") and extra["mr_watch"]["mrs"]


def test_backfill_existing_watch_preserves_history_and_retries_discovery(review):
    poller, tid, states, failed, writes = review
    states[CLOUD, 1] = states[CLOUD, 2] = "merged"
    old = mr_watch.init_mr_watch_state(CLOUD, [
        dict(iid=1, target="dev", state="merged"), dict(iid=2, target="master", state="merged"),
    ], hostname=HOST)
    old.update(seen_note_ids=[101], handled_comments=[dict(note_id=101, mr_iid=1, resolved=True)],
               fix_rounds=1, product_answers="旧口径")
    poller.db.mutate_extra_context(tid, lambda x: x.update(mr_watch=old))
    assert not poller.reconcile_completed_slots()
    failed.add((WEB, "discover"))
    watch = poller.poll_task(tid)["mr_watch"]
    assert watch["enabled"] and watch["error_message"]
    assert derive_task_release_status(poller.db.get_task(tid))[0] != "merged"
    assert not poller.reconcile_completed_slots()
    poller.repo_pool.auto_release_completed_task_slot.assert_not_called()
    failed.clear()
    watch = poller.poll_task(tid)["mr_watch"]
    assert not watch["error_message"] and len(watch["mrs"]) == 4
    assert [c["note_id"] for c in watch["pending_comments"]] == [201]
    assert watch["handled_comments"][0]["resolved"]
    assert watch["handled_comments"][0]["project_path"] == CLOUD
    assert watch["fix_rounds"] == 1 and watch["product_answers"] == "旧口径"
    assert not writes and poller.poll_task(tid)["new_count"] == 0


def test_poll_failure_isolated_and_delivery_scoped_by_slot(review):
    poller, tid, states, failed, writes = review
    failed.add((CLOUD, "fetch"))
    watch = poller.poll_task(tid)["mr_watch"]
    assert CLOUD in watch["error_message"]
    assert [c["note_id"] for c in watch["pending_comments"]] == [201]
    failed.clear()
    failed.add((WEB, "fetch"))
    watch = poller.poll_task(tid)["mr_watch"]
    assert WEB in watch["error_message"]
    assert {c["note_id"] for c in watch["pending_comments"]} == {101, 201}
    failed.clear()
    poller.trigger_batch_fix(tid)
    text = poller.runner.fix_mr_comments.call_args.kwargs["comments_text"]
    assert WEB in text and CLOUD in text
    watch = poller.db.get_task(tid)["extra_context"]["mr_watch"]
    assert watch["fix_rounds"] == 1
    drafts = {"101": "后端说明", "201": "前端说明"}
    for slot, sha in [("cloud1", "abc1234"), ("web1", "def5678")]:
        commits = {slot: sha}
        watch, count = mr_watch.mark_watch_fixing_delivered(
            watch, commits_by_slot=commits, draft_replies=drafts,
        )
        assert count == 1
        poller.db.mutate_extra_context(tid, lambda x: x.update(mr_watch=watch))
        poller.auto_reply_after_deliver(tid, commits_by_slot=commits, draft_replies=drafts)
        watch = poller.db.get_task(tid)["extra_context"]["mr_watch"]
        if slot == "cloud1":
            assert len(writes) == 2
            web = next(c for c in watch["handled_comments"] if c["note_id"] == 201)
            assert web["resolution_status"] == "fixing" and "fix_commit_sha" not in web
    assert [(r[0], r[1]) for r in writes] == [
        (CLOUD, "POST"), (CLOUD, "PUT"), (WEB, "POST"), (WEB, "PUT"),
    ]
    assert "abc1234" in writes[0][-1] and "def5678" in writes[2][-1]


def test_long_batch_keeps_last_repository_in_triage_and_fix(review, tmp_path):
    poller, tid, *_ = review
    task = poller.db.get_task(tid)
    ws = TaskWorkspace.ensure(tmp_path / "ws", zentao_id="19036", title="双仓评审", project="trade_cloud")
    comments = [
        dict(note_id=n, project_path=CLOUD if n <= 12 else WEB, mr_iid=1,
             mr_target="dev", file_path="same.js", body="代码说明" * 300)
        for n in range(1, 22)
    ]
    text = mr_watch.format_mr_comments_for_fix(comments)
    args = dict(config=poller.config, task=task, workspace=ws, repo_path=tmp_path, diff_bundle="")
    triage = build_mr_triage_prompt(**args, comments_text=text)
    fix = build_fix_fresh_prompt(**args, reason_label="MR", issue_details=text)
    assert "所有目录均禁止写入" in triage and "已绑定可修改" not in triage
    for prompt in (triage, fix):
        assert "/cloud" in prompt and "/web" in prompt
        assert f"{CLOUD}!1(dev)] [note_id:1]" in prompt
        assert f"{WEB}!1(dev)] [note_id:21]" in prompt


def test_partial_delivery_skips_other_project_wontfix(review):
    poller, tid, _, _, writes = review
    watch = poller.poll_task(tid)["mr_watch"]
    for comment in watch["pending_comments"]:
        comment["triage"] = {"decision": "wontfix", "summary": "说明"}
    poller.db.mutate_extra_context(tid, lambda x: x.update(mr_watch=watch))
    poller.auto_reply_after_deliver(tid, commits_by_slot={"web1": "def5678"})
    assert [(p, method) for p, method, *_ in writes] == [(WEB, "POST"), (WEB, "PUT")]
    watch = poller.db.get_task(tid)["extra_context"]["mr_watch"]
    assert [c["project_path"] for c in watch["pending_comments"]] == [CLOUD]
