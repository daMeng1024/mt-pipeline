"""本地临时测试在交付时只展示，不能提交。"""
import subprocess

import pytest
from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.dingtalk_bot import DingTalkControlPoller
from mt_pipeline.local_tests import clean_local_tests, local_only_reason
from mt_pipeline.multi_repo import collect_task_changed_files
from mt_pipeline.notifier import ShaniuNotifier
from mt_pipeline.workspace import TaskWorkspace
from tests.test_code_feedback import _init_bare_and_slots, _make_app_cfg

BIZ = "trade-module/multi_trade/component/src/test/java/com/epean/"
PLAIN = "package com.epean;\n/** 金额舍入规则 */\nclass RuleTest {\n  // 测试后清理数据\n  void a() {}\n}\n"


def reason(tmp_path, rel, text, status="??"):
    path = tmp_path / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return local_only_reason(tmp_path, status, rel)


@pytest.mark.parametrize(("rel", "text", "expected"), [
    (BIZ + "RuleTest.java", PLAIN, ""),
    (BIZ + "RuleTest.java", PLAIN.replace("金额舍入规则", "本地验证后清理，使用公开保存入口"), "临时测试"),
    ("trade-common/core/src/test/java/ATest.java", PLAIN.replace("金额舍入规则", "临时单测，不提交"), "临时测试"),
    (BIZ + "RuleTest.java", "import org.mockito.Mock;\n" + PLAIN, "Mockito"),
    (BIZ + "RuleTest.java", "@SpringBootTest\n" + PLAIN, "Spring"),
    (BIZ + "RuleTest.java", PLAIN + "// x\n" * 150, "超过 150 行"),
    (BIZ + "RuleLiveTest.java", PLAIN, "探针"),
    # 公共模块允许用 Mockito，正式代码不归这里管
    ("trade-common/core/src/test/java/ATest.java", "import org.mockito.Mock;\n" + PLAIN, ""),
    ("trade-module/lms/src/main/java/A.java", "// 临时类\nimport org.mockito.Mock;\nclass A {}", ""),
])
def test_only_new_local_tests_are_locked(tmp_path, rel, text, expected):
    result = reason(tmp_path, rel, text)
    assert (expected in result) if expected else result == ""


def test_existing_test_changes_and_deletions_stay_selectable(tmp_path):
    text = "import org.mockito.Mock;\n" + PLAIN
    assert reason(tmp_path, BIZ + "RuleTest.java", text, "M") == ""
    assert reason(tmp_path, BIZ + "RuleTest.java", text, "D") == ""
    assert reason(tmp_path, BIZ + "RuleTest.java", text, "A")


@pytest.fixture
def task(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    reason(tmp_path, BIZ + "TempTest.java", "import org.mockito.Mock;\n" + PLAIN)
    (tmp_path / "Item.java").write_text("class Item {}\n")
    return {"id": 1, "project": "trade_cloud", "repo_slot": "slot", "repo_path": str(tmp_path)}


def test_locked_file_is_listed_with_reason(task):
    files = {f["path"]: f.get("lock_reason") for f in collect_task_changed_files(task, [])}
    assert files["Item.java"] is None and "Mockito" in files[BIZ + "TempTest.java"]


def test_page_api_and_dingtalk_never_submit_locked_file(tmp_path, monkeypatch):
    _, slot1, slot2 = _init_bare_and_slots(tmp_path)
    cfg = _make_app_cfg(tmp_path, slot1, slot2)
    cfg.dingtalk_control.allow_group_deliver = True
    app = create_app(cfg)
    ctx, client = app.state.ctx, TestClient(app)
    bot = DingTalkControlPoller(cfg, ctx.db, ctx.runner, ShaniuNotifier(cfg), ctx.repo_pool, ctx.mr_poller)
    locked = BIZ + "TempTest.java"
    reason(slot1, locked, "import org.mockito.Mock;\n" + PLAIN)
    (slot1 / "Item.java").write_text("class Item {}\n")
    ws = TaskWorkspace.ensure(tmp_path / "ws", zentao_id="20394", title="t", project="trade_cloud")
    # 旧草稿的建议清单里可能已经带着它
    ws.write_mr_draft({"commit_message": "fix: x", "suggested_files": ["Item.java", locked]})
    tid = ctx.db.create_task(zentao_id="20394", item_type="bug", zentao_url="https://example.org/20394",
                             title="t", project="trade_cloud", selftest_mode="unit_only")["id"]
    task = ctx.db.update_task(tid, status="WAIT_MR_APPROVAL", current_stage="draft_mr",
                              repo_slot="slot1", repo_path=str(slot1), workspace_dir=str(ws.dir))
    delivered = []
    monkeypatch.setattr(ctx.runner, "deliver_mr", lambda _id, **kw: delivered.append(kw["files"]))

    shown = {f["path"]: f.get("lock_reason") for f in client.get(f"/api/tasks/{tid}").json()["changed_files"]}
    assert "Mockito" in shown[locked] and shown["Item.java"] is None
    url = f"/api/tasks/{tid}/approve-mr"
    refused = client.post(url, json={"files": ["Item.java", locked], "force_ignore_pow": True})
    assert refused.status_code == 400 and "TempTest.java" in refused.json()["detail"] and not delivered
    assert client.post(url, json={"files": ["Item.java"], "force_ignore_pow": True}).status_code == 200
    for include_all in (False, True):
        bot._cmd_deliver_mr(task, dry_run_only=False, force_ignore_pow=True, include_all_files=include_all)
    bot.stop()
    assert delivered == [["Item.java"]] * 3


def _commit(repo, *paths):
    subprocess.run(["git", "-C", str(repo), "add", "--", *paths], check=True)
    subprocess.run(["git", "-C", str(repo), "-c", "user.email=t@example.org", "-c", "user.name=t",
                    "commit", "-qm", "base"], check=True)


def test_clean_moves_file_to_backup_and_unstages_it(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    (repo / "README.md").write_text("x")
    _commit(repo, "README.md")
    one, two = BIZ + "OneTempTest.java", BIZ + "TwoTempTest.java"
    reason(repo, one, "class OneTempTest {}")
    reason(repo, two, "class TwoTempTest { OneTempTest t; }")  # 一起清理的文件互相引用不算
    subprocess.run(["git", "-C", str(repo), "add", "--", one], check=True)
    clean_local_tests(repo, [one, two], tmp_path / "backup")
    assert (tmp_path / "backup" / one).read_text() == "class OneTempTest {}"
    status = subprocess.run(["git", "-C", str(repo), "status", "--porcelain", "-uall"], capture_output=True, text=True)
    assert status.stdout == ""


def test_clean_refuses_referenced_or_committed_file_without_touching_any(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    old, helper, free = BIZ + "OldTest.java", BIZ + "TempHelper.java", BIZ + "FreeTempTest.java"
    reason(repo, old, "class OldTest { TempHelper h; }")
    _commit(repo, old)
    reason(repo, helper, "class TempHelper {}")
    reason(repo, free, "class FreeTempTest {}")
    with pytest.raises(RuntimeError, match="OldTest.java 引用"):
        clean_local_tests(repo, [free, helper], tmp_path / "backup")
    with pytest.raises(RuntimeError, match="已经提交过"):
        clean_local_tests(repo, [free, old], tmp_path / "backup")
    assert all((repo / f).exists() for f in (old, helper, free)) and not (tmp_path / "backup").exists()


@pytest.mark.parametrize("dry_run", [True, False])
def test_delivery_cleans_before_commit_but_dry_run_keeps_files(tmp_path, monkeypatch, dry_run):
    _, slot1, slot2 = _init_bare_and_slots(tmp_path)
    app = create_app(_make_app_cfg(tmp_path, slot1, slot2))
    ctx = app.state.ctx
    locked = BIZ + "TempTest.java"
    reason(slot1, locked, "import org.mockito.Mock;\n" + PLAIN)
    (slot1 / "Item.java").write_text("class Item {}\n")
    ws = TaskWorkspace.ensure(tmp_path / "ws", zentao_id="20394", title="t", project="trade_cloud")
    tid = ctx.db.create_task(zentao_id="20394", item_type="bug", zentao_url="https://example.org/20394",
                             title="t", project="trade_cloud", selftest_mode="unit_only")["id"]
    ctx.db.update_task(tid, status="WAIT_MR_APPROVAL", current_stage="draft_mr",
                       repo_slot="slot1", repo_path=str(slot1), workspace_dir=str(ws.dir))
    seen = []

    def deliver(*_, **kw):
        seen.append(((slot1 / locked).exists(), (slot1 / "Item.java").exists()))
        return 1, "mock", "到此为止"

    monkeypatch.setattr("mt_pipeline.runner.execute_multi_repo_mr_deliver", deliver)
    ctx.runner.deliver_mr(tid, files=["Item.java"], write_zentao_note=False, dry_run_only=dry_run, sync=True)
    assert seen == [(dry_run, True)]
    backups = [p.name for p in ws.dir.glob("local-tests/**/*.java")]
    assert backups == ([] if dry_run else ["TempTest.java"])
    cleaned = [e for e in ctx.db.list_events(tid) if e["event_type"] == "LOCAL_TESTS_CLEANED"]
    assert len(cleaned) == (0 if dry_run else 1)
