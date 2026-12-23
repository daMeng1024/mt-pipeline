"""MR 评审核实结构化分流、问产品复用 product_qa 闭环与 GitLab 评论回复/Resolve 单元测试。"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any, Dict, List

from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    MrWatchConfig,
    NotificationsConfig,
    PathsConfig,
    ProductQAConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.mr_watch import (
    apply_triage_to_comments,
    extract_mr_product_questions,
    mark_watch_fixing_delivered,
    parse_mr_triage_markdown,
    strip_triage_json_block,
)
from mt_pipeline.prompts import build_draft_mr_prompt, build_fix_fresh_prompt
from mt_pipeline.workspace import TaskWorkspace


def _init_temp_git_repo(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(path), "init", "-b", "master"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(path), "config", "user.email", "test@local"], check=True)
    subprocess.run(["git", "-C", str(path), "config", "user.name", "Test"], check=True)
    (path / "README.md").write_text("init\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(path), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(path), "commit", "-m", "init"], check=True, capture_output=True)


def _make_app(tmp_path: Path):
    repo_dir = tmp_path / "repo"
    _init_temp_git_repo(repo_dir)
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "mt.db"),
            agent_workspace_root=str(tmp_path / "ws"),
            log_dir=str(tmp_path / "logs"),
            mr_create_script=str(tmp_path / "fake_mr.sh"),
            build_queue_script=str(tmp_path / "fake_bq.sh"),
        ),
        repo_pool=[
            RepoPoolEntry(
                name="demo-slot",
                project="trade_cloud",
                path=str(repo_dir),
                base_branch="master",
            )
        ],
        engines={
            "analyze": StageEngineConfig(engine="mock"),
            "implement": StageEngineConfig(engine="mock"),
            "selftest": StageEngineConfig(engine="mock"),
            "review": StageEngineConfig(engine="mock", readonly=True),
            "draft_mr": StageEngineConfig(engine="mock"),
        },
        notifications=NotificationsConfig(enabled=False),
        product_qa=ProductQAConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
    )
    app = create_app(cfg)
    return app, repo_dir, tmp_path / "ws"


def _sample_comments() -> List[Dict[str, Any]]:
    return [
        {
            "note_id": 101,
            "discussion_id": "disc-101",
            "resolvable": True,
            "mr_iid": 42,
            "mr_target": "dev",
            "author": "刘发明",
            "body": "已完成环节不要再标红超期",
            "file_path": "MsgSelfImgMapper.xml",
            "line": 120,
            "created_at": "2026-12-15T08:00:00Z",
        },
        {
            "note_id": 102,
            "discussion_id": "disc-102",
            "resolvable": True,
            "mr_iid": 42,
            "mr_target": "dev",
            "author": "刘发明",
            "body": "视频未完成为何禁止摄影还库？",
            "file_path": "SelfImgService.java",
            "line": 88,
            "created_at": "2026-12-15T08:01:00Z",
        },
        {
            "note_id": 103,
            "discussion_id": "disc-103",
            "resolvable": True,
            "mr_iid": 42,
            "mr_target": "dev",
            "author": "刘发明",
            "body": "FBA 没排除 CLOSED / CANCELLED 货件",
            "file_path": "AmazonFbaShipMapper.xml",
            "line": 2050,
            "created_at": "2026-12-15T08:02:00Z",
        },
    ]


def test_parse_mr_triage_json_and_legacy_fallback():
    comments = _sample_comments()

    # 1. 新格式带 mr-triage-json
    md_with_json = """
### 1. 核实结论总览
1. [建议改] 属实，已完成环节不应继续标红。
2. [建议不改] 已批准方案决策 4 已确认维持现状。
3. [部分需问产品] CLOSED 不改，CANCELLED 需问产品。

```mr-triage-json
{
  "items": [
    {
      "index": 1,
      "note_id": 101,
      "decision": "fix",
      "summary": "属实，已完成环节不应继续标红",
      "duplicate_of": "",
      "reply_draft": "已调整超期判断，仅对未完成环节判超期。",
      "product_question": ""
    },
    {
      "index": 2,
      "note_id": 102,
      "decision": "wontfix",
      "summary": "已批准方案决策 4 明确维持现状",
      "duplicate_of": "",
      "reply_draft": "产品 12-14 已确认视频未完成禁止摄影还库，这里维持现状。",
      "product_question": ""
    },
    {
      "index": 3,
      "note_id": 103,
      "decision": "partial_ask",
      "summary": "CLOSED 属于已发货不改；CANCELLED 需产品确认是否排除",
      "duplicate_of": "",
      "reply_draft": "已入库完结(CLOSED)按产品确认保留，CANCELLED 待产品确认。",
      "product_question": "FBA 平台已取消（CANCELLED）的货件，算不算已发货货件？"
    }
  ]
}
```
"""
    parsed = parse_mr_triage_markdown(md_with_json, comments)
    assert parsed[101]["decision"] == "fix"
    assert parsed[102]["decision"] == "wontfix"
    assert "维持现状" in parsed[102]["reply_draft"]
    assert parsed[103]["decision"] == "partial_ask"
    assert "CANCELLED" in parsed[103]["product_question"]
    assert "mr-triage-json" not in strip_triage_json_block(md_with_json)

    updated, matched = apply_triage_to_comments(comments, parsed)
    assert matched == 3
    qs = extract_mr_product_questions(updated)
    assert len(qs) == 1
    assert "CANCELLED" in qs[0]

    # 2. 旧格式 Markdown（无 JSON 块）兜底解析
    legacy_md = """
1. 核实结论总览
1. [建议必改] 属实，已完成环节不应标红。
2. [建议不改] 已批准方案决策 4 写明维持现状。
3. [CLOSED 部分建议不改，CANCELLED 需确认] 已入库完结不排除，平台已取消要问产品。

2. 逐条核实依据
3. FBA 没排除 CLOSED / CANCELLED 货件
- 结论：
  - CLOSED 不改。可以这样回复："已入库完结（CLOSED）的货件也属于已发货货件，这里保持现状。"
"""
    parsed_legacy = parse_mr_triage_markdown(legacy_md, comments)
    assert parsed_legacy[101]["decision"] == "fix"
    assert parsed_legacy[102]["decision"] == "wontfix"
    assert parsed_legacy[103]["decision"] == "partial_ask"
    assert "已入库完结（CLOSED）" in parsed_legacy[103]["reply_draft"]

    # 3. 回归（#18980 实测错位）：旧报告带旧 note_id（如 297797, index=5），面对新评论（如 298394）绝不能按 index 乱套！
    new_round_comments = [
        {"note_id": 298390, "body": "新问题1"},
        {"note_id": 298391, "body": "新问题2"},
        {"note_id": 298392, "body": "新问题3"},
        {"note_id": 298393, "body": "新问题4"},
        {"note_id": 298394, "body": "[P2] 新增多个常量与私有方法缺少注释"},
    ]
    stale_triage_md = """
1. [建议不改] 旧问题1
2. [建议改] 旧问题2
3. [建议改] 旧问题3
4. [建议改] 旧问题4
5. [需问产品] 近120天限制与平台状态为空（note 297797）

```mr-triage-json
{
  "items": [
    {"index": 1, "note_id": 297784, "decision": "wontfix", "summary": "旧结论1"},
    {"index": 5, "note_id": 297797, "decision": "partial_ask", "summary": "旧结论5：近120天"}
  ]
}
```
"""
    assert parse_mr_triage_markdown(stale_triage_md, new_round_comments) == {}

    # 4. 混合 JSON（1 条有效 note_id + 1 条过期 note_id）：仅匹配有效的 note_id，过期项丢弃
    mixed_md = """```mr-triage-json
{
  "items": [
    {"index": 1, "note_id": 297784, "decision": "wontfix", "summary": "旧结论1"},
    {"index": 5, "note_id": 298394, "decision": "fix", "summary": "补充常量与私有方法注释"}
  ]
}
```"""
    parsed_mixed = parse_mr_triage_markdown(mixed_md, new_round_comments)
    assert list(parsed_mixed.keys()) == [298394]
    assert parsed_mixed[298394]["decision"] == "fix"
    assert "注释" in parsed_mixed[298394]["summary"]

    # 5. 无 JSON 的旧 Markdown 报告若正文中出现过期 note_id 且与当前无交集，同样拒绝按 index 乱套
    stale_plain_md = """
1. [建议改] 旧结论（note 297784）
5. [需问产品] 近120天（note 297797）
"""
    assert parse_mr_triage_markdown(stale_plain_md, new_round_comments) == {}


def test_reply_resolve_and_delivered_batch_reply(tmp_path: Path, monkeypatch):
    app, repo_dir, ws_root = _make_app(tmp_path)
    ctx = app.state.ctx
    ws = TaskWorkspace.ensure(
        ws_root, zentao_id="90001", title="测试 MR 评审闭环", project="trade_cloud"
    )

    task = ctx.db.create_task(
        zentao_id="90001",
        zentao_url="http://zentao.local/task-view-90001.html",
        item_type="task",
        project="trade_cloud",
        title="测试 MR 评审闭环",
    )
    comments = _sample_comments()
    ctx.db.update_task(
        task["id"],
        status="DELIVERED",
        workspace_dir=str(ws.dir),
        repo_path=str(repo_dir),
        branch_name="feature/task90001",
        extra_context={
            "mr_watch": {
                "enabled": True,
                "hostname": "gitlab.local",
                "project_path": "root/trade_cloud",
                "mrs": [{"iid": 42, "target": "dev", "web_url": "http://gitlab/42", "state": "opened"}],
                "seen_note_ids": [101, 102, 103],
                "pending_comments": comments,
                "handled_comments": [],
                "fix_rounds": 0,
            }
        },
    )

    # 写入一份旧格式 mr-triage.md，验证 GET /api/tasks/{id} 自动零额度回填 triage
    ws.write_text(
        ws.mr_triage_path,
        "1. [建议改] 属实\n2. [建议不改] 按方案决策 4 维持现状\n3. [需确认] CANCELLED 需问产品\n",
    )

    api_calls: List[Dict[str, Any]] = []

    def fake_glab_api(endpoint: str, **kwargs):
        api_calls.append({"endpoint": endpoint, **kwargs})
        if kwargs.get("method") == "POST":
            return {"id": 999}
        if kwargs.get("method") == "PUT":
            if "disc-103" in endpoint:
                from mt_pipeline.mr_watch import MrWatchError

                raise MrWatchError("400 non-resolvable")
            return {"resolved": True}
        return {}

    monkeypatch.setattr("mt_pipeline.mr_watch._run_glab_api", fake_glab_api)

    client = TestClient(app)
    # 先测试手工 sync-triage 接口
    sync_resp = client.post(f"/api/tasks/{task['id']}/mr-watch/sync-triage")
    assert sync_resp.status_code == 200
    assert sync_resp.json()["matched_count"] == 3

    detail = client.get(f"/api/tasks/{task['id']}").json()
    pending_after = detail["mr_watch"]["pending_comments"]
    assert pending_after[0]["triage"]["decision"] == "fix"
    assert pending_after[1]["triage"]["decision"] == "wontfix"
    assert pending_after[2]["triage"]["decision"] == "ask_product"

    # 回复并 Resolve 第 2 条（建议不改）
    resp = client.post(
        f"/api/tasks/{task['id']}/mr-watch/reply-resolve",
        json={
            "items": [
                {
                    "note_id": 102,
                    "reply_body": "产品已确认维持现状，暂不做改动。",
                    "resolve": True,
                    "mark_handled": True,
                }
            ]
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    assert body["replied_count"] == 1
    assert body["resolved_count"] == 1
    assert len(body["mr_watch"]["pending_comments"]) == 2
    assert body["mr_watch"]["handled_comments"][0]["resolution_status"] == "wontfix_replied"
    assert any("discussions/disc-102/notes" in c["endpoint"] and c["method"] == "POST" for c in api_calls)
    assert any("discussions/disc-102" == c["endpoint"].split("42/")[-1] and c["method"] == "PUT" for c in api_calls)

    # 验证非可解决讨论降级告警不失败（disc-103 PUT 报错时仍保留回复结果）
    resp_warn = client.post(
        f"/api/tasks/{task['id']}/mr-watch/reply-resolve",
        json={
            "items": [
                {
                    "note_id": 103,
                    "reply_body": "仅回复不强求解决",
                    "resolve": True,
                    "mark_handled": False,
                }
            ]
        },
    )
    assert resp_warn.status_code == 200
    r0 = resp_warn.json()["results"][0]
    assert r0["ok"] is True
    assert r0["replied"] is True
    assert r0["resolved"] is False
    assert "标记解决失败" in r0["resolve_warn"]

    # 模拟第 1 条已修复并推送：mark_watch_fixing_delivered -> 批量回复已修评论
    cur_task = ctx.db.get_task(task["id"])
    extra_now = dict(cur_task["extra_context"])
    watch_now = dict(extra_now["mr_watch"])
    c101 = dict(watch_now["pending_comments"][0])
    c101["resolution_status"] = "fixing"
    watch_now["pending_comments"] = [c for c in watch_now["pending_comments"] if c["note_id"] != 101]
    watch_now["handled_comments"].append(c101)
    watch_now, cnt = mark_watch_fixing_delivered(
        watch_now, commit_sha="abc1234", commit_title="fix: 修复超期判断"
    )
    assert cnt == 1
    fixed_item = [c for c in watch_now["handled_comments"] if c["note_id"] == 101][0]
    assert fixed_item["resolution_status"] == "fixed_pending_reply"
    assert "abc1234" in fixed_item["reply_draft"]

    extra_now["mr_watch"] = watch_now
    ctx.db.update_task(task["id"], extra_context=extra_now)

    resp_fix_reply = client.post(
        f"/api/tasks/{task['id']}/mr-watch/reply-resolve",
        json={
            "items": [
                {
                    "note_id": 101,
                    "reply_body": fixed_item["reply_draft"],
                    "resolve": True,
                    "mark_handled": True,
                }
            ]
        },
    )
    assert resp_fix_reply.status_code == 200
    handled_after = resp_fix_reply.json()["mr_watch"]["handled_comments"]
    c101_after = [c for c in handled_after if c["note_id"] == 101][0]
    assert c101_after["resolution_status"] == "fixed_replied"
    assert c101_after["resolved"] is True


def test_mr_product_qa_reuse_and_no_plan_chat_resume(tmp_path: Path, monkeypatch):
    app, repo_dir, ws_root = _make_app(tmp_path)
    ctx = app.state.ctx
    ws = TaskWorkspace.ensure(
        ws_root, zentao_id="90002", title="测试 MR 评审问产品闭环", project="trade_cloud"
    )
    ws.write_text(ws.plan_path, "# 批准方案\n内容略\n")
    ws.write_text(ws.mr_triage_path, "1. [部分需问产品] CANCELLED 需产品确认\n")

    task = ctx.db.create_task(
        zentao_id="90002",
        zentao_url="http://zentao.local/task-view-90002.html",
        item_type="task",
        project="trade_cloud",
        title="测试 MR 评审问产品闭环",
    )
    # 预先模拟闸门 A 已建过产品沟通单和任务专项群
    old_inq = ctx.db.create_inquiry(
        task_id=task["id"],
        channel="group",
        product_source="dingtalk_table",
        product_name="张产品",
        product_user_id="u_prod_1",
        product_open_id="oid_prod_1",
        tester_name="李测试",
        tester_user_id="u_test_1",
        group_name="#90002 专项群",
        draft_title="【业务口径确认】#90002",
        draft_content="旧问题",
        status="REPLIED_DONE",
    )
    ctx.db.update_inquiry(old_inq["id"], group_id="cid_group_90002", seen_msg_ids=["m_old_1"])

    comments = _sample_comments()
    comments[2]["triage"] = {
        "decision": "partial_ask",
        "summary": "CANCELLED 需问产品",
        "product_question": "平台已取消(CANCELLED)的货件是否算已发货？",
    }
    ctx.db.update_task(
        task["id"],
        status="DELIVERED",
        workspace_dir=str(ws.dir),
        repo_path=str(repo_dir),
        branch_name="feature/task90002",
        extra_context={
            "mr_watch": {
                "enabled": True,
                "project_path": "root/trade_cloud",
                "mrs": [{"iid": 55, "target": "dev", "web_url": "http://gitlab/55", "state": "opened"}],
                "seen_note_ids": [101, 102, 103],
                "pending_comments": comments,
                "handled_comments": [],
                "fix_rounds": 0,
            }
        },
    )

    client = TestClient(app)

    # 1. 准备 MR 评审问产品草稿：应继承产品/测试/原专项群和 seen_msg_ids
    prep = client.post(
        f"/api/tasks/{task['id']}/mr-watch/product-qa/prepare",
        json={},
    )
    assert prep.status_code == 200
    mr_inq = prep.json()["inquiry"]
    assert mr_inq["id"] != old_inq["id"]
    assert mr_inq["product_name"] == "张产品"
    assert mr_inq["group_id"] == "cid_group_90002"
    assert mr_inq["channel"] == "group"
    assert "m_old_1" in mr_inq["seen_msg_ids"]
    assert mr_inq["draft_title"].startswith("【MR评审确认】")
    assert "CANCELLED" in mr_inq["draft_content"]

    # 2. 模拟已发送并轮询收到产品回复：绝不调用 chat_plan，应自动写入 mr_watch.product_answers
    ctx.db.update_inquiry(mr_inq["id"], status="SENT_WAITING", sent_msg_id="m_sent_2")
    chat_plan_called = []
    monkeypatch.setattr(ctx.runner, "chat_plan", lambda *a, **kw: chat_plan_called.append((a, kw)))
    monkeypatch.setattr(
        "mt_pipeline.product_qa.fetch_new_replies",
        lambda config, inquiry, self_open_id="": (
            [
                {
                    "id": "m_new_9",
                    "time": "2026-12-15 09:20:00",
                    "sender": "张产品",
                    "content": "CANCELLED 货件不算已发货，需要排除",
                    "quoted": "",
                    "is_quoted_match": False,
                }
            ],
            [],
        ),
    )

    poll_res = client.post(f"/api/tasks/{task['id']}/mr-watch/product-qa/poll")
    assert poll_res.status_code == 200
    assert poll_res.json()["new_confirmed"] == 1
    assert not chat_plan_called, "MR 评审阶段收到产品回复绝不能调用 chat_plan 改方案"
    ans = poll_res.json()["mr_watch"]["product_answers"]
    assert "CANCELLED 货件不算已发货" in ans

    # 3. 手动编辑/补充产品口径并验证 build_fix_fresh_prompt 自动带入
    put_res = client.put(
        f"/api/tasks/{task['id']}/mr-watch/product-answers",
        json={"product_answers": ans + "\n- 第 6 条交期+未超期不含无货件单"},
    )
    assert put_res.status_code == 200
    final_ans = put_res.json()["mr_watch"]["product_answers"]

    prompt = build_fix_fresh_prompt(
        config=ctx.config,
        task=ctx.db.get_task(task["id"]),
        workspace=ws,
        repo_path=repo_dir,
        reason_label="GitLab MR 评审意见",
        issue_details="3. FBA 货件过滤",
        diff_bundle="",
        triage_summary="3. [部分需问产品] CANCELLED 需确认",
        product_answers=final_ans,
    )
    assert "先前只读核实结论参考" in prompt
    assert "产品最新确认口径（必须严格遵守）" in prompt
    assert "CANCELLED 货件不算已发货" in prompt
    assert "第 6 条交期+未超期不含无货件单" in prompt


def test_deliver_auto_replies_fixing_and_wontfix_and_clears_escalation(tmp_path: Path, monkeypatch):
    app, repo_dir, ws_root = _make_app(tmp_path)
    ctx = app.state.ctx
    ws = TaskWorkspace.ensure(
        ws_root, zentao_id="90003", title="闸门B交付同步回复MR评论", project="trade_cloud"
    )
    # 造一个可提交的变更文件和伪 mr-create.sh（只做 git commit）
    (repo_dir / "fix.txt").write_text("fixed\n", encoding="utf-8")
    fake_mr = Path(ctx.config.paths.mr_create_script)
    fake_mr.write_text(
        "#!/usr/bin/env bash\n"
        "set -e\n"
        "REPO=''\n"
        "while [[ $# -gt 0 ]]; do\n"
        "  if [[ \"$1\" == '--repo' ]]; then REPO=\"$2\"; shift 2; else shift; fi\n"
        "done\n"
        "git -C \"$REPO\" commit -m 'fix(#90003): 修复评审意见'\n"
        "echo 'OK MR updated'\n",
        encoding="utf-8",
    )
    fake_mr.chmod(0o755)

    comments = _sample_comments()
    comments[0]["triage"] = {"decision": "fix", "summary": "已完成环节不标红", "reply_draft": "旧草稿"}
    comments[1]["triage"] = {"decision": "wontfix", "summary": "维持现状", "reply_draft": "产品已确认维持现状，不改。"}
    comments[2]["triage"] = {
        "decision": "partial_ask",
        "summary": "CANCELLED 需排除",
        "reply_draft": "正在和产品确认...",
    }

    task = ctx.db.create_task(
        zentao_id="90003",
        zentao_url="http://zentao.local/task-view-90003.html",
        item_type="task",
        project="trade_cloud",
        title="闸门B交付同步回复MR评论",
    )
    ctx.db.update_task(
        task["id"],
        status="DELIVERED",
        workspace_dir=str(ws.dir),
        repo_path=str(repo_dir),
        branch_name="feature/task90003",
        extra_context={
            "mr_watch": {
                "enabled": True,
                "hostname": "gitlab.local",
                "project_path": "root/trade_cloud",
                "mrs": [{"iid": 42, "target": "dev", "web_url": "http://gitlab/42", "state": "opened"}],
                "seen_note_ids": [101, 102, 103],
                "pending_comments": comments,
                "handled_comments": [],
                "fix_rounds": 0,
                "first_triggered_at": "2026-12-16 08:00:00",
                "escalated": True,
                "escalate_reason": "距首轮返工超时",
                "product_answers": "产品确认：CANCELLED 需排除",
            }
        },
    )

    # 1. trigger_batch_fix 不传 note_ids 时自动排除 wontfix，只把 101(fix) 和 103(partial_ask) 转入 fixing
    monkeypatch.setattr(ctx.runner, "fix_mr_comments", lambda *a, **kw: None)
    res_fix = ctx.mr_poller.trigger_batch_fix(task["id"], note_ids=None, override_escalation=True)
    assert res_fix["consumed_count"] == 2
    mw_mid = (ctx.db.get_task(task["id"])["extra_context"])["mr_watch"]
    assert [c["note_id"] for c in mw_mid["pending_comments"]] == [102]
    fixing_list = [c for c in mw_mid["handled_comments"] if c["resolution_status"] == "fixing"]
    assert [c["note_id"] for c in fixing_list] == [101, 103]

    # 2. build_draft_mr_prompt 包含 fixing_comments 与 mr_comment_replies 输出要求
    draft_prompt = build_draft_mr_prompt(
        config=ctx.config,
        task=ctx.db.get_task(task["id"]),
        workspace=ws,
        repo_path=repo_dir,
        changed_files=[{"status": "M", "path": "fix.txt"}],
        dry_run_output="ok",
        fixing_comments=fixing_list,
        product_answers="产品确认：CANCELLED 需排除",
    )
    assert '"mr_comment_replies"' in draft_prompt
    assert "note_id=`103`" in draft_prompt

    # 3. 模拟在闸门 B 批准交付（勾选自动回复 + 传入刷新后的 103 回复文案），验证推送后自动回复并 Resolve 全部 3 条，且熔断清零
    ws.write_mr_draft(
        {
            "mr_title": "fix(#90003): 修复评审意见",
            "commit_message": "fix(#90003): 修复评审意见\n",
            "mr_description": "desc",
            "zentao_note": "note",
            "mr_comment_replies": {
                "101": "已仅对未完成环节判超期，请复核。",
                "103": "已按产品确认口径排除 CANCELLED 货件，请复核。",
            },
        }
    )
    ctx.db.update_task(task["id"], status="WAIT_MR_APPROVAL", current_stage="draft_mr", extra_context={
        "mr_watch": {**mw_mid, "escalated": True, "escalate_reason": "测试残留熔断"}
    })

    posted_notes: Dict[str, str] = {}
    resolved_discs: List[str] = []

    def fake_glab_api(endpoint: str, **kwargs):
        if kwargs.get("method") == "POST" and "/notes" in endpoint:
            disc = endpoint.split("discussions/")[1].split("/notes")[0]
            posted_notes[disc] = (kwargs.get("raw_fields") or {}).get("body", "")
            return {"id": 888}
        if kwargs.get("method") == "PUT" and "discussions/" in endpoint:
            resolved_discs.append(endpoint.split("discussions/")[1])
            return {"resolved": True}
        return []

    monkeypatch.setattr("mt_pipeline.mr_watch._run_glab_api", fake_glab_api)

    ctx.runner.deliver_mr(
        task["id"],
        files=["fix.txt"],
        write_zentao_note=False,
        auto_reply_mr_comments=True,
        sync=True,
    )

    assert set(posted_notes.keys()) == {"disc-101", "disc-102", "disc-103"}
    assert "排除 CANCELLED 货件" in posted_notes["disc-103"]
    assert "正在和产品确认" not in posted_notes["disc-103"]
    assert "维持现状" in posted_notes["disc-102"]
    assert set(resolved_discs) == {"disc-101", "disc-102", "disc-103"}

    mw_done = (ctx.db.get_task(task["id"])["extra_context"])["mr_watch"]
    assert mw_done["pending_comments"] == []
    assert mw_done["escalated"] is False
    assert all(c["resolution_status"] in ("fixed_replied", "wontfix_replied") for c in mw_done["handled_comments"])
