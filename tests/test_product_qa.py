"""技术/业务问题分流、钉钉项目表查人、建专项群/私聊发送与防串单轮询单测（全本地 Mock，零真实钉钉调用）。"""

from __future__ import annotations

import json
import stat
import subprocess
from pathlib import Path
from typing import Any, Dict, List

from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    NotificationsConfig,
    PathsConfig,
    ProductQAConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.product_qa import (
    build_product_draft,
    extract_questions_from_plan,
    fetch_new_replies,
    resolve_product_and_tester,
)


def _init_temp_git_repo(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(path), "init", "-b", "master"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(path), "config", "user.email", "test@local"], check=True)
    subprocess.run(["git", "-C", str(path), "config", "user.name", "Test"], check=True)
    (path / "README.md").write_text("init\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(path), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(path), "commit", "-m", "init"], check=True, capture_output=True)


def _write_fake_dws(script_path: Path, state_file: Path, log_file: Path) -> None:
    """创建一个本地可执行 fake dws-wrapper，用于精确模拟钉钉 CLI 返回并记录全部调用参数。"""
    code = f"""#!/usr/bin/env python3
import json, sys
from pathlib import Path

args = sys.argv[1:]
state = json.loads(Path({str(state_file)!r}).read_text(encoding="utf-8"))
with open({str(log_file)!r}, "a", encoding="utf-8") as f:
    f.write(json.dumps(args, ensure_ascii=False) + "\\n")

def ok(payload):
    print(json.dumps({{"status": "ok", "exitCode": 0, "stdout": payload}}, ensure_ascii=False))
    sys.exit(0)

if args[:3] == ["contact", "user", "get-self"]:
    ok({{"result": [{{"orgEmployeeModel": state["self"]}}]}})

if args[:3] == ["contact", "user", "get"]:
    uid = args[args.index("--user-id") + 1]
    u = state["users_by_id"].get(uid, {{}})
    ok({{"result": [{{"orgEmployeeModel": u}}] if u else []}})

if args[:3] == ["contact", "user", "search"]:
    q = args[args.index("--query") + 1]
    hits = [u for u in state["search_pool"] if q in u.get("name", "")]
    ok({{"result": hits, "success": True}})

if args[:2] == ["aitable", "+find-record"]:
    q = args[args.index("--query") + 1]
    recs = state["aitable_records"].get(q, [])
    ok({{"data": {{"records": recs}}}})

if args[:3] == ["chat", "group", "create"]:
    ok({{"result": {{"openConversationId": state.get("created_group_id", "cid_mock_group_001")}}}})

if args[:3] == ["chat", "message", "send"]:
    ok({{"result": {{"openMessageId": state.get("sent_msg_id", "msg_sent_001")}}}})

if args[:3] == ["chat", "message", "list"]:
    ok({{"result": {{"messages": state.get("messages", [])}}}})

print(json.dumps({{"status": "error", "exitCode": 1, "stderr": f"unexpected args: {{args}}"}}))
sys.exit(0)
"""
    script_path.write_text(code, encoding="utf-8")
    script_path.chmod(script_path.stat().st_mode | stat.S_IEXEC)


def test_extract_questions_explicit_split() -> None:
    plan_md = """# 实施方案

## 1. 大白话摘要
概要内容

## 5. 待确认取舍点

### 5.1 技术/研发待确认（待开发拍板）
1. SKU 关联字段只按 `amazon_fba_inventory_history.prod_s_sku` 关联还是走组合键？
2. 租户 A、租户 B `sys_role` 新增角色 DDL 是否单独出执行 SQL？

### 5.2 业务/需求待确认（问产品）
1. 视频未完成时，是否已经算「有自拍图」？
2. 已完成环节耗时超过 5 天要不要标超期？
   - 选项 A：按原型标超期
   - 选项 B：只看进行中的环节
"""
    tech, biz = extract_questions_from_plan(plan_md)
    assert len(tech) == 2
    assert "prod_s_sku" in tech[0]
    assert len(biz) == 2
    assert "有自拍图" in biz[0]
    assert "选项 A" in biz[1]


def test_extract_questions_legacy_single_section() -> None:
    plan_md = """# TASK-18813

## 四、待确认取舍点
1. FBA 取数范围：建议只取送达时段开始日 >= 需求创建日。是否只看美国站？
2. 视频未完成算不算「有自拍图」：建议算。
3. 索引和表字段 DDL 方案：给 `sys_config` 加复合索引还是单列索引？
4. 视频期间能否摄影还库：`StorageOtherLoadingController.java:176` 现在只允许美工未完成时还库，建议视频期间不允许还库。
"""
    tech, biz = extract_questions_from_plan(plan_md)
    assert len(tech) == 1
    assert "sys_config" in tech[0]
    assert len(biz) == 3
    # .java:176 应被自动清理，避免发给产品看代码行号
    assert ".java:176" not in biz[2]
    assert "视频期间能否摄影还库" in biz[2]


def test_build_product_draft_group_and_dm() -> None:
    title, content, gname = build_product_draft(
        zentao_id="18813",
        title="【自拍图需求】增加视频环节和FBA交期展示",
        zentao_url="https://zentao.example.com/zentao/task-view-18813.html",
        biz_questions=["视频未完成算不算有自拍图？", "已完成环节要不要标超期？"],
        channel="group",
    )
    assert gname.startswith("#18813 ")
    assert "18813" in title
    assert "1. 视频未完成算不算有自拍图？" in content
    assert "直接发群里" in content

    _, dm_content, _ = build_product_draft(
        zentao_id="18813",
        title="测试",
        zentao_url="https://zentao.example.com/zentao/task-view-18813.html",
        biz_questions=["问题1"],
        channel="dm",
    )
    assert "引用回复" in dm_content


def test_resolve_product_and_tester_priority_and_self_guard(tmp_path: Path) -> None:
    dws = tmp_path / "fake-dws"
    state_file = tmp_path / "dws-state.json"
    log_file = tmp_path / "dws-calls.log"
    state_data: Dict[str, Any] = {
        "self": {"userId": "u_self", "openDingTalkId": "oid_self", "orgUserName": "开发甲"},
        "users_by_id": {
            # 模拟 contact user get 省略 openDingTalkId，验证二次 search 补齐
            "u_prod": {"orgUserId": "u_prod", "orgUserName": "张产品", "orgTitle": "产品"},
            "u_test": {"orgUserId": "u_test", "orgUserName": "李测试", "orgTitle": "测试"},
            "u_self": {"orgUserId": "u_self", "orgUserName": "开发甲", "orgTitle": "研发"},
        },
        "search_pool": [
            {"userId": "u_prod", "openDingTalkId": "oid_prod", "name": "张产品", "title": "产品"},
            {"userId": "u_creator", "openDingTalkId": "oid_creator", "name": "王产品", "title": "产品经理"},
            {"userId": "u_self", "openDingTalkId": "oid_self", "name": "开发甲", "title": "研发"},
        ],
        "aitable_records": {
            "18813": [
                {
                    "cells": {
                        "f_desc": "18813 自拍图需求增加视频环节",
                        "f_prod": [{"userId": "u_prod"}],
                        "f_tester": [{"userId": "u_test"}],
                        "f_tester_name": {"value": ["李测试"]},
                    }
                }
            ]
        },
    }
    state_file.write_text(json.dumps(state_data, ensure_ascii=False), encoding="utf-8")
    _write_fake_dws(dws, state_file, log_file)

    cfg = AppConfig(
        paths=PathsConfig(dws_wrapper_bin=str(dws)),
        product_qa=ProductQAConfig(
            enabled=True,
            dingtalk_base_id="base_demo",
            dingtalk_table_id="tbl_demo",
            field_task_desc="f_desc",
            field_product_user="f_prod",
            field_tester_user="f_tester",
            field_tester_text="f_tester_name",
        ),
    )

    # 1. 钉钉项目表命中：返回产品（含二次补齐的 open_id）+ 测试
    r1 = resolve_product_and_tester(cfg, task={"zentao_id": "18813", "zentao_data": {}})
    assert r1["product_source"] == "dingtalk_table"
    assert r1["product_name"] == "张产品"
    assert r1["product_user_id"] == "u_prod"
    assert r1["product_open_id"] == "oid_prod"
    assert r1["tester_name"] == "李测试"
    assert r1["tester_user_id"] == "u_test"

    # 2. 钉钉项目表未命中：回落禅道 openedBy 创建人
    r2 = resolve_product_and_tester(
        cfg,
        task={
            "zentao_id": "99999",
            "zentao_data": {"task": {"openedBy": {"realname": "王产品"}}},
        },
    )
    assert r2["product_source"] == "zentao_creator"
    assert r2["product_name"] == "王产品"
    assert r2["product_user_id"] == "u_creator"
    assert r2["product_open_id"] == "oid_creator"

    # 3. 查到本人自己时触发防误发守卫：清空 product_user_id 并标 self_detected
    r3 = resolve_product_and_tester(
        cfg,
        task={
            "zentao_id": "99998",
            "zentao_data": {"task": {"openedBy": {"realname": "开发甲"}}},
        },
    )
    assert r3["product_source"] == "self_detected"
    assert r3["product_user_id"] == ""
    assert r3["product_name"] == "开发甲"


def test_fetch_new_replies_group_and_dm_anti_crosstalk(tmp_path: Path) -> None:
    dws = tmp_path / "fake-dws"
    state_file = tmp_path / "dws-state.json"
    log_file = tmp_path / "dws-calls.log"
    state_data: Dict[str, Any] = {
        "self": {"userId": "u_self", "openDingTalkId": "oid_self", "orgUserName": "开发甲"},
        "users_by_id": {},
        "search_pool": [],
        "aitable_records": {},
        "messages": [
            {
                "openMessageId": "m_self",
                "createTime": "2026-12-12 10:01:00",
                "sender": "开发甲",
                "senderOpenDingTalkId": "oid_self",
                "content": "自己发的忽略",
            },
            {
                "openMessageId": "m_quoted",
                "createTime": "2026-12-12 10:02:00",
                "sender": "张产品",
                "senderOpenDingTalkId": "oid_prod",
                "content": "1. 算有自拍图 2. 按原型标超期",
                "quotedMessage": {"openMessageId": "msg_sent_001", "content": "关于禅道 #18813..."},
            },
            {
                "openMessageId": "m_unrelated",
                "createTime": "2026-12-12 10:03:00",
                "sender": "张产品",
                "senderOpenDingTalkId": "oid_prod",
                "content": "中午一起吃饭吗",
            },
        ],
    }
    state_file.write_text(json.dumps(state_data, ensure_ascii=False), encoding="utf-8")
    _write_fake_dws(dws, state_file, log_file)
    cfg = AppConfig(paths=PathsConfig(dws_wrapper_bin=str(dws)))

    # 群聊模式：所有非本人消息都自动确认
    grp_confirmed, grp_unconfirmed = fetch_new_replies(
        cfg,
        inquiry={
            "channel": "group",
            "group_id": "cid_1",
            "sent_at": "2026-12-12 10:00:00",
            "sent_msg_id": "msg_sent_001",
            "seen_msg_ids": [],
            "draft_title": "【业务口径确认】#18813 自拍图",
        },
        self_open_id="oid_self",
    )
    assert [m["id"] for m in grp_confirmed] == ["m_quoted", "m_unrelated"]
    assert grp_unconfirmed == []

    # 私聊模式：引用消息进 confirmed，普通消息进 unconfirmed 防串单
    dm_confirmed, dm_unconfirmed = fetch_new_replies(
        cfg,
        inquiry={
            "channel": "dm",
            "product_user_id": "u_prod",
            "sent_at": "2026-12-12 10:00:00",
            "sent_msg_id": "msg_sent_001",
            "seen_msg_ids": [],
            "draft_title": "【业务口径确认】#18813 自拍图",
        },
        self_open_id="oid_self",
    )
    assert [m["id"] for m in dm_confirmed] == ["m_quoted"]
    assert [m["id"] for m in dm_unconfirmed] == ["m_unrelated"]


def test_product_qa_fastapi_e2e_group_send_poll_and_absorb(tmp_path: Path) -> None:
    repo = tmp_path / "trade_cloud_mock"
    _init_temp_git_repo(repo)
    ws_root = tmp_path / "agent-workspace"
    dws = tmp_path / "fake-dws"
    state_file = tmp_path / "dws-state.json"
    log_file = tmp_path / "dws-calls.log"
    state_data: Dict[str, Any] = {
        "self": {"userId": "u_self", "openDingTalkId": "oid_self", "orgUserName": "开发甲"},
        "users_by_id": {
            "u_prod": {"orgUserId": "u_prod", "orgUserName": "张产品", "orgTitle": "产品"},
            "u_test": {"orgUserId": "u_test", "orgUserName": "李测试", "orgTitle": "测试"},
        },
        "search_pool": [
            {"userId": "u_prod", "openDingTalkId": "oid_prod", "name": "张产品", "title": "产品"},
            {"userId": "u_test", "openDingTalkId": "oid_test", "name": "李测试", "title": "测试"},
        ],
        "aitable_records": {
            "18813": [
                {
                    "cells": {
                        "f_desc": "18813 自拍图需求增加视频环节",
                        "f_prod": [{"userId": "u_prod"}],
                        "f_tester": [{"userId": "u_test"}],
                        "f_tester_name": {"value": ["李测试"]},
                    }
                }
            ]
        },
        "created_group_id": "cid_18813_group",
        "sent_msg_id": "msg_18813_01",
        "messages": [],
    }
    state_file.write_text(json.dumps(state_data, ensure_ascii=False), encoding="utf-8")
    _write_fake_dws(dws, state_file, log_file)

    mock_stages = {
        k: StageEngineConfig(engine="mock", readonly=(k in ("analyze", "review", "draft_mr")))
        for k in ("analyze", "implement", "selftest", "review", "draft_mr")
    }
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "pipeline.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(ws_root),
            dws_wrapper_bin=str(dws),
            templates_dir=str(tmp_path / "no-templates"),
        ),
        notifications=NotificationsConfig(enabled=False),
        product_qa=ProductQAConfig(
            enabled=True,
            poll_interval_sec=3600,
            auto_resume_on_reply=True,
            dingtalk_base_id="base_demo",
            dingtalk_table_id="tbl_demo",
            field_task_desc="f_desc",
            field_product_user="f_prod",
            field_tester_user="f_tester",
            field_tester_text="f_tester_name",
        ),
        engines=mock_stages,
        repo_pool=[RepoPoolEntry(name="trade_cloud_mock", project="trade_cloud", path=str(repo))],
    )

    app = create_app(cfg)
    client = TestClient(app)
    runner = app.state.ctx.runner

    # 1. 创建任务并推进到闸门 A
    r = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-18813",
            "project": "trade_cloud",
            "skip_zentao_fetch": True,
            "manual_title": "自拍图需求增加视频环节",
            "manual_desc": "测试产品问答分流",
            "auto_start": True,
        },
    )
    assert r.status_code == 200
    task_id = r.json()["task"]["id"]
    runner.wait_for_idle(task_id, timeout=10)

    # 写入带 5.1 / 5.2 的 plan.md
    detail = client.get(f"/api/tasks/{task_id}").json()
    plan_path = Path(detail["task"]["workspace_dir"]) / "docs" / "plan.md"
    plan_path.write_text(
        "# 方案\n\n## 5. 待确认取舍点\n\n"
        "### 5.1 技术/研发待确认\n1. 是否复用现有表字段？\n\n"
        "### 5.2 业务/需求待确认（问产品）\n1. 视频未完成算不算有自拍图？\n2. 已完成环节要不要标超期？\n",
        encoding="utf-8",
    )

    # 2. 调 /product-qa/prepare：自动拆分 + 匹配钉钉表里的产品与测试
    prep = client.post(f"/api/tasks/{task_id}/product-qa/prepare")
    assert prep.status_code == 200
    inq = prep.json()["inquiry"]
    assert inq["status"] == "DRAFT"
    assert len(inq["tech_questions"]) == 1
    assert len(inq["biz_questions"]) == 2
    assert inq["product_name"] == "张产品"
    assert inq["product_user_id"] == "u_prod"
    assert inq["product_open_id"] == "oid_prod"
    assert inq["tester_name"] == "李测试"
    assert inq["tester_user_id"] == "u_test"

    # 3. 调 /api/dingtalk/users/search 搜人
    sr = client.get("/api/dingtalk/users/search?q=张产品")
    assert sr.status_code == 200
    assert sr.json()["users"][0]["open_id"] == "oid_prod"

    # 4. 调 /product-qa/send（建专项群并 @产品）
    snd = client.post(
        f"/api/tasks/{task_id}/product-qa/send",
        json={
            "channel": "group",
            "product_user_id": "u_prod",
            "product_name": "张产品",
            "product_open_id": "oid_prod",
            "tester_name": "李测试",
            "tester_user_id": "u_test",
            "group_name": "#18813 自拍图视频环节",
            "draft_title": inq["draft_title"],
            "draft_content": inq["draft_content"],
        },
    )
    assert snd.status_code == 200
    sent_inq = snd.json()["inquiry"]
    assert sent_inq["status"] == "SENT_WAITING"
    assert sent_inq["group_id"] == "cid_18813_group"
    assert sent_inq["sent_msg_id"] == "msg_18813_01"

    # 核对 fake dws-wrapper 收到的建群与发消息参数
    calls: List[List[str]] = [
        json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines() if line.strip()
    ]
    grp_call = next(c for c in calls if c[:3] == ["chat", "group", "create"])
    assert "u_self,u_prod,u_test" in grp_call
    msg_call = next(c for c in calls if c[:3] == ["chat", "message", "send"])
    assert "--at-open-dingtalk-ids" in msg_call
    assert "oid_prod" in msg_call
    assert any("<@oid_prod>" in x for x in msg_call)

    # 5. 模拟产品在群里回复，调 /product-qa/poll 触发自动 --resume 更新方案
    state_data["messages"] = [
        {
            "openMessageId": "msg_reply_01",
            "createTime": "2026-12-12 10:10:00",
            "sender": "张产品",
            "senderOpenDingTalkId": "oid_prod",
            "content": "1. 算有自拍图  2. 已完成环节按原型也标超期",
        }
    ]
    state_file.write_text(json.dumps(state_data, ensure_ascii=False), encoding="utf-8")

    pol = client.post(f"/api/tasks/{task_id}/product-qa/poll")
    assert pol.status_code == 200
    assert pol.json()["new_confirmed"] == 1
    runner.wait_for_idle(task_id, timeout=10)

    detail2 = client.get(f"/api/tasks/{task_id}").json()
    assert detail2["product_inquiry"]["status"] == "REPLIED_DONE"
    assert len(detail2["product_inquiry"]["replies"]) == 1
    # 确认自动触发了 analyze 续聊并记入了 messages
    assert any(
        "算有自拍图" in m["content"] and m["role"] == "user"
        for m in detail2["messages"]
    )

    # 6. 模拟私聊未引用待确认消息，调用 /product-qa/absorb 人工确认吸收
    app.state.ctx.db.update_inquiry(
        sent_inq["id"],
        pending_replies=[
            {
                "id": "msg_dm_pending_1",
                "time": "2026-12-12 10:20:00",
                "sender": "张产品",
                "content": "补充：只看美国站",
            }
        ],
    )
    abs_r = client.post(
        f"/api/tasks/{task_id}/product-qa/absorb",
        json={"reply_ids": ["msg_dm_pending_1"], "extra_note": "请同步更新 SQL 条件"},
    )
    assert abs_r.status_code == 200
    assert abs_r.json()["absorbed_count"] == 1
    runner.wait_for_idle(task_id, timeout=10)

    detail3 = client.get(f"/api/tasks/{task_id}").json()
    assert detail3["product_inquiry"]["pending_replies"] == []
    assert any("只看美国站" in m["content"] for m in detail3["messages"])
    app.state.ctx.product_poller.stop()


def test_adapt_draft_content_for_channel_fixes_dm_group_tail() -> None:
    from mt_pipeline.product_qa import (
        DM_TAIL_HINT,
        GROUP_TAIL_HINT,
        adapt_draft_content_for_channel,
        build_product_draft,
    )

    _, group_body, _ = build_product_draft(
        zentao_id="18906",
        title="PDA 外语化",
        zentao_url="https://zentao.example.com/zentao/task-view-18906.html",
        biz_questions=["问题1", "问题2"],
        channel="group",
    )
    assert GROUP_TAIL_HINT in group_body

    # 切为私聊发送时，自动去掉“直接发群里”替换为私聊引用提示
    dm_adapted = adapt_draft_content_for_channel(group_body, "dm")
    assert "发群里" not in dm_adapted
    assert DM_TAIL_HINT in dm_adapted

    # 反向切回群聊也能自动还原；完全自定义文本保持原样
    assert GROUP_TAIL_HINT in adapt_draft_content_for_channel(dm_adapted, "group")
    custom = "这是用户完全手写的消息正文"
    assert adapt_draft_content_for_channel(custom, "dm") == custom
