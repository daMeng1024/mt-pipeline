"""钉钉专属控制群全流程无网页交互测试：
1. 防自触发（跳过 🤖 [mt] 与已发送 msg_id）与防他人误操作；
2. 引用回复自动识别禅道号、群内图片下载喂给 AI 看图；
3. 全流程无 HTML 驱动：录单 -> 续聊 -> 批准 unit_only -> 闸门B 交付（含 PoW 红灯拦截与强行交付、未预检脏文件拦截）；
4. 全局命令：帮助 / 列表 / 仓库 / 调预算 / 状态 / 看方案 / 看草稿。
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any, Dict, List

import pytest
from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    DingTalkControlConfig,
    MrWatchConfig,
    NotificationsConfig,
    PathsConfig,
    PipelineBehaviorConfig,
    ProductQAConfig,
    QuotaConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.notifier import BOT_MSG_PREFIX


def _init_git_repo(repo_dir: Path) -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(repo_dir), "init", "-b", "master"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "t@example.com"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "dev"], check=True)
    (repo_dir / "README.md").write_text("init\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, capture_output=True)


def _write_fake_mr_script(path: Path) -> None:
    path.write_text(
        "#!/usr/bin/env bash\n"
        "echo 'OK: mr-create simulated'\n",
        encoding="utf-8",
    )
    path.chmod(0o755)


def test_dingtalk_control_full_lifecycle_without_html(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo_dir = tmp_path / "repo_dt"
    _init_git_repo(repo_dir)
    fake_mr = tmp_path / "fake-mr.sh"
    _write_fake_mr_script(fake_mr)

    mock_engines = {
        k: StageEngineConfig(engine="mock", readonly=(k in ("analyze", "review", "draft_mr")))
        for k in ("analyze", "implement", "selftest", "review", "draft_mr")
    }
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "mt.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            mr_create_script=str(fake_mr),
        ),
        notifications=NotificationsConfig(enabled=False),
        dingtalk_control=DingTalkControlConfig(
            enabled=True,
            group_id="cid_demo_ctrl_group",
            poll_interval_sec=3600,
            allow_group_deliver=True,
            mirror_notifications=True,
            state_file=str(tmp_path / "dt_state.json"),
        ),
        product_qa=ProductQAConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        quotas=QuotaConfig(enabled=False),
        pipeline=PipelineBehaviorConfig(max_task_cost_usd=10.0),
        engines=mock_engines,
        repo_pool=[RepoPoolEntry(name="slot1", project="backend-service", path=str(repo_dir))],
    )

    sent_group_msgs: List[Dict[str, Any]] = []

    def fake_send_group(self_n, text, *, title="", ref_msg_id="", ref_sender=""):
        mid = f"bot_msg_{len(sent_group_msgs) + 1}"
        sent_group_msgs.append({"id": mid, "text": text, "ref_msg_id": ref_msg_id})
        if self_n._on_group_msg_sent:
            self_n._on_group_msg_sent(mid)
        return True, "ok", mid

    monkeypatch.setattr("mt_pipeline.notifier.ShaniuNotifier.send_to_control_group", fake_send_group)
    monkeypatch.setattr(
        "mt_pipeline.dingtalk_bot.get_self_dingtalk_info",
        lambda _cfg: {"user_id": "u_me", "open_id": "oid_me", "name": "开发甲"},
    )

    app = create_app(cfg)
    ctx = app.state.ctx
    bot = ctx.dingtalk_poller

    # 1. 创建任务（跳过禅道外网）并跑到闸门 A
    task = ctx.db.create_task(
        zentao_id="18813",
        item_type="task",
        zentao_url="https://zentao.example.com/zentao/task-view-18813.html",
        title="自拍图视频按钮权限",
        project="backend-service",
        extra_context={"skip_zentao_fetch": True, "manual_title": "自拍图视频按钮权限", "manual_desc": "新增按钮权限"},
    )
    tid = task["id"]
    ctx.runner.start_to_plan_gate(tid, sync=True)
    assert ctx.db.get_task(tid)["status"] == "WAIT_PLAN_APPROVAL"
    # 验证闸门 A 已自动推送富摘要卡到控制群
    assert any("待审批方案" in m["text"] and "#18813" in m["text"] for m in sent_group_msgs)

    # 2. 全局命令 & 查看命令
    assert "指令速查" in bot.handle_command(text="帮助")
    assert "#18813" in bot.handle_command(text="列表")
    assert "slot1" in bot.handle_command(text="仓库")
    assert "实施方案" in bot.handle_command(text="#18813 看方案")
    assert "$20.00" in bot.handle_command(text="#18813 调预算 20")

    # 3. 模拟 poll_once：含机器人自发回执、他人消息、以及本人引用通知发图续聊
    def fake_dws(_cfg, args, timeout=25):
        if args[:3] == ["chat", "message", "list"]:
            return {
                "result": {
                    "messages": [
                        {
                            "openMessageId": "bot_msg_1",
                            "senderOpenDingTalkId": "oid_me",
                            "content": f"{BOT_MSG_PREFIX}\n系统消息",
                            "createTime": "2026-12-14 11:30:00",
                        },
                        {
                            "openMessageId": "other_user_msg",
                            "senderOpenDingTalkId": "oid_stranger",
                            "content": "#18813 批准",
                            "createTime": "2026-12-14 11:30:05",
                        },
                        {
                            "openMessageId": "user_chat_img_1",
                            "senderOpenDingTalkId": "oid_me",
                            "content": "视频完成按钮需要加权限控制",
                            "mediaId": "@lADPDdemoMediaId12345",
                            "quotedMessage": {"content": "【待审批方案 · 闸门A】#18813 自拍图视频按钮权限"},
                            "createTime": "2026-12-14 11:30:10",
                        },
                    ]
                }
            }
        if args[:3] == ["chat", "message", "download-media"]:
            out_idx = args.index("--output") + 1
            Path(args[out_idx]).write_bytes(b"\x89PNG\r\n\x1a\nfakeimg")
            return {"ok": True}
        return {}

    monkeypatch.setattr("mt_pipeline.dingtalk_bot._run_dws", fake_dws)
    poll_res = bot.poll_once()
    assert poll_res["handled"] == 1  # 跳过了 bot_msg_1 和 oid_stranger，只消费了本人那条
    ctx.runner.wait_for_idle(tid, timeout=15)

    # 验证图片已落盘并拼进发给 AI 的消息中
    msgs = ctx.db.list_messages(tid, stage="analyze")
    assert any("视频完成按钮需要加权限控制" in m["content"] and "Read 工具" in m["content"] for m in msgs)

    # 4. 引用回复「批准 unit_only」一路推进到闸门 B
    rep_approve = bot.handle_command(
        text="批准 unit_only",
        quoted_text="【待审批方案 · 闸门A】#18813 自拍图视频按钮权限",
    )
    assert "方案已批准" in rep_approve
    ctx.runner.wait_for_idle(tid, timeout=15)
    assert ctx.db.get_task(tid)["status"] == "WAIT_MR_APPROVAL"
    assert any("待审批交付" in m["text"] and "交付证明" in m["text"] for m in sent_group_msgs)

    # 5. 闸门 B：如果工作区多出未预检脏文件，普通「确认交付」应先拦截提醒
    (repo_dir / "unplanned-extra.txt").write_text("extra\n", encoding="utf-8")
    blocked_dirty = bot.handle_command(
        text="确认交付",
        quoted_text="【待审批交付 · 闸门B】#18813 自拍图视频按钮权限",
    )
    assert "不在 MR 预检清单内" in blocked_dirty
    (repo_dir / "unplanned-extra.txt").unlink()

    # 6. 正常回复「确认交付 不写禅道」直接跑通 mr-create.sh 到 DELIVERED
    rep_deliv = bot.handle_command(
        text="确认交付 不写禅道",
        quoted_text="【待审批交付 · 闸门B】#18813 自拍图视频按钮权限",
    )
    assert "已批准 #18813" in rep_deliv
    ctx.runner.wait_for_idle(tid, timeout=15)
    assert ctx.db.get_task(tid)["status"] == "DELIVERED"

    # 7. FastAPI 状态接口验证
    client = TestClient(app)
    st_r = client.get("/api/dingtalk-control/status")
    assert st_r.status_code == 200
    assert st_r.json()["group_id"] == "cid_demo_ctrl_group"
    bot.stop()


def test_dingtalk_webhook_md_file_budget_and_product_qa_commands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """验证自定义机器人 Webhook 签名、看方案发 .md 文档、单阶段调预算、群内选产品与吸收产品回复。"""
    from mt_pipeline.notifier import _build_signed_webhook_url

    # 1. Webhook URL 自动拼接 token 与加签参数
    signed = _build_signed_webhook_url("demo_tok_123", "SEC_demo_secret")
    assert "oapi.dingtalk.com/robot/send?access_token=demo_tok_123" in signed
    assert "&timestamp=" in signed and "&sign=" in signed

    repo_dir = tmp_path / "repo_dt2"
    _init_git_repo(repo_dir)
    mock_engines = {
        st: StageEngineConfig(engine="mock", readonly=(st in ("analyze", "review", "draft_mr")))
        for st in ("analyze", "implement", "selftest", "review", "draft_mr")
    }
    cfg = AppConfig(
        paths=PathsConfig(
            agent_workspace_root=str(tmp_path / "ws"),
            db_path=str(tmp_path / "data" / "mt.db"),
            log_dir=str(tmp_path / "data" / "logs"),
            zentao_base_url="https://zentao.example.com/zentao",
        ),
        notifications=NotificationsConfig(enabled=False),
        dingtalk_control=DingTalkControlConfig(
            enabled=True,
            group_id="cid_demo_ctrl_group_2",
            webhook_url="https://oapi.dingtalk.com/robot/send?access_token=fake",
            send_md_files=True,
            poll_interval_sec=3600,
            allow_group_deliver=True,
            mirror_notifications=True,
            state_file=str(tmp_path / "data" / "dt_ctrl2.json"),
        ),
        product_qa=ProductQAConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        quotas=QuotaConfig(enabled=False),
        pipeline=PipelineBehaviorConfig(default_selftest_mode="unit_only"),
        repo_pool=[RepoPoolEntry(name="slot-1", project="backend-service", path=str(repo_dir))],
        engines=mock_engines,
    )

    app = create_app(cfg)
    ctx = app.state.ctx
    bot = ctx.dingtalk_poller

    webhook_calls: List[Dict[str, Any]] = []
    sent_files: List[Dict[str, Any]] = []

    def fake_webhook(title: str, body: str):
        webhook_calls.append({"title": title, "body": body})
        return True, "群机器人消息已发送"

    def fake_send_file(file_path: Path, *, display_name: str = ""):
        sent_files.append({"path": str(file_path), "display_name": display_name})
        return True, f"已发送文档 {display_name}", "file_mid_1"

    monkeypatch.setattr(ctx.notifier, "_send_via_webhook", fake_webhook)
    monkeypatch.setattr(ctx.notifier, "send_file_to_control_group", fake_send_file)

    # 准备任务并推进到闸门 A（自动发送 plan.md 文件 + webhook 通知）
    task = ctx.db.create_task(
        zentao_id="18999",
        item_type="task",
        zentao_url="https://zentao.example.com/zentao/task-view-18999.html",
        title="群控增强验证",
        project="backend-service",
        extra_context={"skip_zentao_fetch": True, "manual_title": "群控增强验证", "manual_desc": "测试发md和调预算"},
    )
    tid = task["id"]
    ctx.runner.start_to_plan_gate(tid, sync=True)
    assert any(c["body"].startswith("🤖 [mt]") for c in webhook_calls)
    assert any(f["display_name"] == "18999-plan.md" for f in sent_files)

    # 2. 发送「看方案」及引用机器人自动带上的「@pipeline助手 看方案」均直接推送 .md 文件，不误触发 AI 续聊
    sent_files.clear()
    rep_plan = bot.handle_command(text="#18999 看方案")
    assert "18999-plan.md" in rep_plan
    assert len(sent_files) == 1 and sent_files[0]["display_name"] == "18999-plan.md"

    sent_files.clear()
    rep_at_plan = bot.handle_command(
        text="@pipeline助手 看方案",
        quoted_text="【待审批方案 · 闸门A】#18999 群控增强验证",
    )
    assert "18999-plan.md" in rep_at_plan
    assert len(sent_files) == 1
    assert "流水台任务列表" in bot.handle_command(text="@pipeline助手 列表")

    # 3. 单阶段调预算 & 全部不限
    rep_bg1 = bot.handle_command(text="#18999 调预算 analyze 5 120")
    assert "analyze" in rep_bg1 and "$5.00" in rep_bg1 and "120次" in rep_bg1
    ov = ctx.db.get_task(tid)["engine_overrides"]["analyze"]
    assert ov["max_budget_usd"] == 5.0 and ov["max_tool_calls"] == 120

    rep_bg2 = bot.handle_command(text="#18999 调预算 不限")
    assert "不限" in rep_bg2
    t_now = ctx.db.get_task(tid)
    assert t_now["extra_context"]["max_task_cost_usd_override"] == 0.0
    assert t_now["engine_overrides"]["implement"]["max_budget_usd"] == 0.0

    # 4. 群内选产品（重名按序号确认）+ 选测试
    monkeypatch.setattr(
        "mt_pipeline.dingtalk_bot.search_dingtalk_users",
        lambda _cfg, kw: [
            {"name": "张三", "user_id": "u_z1", "open_id": "oid_z1", "title": "产品经理", "dept": "产品部"},
            {"name": "张三丰", "user_id": "u_z2", "open_id": "oid_z2", "title": "后端", "dept": "研发部"},
        ] if kw == "张三" else [
            {"name": "李测试", "user_id": "u_t1", "open_id": "oid_t1", "title": "测试", "dept": "QA"}
        ],
    )
    rep_pick_p = bot.handle_command(text="#18999 选产品 张三")
    assert "产品同事" in rep_pick_p and "张三" in rep_pick_p  # 精确同名命中
    rep_pick_t = bot.handle_command(text="#18999 选测试 李测试")
    assert "测试同事" in rep_pick_t and "李测试" in rep_pick_t
    inq = ctx.db.get_latest_inquiry(tid)
    assert inq["product_user_id"] == "u_z1" and inq["tester_user_id"] == "u_t1"

    # 5. 群内吸收产品私聊挂起回复
    ctx.db.update_inquiry(
        inq["id"],
        status="SENT_WAITING",
        pending_replies=[
            {"id": "dm_1", "sender": "张三", "time": "2026-12-14 11:55", "content": "第1条按推荐方案做"}
        ],
    )
    webhook_calls.clear()
    rep_abs = bot.handle_command(text="#18999 吸收产品回复 顺便检查权限")
    assert "已吸收 #18999 的 1 条产品回复" in rep_abs
    ctx.runner.wait_for_idle(tid, timeout=15)
    inq_after = ctx.db.get_latest_inquiry(tid)
    assert inq_after["status"] == "REPLIED_DONE"
    assert inq_after["pending_replies"] == []
    # 验证续聊修订完成后，通知发的是本轮 AI 增量回复（方案已更新），不再重复贴 plan.md 开头静态摘要
    assert any(
        "方案已更新" in c["body"]
        and "[mock] 已生成方案" in c["body"]
        and "# 实施方案：" not in c["body"]
        for c in webhook_calls
    )

    # 6. 默认推荐模式（send_md_files=False）：左侧机器人按章节分段发全文 + 极简排版阅读页（绝不走本人账号发文件）
    cfg.dingtalk_control.send_md_files = False
    ws = bot._load_ws(ctx.db.get_task(tid))
    assert ws is not None
    long_plan = (
        "# 完整方案\n\n## 1. 背景与目标\n\n" + ("这是背景说明内容。" * 180)
        + "\n\n## 2. 改动方案\n\n" + ("这是改动细节内容。" * 180)
        + "\n\n## 3. 自测清单\n\n" + ("这是自测核验步骤。" * 120)
    )
    ws.write_text(ws.plan_path, long_plan)

    sent_files.clear()
    webhook_calls.clear()
    rep_chunk_last = bot.handle_command(text="@pipeline助手 #18999 看方案")
    assert len(sent_files) == 0  # 绝不走本人账号发文件
    assert len(webhook_calls) >= 1  # 前 N-1 段已由左侧机器人发出
    assert "第 1/" in webhook_calls[0]["body"]
    assert f"/api/tasks/{tid}/docs/plan" in webhook_calls[0]["body"]
    assert "完）" in rep_chunk_last
    assert f"/api/tasks/{tid}/docs/plan" in rep_chunk_last

    # 7. 极简 Markdown 全屏阅读页与 raw 模式
    client = TestClient(app)
    r_html = client.get(f"/api/tasks/{tid}/docs/plan")
    assert r_html.status_code == 200
    assert "marked.min.js" in r_html.text and "#18999" in r_html.text
    r_raw = client.get(f"/api/tasks/{tid}/docs/plan?raw=1")
    assert r_raw.status_code == 200
    assert "## 2. 改动方案" in r_raw.text

    # 8. 随时切引擎（钉钉群控 + Web API）并自动清理跨引擎旧 session_id
    ctx.db.save_stage_session(tid, "implement", "old-claude-sid-xyz")
    rep_sw = bot.handle_command(text="#18999 切引擎 编码 codex o3")
    assert "implement→codex/o3" in rep_sw and "旧会话 ID" in rep_sw
    t_sw = ctx.db.get_task(tid)
    assert t_sw["engine_overrides"]["implement"]["engine"] == "codex"
    assert t_sw["engine_overrides"]["implement"]["model"] == "o3"
    assert "implement" not in (t_sw.get("session_map") or {})
    assert "编码=codex" in bot.handle_command(text="#18999 状态")

    # Web API 切引擎 + 详情接口返回有效引擎信息
    r_eng = client.post(
        f"/api/tasks/{tid}/budget",
        json={"stage_engines": {"implement": {"engine": "agy", "model": "Gemini 4 Neon (High)"}}},
    )
    assert r_eng.status_code == 200
    det = client.get(f"/api/tasks/{tid}").json()
    assert det["budget"]["stage_budgets"]["implement"]["engine"] == "agy"
    assert det["budget"]["stage_budgets"]["implement"]["model"] == "Gemini 4 Neon (High)"

    # 钉钉一键恢复默认引擎
    rep_reset = bot.handle_command(text="#18999 切引擎 默认")
    assert "恢复全部阶段为默认" in rep_reset
    assert "engine" not in (ctx.db.get_task(tid)["engine_overrides"].get("implement") or {})

    # 9. 验证钉钉 [图片消息](mediaId=@lQ...) 正则提取（修复 @lQ 与 \b 漏匹配问题）
    from mt_pipeline.dingtalk_bot import _extract_media_ids
    mids = _extract_media_ids({
        "content": "你的开发单是什么东西？[图片消息](mediaId=@lQLPJwW9l30mjb3NArTNBf2wRgm8QdEjFcYK7nJ2zVgMAA)"
    })
    assert mids == ["@lQLPJwW9l30mjb3NArTNBf2wRgm8QdEjFcYK7nJ2zVgMAA"]

    # 10. 防串单护栏：当存在多条未终结任务且引用回复未带单号时，绝不静默改别的单！且 FAILED 状态支持直接「继续」
    t2 = ctx.db.create_task(
        zentao_id="16320",
        item_type="task",
        zentao_url="https://zentao.example.com/zentao/task-view-16320.html",
        title="另一张待审批单",
        project="backend-service",
    )
    ctx.db.update_task(t2["id"], status="WAIT_PLAN_APPROVAL")
    ctx.db.update_task(tid, status="FAILED", current_stage="implement")

    # 引用回复但 quoted_text 为空（模拟钉钉延迟回填 quotedMessage）：必须拦截，绝不串到 #16320！
    rep_block = bot.handle_command(text="@pipeline助手 调预算 不限", quoted_text="", is_reply=True)
    assert "防串单" in rep_block and "16320" not in rep_block
    assert ctx.db.get_task(t2["id"])["extra_context"].get("max_task_cost_usd_override") is None

    # 非引用无单号、但存在多条未终结任务（1 条 FAILED + 1 条 WAIT_PLAN_APPROVAL）：也绝不静默挑 #16320！
    rep_multi = bot.handle_command(text="调预算 不限", quoted_text="", is_reply=False)
    assert "防串单" in rep_multi and "#18999" in rep_multi and "#16320" in rep_multi

    # FAILED 状态引用正确卡片直接回「继续」→ 自动续跑当前中断阶段 (implement)
    retried_calls: List[Dict[str, Any]] = []
    monkeypatch.setattr(ctx.runner, "retry_from_stage", lambda task_id, **kw: retried_calls.append({"tid": task_id, **kw}))
    rep_cont = bot.handle_command(
        text="@pipeline助手 继续",
        quoted_text="【流水台中断阻塞】#18999 群控增强验证",
        is_reply=True,
    )
    assert "已启动 #18999 从 `implement` 阶段重跑" in rep_cont
    assert len(retried_calls) == 1 and retried_calls[0]["tid"] == tid and retried_calls[0]["stage"] == "implement"
    bot.stop()
