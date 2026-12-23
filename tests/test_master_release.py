"""Master 上线全链路单元测试：钉钉通知群消息解析、三级冲突自愈、ODC 防重与控制群/API 集成。"""

from __future__ import annotations

import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pytest
from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import AppConfig, RepoPoolEntry
from mt_pipeline.db import Database
from mt_pipeline.master_release import (
    GitLabReleaseClient,
    MasterReleaseCoordinator,
    parse_master_release_message,
)
from mt_pipeline.notifier import ShaniuNotifier
from mt_pipeline.odc_client import OdcTicketResult, ResolvedOdcDatabase
from mt_pipeline.repo_pool import RepoPoolManager, inspect_repo

SELF_OID = "DmockSelfOpenId10001"
TESTER_OID = "DmockTesterOpenId20002"


# ==================== 1. 钉钉提交通知群真实消息识别测试 ====================


def test_parse_master_release_message_real_samples() -> None:
    # 样本 1：单条带禅道链接 + 提master@孟田
    sig1, defer1 = parse_master_release_message(
        {
            "openMessageId": "m1",
            "senderOpenDingTalkId": TESTER_OID,
            "senderName": "朱浩杰",
            "createTime": "2026-12-17 09:23:38",
            "content": "https://zentao.epean.cn/zentao/task-view-18813.html\n提master@孟田",
        },
        self_open_id=SELF_OID,
    )
    assert not defer1 and sig1 is not None
    assert sig1.zentao_id == "18813" and sig1.item_type == "task"

    # 样本 2：禅道链接在引用消息中 + atOpenDingTalkIds 命中本人
    sig2, defer2 = parse_master_release_message(
        {
            "openMessageId": "m2",
            "senderOpenDingTalkId": TESTER_OID,
            "senderName": "王鹏程",
            "content": "提到master++定时任务 每天凌晨1点",
            "atOpenDingTalkIds": [SELF_OID],
            "quotedMessage": {
                "content": "https://zentao.epean.cn/zentao/bug-view-20329.html",
            },
        },
        self_open_id=SELF_OID,
    )
    assert not defer2 and sig2 is not None
    assert sig2.zentao_id == "20329" and sig2.item_type == "bug"

    # 样本 3：引用尚未回填（延迟 1 轮等待钉钉服务端回填）
    sig3, defer3 = parse_master_release_message(
        {
            "openMessageId": "m3",
            "senderOpenDingTalkId": TESTER_OID,
            "content": "提master@孟田",
            "quotedMessageId": "q_pending",
            "quotedMessage": {},
        },
        self_open_id=SELF_OID,
    )
    assert sig3 is None and defer3 is True

    # 样本 4：@其他同事（绝不误触）
    sig_other, _ = parse_master_release_message(
        {
            "openMessageId": "m4",
            "senderOpenDingTalkId": TESTER_OID,
            "content": "https://zentao.epean.cn/zentao/task-view-18927.html @赵芬 提到master",
        },
        self_open_id=SELF_OID,
    )
    assert sig_other is None

    # 样本 5：否定语气拦截 + 群机器人系统通知拦截 + 本人消息拦截
    sig_neg, _ = parse_master_release_message(
        {
            "openMessageId": "m5",
            "senderOpenDingTalkId": TESTER_OID,
            "content": "https://zentao.epean.cn/zentao/task-view-18813.html @孟田 有个小问题先别提master",
        },
        self_open_id=SELF_OID,
    )
    assert sig_neg is None

    sig_bot, _ = parse_master_release_message(
        {
            "openMessageId": "m6",
            "senderOpenDingTalkId": "bot_oid",
            "content": "✅ 代码已合并至 master | 任务： #18813 ... @孟田 @朱浩杰",
        },
        self_open_id=SELF_OID,
    )
    assert sig_bot is None

    sig_self, _ = parse_master_release_message(
        {
            "openMessageId": "m7",
            "senderOpenDingTalkId": SELF_OID,
            "content": "#18813 提master @孟田",
        },
        self_open_id=SELF_OID,
    )
    assert sig_self is None


# ==================== 2. 伪造 GitLab / ODC 替身与真实本地裸仓冲突自愈测试 ====================


class _FakeGitLab(GitLabReleaseClient):
    def __init__(
        self,
        config: AppConfig,
        *,
        mr_data: Dict[str, Any],
        on_check_conflict: Optional[Any] = None,
    ) -> None:
        super().__init__(config, token="fake-tok")
        self.mr_data = mr_data
        self.on_check_conflict = on_check_conflict
        self.update_calls: List[Dict[str, Any]] = []

    def get_current_username(self) -> str:
        return "mengtian"

    def resolve_user_id(self, username: str) -> int:
        return {"wupy": 16, "mengtian": 17}[username]

    def list_project_master_mrs(
        self,
        project_path: str,
        *,
        state: str = "opened",
        author_username: str = "",
    ) -> List[Dict[str, Any]]:
        if project_path == "root/trade_cloud" and self.mr_data.get("state") == state:
            return [dict(self.mr_data)]
        return []

    def get_mr_fresh(
        self,
        project_path: str,
        mr_iid: int,
        *,
        wait_merge_check_sec: float = 12.0,
    ) -> Dict[str, Any]:
        if self.on_check_conflict:
            self.on_check_conflict(self.mr_data)
        return dict(self.mr_data)

    def update_mr(
        self,
        project_path: str,
        mr_iid: int,
        *,
        title: str,
        assignee_ids: Optional[List[int]] = None,
    ) -> Dict[str, Any]:
        self.update_calls.append({"title": title, "assignee_ids": assignee_ids})
        self.mr_data["title"] = title
        self.mr_data["draft"] = title.lower().startswith("draft:")
        if assignee_ids == [16]:
            self.mr_data["assignees"] = [{"id": 16, "username": "wupy"}]
        return dict(self.mr_data)


class _FakeOdc:
    def __init__(self) -> None:
        self.submitted: List[Any] = []

    def get_flow_instance(self, fid, *, zentao_id):
        return dict(id=fid, url=f"https://odc.example/{fid}", status="APPROVING")

    def find_related_flow_instances(self, zid, *, strict=False):
        return []

    def list_databases(self) -> List[Dict[str, Any]]:
        return [
            {"id": 101, "name": "trade_online", "dataSource": {"name": "亿品生产"}},
            {"id": 102, "name": "trade_online", "dataSource": {"name": "梦旋生产"}},
        ]

    def resolve_database(self, env_key: str, **kwargs: Any) -> ResolvedOdcDatabase:
        did = 101 if env_key == "ep" else 102
        return ResolvedOdcDatabase(
            env_key=env_key,
            database_id=did,
            database_name="trade_online",
            datasource_name="亿品生产" if env_key == "ep" else "梦旋生产",
            project_id=5,
        )

    def submit_sql_plan(self, plan: Any, **kwargs: Any) -> List[OdcTicketResult]:
        self.submitted.append((plan, kwargs))
        return [
            OdcTicketResult(
                env_keys=plan.envs_with_sql(),
                flow_instance_ids=[9001],
                task_type="ASYNC",
                execution_strategy=plan.execution_strategy,
                scheduled_time_str=plan.scheduled_time_str,
                database_summary="亿品+梦旋",
                ticket_urls=["https://odc.epean.cn/#/task?taskId=9001"],
            )
        ]


def _init_git_remote_and_clone(
    tmp_path: Path,
    *,
    feature_branch: str,
    create_real_conflict: bool,
) -> Tuple[Path, Path]:
    """构造真实的 bare origin 与仓库池本地 clone，模拟 feature 分支与 origin/master 并行演进。"""
    bare = tmp_path / "origin.git"
    subprocess.run(["git", "init", "--bare", str(bare)], check=True, capture_output=True)
    seed = tmp_path / "seed"
    subprocess.run(["git", "clone", str(bare), str(seed)], check=True, capture_output=True)
    for k, v in [("user.email", "dev@test.local"), ("user.name", "mengtian")]:
        subprocess.run(["git", "-C", str(seed), "config", k, v], check=True)

    (seed / "Service.java").write_text(
        "class Service {\n    int a = 1;\n    int b = 2;\n}\n", encoding="utf-8"
    )
    (seed / "Other.java").write_text("class Other {}\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(seed), "add", "."], check=True)
    subprocess.run(["git", "-C", str(seed), "commit", "-m", "init"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(seed), "branch", "-M", "master"], check=True)
    subprocess.run(["git", "-C", str(seed), "push", "-u", "origin", "master"], check=True, capture_output=True)

    # 切出任务分支提交改动
    subprocess.run(["git", "-C", str(seed), "checkout", "-b", feature_branch], check=True, capture_output=True)
    (seed / "Service.java").write_text(
        "class Service {\n    int a = 1;\n    int b = 2;\n    int feat18813 = 10;\n}\n",
        encoding="utf-8",
    )
    subprocess.run(["git", "-C", str(seed), "commit", "-am", "feat(#18813): add field"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(seed), "push", "-u", "origin", feature_branch], check=True, capture_output=True)

    # master 随后演进
    subprocess.run(["git", "-C", str(seed), "checkout", "master"], check=True, capture_output=True)
    if create_real_conflict:
        # 同一位置改了另一行触发相邻冲突
        (seed / "Service.java").write_text(
            "class Service {\n    int a = 1;\n    int b = 2;\n    int masterNew = 99;\n}\n",
            encoding="utf-8",
        )
    else:
        (seed / "Other.java").write_text("class Other { int x = 1; }\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(seed), "commit", "-am", "feat: master advance"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(seed), "push", "origin", "master"], check=True, capture_output=True)

    slot_clone = tmp_path / "slot-1"
    subprocess.run(["git", "clone", str(bare), str(slot_clone)], check=True, capture_output=True)
    for k, v in [("user.email", "dev@test.local"), ("user.name", "mengtian")]:
        subprocess.run(["git", "-C", str(slot_clone), "config", k, v], check=True)
    return bare, slot_clone


def _make_test_env(tmp_path: Path, slot_path: Optional[Path] = None) -> Tuple[AppConfig, Database, RepoPoolManager]:
    ws_root = tmp_path / "agent-workspace"
    ws_root.mkdir(parents=True, exist_ok=True)
    pool = []
    if slot_path:
        pool.append(
            RepoPoolEntry(
                name="tc-slot-1",
                project="trade_cloud",
                path=str(slot_path),
                base_branch="master",
            )
        )
    cfg = AppConfig.model_validate(
        {
            "paths": {
                "db_path": str(tmp_path / "test.db"),
                "log_dir": str(tmp_path / "logs"),
                "agent_workspace_root": str(ws_root),
            },
            "odc": {
                "enabled": True,
                "base_url": "https://odc.epean.cn",
                "username": "mengtian",
                "password": "dummy_test_password",
            },
            "master_release": {
                "enabled": False,
                "state_file": str(tmp_path / "mr_release_state.json"),
            },
            "repo_pool": [p.model_dump() for p in pool],
        }
    )
    db = Database(cfg.paths.db_path)
    db.sync_repo_slots(cfg.repo_pool)
    return cfg, db, RepoPoolManager(cfg, db)


def test_release_promotes_mr_then_notifies_and_submits_odc_once(tmp_path: Path, monkeypatch) -> None:
    cfg, db, pool = _make_test_env(tmp_path)
    cfg.master_release.enabled = True
    order = []
    monkeypatch.setattr("mt_pipeline.release_followup.send_reply", lambda *a, **kw: order.append("notice"))
    task_ws = Path(cfg.paths.agent_workspace_root) / "tasks" / "18813-自拍图" / "docs"
    task_ws.mkdir(parents=True)
    (task_ws / "zentao-note.txt").write_text(
        "【相关SQL】\n用途：角色配置\nINSERT INTO sys_role (name) VALUES ('视频专员');\n"
        "【需人工处理】\n1. 授权：给视频同事绑角色。\n",
        encoding="utf-8",
    )
    fake_gl = _FakeGitLab(
        cfg,
        mr_data={
            "iid": 44320,
            "state": "opened",
            "title": "Draft: feat(#18813): 自拍图视频",
            "draft": True,
            "source_branch": "feature/mengtian/task-18813-自拍图",
            "web_url": "https://gitlab.epean.cn/root/trade_cloud/-/merge_requests/44320",
            "has_conflicts": False,
            "merge_status": "can_be_merged",
            "assignees": [{"id": 17, "username": "mengtian"}],
        },
    )
    fake_odc = _FakeOdc()
    coord = MasterReleaseCoordinator(
        cfg,
        db,
        pool,
        ShaniuNotifier(cfg),
        gitlab_client=fake_gl,
        odc_client_factory=lambda: fake_odc,  # type: ignore[return-value]
        row_counter=lambda e, s, t: 50,
        zentao_fetcher=lambda *a, **k: {"task": {"name": "自拍图新增视频"}},
    )

    fake_gl.mr_data["target_branch"] = "master"
    coord.followups.query = lambda: (lambda *_: [])
    rep1 = coord.execute_release(zentao_id="18813", trigger_source="测试群通知")
    assert rep1.ok
    assert rep1.sql_plan.execution_strategy == "AUTO"
    assert not fake_odc.submitted and not order
    assert len(fake_gl.update_calls) == 1
    assert fake_gl.update_calls[0] == {
        "title": "feat(#18813): 自拍图视频",
        "assignee_ids": [16],
    }
    assert rep1.mrs[0].assignee_username == "wupy"
    assert "绑角色" in rep1.sql_plan.non_sql_todos[0]

    assert coord.execute_release(zentao_id="18813", trigger_source="重试").ok
    assert not fake_odc.submitted and not order
    fake_gl.mr_data["state"] = "merged"
    coord._state = coord._load_state()
    key = "external/task/18813"
    coord._state["release_followups"][key]["poll_at"] = ""
    coord.followups.tick()
    assert order == ["notice"] and len(fake_odc.submitted) == 1
    assert fake_odc.submitted[0][1]["generate_rollback_plan"] is True
    assert coord.followups._get(key)["odc_stage"] == "submitted"
    assert coord.execute_release(zentao_id="18813", trigger_source="重试").ok
    assert len(fake_odc.submitted) == 1 and len(order) == 1


def test_release_blocks_mr_un_draft_when_odc_credentials_missing(tmp_path: Path) -> None:
    cfg, db, pool = _make_test_env(tmp_path)
    cfg.odc.username = ""
    cfg.odc.password = ""
    task_ws = Path(cfg.paths.agent_workspace_root) / "tasks" / "18813-自拍图" / "docs"
    task_ws.mkdir(parents=True)
    (task_ws / "zentao-note.txt").write_text(
        "【相关SQL】\nINSERT INTO sys_role (name) VALUES ('视频专员');\n",
        encoding="utf-8",
    )
    fake_gl = _FakeGitLab(
        cfg,
        mr_data={
            "iid": 44320,
            "state": "opened",
            "title": "Draft: feat(#18813): 自拍图视频",
            "draft": True,
            "source_branch": "feature/mengtian/task-18813",
            "web_url": "https://gitlab.epean.cn/root/trade_cloud/-/merge_requests/44320",
            "has_conflicts": False,
            "assignees": [{"id": 17, "username": "mengtian"}],
        },
    )
    coord = MasterReleaseCoordinator(
        cfg,
        db,
        pool,
        ShaniuNotifier(cfg),
        gitlab_client=fake_gl,
        row_counter=lambda e, s, t: 10,
        zentao_fetcher=lambda *a, **k: {},
    )
    rep = coord.execute_release(zentao_id="18813")
    assert not rep.ok
    assert "odc.username" in rep.blocked_reason
    # 关键安全断言：有生产 SQL 但未提单成功前，绝不能把 Master MR 去 Draft 指给组长！
    assert len(fake_gl.update_calls) == 0


def test_conflict_ai_heal_success_and_rollback_on_unresolvable(tmp_path: Path) -> None:
    branch = "feature/mengtian/task-19001-冲突自愈"
    bare, slot_clone = _init_git_remote_and_clone(
        tmp_path, feature_branch=branch, create_real_conflict=True
    )
    cfg, db, pool = _make_test_env(tmp_path, slot_path=slot_clone)

    def _refresh_conflict_from_bare(mr_dict: Dict[str, Any]) -> None:
        # 检查 origin/master 是否已是 origin/<branch> 的祖先
        rc = subprocess.run(
            ["git", "--git-dir", str(bare), "merge-base", "--is-ancestor", "master", branch],
            capture_output=True,
        ).returncode
        mr_dict["has_conflicts"] = rc != 0
        mr_dict["merge_status"] = "can_be_merged" if rc == 0 else "cannot_be_merged"

    @dataclass
    class _FakeEngRes:
        exit_code: int
        output_text: str

    @dataclass
    class _FakeGateRes:
        passed: bool
        summary: str = "PASS"

    # 先测试 AI 判定业务语义冲突无法安全自动消解 -> 必须回滚保持槽位 100% 干净并告警
    fake_gl_fail = _FakeGitLab(
        cfg,
        mr_data={
            "iid": 501,
            "state": "opened",
            "title": "Draft: feat(#19001): test",
            "draft": True,
            "source_branch": branch,
            "web_url": "https://gitlab.epean.cn/root/trade_cloud/-/merge_requests/501",
            "has_conflicts": True,
            "assignees": [{"id": 17, "username": "mengtian"}],
        },
        on_check_conflict=_refresh_conflict_from_bare,
    )
    coord_fail = MasterReleaseCoordinator(
        cfg,
        db,
        pool,
        ShaniuNotifier(cfg),
        gitlab_client=fake_gl_fail,
        engine_runner=lambda *a, **kw: _FakeEngRes(
            0, "CONFLICT_UNRESOLVABLE: 双方改动了同一计费公式"
        ),
        build_gate_runner=lambda *a, **kw: _FakeGateRes(True),
        zentao_fetcher=lambda *a, **k: {},
    )
    rep_fail = coord_fail.execute_release(zentao_id="19001")
    assert not rep_fail.ok
    assert "同一计费公式" in rep_fail.blocked_reason
    assert len(fake_gl_fail.update_calls) == 0
    # 仓库槽位必须已完全恢复干净且锁已释放
    assert inspect_repo(slot_clone, cfg.git.ignored_untracked)["is_clean"]
    assert db.list_repo_slots()[0]["lock_task_id"] is None

    # 再测试 AI 轻量移位解冲突成功 + 通过编译门禁 -> 自动 push -> 去 Draft 指派 wupy
    def _heal_runner(*args: Any, **kwargs: Any) -> _FakeEngRes:
        cwd: Path = kwargs["cwd"]
        (cwd / "Service.java").write_text(
            "class Service {\n    int a = 1;\n    int b = 2;\n    int feat18813 = 10;\n    int masterNew = 99;\n}\n",
            encoding="utf-8",
        )
        return _FakeEngRes(0, "已合并双方新增字段")

    fake_gl_ok = _FakeGitLab(
        cfg,
        mr_data={
            "iid": 501,
            "state": "opened",
            "title": "Draft: feat(#19001): test",
            "draft": True,
            "source_branch": branch,
            "web_url": "https://gitlab.epean.cn/root/trade_cloud/-/merge_requests/501",
            "has_conflicts": True,
            "assignees": [{"id": 17, "username": "mengtian"}],
        },
        on_check_conflict=_refresh_conflict_from_bare,
    )
    coord_ok = MasterReleaseCoordinator(
        cfg,
        db,
        pool,
        ShaniuNotifier(cfg),
        gitlab_client=fake_gl_ok,
        engine_runner=_heal_runner,
        build_gate_runner=lambda *a, **kw: _FakeGateRes(True),
        zentao_fetcher=lambda *a, **k: {},
    )
    rep_ok = coord_ok.execute_release(zentao_id="19001")
    assert rep_ok.ok
    assert rep_ok.mrs[0].conflict_heal is not None
    assert rep_ok.mrs[0].conflict_heal.method == "ai_merge"
    assert fake_gl_ok.update_calls[0]["assignee_ids"] == [16]
    assert db.list_repo_slots()[0]["lock_task_id"] is None


def test_control_bot_and_api_master_release_for_external_zentao_id(tmp_path: Path) -> None:
    cfg, _, _ = _make_test_env(tmp_path)
    app = create_app(cfg)
    ctx = app.state.ctx
    fake_gl = _FakeGitLab(
        cfg,
        mr_data={
            "iid": 44500,
            "state": "opened",
            "title": "Draft: fix(#20555): 外部手工提的MR",
            "draft": True,
            "source_branch": "hotfix/mengtian/bug-20555",
            "web_url": "https://gitlab.epean.cn/root/trade_cloud/-/merge_requests/44500",
            "has_conflicts": False,
            "assignees": [{"id": 17, "username": "mengtian"}],
        },
    )
    ctx.master_release.gitlab = fake_gl
    ctx.master_release._zentao_fetcher = lambda *a, **k: {"bug": {"title": "外部Bug"}}

    # 1. 钉钉控制群直接发未录单单号预检
    bot_reply = ctx.dingtalk_poller.handle_command(text="#20555 预检master")
    assert "【预检 Dry-Run】" in bot_reply
    assert len(fake_gl.update_calls) == 0

    # 2. REST API 正式执行
    client = TestClient(app)
    resp = client.post(
        "/api/master-release/20555",
        json={"dry_run": False, "notify_control_group": False},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    assert body["mrs"][0]["assignee_username"] == "wupy"
    assert len(fake_gl.update_calls) == 1

    # 3. 页面总览与执行台账回读验证
    ov_resp = client.get("/api/master-release/overview")
    assert ov_resp.status_code == 200
    ov_body = ov_resp.json()
    assert len(ov_body["history"]) == 1
    assert ov_body["history"][0]["zentao_id"] == "20555"
    assert ov_body["history"][0]["ok"] is True
    assert ov_body["odc"]["configured"] is True

    # 4. 页面静态首页已挂载顶部『🚀 Master 上线』页签与 release.js
    idx_resp = client.get("/")
    assert idx_resp.status_code == 200
    assert "tabBtnRelease" in idx_resp.text
    assert "/static/release.js" in idx_resp.text


def test_release_skips_odc_submission_when_sql_already_executed_in_prod(
    tmp_path: Path,
) -> None:
    cfg, db, pool = _make_test_env(tmp_path)
    task_ws = Path(cfg.paths.agent_workspace_root) / "tasks" / "18813-自拍图" / "docs"
    task_ws.mkdir(parents=True)
    (task_ws / "zentao-note.txt").write_text(
        "【相关SQL】\n"
        "ALTER TABLE msg_self_img ADD COLUMN need_video tinyint(1) NOT NULL DEFAULT 0;\n"
        "INSERT INTO sys_role (app_code, name) VALUES ('lms', '视频专员');\n",
        encoding="utf-8",
    )
    fake_gl = _FakeGitLab(
        cfg,
        mr_data={
            "iid": 44320,
            "state": "opened",
            "title": "Draft: feat(#18813): 自拍图视频",
            "draft": True,
            "source_branch": "feature/mengtian/task-18813",
            "web_url": "https://gitlab.epean.cn/root/trade_cloud/-/merge_requests/44320",
            "has_conflicts": False,
            "assignees": [{"id": 17, "username": "mengtian"}],
        },
    )
    fake_odc = _FakeOdc()
    coord = MasterReleaseCoordinator(
        cfg,
        db,
        pool,
        ShaniuNotifier(cfg),
        gitlab_client=fake_gl,
        odc_client_factory=lambda: fake_odc,  # type: ignore[return-value]
        prod_query=lambda env_k, db_n, sql: (
            [{"COLUMN_NAME": "need_video", "COLUMN_TYPE": "tinyint(1)"}]
            if "information_schema.COLUMNS" in sql
            else [{"hit": 1}]
        ),
        row_counter=lambda e, s, t: 465_000,
        zentao_fetcher=lambda *a, **k: {"task": {"name": "自拍图新增视频"}},
    )
    rep = coord.execute_release(zentao_id="18813", dry_run=False)
    assert rep.ok
    assert rep.sql_plan.execution_strategy == "ALREADY_EXECUTED"
    # 生产已执行过，绝不重复向 ODC 提交工单，同时正常将 Master MR 去 Draft 指派 wupy
    assert len(fake_odc.submitted) == 0
    assert len(fake_gl.update_calls) == 1
    assert fake_gl.update_calls[0]["assignee_ids"] == [16]


def test_task_10th_release_stage_artifacts_step_runs_and_status_labels(
    tmp_path: Path,
) -> None:
    """验证第 11 阶段(11.上线 / release)的状态细分推导、master-release.md 落盘、step_runs 轨迹与全文阅读页。"""
    from mt_pipeline.master_release import derive_task_release_status
    from mt_pipeline.workspace import TaskWorkspace

    cfg, db, pool = _make_test_env(tmp_path)
    ws = TaskWorkspace.ensure(
        Path(cfg.paths.agent_workspace_root),
        zentao_id="20888",
        title="独立上线阶段验证",
        project="trade_cloud",
        branch="feature/mengtian/task-20888",
    )
    t_created = db.create_task(
        zentao_id="20888",
        item_type="task",
        zentao_url="https://zentao.example.com/zentao/task-view-20888.html",
        title="独立上线阶段验证",
        project="trade_cloud",
    )
    tid = t_created["id"]
    db.update_task(
        tid,
        status="DELIVERED",
        current_stage="deliver",
        workspace_dir=str(ws.dir),
        branch_name="feature/mengtian/task-20888",
        extra_context={
            "mr_watch": {
                "enabled": True,
                "mrs": [
                    {"iid": 900, "target": "dev", "state": "merged", "web_url": "https://gl/900"},
                    {"iid": 901, "target": "master", "state": "opened", "web_url": "https://gl/901"},
                ],
                "pending_comments": [],
            }
        },
    )

    # 1. 刚交付且无待修评论 -> 已交付·待测
    t0 = db.get_task(tid)
    assert t0 is not None
    assert derive_task_release_status(t0) == ("pending_test", "已交付·待测")

    # 2. 若有未解决的开启审查评论 -> 已交付·待修1条评论（普通 resolvable=False 评论不计入）
    t_with_rev = dict(t0)
    t_with_rev["extra_context"] = {
        "mr_watch": {
            "mrs": [{"iid": 901, "target": "master", "state": "opened"}],
            "pending_comments": [
                {"note_id": 1, "mr_iid": 901, "resolvable": False},
                {"note_id": 2, "mr_iid": 901, "resolvable": True},
            ],
        }
    }
    assert derive_task_release_status(t_with_rev) == (
        "review_fixes",
        "已交付·待修1条评论",
    )

    # 3. 通过 API 先只读预检、再正式执行 11.上线
    app = create_app(cfg)
    fake_gl = _FakeGitLab(
        cfg,
        mr_data={
            "iid": 901,
            "state": "opened",
            "title": "Draft: feat(#20888): 独立上线阶段",
            "draft": True,
            "source_branch": "feature/mengtian/task-20888",
            "web_url": "https://gitlab.epean.cn/root/trade_cloud/-/merge_requests/901",
            "has_conflicts": False,
            "assignees": [{"id": 17, "username": "mengtian"}],
        },
    )
    app.state.ctx.master_release.gitlab = fake_gl
    app.state.ctx.master_release._zentao_fetcher = lambda *a, **k: {
        "task": {"name": "独立上线阶段验证"}
    }
    client = TestClient(app)

    # 预检后：master-release.md 已落盘，但尚未写入正式 step_runs，状态保持 pending_test
    pre = client.post(f"/api/tasks/{tid}/master-release", json={"dry_run": True})
    assert pre.status_code == 200
    assert ws.master_release_md_path.is_file()
    detail_pre = client.get(f"/api/tasks/{tid}").json()
    assert detail_pre["task"]["release_phase"] == "pending_test"
    assert detail_pre["task"]["release_label"] == "已交付·待测"
    assert "20888" in detail_pre["artifacts"]["master_release_md"]
    assert len(detail_pre["step_runs"]) == 0

    # 正式执行后：记录 stage="release" 的 step_run，current_stage 推进到 release，状态变为 已提Master
    exe = client.post(f"/api/tasks/{tid}/master-release", json={"dry_run": False})
    assert exe.status_code == 200
    assert exe.json()["ok"] is True

    detail_after = client.get(f"/api/tasks/{tid}").json()
    assert detail_after["task"]["current_stage"] == "release"
    assert detail_after["task"]["release_phase"] == "promoted"
    assert detail_after["task"]["release_label"] == "已提Master"
    assert any(
        r["stage"] == "release" and r["status"] == "SUCCESS"
        for r in detail_after["step_runs"]
    )

    # 全文阅读页 /api/tasks/{tid}/docs/master_release 可直接打开
    doc_resp = client.get(f"/api/tasks/{tid}/docs/master_release")
    assert doc_resp.status_code == 200
    assert "11.上线与 ODC 工单报告" in doc_resp.text

    # 4. 当 Master MR 合并后，状态自动推导为 已上线
    extra_merged = dict(db.get_task(tid)["extra_context"])  # type: ignore[index]
    extra_merged["mr_watch"]["mrs"][1]["state"] = "merged"
    db.update_task(tid, extra_context=extra_merged)
    tasks_list = client.get("/api/tasks").json()["tasks"]
    matched = next(x for x in tasks_list if x["id"] == tid)
    assert matched["release_phase"] == "merged"
    assert matched["release_label"] == "已上线"


@pytest.mark.parametrize("odc_blocked", [False, True])
def test_confirm_acceptance_note_before_odc_and_mr(tmp_path, monkeypatch, odc_blocked):
    from mt_pipeline import acceptance_confirmation as confirm
    from mt_pipeline.workspace import TaskWorkspace
    import hashlib

    cfg, _, _ = _make_test_env(tmp_path)
    cfg.product_qa.enabled = False
    cfg.notifications.enabled = False
    cfg.paths.zentao_api_script = str(tmp_path / "zentao_api.py")
    Path(cfg.paths.zentao_api_script).touch()
    cfg.master_release.project_assignees = {}
    cfg.master_release.enabled = True
    cfg.odc.enabled = not odc_blocked
    app = create_app(cfg)
    ctx = app.state.ctx
    client = TestClient(app)
    task = ctx.db.create_task(zentao_id="19053", item_type="task", zentao_url="", title="确认验收", project="trade")
    tid = task["id"]
    ws = TaskWorkspace(tmp_path, tmp_path / "task")
    ctx.db.update_task(tid, status="DELIVERED", current_stage="deliver", workspace_dir=str(ws.dir))
    rid = ctx.db.create_step_run(task_id=tid, stage="acceptance", engine="claude")
    ctx.db.finish_step_run(rid, status="SUCCESS", exit_code=0)
    ws.write_text(ws.acceptance_path, f"# 测试环境验收 · 第 {rid} 次执行\n\n验收结论：通过\n核对通过\n【相关SQL】\n{{{{file:/etc/hosts}}}}\n")
    actions = [{"action": "commented", "comment": "【相关SQL】\n用途：角色配置\nINSERT INTO sys_role (name) VALUES ('视频专员');\n"}]
    order = []
    fake_gl = _FakeGitLab(cfg, mr_data={
        "iid": 44, "state": "opened", "title": "Draft: feat(#19053): 验收", "draft": True,
        "source_branch": "feature/dev/task-19053", "web_url": "https://example.invalid/44",
        "has_conflicts": False, "merge_status": "can_be_merged", "assignees": [],
    })
    fake_odc = _FakeOdc()
    update = fake_gl.update_mr
    submit = fake_odc.submit_sql_plan

    def update_mr(*args, **kwargs):
        order.append("mr")
        return update(*args, **kwargs)

    def submit_odc(*args, **kwargs):
        order.append("odc")
        return submit(*args, **kwargs)

    def send(config, env, mode, **payload):
        if mode == "verify":
            assert payload == {"file_id": "42", "digest": view["attachment"]["sha256"]}
            order.append("download")
            return True
        assert mode == "send" and payload["target"] == "task-19053"
        path = Path(payload["path"])
        assert path.name == f"acceptance-{rid}.md"
        assert hashlib.sha256(path.read_bytes()).hexdigest() == view["attachment"]["sha256"]
        assert path.read_text() == view["attachment"]["content"] and "/etc/hosts" not in path.read_text()
        assert view["attachment"]["redacted"]
        note = confirm.summary_html(payload["note"])
        assert note == view["note_html"] and "<li>核对通过</li>" in note and "{{file:" not in note
        order.append("note")
        actions.append({"action": "commented", "comment": note +
                        f'<p>完整验收报告：<a href="/zentao/file-download-42.html">{path.name}</a></p>'})
        return True

    fake_gl.update_mr = update_mr
    fake_odc.submit_sql_plan = submit_odc
    ctx.master_release.gitlab = fake_gl
    ctx.master_release._odc_client_factory = lambda: fake_odc
    ctx.master_release._row_counter = lambda *a: 50
    ctx.master_release._prod_query = None
    ctx.master_release._zentao_fetcher = lambda *a, **k: {"actions": actions}
    monkeypatch.setattr("mt_pipeline.master_release.acceptance_mode", lambda *_: "required")
    monkeypatch.setattr(confirm, "_build_deliver_env", lambda _: {
        "ZENTAO_URL": "https://example.invalid/zentao", "ZENTAO_ACCOUNT": "dummy", "ZENTAO_PASSWORD": "dummy"})
    monkeypatch.setattr(confirm, "_zentao", send)
    path = f"/api/tasks/{tid}/acceptance/confirm"
    view = client.get(f"/api/tasks/{tid}").json()["acceptance_confirmation"]
    assert view["status"] == "pending"
    payload = {"run_id": rid, "confirmed": True, "report_hash": view["report_hash"]}
    assert client.post(path, json=payload).status_code == 409
    assert client.post(path, json={**payload, "attachment_hash": "0"*64}).status_code == 409
    payload["attachment_hash"] = view["attachment"]["sha256"]
    assert client.post(path, json={**payload, "confirmed": False}).status_code == 409
    assert client.post(path, json={**payload, "report_hash": "0"*64}).status_code == 409
    assert client.post(path, json={**payload, "run_id": rid+1}).status_code == 409
    assert not ctx.master_release.execute_release(zentao_id="19053", trigger_source="通知群").ok
    assert order == []
    assert client.post(path, json=payload).status_code == 202
    ctx.runner.wait_for_idle(tid, 5)
    if odc_blocked:
        assert order == ["note", "download"] and fake_gl.mr_data["draft"]
        assert client.post(path, json=payload).status_code == 409
        cfg.odc.enabled = True
        assert ctx.master_release.execute_release(zentao_id="19053").ok
    assert order == ["note", "download", "mr"]
    assert fake_gl.update_calls == [{"title": "feat(#19053): 验收", "assignee_ids": [16]}]
    assert client.get(f"/api/tasks/{tid}").json()["acceptance_confirmation"]["status"] == "sent"
    assert client.post(path, json=payload).status_code == 409
    assert ctx.master_release.execute_release(zentao_id="19053").ok
    assert order.count("note") == 1 and not fake_odc.submitted
    monkeypatch.setattr("mt_pipeline.release_followup.send_reply", lambda *a, **kw: order.append("notice"))
    ctx.master_release.followups.query = lambda: (lambda *_: [])
    fake_gl.mr_data.update(state="merged", target_branch="master")
    ctx.master_release.followups.run(tid, "tick")
    assert order == ["note", "download", "mr", "notice", "odc"]
