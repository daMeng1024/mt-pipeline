"""只读阶段免独占锁、自动识别目标项目、多仓库原子锁仓与合并 1 条禅道备注端到端测试。"""

from __future__ import annotations

import json
import stat
import subprocess
from pathlib import Path

from typing import Dict

import pytest
from fastapi.testclient import TestClient

from mt_pipeline.app import create_app
from mt_pipeline.config import (
    AppConfig,
    MrWatchConfig,
    NotificationsConfig,
    PathsConfig,
    ProjectHarnessConfig,
    RepoPoolEntry,
    StageEngineConfig,
)
from mt_pipeline.db import Database
from mt_pipeline.multi_repo import infer_projects_from_text, parse_target_projects_from_plan
from mt_pipeline.repo_pool import RepoPoolError, RepoPoolManager


def _init_git_repo(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(path), "init", "-b", "master"], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(path), "config", "user.email", "test@local"], check=True)
    subprocess.run(["git", "-C", str(path), "config", "user.name", "Test"], check=True)
    (path / "README.md").write_text("init\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(path), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(path), "commit", "-m", "init"], check=True, capture_output=True)


def _mock_engines() -> Dict[str, StageEngineConfig]:
    return {
        k: StageEngineConfig(
            engine="mock",
            readonly=(k in ("clarify", "analyze", "review", "draft_mr")),
        )
        for k in ("clarify", "analyze", "implement", "selftest", "review", "draft_mr")
    }


def test_infer_and_parse_target_projects() -> None:
    projects = {
        "trade_cloud": ProjectHarnessConfig(display_name="后端", title_keywords=[]),
        "trade-web": ProjectHarnessConfig(
            display_name="新前端", title_keywords=["trade-web", "vue", "新前端"]
        ),
        "epean_trade_app": ProjectHarnessConfig(
            display_name="PDA", title_keywords=["pda", "dt40", "dt50"]
        ),
    }
    # 标题未写端名，但正文写明 PDA + 后端接口 -> 同时识别出两个项目
    inferred = infer_projects_from_text(
        "订单组包支持多语种",
        "1. DT50 扫码页面文案翻译；2. LMS 后端接口返回错误码",
        projects=projects,
    )
    assert inferred == ["epean_trade_app", "trade_cloud"]

    parsed = parse_target_projects_from_plan(
        "# 方案\n正文\n\nTARGET_PROJECTS: trade_cloud, trade-web（前后端联改）\n",
        list(projects.keys()),
        fallback=["trade_cloud"],
    )
    assert parsed == ["trade_cloud", "trade-web"]


def test_readonly_stages_succeed_even_when_all_slots_locked_or_dirty(tmp_path: Path) -> None:
    """复现 #19036 场景：即使目标项目所有槽位均被其他任务锁住或有未提交脏文件，接单/解读/方案只读阶段也不阻塞。"""
    repo_locked = tmp_path / "trade_cloud1"
    repo_dirty = tmp_path / "trade_cloud2"
    _init_git_repo(repo_locked)
    _init_git_repo(repo_dirty)
    (repo_dirty / "Uncommitted.java").write_text("class X {}\n", encoding="utf-8")

    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "mt.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
        ),
        notifications=NotificationsConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        engines=_mock_engines(),
        projects={"trade_cloud": ProjectHarnessConfig(display_name="后端")},
        repo_pool=[
            RepoPoolEntry(name="tc1", project="trade_cloud", path=str(repo_locked)),
            RepoPoolEntry(name="tc2", project="trade_cloud", path=str(repo_dirty)),
        ],
    )
    app = create_app(cfg)
    client = TestClient(app)
    ctx = app.state.ctx

    # 先让旧编码任务把唯一的干净槽位 tc1 锁走，剩下 tc2 是脏仓
    holder = ctx.db.create_task(
        zentao_id="18980",
        item_type="task",
        zentao_url="http://zt/18980",
        title="占用仓任务",
        project="trade_cloud",
        repo_slot="tc1",
    )
    ctx.db.update_task(holder["id"], repo_path=str(repo_locked))
    assert ctx.db.lock_repo_slot("tc1", holder["id"])

    # 新任务从待办池进入（不传手选 project），必须顺畅跑完 intake -> clarify -> analyze 停在闸门 A！
    r_enq = client.post(
        "/api/zentao/inbox/enqueue",
        json={
            "items": [
                {
                    "zentao_id": "19036",
                    "item_type": "task",
                    "title": "【海外仓/平台仓】头程差异值记录",
                    "project": None,
                    "selftest_mode": "unit_only",
                }
            ],
            "auto_start": False,
        },
    )
    assert r_enq.status_code == 200
    new_tid = r_enq.json()["created"][0]["id"]
    ctx.db.mutate_extra_context(
        new_tid,
        lambda ex: ex.update(
            {
                "skip_zentao_fetch": True,
                "manual_title": "【海外仓/平台仓】头程差异值记录",
                "manual_desc": "记录头程差异值",
            }
        ),
    )
    ctx.runner.start_to_plan_gate(new_tid, sync=True)

    detail = client.get(f"/api/tasks/{new_tid}").json()
    assert detail["task"]["status"] == "WAIT_PLAN_APPROVAL"
    assert detail["task"]["repo_slot"] is None
    assert "实施方案" in detail["artifacts"]["plan_md"]


def test_acquire_slots_atomic_rolls_back_on_partial_failure(tmp_path: Path) -> None:
    repo_cloud = tmp_path / "cloud"
    repo_web_dirty = tmp_path / "web"
    _init_git_repo(repo_cloud)
    _init_git_repo(repo_web_dirty)
    (repo_web_dirty / "dirty.vue").write_text("<template></template>\n", encoding="utf-8")

    cfg = AppConfig(
        repo_pool=[
            RepoPoolEntry(name="cloud1", project="trade_cloud", path=str(repo_cloud)),
            RepoPoolEntry(name="web1", project="trade-web", path=str(repo_web_dirty)),
        ]
    )
    db = Database(tmp_path / "atomic.db")
    db.sync_repo_slots(cfg.repo_pool)
    pool = RepoPoolManager(cfg, db)
    t = db.create_task(
        zentao_id="19100",
        item_type="task",
        zentao_url="http://zt/19100",
        title="跨仓任务",
        project="trade_cloud",
    )
    with pytest.raises(RepoPoolError, match="未提交改动"):
        pool.acquire_slots_atomic(task_id=t["id"], projects=["trade_cloud", "trade-web"])

    # 第 2 个仓失败后，第 1 个刚锁上的 cloud1 必须已自动回滚释放！
    assert db.get_repo_slot("cloud1")["lock_task_id"] is None  # type: ignore[index]
    assert db.list_task_locked_slots(t["id"]) == []


def test_multi_repo_auto_detect_implement_and_single_merged_zentao_deliver(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证一单从方案自动识别出 2 个仓库 -> 编码原子锁双仓 -> 构建/自测/审查 -> 逐仓建 MR 并只写 1 条合并禅道备注。"""
    repo_cloud = tmp_path / "trade_cloud_s1"
    repo_web = tmp_path / "trade_web_s1"
    _init_git_repo(repo_cloud)
    _init_git_repo(repo_web)

    bin_dir = tmp_path / "git-mr"
    bin_dir.mkdir(parents=True, exist_ok=True)
    deliver_log = tmp_path / "deliver_calls.jsonl"

    mr_script = bin_dir / "mr-create.sh"
    mr_script.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        'REPO="." DRY=0 TITLE="" CMT="" ZT=""\n'
        "while [[ $# -gt 0 ]]; do\n"
        '  case "$1" in\n'
        '    --repo) REPO="$2"; shift 2 ;;\n'
        '    --dry-run) DRY=1; shift ;;\n'
        '    --title) TITLE="$2"; shift 2 ;;\n'
        '    --desc-file) shift 2 ;;\n'
        '    --commit-msg-file) CMT="$2"; shift 2 ;;\n'
        '    --zentao) ZT="$2"; shift 2 ;;\n'
        '    --zentao-note-file) shift 2 ;;\n'
        "    *) shift ;;\n"
        "  esac\n"
        "done\n"
        'cd "$REPO"\n'
        "if [[ $DRY -eq 1 ]]; then\n"
        '  echo "首次提 MR: 是 ($REPO)"\n'
        "  exit 0\n"
        "fi\n"
        'git commit -q -F "$CMT"\n'
        'BASE="$(basename "$REPO")"\n'
        'echo "OK  https://gitlab.local/$BASE/-/merge_requests/101 target=master draft=true"\n'
        'echo "OK  https://gitlab.local/$BASE/-/merge_requests/102 target=dev draft=false"\n'
        'python3 -c "import json,sys;open(sys.argv[1],\\"a\\").write(json.dumps({\\"tool\\":\\"mr-create\\",\\"repo\\":sys.argv[2],\\"zentao\\":sys.argv[3]})+\\"\\n\\")" '
        f'"{deliver_log}" "$BASE" "$ZT"\n',
        encoding="utf-8",
    )
    mr_script.chmod(mr_script.stat().st_mode | stat.S_IEXEC)

    zt_note_py = bin_dir / "zentao-note.py"
    zt_note_py.write_text(
        "#!/usr/bin/env python3\n"
        "import argparse, json\n"
        "ap = argparse.ArgumentParser()\n"
        "ap.add_argument('--target', required=True)\n"
        "ap.add_argument('--file', required=True)\n"
        "ap.add_argument('--var', action='append', default=[])\n"
        "ap.add_argument('--send', action='store_true')\n"
        "args = ap.parse_args()\n"
        f"with open({str(deliver_log)!r}, 'a', encoding='utf-8') as f:\n"
        "    f.write(json.dumps({'tool': 'zentao-note', 'target': args.target, 'send': args.send, 'vars': args.var}) + '\\n')\n"
        "print('zentao merged note ok')\n",
        encoding="utf-8",
    )
    zt_note_py.chmod(zt_note_py.stat().st_mode | stat.S_IEXEC)

    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "multi.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
            mr_create_script=str(mr_script),
        ),
        notifications=NotificationsConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        engines=_mock_engines(),
        projects={
            "trade_cloud": ProjectHarnessConfig(display_name="后端", build_mode="skip"),
            "trade-web": ProjectHarnessConfig(
                display_name="新前端",
                title_keywords=["vue", "新前端"],
                build_mode="skip",
            ),
        },
        repo_pool=[
            RepoPoolEntry(name="cloud_s1", project="trade_cloud", path=str(repo_cloud)),
            RepoPoolEntry(name="web_s1", project="trade-web", path=str(repo_web)),
        ],
    )

    app = create_app(cfg)
    client = TestClient(app)
    runner = app.state.ctx.runner

    # 1. 录单并通过 user_notes 让 mock analyze 输出跨两个项目的 TARGET_PROJECTS
    resp = client.post(
        "/api/tasks",
        json={
            "zentao_ref": "task-19200",
            "project": "trade_cloud",
            "auto_detect_project": True,
            "selftest_mode": "unit_only",
            "skip_zentao_fetch": True,
            "manual_title": "货件列表前后端联改展示预计时间",
            "manual_desc": "后端接口与新前端列表同时增加字段",
            "user_notes": "MOCK_TARGET_PROJECTS: trade_cloud, trade-web",
            "auto_start": True,
        },
    )
    assert resp.status_code == 200
    tid = resp.json()["task"]["id"]
    runner.wait_for_idle(tid, timeout=10)

    d_plan = client.get(f"/api/tasks/{tid}").json()
    assert d_plan["task"]["status"] == "WAIT_PLAN_APPROVAL"
    assert d_plan["target_projects"] == ["trade_cloud", "trade-web"]
    # 闸门 A 前两仓均未加锁
    assert app.state.ctx.db.list_task_locked_slots(tid) == []

    # 2. 闸门 A 批准方案 -> 自动原子锁定 cloud_s1 与 web_s1 两个槽位，完成双仓编码、构建、自测、审查、草稿
    r_app = client.post(
        f"/api/tasks/{tid}/approve-plan",
        json={"target_projects": ["trade_cloud", "trade-web"]},
    )
    assert r_app.status_code == 200
    runner.wait_for_idle(tid, timeout=15)

    d_mr = client.get(f"/api/tasks/{tid}").json()
    assert d_mr["task"]["status"] == "WAIT_MR_APPROVAL"
    assert len(d_mr["bound_repos"]) == 2
    locked_names = sorted(s["name"] for s in app.state.ctx.db.list_task_locked_slots(tid))
    assert locked_names == ["cloud_s1", "web_s1"]

    changed_keys = sorted(f["path"] for f in d_mr["changed_files"])
    assert changed_keys == [
        "cloud_s1::.mt-mock-19200.txt",
        "web_s1::.mt-mock-19200.txt",
    ]

    # 3. 闸门 B 勾选两个仓库的改动文件批准交付 -> 逐仓提 MR + 只发 1 条合并禅道备注
    # 在应用初始化后开启交付登记，测试不启动后台轮询线程。
    app.state.ctx.config.mr_watch.enabled = True
    monkeypatch.setattr("mt_pipeline.mr_watch._get_git_origin_url",
                        lambda path: f"git@gitlab.local:group/{Path(path).name}.git")
    posted = []

    def fake_gitlab(endpoint, *, method="GET", **kwargs):
        if method == "POST":
            posted.append((endpoint, kwargs["raw_fields"]["body"]))
            return {"id": 900}
        if method == "PUT":
            return {"resolved": True}
        assert "source_branch=" in endpoint
        return [{"iid": 101, "target_branch": "master"}, {"iid": 102, "target_branch": "dev"}]

    monkeypatch.setattr("mt_pipeline.mr_watch._run_glab_api", fake_gitlab)
    r_deliv = client.post(
        f"/api/tasks/{tid}/approve-mr",
        json={"files": changed_keys, "write_zentao_note": True},
    )
    assert r_deliv.status_code == 200
    runner.wait_for_idle(tid, timeout=15)

    d_done = client.get(f"/api/tasks/{tid}").json()
    assert d_done["task"]["status"] == "DELIVERED"
    assert d_done["zentao_note_delivered"] is True
    watch = d_done["mr_watch"]
    assert {(m["repo_slot"], m["iid"]) for m in watch["mrs"]} == {
        ("cloud_s1", 101), ("cloud_s1", 102), ("web_s1", 101), ("web_s1", 102)
    }

    calls = [
        json.loads(line)
        for line in deliver_log.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    mr_calls = [c for c in calls if c["tool"] == "mr-create"]
    zt_calls = [c for c in calls if c["tool"] == "zentao-note" and c.get("send")]
    assert len(mr_calls) == 2
    assert all(c["zentao"] == "" for c in mr_calls)
    assert len(zt_calls) == 1
    vars_joined = "\n".join(zt_calls[0]["vars"])
    assert "trade_cloud@" in vars_joined and "trade-web@" in vars_joined
    assert "trade_cloud_s1/-/merge_requests/102" in vars_joined
    assert "trade_web_s1/-/merge_requests/102" in vars_joined

    # 仅推送前端修复时，不能回复后端同号 MR，也不能引用后端 HEAD。
    watch["handled_comments"] = [
        dict(note_id=n, discussion_id="thread", mr_iid=m["iid"], project_path=m["project_path"],
             repo_slot=m["repo_slot"], resolution_status="fixing")
        for n, m in enumerate(watch["mrs"], 1) if m["target"] == "dev"
    ]
    app.state.ctx.db.mutate_extra_context(tid, lambda x: x.update(mr_watch=watch))
    (repo_web / "fix.js").write_text("fix();\n", encoding="utf-8")
    runner.deliver_mr(tid, files=["web_s1::fix.js"], write_zentao_note=False, sync=True)
    sha = subprocess.check_output(["git", "-C", str(repo_web), "rev-parse", "--short", "HEAD"], text=True).strip()
    assert len(posted) == 1 and "group%2Ftrade_web_s1/merge_requests/102/" in posted[0][0]
    assert sha in posted[0][1]
    after = client.get(f"/api/tasks/{tid}").json()["mr_watch"]
    assert len(after["mrs"]) == 4
    assert {c["repo_slot"]: c["resolution_status"] for c in after["handled_comments"]} == {
        "cloud_s1": "fixing", "web_s1": "fixed_replied",
    }

    # 4. 完结后自动释放槽位时一次性释放两个仓库并切回 master
    ok, rel_names, _ = app.state.ctx.repo_pool.auto_release_completed_task_slot(tid)
    assert ok is True
    assert "cloud_s1" in rel_names and "web_s1" in rel_names
    assert app.state.ctx.db.list_task_locked_slots(tid) == []


def test_file_conflicts_exclude_merged_online_tasks_and_refresh_live(
    tmp_path: Path,
) -> None:
    """验证跨单改同文件预警：① 已上线(Master MR merged)任务即使仍锁着槽位也不误报；② 已交付未上线(opened)仍提醒并带细分状态；③ 详情接口实时计算不读旧缓存。"""
    repo = tmp_path / "cloud"
    _init_git_repo(repo)
    cfg = AppConfig(
        paths=PathsConfig(
            db_path=str(tmp_path / "conflict.db"),
            log_dir=str(tmp_path / "logs"),
            agent_workspace_root=str(tmp_path / "ws"),
        ),
        notifications=NotificationsConfig(enabled=False),
        mr_watch=MrWatchConfig(enabled=False),
        engines=_mock_engines(),
        projects={"trade_cloud": ProjectHarnessConfig(display_name="后端")},
        repo_pool=[RepoPoolEntry(name="tc1", project="trade_cloud", path=str(repo))],
    )
    app = create_app(cfg)
    client = TestClient(app)
    db = app.state.ctx.db

    # 任务 A (#18813)：已上线（Master MR merged），即使仍残留 repo_slot="tc1"，也绝不能报冲突
    t_merged = db.create_task(
        zentao_id="18813",
        item_type="task",
        zentao_url="http://zt/18813",
        title="已上线任务",
        project="trade_cloud",
        repo_slot="tc1",
        extra_context={
            "touched_files": ["trade-module/component/AmazonFbaShipService.java"],
            "mr_watch": {
                "mrs": [
                    {"iid": 10, "target": "dev", "state": "merged"},
                    {"iid": 11, "target": "master", "state": "merged"},
                ]
            },
        },
    )
    db.update_task(t_merged["id"], status="DELIVERED")

    # 任务 B (#18900)：已交付待测（Master MR opened），即使本地 repo_slot 已释放为 None，仍需提醒合并顺序
    t_pending = db.create_task(
        zentao_id="18900",
        item_type="task",
        zentao_url="http://zt/18900",
        title="待测未合主干任务",
        project="trade_cloud",
        repo_slot=None,
        extra_context={
            "touched_files": ["trade-module/component/AmazonFbaShipService.java"],
            "mr_watch": {
                "mrs": [
                    {"iid": 20, "target": "dev", "state": "opened"},
                    {"iid": 21, "target": "master", "state": "opened"},
                ]
            },
        },
    )
    db.update_task(t_pending["id"], status="DELIVERED")

    # 当前任务 C (#18980)：故意在 extra_context.file_conflicts 里塞一条 #18813 的旧过期快照
    t_cur = db.create_task(
        zentao_id="18980",
        item_type="task",
        zentao_url="http://zt/18980",
        title="当前自测任务",
        project="trade_cloud",
        extra_context={
            "touched_files": ["trade-module/component/AmazonFbaShipService.java"],
            "file_conflicts": [
                {
                    "task_id": t_merged["id"],
                    "zentao_id": "18813",
                    "title": "旧过期快照",
                    "status": "DELIVERED",
                    "overlap_files": ["AmazonFbaShipService.java"],
                }
            ],
        },
    )
    db.update_task(t_cur["id"], status="SELFTESTING")

    # 1) 详情接口实时计算：已上线的 #18813 被剔除，只出现尚未合入 master 的 #18900（状态标签为“已交付·待测”）
    d1 = client.get(f"/api/tasks/{t_cur['id']}").json()
    c_ids = [c["zentao_id"] for c in d1["file_conflicts"]]
    assert c_ids == ["18900"]
    assert d1["file_conflicts"][0]["status_label"] == "已交付·待测"

    # 2) 一旦 #18900 的 Master MR 也变成 merged，无需重跑 #18980，刷新详情预警立刻清零
    db.mutate_extra_context(
        t_pending["id"],
        lambda ex: ex["mr_watch"].update(
            {"mrs": [{"iid": 21, "target": "master", "state": "merged"}]}
        ),
    )
    d2 = client.get(f"/api/tasks/{t_cur['id']}").json()
    assert d2["file_conflicts"] == []

