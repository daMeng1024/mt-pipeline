"""自测排队、CPS 停止和命令被拒：都是让整轮自测白跑过的真实情形。"""

from __future__ import annotations

import json
import subprocess
import sys
import threading
from pathlib import Path

import pytest

import mt_pipeline.gates as gates_mod
import mt_pipeline.runner as runner_mod
from mt_pipeline.engines import EngineResult
from mt_pipeline.gates import foreign_queue_holder, stop_task_local_services
from mt_pipeline.print_windows import PROJECT as PRINT_PROJECT
from mt_pipeline.selftest_progress import init_progress, set_item
from mt_pipeline.stage_results import note_denials
from tests.test_delivery_flow_optimizations import _init_git_repo, _make_runner_env

HELD = {"mode": "run", "task_ids": ["bug-9"], "reservations": [],
        "active_units": [{"task_id": "bug-9", "unit": "trade-task-bug-9-cps.service", "pid": 0}]}
IDLE = {"mode": "idle"}


def _cps_process(request: pytest.FixtureRequest, repo: Path) -> int:
    """仿真 CPS 进程，归属只能从启动命令里的 war 路径看出来。"""
    war = repo / "trade-module/multi_trade/cps/target/trade-cps.war"
    process = subprocess.Popen([sys.executable, "-c", "import time; print(flush=True); time.sleep(60)", str(war)],
                               stdout=subprocess.PIPE)
    request.addfinalizer(lambda: (process.kill(), process.wait(), process.stdout.close()))
    process.stdout.readline()  # 有输出才说明已完成 exec，此时命令行才是目标进程的
    return process.pid


def _cps_status(**pids: int) -> dict:
    return {"mode": "run", "task_ids": list(pids), "reservations": [], "active_units": [
        {"task_id": tid, "unit": f"trade-task-{tid}-cps.service", "pid": pid} for tid, pid in pids.items()]}


@pytest.fixture
def env(tmp_path, monkeypatch):
    repo = tmp_path / "trade_cloud5"
    _init_git_repo(repo)
    cfg, db, runner, ws, task = _make_runner_env(
        tmp_path, repo, build_lock_wait_timeout_min=45, build_lock_poll_sec=20)
    sent: list[str] = []
    monkeypatch.setattr(runner, "_notify", lambda _tid, text: sent.append(text))
    monkeypatch.setattr(runner_mod, "stop_task_local_services", lambda *a, **kw: [])
    return cfg, db, runner, ws, task, sent


def _events(db, task) -> dict:
    return {e["event_type"]: e["message"] for e in db.list_events(task["id"])}


def _engine(monkeypatch, ws, *, statuses=("pass",), denials=()):
    """仿真自测 AI：写完打卡和报告后正常结束。返回启动次数。"""
    calls: list[str] = []

    def run(*_args, **kwargs):
        calls.append(kwargs["prompt"])
        cases = [{"id": f"1.{i}", "scenario": "主流程", "title": f"保存{i}"} for i in range(1, len(statuses) + 1)]
        init_progress(ws.selftest_progress_path, cases)
        for case, status in zip(cases, statuses):
            set_item(ws.selftest_progress_path, case["id"], status, "测试库结构未更新" if status == "blocked" else "已核对")
        ws.write_text(ws.selftest_report_path, "# 自测报告\n" + "已核对保存结果和数据库记录。\n" * 10)
        return EngineResult(exit_code=0, output_text="自测完成", command_display="x",
                            log_path=str(ws.dir / "st.log"), permission_denials=list(denials))

    monkeypatch.setattr(runner_mod, "run_engine", run)
    return calls


# --- 别的任务占着本机服务 ---

def test_selftest_waits_for_other_services_then_starts(env, monkeypatch):
    _cfg, db, runner, ws, task, sent = env
    statuses = iter([HELD, HELD, IDLE])
    monkeypatch.setattr(runner_mod, "query_build_queue_status", lambda _cfg: next(statuses, IDLE))
    calls = _engine(monkeypatch, ws)
    waited: list[int] = []
    monkeypatch.setattr(runner, "_wait_or_cancelled", lambda _tid, sec: waited.append(len(calls)) or False)
    runner._stage_selftest(task["id"])
    assert waited == [0, 0] and len(calls) == 1  # 等待期间没有启动 AI
    events = _events(db, task)
    assert "bug-9" in events["SELFTEST_WAITING_LOCK"] and "SELFTEST_LOCK_RELEASED" in events
    assert len([t for t in sent if "自测排队中" in t]) == 1


@pytest.mark.parametrize("case", ["timeout", "cancelled", "no_wait"])
def test_selftest_never_starts_when_services_stay_occupied(env, monkeypatch, case):
    cfg, _db, runner, ws, task, _sent = env
    now = [0.0]
    runner._clock = lambda: now[0]
    monkeypatch.setattr(runner_mod, "query_build_queue_status", lambda _cfg: HELD)
    calls = _engine(monkeypatch, ws)

    def wait(_tid, _sec):
        now[0] += 1800
        return case == "cancelled"

    monkeypatch.setattr(runner, "_wait_or_cancelled", wait)
    if case == "no_wait":
        cfg.pipeline.build_lock_wait_timeout_min = 0
    with pytest.raises(RuntimeError) as err:
        runner._stage_selftest(task["id"])
    assert calls == []
    if case == "cancelled":
        assert "已被人工中止" in str(err.value)
    else:
        assert "bug-9" in str(err.value) and "自测还没开始" in str(err.value)
    assert ("超时" in str(err.value)) == (case == "timeout")
    # 失败后名额要还回去，否则后面的任务永远排队
    assert runner._selftest_slot.acquire(blocking=False)


def test_two_tasks_do_not_selftest_at_the_same_time(env, monkeypatch):
    _cfg, db, runner, _ws, task, _sent = env
    monkeypatch.setattr(runner_mod, "query_build_queue_status", lambda _cfg: IDLE)
    queued, go, order = threading.Event(), threading.Event(), []
    monkeypatch.setattr(runner, "_wait_or_cancelled", lambda *_a: queued.set() or (go.wait(5) and False))

    def second():
        with runner._selftest_turn(task["id"], {**task, "zentao_id": "2"}):
            order.append("second")

    with runner._selftest_turn(task["id"], {**task, "zentao_id": "1"}):
        thread = threading.Thread(target=second)
        thread.start()
        assert queued.wait(5)
        order.append("first")
    go.set()
    thread.join(5)
    assert order == ["first", "second"]
    assert "#1 的自测" in _events(db, task)["SELFTEST_WAITING_LOCK"]


def test_print_plugin_does_not_queue_for_java_services(env, monkeypatch):
    _cfg, _db, runner, _ws, task, _sent = env
    monkeypatch.setattr(runner_mod, "query_build_queue_status", lambda _cfg: pytest.fail("不该查锁"))
    with runner._selftest_slot, runner._selftest_turn(task["id"], {**task, "project": PRINT_PROJECT}):
        pass


def test_holder_ignores_services_of_this_repo(tmp_path, request):
    mine, other = tmp_path / "trade_cloud2", tmp_path / "trade_cloud3"
    leased = {"mode": "run", "task_ids": ["bug-1"], "active_units": [],
              "reservations": [{"task_id": "bug-1", "workdir": str(mine), "units": ["trade-task-bug-1-lms.service"]}]}
    assert foreign_queue_holder(leased, [mine]) == "" and "bug-1" in foreign_queue_holder(leased, [other])
    cps = _cps_status(**{"bug-2": _cps_process(request, mine)})
    assert foreign_queue_holder(cps, [mine]) == ""
    assert "trade-task-bug-2-cps.service" in foreign_queue_holder(cps, [other])
    assert foreign_queue_holder(IDLE, [mine]) == ""
    assert "bug-7 的编译" in foreign_queue_holder({"mode": "build", "task_id": "bug-7"}, [mine])


# --- 自测结束后停 CPS ---

@pytest.mark.parametrize("works", [True, False])
def test_cleanup_stops_only_this_repo_cps(tmp_path, request, works):
    mine, other = tmp_path / "trade_cloud2", tmp_path / "trade_cloud3"
    _init_git_repo(mine)
    _init_git_repo(other)
    cfg, _db, _runner, _ws, task = _make_runner_env(tmp_path, mine)
    held, calls = tmp_path / "held.json", tmp_path / "calls.txt"
    both = _cps_status(**{"bug-1": _cps_process(request, mine), "bug-3": _cps_process(request, other)})
    held.write_text(json.dumps(both), encoding="utf-8")
    after = tmp_path / "after.json"
    after.write_text(json.dumps({**both, "task_ids": ["bug-3"], "active_units": both["active_units"][1:]}))
    queue = tmp_path / "build-queue.sh"
    queue.write_text(f"cat {held}\n", encoding="utf-8")
    main = tmp_path / "trade-cloud-local.sh"
    main.write_text("exit 0\n", encoding="utf-8")
    (tmp_path / "trade-cps-local.sh").write_text(
        f'echo "$*" >> {calls}\n' + (f"cp {after} {held}; echo stopped\n" if works else "echo unit busy >&2; exit 1\n"),
        encoding="utf-8")
    cfg.paths.trade_cloud_local_script, cfg.paths.build_queue_script = str(main), str(queue)
    failures: list[str] = []
    stopped = stop_task_local_services(cfg, task=task, repo_path=mine, failures=failures)
    assert calls.read_text().splitlines() == [f"stop --trade-root {mine} --task-id bug-1"]
    if works:
        assert any("cps" in s for s in stopped) and failures == []
    else:
        assert stopped == [] and "bug-1" in "".join(failures) and "bug-3" not in "".join(failures)


def test_stop_waits_longer_than_services_need(tmp_path, request, monkeypatch):
    """主脚本依次停三个服务，等待时间短于它们的停止时限就会中途被杀、残留后面的服务。"""
    mine = tmp_path / "trade_cloud2"
    _init_git_repo(mine)
    cfg, _db, _runner, _ws, task = _make_runner_env(tmp_path, mine)
    status = _cps_status(**{"bug-1": _cps_process(request, mine)})
    status["reservations"] = [{"task_id": "bug-1", "workdir": str(mine), "units": ["trade-task-bug-1-lms.service"]}]
    monkeypatch.setattr(gates_mod, "query_build_queue_status", lambda _cfg: status)
    script = tmp_path / "trade-cloud-local.sh"
    script.write_text("exit 0\n", encoding="utf-8")
    cfg.paths.trade_cloud_local_script = str(script)
    waits = {}

    def fake_run(argv, **kw):
        waits[Path(argv[1]).name] = kw["timeout"]
        return subprocess.CompletedProcess(argv, 0, "stopped", "")

    monkeypatch.setattr(gates_mod.subprocess, "run", fake_run)
    stop_task_local_services(cfg, task=task, repo_path=mine)
    assert waits["trade-cloud-local.sh"] > 45 + 90 + 90
    assert waits["trade-cps-local.sh"] > 90


# --- 个别命令被拒 ---

def test_denied_command_does_not_hide_the_selftest_result(env, monkeypatch):
    _cfg, db, runner, ws, task, _sent = env
    monkeypatch.setattr(runner_mod, "query_build_queue_status", lambda _cfg: IDLE)
    _engine(monkeypatch, ws, denials=["command_execution: declined（curl http://127.0.0.1:18051/x）"])
    runner._stage_selftest(task["id"])
    gate = db.get_task(task["id"])["extra_context"]["selftest_gate"]
    assert gate["status"] == "warn" and "curl http://127.0.0.1:18051/x" in gate["detail"]

    _engine(monkeypatch, ws, statuses=("pass", "blocked"), denials=["command_execution: declined（curl x）"])
    with pytest.raises(RuntimeError) as err:
        runner._stage_selftest(task["id"])
    assert "待排除阻塞后续测 1.2" in str(err.value) and "权限被拦截" not in str(err.value)


def test_denials_never_raise_a_failed_result():
    for status in ("fail", "blocked", "warn"):
        assert note_denials({"status": status, "detail": "x"}, ["a"])["status"] == status
    gate = {"status": "pass", "detail": "x"}
    assert note_denials(gate, []) is gate
