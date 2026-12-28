"""基础、增量造数均不能把失败回复或未完成文件当作可用数据。"""
import pytest

from mt_pipeline.engines import EngineResult
from mt_pipeline.prompts import build_selftest_prompt
from mt_pipeline.selftest_data_prep import compute_plan_fingerprint
from tests.test_delivery_flow_optimizations import _make_runner_env

GOOD = """# 清单
## 场景数据
- 计划 P1，已核实
## 只读核验
状态有效
## 待还原数据
无
## 本地待办
无
"""
LIMIT = "You've hit your 5-hour limit · resets 4pm"


@pytest.mark.parametrize("incremental", [True, False])
@pytest.mark.parametrize("problem", ["quota", "silent_quota", "empty", "partial", "budget", "timeout", "late", "exception", "changed"])
def test_no_failed_candidate_replaces_last_good_file(tmp_path, incremental, problem):
    cfg, db, runner, ws, task = _make_runner_env(tmp_path, tmp_path, parallel_prep_test_data=True)
    tid, manager = task["id"], runner._data_prep
    ws.write_text(ws.plan_path, "# 方案")
    ws.write_text(ws.selftest_data_path, GOOD)
    original = ws.selftest_data_path.read_bytes()
    ws.write_text(ws.implement_report_path, "TEST_DATA_DELTA: 增加计划 P2")
    handle = manager._get_or_create_handle(tid)
    paths = []

    def execute(**kw):
        draft = kw["workspace"].selftest_data_path
        assert draft != ws.selftest_data_path and str(draft) in kw["prompt"]
        paths.append(draft)
        if problem == "exception":
            draft.write_text("半份")
            raise RuntimeError("造数异常")
        run = db.create_step_run(task_id=tid, stage="prep_test_data", engine="mock")
        if problem not in ("quota", "empty"):
            draft.write_text("## 场景数据\n- 仅一段" if problem == "partial" else GOOD + "[阶段 B 按编码差异更新]")
        if problem == "late":
            manager.cancel(tid)
            assert manager._get_or_create_handle(tid) is not handle
            ws.selftest_data_path.write_bytes(original + b"new")
        if problem == "changed":
            ws.write_text(ws.plan_path, "# 已变化")
        return run, EngineResult(exit_code={"quota": 1, "timeout": 124}.get(problem, 0),
                                 budget_exceeded=problem == "budget", output_text=LIMIT if "quota" in problem else "",
                                 command_display="mock", log_path="")

    manager._execute_ai_step = execute
    if incremental:
        manager._worker_phase_b_or_catchup(tid, handle, False)
    else:
        manager._worker_phase_a(tid, handle, compute_plan_fingerprint(ws.read_text(ws.plan_path)), "", False)
    assert paths and not paths[0].exists()
    assert ws.selftest_data_path.read_bytes() == original + (b"new" if problem == "late" else b"")
    assert not db.get_task(tid)["extra_context"].get("prep_data_plan_fp")
    assert not any(r["status"] == "SUCCESS" for r in db.list_step_runs(tid))


def test_polluted_legacy_data_excluded_from_dashboard_and_selftest(tmp_path):
    cfg, db, runner, ws, task = _make_runner_env(tmp_path, tmp_path)
    ws.write_text(ws.selftest_data_path, LIMIT)
    assert not ws.valid_selftest_data()
    assert ws.snapshot_artifacts()["selftest_data_invalid"]
    assert LIMIT not in build_selftest_prompt(config=cfg, task=task, workspace=ws, repo_path=tmp_path)
    assert LIMIT in ws.read_text(ws.selftest_data_path)
