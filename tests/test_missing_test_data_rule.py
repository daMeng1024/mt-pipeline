"""缺数据先主动造：造数、自测、续测提示词都带规则，造数 SQL 不会被当成上线 SQL。"""

from __future__ import annotations

from pathlib import Path

from mt_pipeline.config import AppConfig
from mt_pipeline.prompts import (
    MISSING_TEST_DATA_RULE,
    build_prep_selftest_data_delta_prompt,
    build_prep_selftest_data_prompt,
    build_selftest_prompt,
    build_selftest_resume_prompt,
)
from mt_pipeline.sql_risk import build_sql_release_plan
from mt_pipeline.workspace import TaskWorkspace


def test_rule_reaches_prep_selftest_and_resume(tmp_path: Path) -> None:
    ws = TaskWorkspace.ensure(tmp_path, zentao_id="19131", title="拆单", project="trade_cloud", branch="b")
    common = {
        "config": AppConfig(),
        "task": {"item_type": "task", "zentao_id": "19131", "zentao_url": "https://zt/19131",
                 "title": "拆单", "project": "trade_cloud"},
        "workspace": ws,
        "repo_path": tmp_path,
    }
    prompts = [
        build_prep_selftest_data_prompt(**common),
        build_prep_selftest_data_delta_prompt(**common, delta_note="多一种状态", implement_report="",
                                              existing_data_md=""),
        build_selftest_prompt(**common),
        build_selftest_resume_prompt(**common, progress_data={"items": [{"id": "2.1", "status": "blocked"}]}),
    ]
    assert all(p.count(MISSING_TEST_DATA_RULE) == 1 for p in prompts)
    assert all("外部三方 API" in p for p in prompts)


def test_testdata_sql_is_not_released(tmp_path: Path) -> None:
    pending, testdata = tmp_path / "sql" / "pending", tmp_path / "sql" / "testdata"
    pending.mkdir(parents=True)
    testdata.mkdir()
    (testdata / "01-forward.sql").write_text("UPDATE winit_deliver_goods_plan SET process_status = 3 WHERE id = 1;",
                                             encoding="utf-8")
    plan = build_sql_release_plan(zentao_note_text="", sql_pending_dir=pending, row_counter=lambda e, s, t: 1)
    assert not plan.items
