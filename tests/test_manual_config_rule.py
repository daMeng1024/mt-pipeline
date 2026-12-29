"""权限只列手工配置、两库相同的 SQL 只出一份：提示词注入与上线提取。"""

from __future__ import annotations

from pathlib import Path

from mt_pipeline.config import AppConfig
from mt_pipeline.prompts import (
    MANUAL_CONFIG_RULE,
    build_analyze_prompt,
    build_draft_mr_prompt,
    build_fix_fresh_prompt,
    build_implement_prompt,
    build_plan_chat_resume_prompt,
)
from mt_pipeline.sql_risk import ENV_EP, ENV_MX, build_sql_release_plan
from mt_pipeline.workspace import TaskWorkspace


def test_rule_reaches_every_stage_that_writes_sql_or_todos(tmp_path: Path) -> None:
    ws = TaskWorkspace.ensure(tmp_path, zentao_id="19131", title="拆单", project="trade_cloud", branch="b")
    common = {
        "config": AppConfig(),
        "task": {"item_type": "task", "zentao_id": "19131", "zentao_url": "https://zt/19131",
                 "title": "拆单", "project": "trade_cloud"},
        "workspace": ws,
        "repo_path": tmp_path,
    }
    plan_prompts = [build_analyze_prompt(**common), build_plan_chat_resume_prompt(workspace=ws, user_message="继续")]
    prompts = plan_prompts + [
        build_implement_prompt(**common),
        build_fix_fresh_prompt(**common, reason_label="审查", issue_details="问题", diff_bundle=""),
        build_draft_mr_prompt(**common, changed_files=[], dry_run_output="ok"),
    ]
    assert all(p.count(MANUAL_CONFIG_RULE) == 1 for p in prompts)
    assert all("测试账号授权列为自测前置条件" in p for p in plan_prompts)


def test_single_shared_sql_file_is_released_to_both_envs(tmp_path: Path) -> None:
    (tmp_path / "dml-sys_config.sql").write_text(
        "-- 亿品、梦旋都执行\nINSERT INTO sys_config (cfg_key, cfg_val) VALUES ('k', 'v');", encoding="utf-8")
    plan = build_sql_release_plan(zentao_note_text="", sql_pending_dir=tmp_path, row_counter=lambda e, s, t: 1)
    assert len(plan.items) == 1
    assert all("INSERT INTO sys_config" in plan.build_sql_for_env(env) for env in (ENV_EP, ENV_MX))
