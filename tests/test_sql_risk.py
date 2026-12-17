"""生产 SQL 提取、防测试污染与生产表行数风险分级单元测试。"""

from __future__ import annotations

from datetime import datetime, timezone, timedelta
from pathlib import Path

from mt_pipeline.sql_risk import (
    ENV_EP,
    ENV_MX,
    build_sql_release_plan,
    compute_next_schedule_time,
    split_sql_statements,
)

TZ_CN = timezone(timedelta(hours=8))


def test_split_sql_statements_strips_rollback_comments_and_readonly_queries() -> None:
    raw = """
    -- 执行前核对查询（只读，不应进入变更单）
    SELECT * FROM sys_role WHERE name = '视频专员';
    /* 多行注释里的危险词 DROP TABLE msg_self_img; */
    ALTER TABLE msg_self_img
      ADD COLUMN need_video tinyint(1) NOT NULL DEFAULT 0 COMMENT '是否制作视频; -- 内部字符不截断',
      ADD COLUMN video_maker varchar(50) NULL COMMENT '视频完成人';
    -- 回退（仅在需要时执行）：
    -- ALTER TABLE msg_self_img DROP COLUMN need_video, DROP COLUMN video_maker;
    """
    stmts = split_sql_statements(raw)
    assert len(stmts) == 1
    assert "ADD COLUMN need_video" in stmts[0]
    assert "DROP COLUMN" not in stmts[0]
    assert "SELECT" not in stmts[0]


def test_zentao_note_18813_small_table_auto_and_non_sql_todos() -> None:
    note = """
【影响点】
1. 自拍图页新增视频未完成页签。

【相关SQL】
用途：DDL（msg_self_img 新增 4 个视频字段）
执行说明：亿品、梦旋两库各执行一次，须在代码发布前执行
ALTER TABLE msg_self_img
  ADD COLUMN need_video tinyint(1) NOT NULL DEFAULT 0 COMMENT '是否需要制作视频',
  ADD COLUMN video_maker_id int NULL COMMENT '视频完成人id',
  ADD COLUMN video_maker varchar(50) NULL COMMENT '视频完成人',
  ADD COLUMN video_time datetime NULL COMMENT '视频完成时间';

用途：资源配置（sys_role 新增「视频专员」角色）
执行说明：亿品、梦旋两库各执行一次
INSERT INTO sys_role (app_code, name) VALUES ('lms', '视频专员');

【需人工处理】
1. 执行 SQL：上线发布代码前，须先在亿品、梦旋两库按【相关SQL】执行加列 DDL。
2. 执行 SQL：在亿品、梦旋两库执行新增角色语句。
3. 授权：上线后在角色管理中为视频人员绑定「视频专员」角色。
4. 配置 / 定时任务：无。
"""
    rows_map = {
        ("ep", "trade_online", "msg_self_img"): 18_420,
        ("mx", "trade_online", "msg_self_img"): 5_100,
    }
    plan = build_sql_release_plan(
        zentao_note_text=note,
        trigger_message="https://zentao.epean.cn/zentao/task-view-18813.html 提master@孟田",
        row_counter=lambda e, s, t: rows_map.get((e, s, t)),
        now=datetime(2026, 12, 17, 11, 20, 0, tzinfo=TZ_CN),
    )
    assert plan.execution_strategy == "AUTO"
    assert len(plan.items) == 2
    assert all(it.risk_level == "LOW" for it in plan.items)
    assert plan.envs_with_sql() == [ENV_EP, ENV_MX]
    # DDL 在前、DML 在后
    ep_sql = plan.build_sql_for_env(ENV_EP)
    assert ep_sql.index("ALTER TABLE") < ep_sql.index("INSERT INTO")
    # 仅提取非 SQL 的授权事项，剔除纯“执行 SQL”与“无”
    assert len(plan.non_sql_todos) == 1
    assert "绑定「视频专员」角色" in plan.non_sql_todos[0]


def test_large_table_or_index_or_update_routes_to_22_timer() -> None:
    note_big = """
【相关SQL】
用途：大表加列
执行说明：亿品、梦旋两库
ALTER TABLE plat_order_main ADD COLUMN ext_flag tinyint(1) NULL COMMENT '标记';
"""
    now_day = datetime(2026, 12, 17, 15, 0, 0, tzinfo=TZ_CN)
    plan = build_sql_release_plan(
        zentao_note_text=note_big,
        row_counter=lambda e, s, t: 3_500_000 if e == "ep" else 40_000,
        now=now_day,
    )
    assert plan.execution_strategy == "TIMER"
    assert plan.scheduled_time_str == "2026-12-17 22:00:00"
    assert plan.items[0].risk_level == "HIGH"
    assert "3,500,000" in plan.items[0].risk_reason

    # 索引变更即使表很小也必须走 22:00 定时
    note_idx = """
【相关SQL】
用途：加索引
ALTER TABLE msg_self_img ADD INDEX idx_video_time (video_time);
"""
    plan_idx = build_sql_release_plan(
        zentao_note_text=note_idx,
        row_counter=lambda e, s, t: 100,
        now=now_day,
    )
    assert plan_idx.execution_strategy == "TIMER"

    # 存量表 UPDATE 必须走 22:00 定时，且若已过 21:55 则顺延至次日 22:00
    note_upd = """
【相关SQL】
用途：历史数据回填
UPDATE msg_self_img SET need_video = 0 WHERE need_video IS NULL;
"""
    late_now = datetime(2026, 12, 17, 21, 57, 0, tzinfo=TZ_CN)
    plan_upd = build_sql_release_plan(
        zentao_note_text=note_upd,
        trigger_message="提到master++定时任务 每天凌晨1点 执行一次",
        row_counter=lambda e, s, t: 500,
        now=late_now,
    )
    assert plan_upd.execution_strategy == "TIMER"
    assert plan_upd.scheduled_time_str == "2026-12-18 22:00:00"
    assert any("定时任务" in td for td in plan_upd.non_sql_todos)


def test_sql_pending_dir_filters_test_scripts_and_splits_ep_mx(tmp_path: Path) -> None:
    pending = tmp_path / "sql" / "pending"
    (pending / "test").mkdir(parents=True)
    (pending / "test" / "dml-重测清理.sql").write_text(
        "DELETE FROM msg_self_img WHERE id > 100;", encoding="utf-8"
    )
    (pending / "testdata-winit_order.sql").write_text(
        "INSERT INTO winit_order (id) VALUES (1);", encoding="utf-8"
    )
    (pending / "query-历史差异核对.sql").write_text(
        "SELECT COUNT(*) FROM winit_order;", encoding="utf-8"
    )
    (pending / "01-create-table.sql").write_text(
        "-- 双库新建表\nCREATE TABLE biz_audit_log (id bigint PRIMARY KEY);",
        encoding="utf-8",
    )
    (pending / "02-init-ep-config.sql").write_text(
        "-- 仅亿品执行\nINSERT INTO sys_config (cfg_key, cfg_val) VALUES ('k', 'ep_v');",
        encoding="utf-8",
    )
    (pending / "03-init-mx-config.sql").write_text(
        "-- 仅梦旋执行\nINSERT INTO sys_config (cfg_key, cfg_val) VALUES ('k', 'mx_v');",
        encoding="utf-8",
    )

    plan = build_sql_release_plan(
        zentao_note_text="",
        sql_pending_dir=pending,
        row_counter=lambda e, s, t: 100,
        now=datetime(2026, 12, 17, 10, 0, 0, tzinfo=TZ_CN),
    )
    assert plan.execution_strategy == "AUTO"
    assert len(plan.items) == 3
    assert len(plan.skipped_files) == 3
    ep_sql = plan.build_sql_for_env(ENV_EP)
    mx_sql = plan.build_sql_for_env(ENV_MX)
    assert "CREATE TABLE biz_audit_log" in ep_sql and "ep_v" in ep_sql and "mx_v" not in ep_sql
    assert "CREATE TABLE biz_audit_log" in mx_sql and "mx_v" in mx_sql and "ep_v" not in mx_sql


def test_compute_next_schedule_time_rollover() -> None:
    ms1, s1 = compute_next_schedule_time(datetime(2026, 12, 17, 21, 50, 0, tzinfo=TZ_CN))
    assert s1 == "2026-12-17 22:00:00"
    ms2, s2 = compute_next_schedule_time(datetime(2026, 12, 17, 21, 56, 0, tzinfo=TZ_CN))
    assert s2 == "2026-12-18 22:00:00"
    assert ms2 - ms1 == 86400 * 1000


def test_prod_query_detects_already_executed_and_partial_env() -> None:
    note = """
【相关SQL】
用途：DDL 加列
ALTER TABLE msg_self_img
  ADD COLUMN need_video tinyint(1) NOT NULL DEFAULT 0,
  ADD COLUMN video_maker varchar(50) NULL;

用途：新增角色
INSERT INTO sys_role (app_code, name)
SELECT app_code, '视频专员'
FROM sys_role
WHERE name = '摄影专员'
  AND NOT EXISTS (SELECT 1 FROM (SELECT id FROM sys_role WHERE name = '视频专员') t);
"""

    # 场景 1：亿品与梦旋两库均已在生产执行过 -> ALREADY_EXECUTED，待提单 SQL 为空
    def _both_done_query(env_k: str, db_name: str, sql: str):
        if "information_schema.COLUMNS" in sql:
            return [
                {"COLUMN_NAME": "need_video", "COLUMN_TYPE": "tinyint(1)"},
                {"COLUMN_NAME": "video_maker", "COLUMN_TYPE": "varchar(50)"},
            ]
        if "_mt_ne_chk" in sql:
            return [{"hit": 1}]
        return []

    plan_done = build_sql_release_plan(
        zentao_note_text=note,
        prod_query=_both_done_query,
        row_counter=lambda e, s, t: 500_000,  # 即使是大表，因已执行也不应再定 22:00 提单
        now=datetime(2026, 12, 17, 15, 0, 0, tzinfo=TZ_CN),
    )
    assert plan_done.all_executed_in_prod is True
    assert plan_done.has_pending_sql is False
    assert plan_done.execution_strategy == "ALREADY_EXECUTED"
    assert plan_done.envs_with_sql(pending_only=True) == []

    # 场景 2：亿品已执行过，梦旋尚未执行 -> 仅对梦旋(mx)生成待提单 SQL
    def _ep_only_done_query(env_k: str, db_name: str, sql: str):
        if env_k == "ep":
            return _both_done_query(env_k, db_name, sql)
        if "information_schema.COLUMNS" in sql:
            return [{"COLUMN_NAME": "id", "COLUMN_TYPE": "bigint"}]
        if "_mt_ne_chk" in sql:
            return []
        if "_mt_ins_sel" in sql:
            return [{"pending_cnt": 1}]
        return []

    plan_half = build_sql_release_plan(
        zentao_note_text=note,
        prod_query=_ep_only_done_query,
        row_counter=lambda e, s, t: 20_000,
        now=datetime(2026, 12, 17, 15, 0, 0, tzinfo=TZ_CN),
    )
    assert plan_half.has_pending_sql is True
    assert plan_half.envs_with_sql(pending_only=True) == [ENV_MX]
    assert plan_half.build_sql_for_env(ENV_EP, pending_only=True) == ""
    assert "ALTER TABLE" in plan_half.build_sql_for_env(ENV_MX, pending_only=True)

    # 场景 3：同一条 ALTER 要加 2 列，生产库只存在其中 1 列 -> 报半截冲突告警防止盲提报错
    def _partial_col_query(env_k: str, db_name: str, sql: str):
        if "information_schema.COLUMNS" in sql:
            return [{"COLUMN_NAME": "need_video", "COLUMN_TYPE": "tinyint(1)"}]
        return [{"hit": 1}]

    plan_conflict = build_sql_release_plan(
        zentao_note_text=note,
        prod_query=_partial_col_query,
        row_counter=lambda e, s, t: 20_000,
    )
    assert len(plan_conflict.partial_conflicts()) == 2
