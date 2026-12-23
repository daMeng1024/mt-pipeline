import hashlib

import pytest

from mt_pipeline.release_odc import approved_batch_plan
from mt_pipeline.xxl_job import FollowupError


def test_approved_files_are_pinned_and_verified_per_database(tmp_path):
    root = tmp_path / "sql"
    (root / "pending").mkdir(parents=True)
    batch = dict(table="sys_i18n_text", rows=220, strategy="AUTO")
    payload = "-- 定稿\nINSERT IGNORE INTO sys_i18n_text VALUES (1);\n"
    for field, path, content in (
        ("dml", root / "pending" / "测试库最新.sql", payload),
        ("check", root / "read.sql", "-- 核验\nSELECT 'OK' AS result;"),
    ):
        path.write_text(content)
        batch[field] = path.name
        batch[field + "_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()

    matches = {"ep": 6, "mx": 3}

    def query(env, schema, statement):
        assert schema == "trade_online" and statement.startswith("SELECT COUNT(")
        assert "INSERT" not in statement
        return [dict(n=220, matched=matches[env])]

    plan = approved_batch_plan(tmp_path, batch, query, "trade_online")
    assert plan.execution_strategy == "AUTO"
    assert plan.build_sql_for_env("ep") == plan.build_sql_for_env("mx") == payload
    matches["ep"] = 220
    assert approved_batch_plan(tmp_path, batch, query, "trade_online").envs_with_sql() == ["mx"]
    matches["mx"] = 220
    assert not approved_batch_plan(tmp_path, batch, query, "trade_online").has_pending_sql
    with pytest.raises(FollowupError, match="不完整"):
        approved_batch_plan(tmp_path, batch, lambda *_: [dict(n=219, matched=219)], "trade_online")
    for path in (root / "read.sql", root / "pending" / batch["dml"]):
        old = path.read_bytes()
        path.write_bytes(old + b" ")
        with pytest.raises(FollowupError, match="附件已变更"):
            approved_batch_plan(tmp_path, batch, query, "trade_online")
        path.write_bytes(old)
