"""按钉钉项目进度表的测试负责人区分本人必测与他人选测。"""

from __future__ import annotations

import re

from mt_pipeline.config import AppConfig
from mt_pipeline.product_qa import ProductQAError, find_project_records, get_self_dingtalk_info


def acceptance_mode(config: AppConfig, zentao_id: str) -> str:
    """只认任务号精确匹配的测试人员 ID，沟通群成员可能被手动修改或已过期。"""
    qa = config.product_qa
    if not (qa.enabled and qa.dingtalk_base_id and qa.dingtalk_table_id
            and qa.field_task_desc and qa.field_tester_user and zentao_id.isdigit()):
        return "unknown"
    try:
        rows = find_project_records(config, zentao_id)
        matches = [
            row["cells"] for row in rows
            if re.search(rf"(?<!\d){zentao_id}(?!\d)", str((row.get("cells") or {}).get(qa.field_task_desc) or ""))
        ]
        if len(matches) != 1:
            return "unknown"
        testers = matches[0].get(qa.field_tester_user) or []
        ids = {str(person.get("userId") or "").strip() for person in testers if isinstance(person, dict)}
        ids.discard("")
        if not ids:
            return "unknown"
        me = get_self_dingtalk_info(config)["user_id"].strip()
        if not me:
            return "unknown"
        return "required" if me in ids else "optional"
    except (ProductQAError, OSError, ValueError, TypeError, KeyError, AttributeError):
        return "unknown"


def acceptance_passed(runs: list[dict]) -> bool:
    """执行记录按 ID 倒序。新一轮编码、交付或重验后，旧的通过结论失效。"""
    latest = next((r for r in runs if r["stage"] in {"acceptance", "deliver", "implement"}), None)
    return bool(latest and latest["stage"] == "acceptance" and latest["status"] == "SUCCESS"
                and latest["engine"] != "mock")
