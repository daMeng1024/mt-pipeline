"""提示词长度、用量上限、两层方案和外部接口授权范围。"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from mt_pipeline import plan_layout, rework
from mt_pipeline.config import AppConfig, StageEngineConfig
from mt_pipeline.product_qa import extract_questions_from_plan
from mt_pipeline.prompt_limits import clip_doc, clip_plan, usage_hint
from mt_pipeline.prompts import (
    PDA_DEVICE_RULE,
    SELFTEST_PRECHECK_RULE,
    SERVICE_LOCK_RULE,
    build_analyze_prompt,
    build_plan_chat_resume_prompt,
    build_selftest_prompt,
    build_selftest_resume_prompt,
)
from mt_pipeline.workspace import TaskWorkspace

LAYERED = f"""# 方案
改一处提示。

## 待确认取舍点
### 5.1 技术/研发待确认
无
### 5.2 业务/需求待确认（问产品）
1. 旧单子要不要一起改？
   现在：旧单子保持原样。
   选 A：不改，推荐，影响最小。
   选 B：一起改。

## 自测验证清单
| 编号 | 操作 | 预期 |
|---|---|---|
| 1.1 | 保存 | 成功 |

{plan_layout.APPENDIX_HEADING}
### 改动文件
Foo.java:12
"""
OLD = "# 方案\n\n## 根因\nFoo.java:12\n\n## 自测验证清单\n1. 保存\n"


@pytest.fixture
def common(tmp_path):
    ws = TaskWorkspace.ensure(tmp_path, zentao_id="1", title="提示", project="trade_cloud")
    task = {"id": 1, "zentao_id": "1", "item_type": "bug", "title": "提示", "project": "trade_cloud",
            "zentao_url": "https://zt/1"}
    return {"config": AppConfig(), "task": task, "workspace": ws, "repo_path": tmp_path}


# --- 长度和用量 ---

def test_long_plan_keeps_the_checklist_and_says_it_was_cut():
    plan = "# 方案\n" + "背景说明。\n" * 3000 + "\n## 五、自测验证清单\n1. 保存成功\n### 补充\n2. 旧页面\n\n## 附录\n" + "细节\n" * 900
    clipped = clip_plan(plan, 12000, "/ws/plan.md")
    assert "1. 保存成功" in clipped and "2. 旧页面" in clipped and "细节" not in clipped
    assert "/ws/plan.md" in clipped and "省略" in clipped and len(clipped) < 12300
    assert clip_plan("短方案", 12000, "/p") == "短方案"
    # 清单本来就在保留范围内，或没有清单时，按开头截断但要写明
    assert "已截断" in clip_plan("## 自测验证清单\n1. a\n\n## 其他\n" + "x" * 200, 100, "/p")
    assert "已截断" in clip_doc("x" * 200, 100, "/p")


def test_usage_hint_only_states_limits_that_really_apply():
    hint = usage_hint(StageEngineConfig(engine="agy", max_tool_calls=100, max_budget_usd=5))
    assert "最多调用 100 次工具" in hint and "约 80 次" in hint and "美元" not in hint
    assert "5 美元" in usage_hint(StageEngineConfig(engine="claude", max_tool_calls=0, max_budget_usd=5))
    assert usage_hint(StageEngineConfig(engine="mock", max_tool_calls=100)) == ""
    assert usage_hint(StageEngineConfig(engine="codex", max_tool_calls=0, max_budget_usd=5)) == ""


# --- 两层方案 ---

def test_only_new_tasks_get_the_layered_plan(common):
    ws, task = common["workspace"], common["task"]
    heading = plan_layout.APPENDIX_HEADING
    assert heading in build_analyze_prompt(**common)
    task["extra_context"] = {"planning_mode": "openspec"}
    assert heading not in build_analyze_prompt(**common)
    task["extra_context"] = {}
    ws.write_text(ws.plan_path, OLD)
    assert heading not in build_analyze_prompt(**common, feedback="改一下")
    ws.write_text(ws.plan_path, LAYERED)
    assert heading in build_analyze_prompt(**common, feedback="改一下")


def test_chat_keeps_the_layout_the_plan_already_has(common):
    ws = common["workspace"]
    chat = {"workspace": ws, "user_message": "改一下"}
    ws.write_text(ws.plan_path, OLD)
    assert plan_layout.APPENDIX_HEADING not in build_plan_chat_resume_prompt(**chat)
    ws.write_text(ws.plan_path, LAYERED)
    assert plan_layout.APPENDIX_HEADING in build_plan_chat_resume_prompt(**chat)


def test_layered_plan_still_feeds_checklist_and_product_questions():
    cases = rework.plan_cases(LAYERED)
    assert [c["id"] for c in cases] == ["1.1"]
    technical, business = extract_questions_from_plan(LAYERED)
    assert technical == [] and len(business) == 1
    assert "旧单子" in business[0] and "一起改" in business[0]


def test_page_folds_only_the_appendix():
    if not shutil.which("node"):
        pytest.skip("需要 Node 验证附录折叠")
    script = r"""
const fs = require('node:fs'), vm = require('node:vm'), assert = require('node:assert/strict');
const ctx = {renderMarkdown: s => `[${String(s).replaceAll('<', '&lt;')}]`};
vm.runInNewContext(fs.readFileSync('web/static/plan-review.js', 'utf8'), ctx);
const [body, rest] = ctx.renderPlan('正文\n## 附录（实现与核实细节）\n<b>细节').split('<details');
assert(body.includes('正文') && !body.includes('细节'));
assert(rest.includes('&lt;b>细节') && !rest.includes('<b>'));
assert.equal(ctx.renderPlan('# 旧方案\n## 附录'), '[# 旧方案\n## 附录]');
assert(!ctx.renderPlan('').includes('<details'));
"""
    subprocess.run(["node", "-e", script], check=True, timeout=10, cwd=Path(__file__).parent.parent)


# --- 自测提示词 ---

def test_selftest_prompts_check_prerequisites_and_leave_services_to_pipeline(common):
    first = build_selftest_prompt(**common)
    resume = build_selftest_resume_prompt(**common, progress_data={"items": [{"id": "1.1", "status": "todo"}]})
    for prompt in (first, resume):
        assert SELFTEST_PRECHECK_RULE in prompt and SERVICE_LOCK_RULE in prompt
    assert "不要自己停本地服务" in first


def test_device_steps_only_when_a_device_is_involved(common):
    ws, task = common["workspace"], common["task"]
    ws.write_text(ws.plan_path, "# 方案\n只改后台列表\n")
    assert PDA_DEVICE_RULE not in build_selftest_prompt(**common)
    assert PDA_DEVICE_RULE in build_selftest_prompt(**common, feedback="顺便在真机上看下")
    ws.write_text(ws.plan_path, "# 方案\n后端返回的提示要在 PDA 上核对\n")
    assert PDA_DEVICE_RULE in build_selftest_prompt(**common)
    ws.write_text(ws.plan_path, "# 方案\n")
    task["project"] = "epean_trade_app"
    assert PDA_DEVICE_RULE in build_selftest_prompt(**common)


# --- 外部接口授权范围 ---

def test_scope_lists_every_api_under_the_mark():
    plan = ("## 自测\n⚠️ 涉及外部 API：需要真实调用，建议白名单范围：\n\n"
            "- 店铺：100，备用 101。\n- `a.example.com`：`order.get`。\n- `b.example.com`：`address.get`。\n\n正文\n- 无关\n")
    assert rework.external_api_scope(plan) == "店铺：100，备用 101；`a.example.com`：`order.get`；`b.example.com`：`address.get`"
    notes = rework.external_api_notes(plan)
    assert len(notes) == 1 and "address.get" in notes[0] and "：；" not in notes[0] and "无关" not in notes[0]


def test_scope_ignores_siblings_and_negative_marks():
    plan = "- ⚠️ 涉及外部 API：查询订单 order.get\n  - 店铺 100\n- 备份配置\n"
    assert rework.external_api_scope(plan) == "店铺 100"
    assert rework.external_api_scope("- ⚠️ 涉及外部 API：查询订单 order.get\n- 备份配置\n") == ""
    assert rework.external_api_scope("⚠️ 涉及外部 API：无\n- 备份配置\n") == ""
    assert rework.external_api_notes("⚠️ 涉及外部 API：\n") == ["方案未写明范围"]


def test_scope_never_prefills_excluded_or_unrelated_items():
    """19178 的写法：标记已写完整句，隔一行的列表是造数步骤和禁止项。"""
    plan = "⚠️ 涉及外部 API：只查询取件码。\n\n- **准备**：清空 1 单取件码。\n- **不在白名单内**：下载面单。\n"
    assert rework.external_api_scope(plan) == ""
    assert rework.external_api_notes(plan) == ["只查询取件码。"]
