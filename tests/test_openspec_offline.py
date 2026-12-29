"""只用临时目录和模拟报告。业务样例检验判断规则，不表示执行过真实业务代码。"""
import json
import subprocess
from dataclasses import replace
from types import SimpleNamespace

import pytest

from mt_pipeline.openspec_offline import Check, Evidence, Run, assess, convert, render
from mt_pipeline.rework import plan_cases
from mt_pipeline.stage_results import is_key_case

HEADER = """## ADDED Requirements

### Requirement: 分页
系统 SHALL 保持授权隔离。
"""
A = """
#### Scenario: 查询
- **WHEN** 店铺 A | B
- **THEN** 各自查询
"""
B = """
#### Scenario: 零条
- **WHEN** 成功返回零条
- **THEN** 不拉明细
"""
MAP = [{"id": "1.1", "name": "查询", "key": True}, {"id": "2.1", "name": "零条", "key": False}]


def test_stable_ids_and_conditions():
    cases = plan_cases(render(HEADER + B + A, MAP))
    assert [c["id"] for c in cases] == ["2.1", "1.1"]
    assert [is_key_case(c) for c in cases] == [False, True]
    assert "A | B" in cases[1]["scenario"] and "授权隔离" in cases[1]["title"]
    renamed = render(HEADER + A.replace("查询", "分页查询") + B, [dict(MAP[0], name="分页查询"), MAP[1]])
    assert plan_cases(renamed)[0]["id"] == "1.1"


@pytest.mark.parametrize("spec,mapping", [
    (HEADER, MAP), (HEADER + A, MAP), (HEADER + A + A, MAP),
    (HEADER + A + B, [MAP[0], dict(MAP[1], id="1.1")]),
    (HEADER + A + B, [MAP[0], dict(MAP[1], id="0.1")]),
    (HEADER + A + B, [dict(MAP[0], key=False), MAP[1]]),
    (HEADER + A + B + "\n- **AND** 其他要求", MAP),
    (HEADER + A + B.replace("零条", "改名"), MAP),
    (HEADER + A + B.replace("不拉明细", "[关键] 不拉明细"), MAP),
    (HEADER + A + B + "⚠️ 涉及外部 API：意外授权", MAP),
])
def test_refuse_lossy_conversion(spec, mapping):
    with pytest.raises(ValueError):
        render(spec, mapping)


@pytest.fixture
def change(tmp_path):
    folder = tmp_path / "change"
    spec = folder / "specs/page/spec.md"
    spec.parent.mkdir(parents=True)
    spec.write_text(HEADER + A + B)
    for name in ["design.md", "tasks.md", "proposal.md"]:
        (folder / name).write_text("离线样例")
    (folder / ".openspec.yaml").write_text("schema: spec-driven")
    return folder


@pytest.mark.parametrize("error", [FileNotFoundError(), subprocess.TimeoutExpired("openspec", 15), None])
def test_tool_failure_preserves_input(change, monkeypatch, error):
    def broken(*args, **kwargs):
        assert kwargs["cwd"] != change and kwargs["env"]["OPENSPEC_TELEMETRY"] == "0"
        if error:
            raise error
        return SimpleNamespace(stdout=b"1.6.0" if "--version" in args[0] else b"{")

    monkeypatch.setattr(subprocess, "run", broken)
    with pytest.raises(type(error) if error else json.JSONDecodeError):
        convert(change, MAP)
    assert (change / "specs/page/spec.md").read_text() == HEADER + A + B


def test_link_outside_change(change):
    (change / "tasks.md").unlink()
    (change / "tasks.md").symlink_to(change.parent / "outside")
    with pytest.raises(ValueError, match="越界"):
        convert(change, MAP)


RUN = Run("19094-a", 1, "b1", "base", "snapshot", "local", "mock", "fixture-v1")
PAGE = Check("2.3", "[关键] 51 单首页缺列表", "记录坏页，继续第二页且只处理第 51 单一次",
             "test_null_page", "失败店铺和页码、请求页序、已处理单号", '[["A",1],[1,2],[51]]', "local")
BOX = Check("3.4", "[关键] PC 少装，含旧页面", "配4装3和无效箱均被拒，仍有3件",
            "test_old_box", "少装被拒、旧箱被拒、重装件数", "[true,true,3]", "local")


def passed(run, check):
    return Evidence(run, check, "pass", check.expected)


@pytest.mark.parametrize("actual", ['[[],[1,2],[51]]', '[["A",1],[1],[]]', '[["A",1],[1,2],[51,51]]'])
def test_19094_extra_regression(actual):
    report = passed(RUN, PAGE)
    assert assess(RUN, [PAGE], [report])["status"] == "pass"
    assert assess(RUN, [PAGE], [replace(report, actual=actual)])["failed_ids"] == ["2.3"]


def ledger(rows):
    # 按字段和仓库断言，不能把备注中的单号当作 orderNo，也不能用集合去重掩盖重复流水。
    return json.dumps(sorted((r["warehouse"], r["delta"], r.get("orderNo"), r["before"], r["after"])
                             for r in rows))


@pytest.mark.parametrize("variant", ["correct", "remark", "wrong", "missing", "duplicate", "empty", "gap", "zero"])
def test_19131_order_number(variant):
    run = replace(RUN, instance="19131")
    rows = [dict(warehouse=w, delta=d, orderNo=n, before=b, after=b+d)
            for w in ("source", "third") for d, n, b in ((-40, "old", 60), (40, "new", 20))]
    check = Check("1.5", "[关键] 库存流水", "两仓各一减一增", "test_split",
                  "warehouse/delta/orderNo/before/after", ledger(rows), "local")
    if variant == "remark":
        rows[0]["remark"] = rows[0].pop("orderNo")
    elif variant == "wrong":
        rows[0]["orderNo"] = "other"
    elif variant == "missing":
        rows.pop()
    elif variant == "duplicate":
        rows.append(rows[0])
    elif variant == "empty":
        rows.clear()
    elif variant == "gap":
        rows[1]["before"] = 21
    elif variant == "zero":
        rows.append(dict(rows[0], delta=0))
    result = assess(run, [check], [Evidence(run, check, "pass", ledger(rows))])
    assert result["status"] == ("pass" if variant == "correct" else "fail")


@pytest.mark.parametrize("variant", ["missing", "skip", "stale", "assertion", "method", "empty", "unit_only"])
def test_20394_review_cannot_clear_failure(variant):
    first = replace(RUN, instance="20394")
    run = replace(first, revision=2, batch="b2")
    failure = Evidence(first, BOX, "fail", "[true,false,0]")
    old = assess(first, [BOX], [failure])
    assert old["failed_ids"] == ["3.4"]
    proof = passed(run, BOX)
    if variant == "unit_only":
        run = replace(run, mode="unit_only")
        proof = passed(run, BOX)
    reports = {"missing": [], "skip": [replace(proof, status="skip")], "stale": [passed(first, BOX)],
               "assertion": [passed(run, replace(BOX, assertion="仅检查返回成功"))],
               "method": [passed(run, replace(BOX, method="test_other"))],
               "empty": [replace(proof, actual="")]}.get(variant, [proof])
    result = assess(run, [BOX], reports, previous=(passed(first, BOX),), affected=set(),
                    failed=tuple(old["failed_ids"]))
    assert result["status"] == "blocked" and result["failed_ids"] == ["3.4"]
    assert result["retest"] == ["3.4"] and not result["reused"]
    fixed = replace(run, mode="local", batch="b3")
    assert assess(fixed, [BOX], [passed(fixed, BOX)], failed=tuple(result["failed_ids"]))["status"] == "pass"


@pytest.mark.parametrize("field", ["instance", "baseline", "snapshot", "mode", "environment", "dependencies"])
def test_no_cross_scope_reuse(field):
    run = replace(RUN, revision=2, batch="b2", **{field: "different"})
    assert assess(run, [PAGE], [], previous=(passed(RUN, PAGE),), affected=set())["retest"] == ["2.3"]


def test_revision_and_fresh_failure_precedence():
    one, two = [Check(**c, method="test_page", assertion="页数", expected="1", mode="local")
                for c in plan_cases(render(HEADER + A + B, MAP))]
    run = replace(RUN, revision=2, batch="b2")
    history = (passed(RUN, one), passed(RUN, two))
    revised = replace(two, title="不请求明细页", expected="0")
    result = assess(run, [one, revised], [], previous=history, affected=set())
    assert result["reused"] == {"1.1": {"revision": 1, "batch": "b1"}} and result["retest"] == ["2.1"]
    assert assess(run, [one, two], [], previous=history)["retest"] == ["1.1", "2.1"]
    assert assess(run, [one, two], [], previous=history, affected={"1.1"})["retest"] == ["1.1"]
    fresh = [Evidence(run, one, "fail", "0")]
    assert assess(run, [one, two], fresh, previous=history, affected=set())["failed_ids"] == ["1.1"]
    with pytest.raises(ValueError):
        assess(run, [one, two], fresh + fresh)


def test_cli_keeps_steps_separate(change, monkeypatch):
    def tool(cmd, **kwargs):
        if "--version" in cmd:
            return SimpleNamespace(stdout=b"1.6.0")
        if "validate" in cmd:
            assert "--strict" in cmd
            return SimpleNamespace(stdout=b'{"items":[{"valid":true}]}')
        return SimpleNamespace(stdout=json.dumps({
            "schemaName": "spec-driven", "progress": {"total": 1},
            "contextFiles": {k: [k] for k in ("proposal", "specs", "design", "tasks")},
            "tasks": [{"description": "1.1 编码", "done": True}],
        }).encode())

    monkeypatch.setattr(subprocess, "run", tool)
    data = convert(change, MAP)
    assert len(data["tasks"]) == 1 and len(data["cases"]) == 2
    assert all("status" not in c for c in data["cases"])


def test_only_confirmed_mode_and_matching_assertion_count():
    run = replace(RUN, mode="unit_only")
    unit = replace(PAGE, mode="unit_only")
    assert assess(run, [unit], [passed(run, unit)])["status"] == "pass"
    assert assess(run, [unit], [passed(run, replace(unit, assertion="成功"))])["status"] == "blocked"
    assert assess(run, [unit], [replace(passed(run, unit), status="skip")])["status"] == "blocked"


def test_outstanding_failure_survives_removing_case():
    result = assess(RUN, [PAGE], [passed(RUN, PAGE)], failed=("3.4",))
    assert result["status"] == "blocked" and result["failed_ids"] == ["3.4"]
