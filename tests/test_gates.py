"""确定性门禁测试：Surefire 解析、Maven 模块推断、审查分级解析。"""

from __future__ import annotations

from pathlib import Path

from mt_pipeline.gates import (
    infer_trade_cloud_mvn_plan,
    parse_review_verdict,
    parse_surefire_counts,
)


def test_parse_surefire_counts() -> None:
    ok_log = """
[INFO] Running com.example.trade.logistics.enums.LogisticMappingTest
[INFO] Tests run: 5, Failures: 0, Errors: 0, Skipped: 0, Time elapsed: 0.12 s
[INFO]
[INFO] Results:
[INFO]
[INFO] Tests run: 5, Failures: 0, Errors: 0, Skipped: 0
"""
    assert parse_surefire_counts(ok_log) == (5, 0, 0)

    fail_log = """
[ERROR] Results:
[ERROR] Tests run: 4, Failures: 1, Errors: 0, Skipped: 0
"""
    assert parse_surefire_counts(fail_log) == (4, 1, 0)
    assert parse_surefire_counts("BUILD SUCCESS without tests") == (0, 0, 0)


def test_infer_trade_cloud_mvn_plan(tmp_path: Path) -> None:
    mod_dir = tmp_path / "trade-module" / "trade-logistics"
    mod_dir.mkdir(parents=True, exist_ok=True)
    (mod_dir / "pom.xml").write_text("<project/>", encoding="utf-8")

    files = [
        "trade-module/trade-logistics/src/main/java/com/example/enums/LogisticMapping.java",
        "trade-module/trade-logistics/src/test/java/com/example/enums/LogisticMappingTest.java",
    ]
    kind, modules, tests = infer_trade_cloud_mvn_plan(tmp_path, files)
    assert kind == "test"
    assert modules == ["trade-module/trade-logistics"]
    assert tests == ["LogisticMappingTest"]

    kind2, modules2, tests2 = infer_trade_cloud_mvn_plan(tmp_path, [files[0]])
    assert kind2 == "build"
    assert modules2 == ["trade-module/trade-logistics"]
    assert tests2 == []


def test_parse_review_verdict() -> None:
    v1 = parse_review_verdict("PASS\n\n无阻断问题，[P2 建议] 变量名可以更直观。")
    assert v1.verdict == "PASS" and not v1.needs_decision and v1.p2_count == 1

    v2 = parse_review_verdict("NEEDS_FIX\n\n- [P0 阻断] 空指针风险\n- [P1 高风险] 缺少事务")
    assert v2.verdict == "NEEDS_FIX" and v2.needs_decision
    assert v2.p0_count == 1 and v2.p1_count == 1
