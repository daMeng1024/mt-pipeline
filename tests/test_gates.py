"""确定性门禁测试：Surefire 解析、Maven 模块推断、审查分级解析。"""

from __future__ import annotations

import os
from pathlib import Path

from mt_pipeline.config import AppConfig, ProjectHarnessConfig
from mt_pipeline.gates import (
    _build_gate_env,
    _normalize_gradle_tokens,
    _prepare_gradle_linux_compat,
    infer_trade_cloud_mvn_plan,
    parse_gradle_junit_counts,
    parse_review_verdict,
    parse_surefire_counts,
    run_build_and_test_gate,
)


def test_single_maven_build_uses_current_sources_and_skips_queue(tmp_path, monkeypatch):
    """即使全局锁被占用，print 仍须执行编译或单测，不能跳过或把零用例当成成功。"""
    cfg = AppConfig()
    cfg.projects["epean_trade_print"] = ProjectHarnessConfig(
        build_mode="maven_single", use_build_queue=False, build_env={"JAVA_HOME": str(tmp_path)}
    )
    queue = tmp_path / "queue.sh"
    queue.write_text("exit 3\n")
    cfg.paths.build_queue_script = str(queue)
    (tmp_path / "pom.xml").write_text("<project/>")
    (tmp_path / "bin").mkdir()
    mvn = tmp_path / "bin/mvn"
    mvn.write_text('#!/bin/sh\necho "$FAKE_MAVEN_OUTPUT"\nexit "$FAKE_MAVEN_RC"\n')
    mvn.chmod(0o755)
    monkeypatch.setenv("FAKE_MAVEN_RC", "0")
    monkeypatch.setenv("FAKE_MAVEN_OUTPUT", "BUILD SUCCESS")

    def run(command=""):
        return run_build_and_test_gate(
            cfg, task={"project": "epean_trade_print", "test_command": command},
            repo_path=tmp_path, log_file=tmp_path / "build.log",
        )

    compiled = run()
    assert compiled.passed and not compiled.skipped and compiled.command_display == "mvn compile"
    test_dir = tmp_path / "src/test/java/com/epean"
    test_dir.mkdir(parents=True)
    (test_dir / "PrintTest.java").touch()
    empty = run()
    assert not empty.passed and "防假绿灯" in empty.summary
    monkeypatch.setenv("FAKE_MAVEN_OUTPUT", "Tests run: 10, Failures: 0, Errors: 0")
    tested = run()
    assert tested.passed and tested.tests_run == 10
    assert tested.command_display == "mvn test -DskipTests=false"
    assert run("mvn package").command_display == "mvn package"
    monkeypatch.setenv("FAKE_MAVEN_RC", "1")
    assert not run().passed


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
    assert any("空指针风险" in x for x in v2.issues)

    # 真实分组式报告：**[P0 阻断]** 无。不应被误计为 P0=1，且需精确提取越界阻断与 P1/P2 清单
    grouped_md = """PASS_WITH_NOTES

## 改动范围核对
| `TestActivity.java` | **[越界-阻断]** | 历史实验代码 |
| 未跟踪 `.gradle/` | **[越界-阻断]** | 构建产物 |

## 代码审查问题清单

**[P0 阻断]** 无。

**[P1 高风险]**
1. **提交范围必须收窄**：只能逐个暂存。

**[P2 建议]**
1. 删除未用常量。
2. 缓存文件清单。
3. 标记引擎不可用。
4. 补文件大小校验。
"""
    v3 = parse_review_verdict(grouped_md)
    assert v3.p0_count == 0
    assert v3.p1_count == 1
    assert v3.p2_count == 4
    assert v3.scope_drift_count == 2
    assert v3.needs_decision is True
    assert any("[越界-阻断]" in x and "TestActivity.java" in x for x in v3.issues)
    assert any("[P1]" in x and "提交范围必须收窄" in x for x in v3.issues)

    # 回归：带括号说明的「无（...）」不误计为 P1；缩进二级子项不拆成独立 P2；文末「建议的后续步骤」不吃进 P2
    nested_md = """PASS_WITH_NOTES

## 代码审查问题清单

**[P0 阻断]**：无

**[P1 高风险]**：无（后端配合改动见上文"缺失-本仓不可验"，需要单独审查）

**[P2 建议]**

1. 英文无 TTS 时 Toast 可能盖住业务提示：`i18n/SystemTtsHelper.java:598-605`
   - 现象：讯飞和 Google 都不可用时弹 Toast。
   - 影响：可能延后业务提示。
   - 建议：降级只响提示音。
2. Google TTS 初始化失败后不再重试：`i18n/SystemTtsHelper.java:625`
   - 现象：初始化失败后一直是 true。

建议的后续步骤，每一步都需要你单独确认，我目前都没有执行：
1. 提交时排除 TestActivity.java。
2. 单独审查 trade_cloud 分支。
"""
    v4 = parse_review_verdict(nested_md)
    assert v4.p0_count == 0
    assert v4.p1_count == 0
    assert v4.p2_count == 2
    assert len(v4.issues) == 2
    assert all("现象：" not in x and "后续步骤" not in x and "提交时排除" not in x for x in v4.issues)

    # 回归（#19053 实测误报）：反引号包裹的 **`[P0 阻断]`**：无 与否定句「无越界改动（无 `[越界-阻断]` ...）」不误判为 NEEDS_FIX
    backtick_md = """PASS_WITH_NOTES

## 改动范围核对
- 无越界改动（无 `[越界-阻断]` 或 `[越界-关注]` 项）。

## 代码审查问题清单
- **`[P0 阻断]`**：无
- **`[P1 高风险]`**：无
- **`[P2 建议]`**：
  1. **过时旧注释**：仍挂在旧函数上方。
  2. **`countForAllTab` 冗余分组列说明**：保留符合最小改动。
"""
    v5 = parse_review_verdict(backtick_md)
    assert v5.verdict == "PASS_WITH_NOTES"
    assert v5.needs_decision is False
    assert v5.p0_count == 0
    assert v5.p1_count == 0
    assert v5.p2_count == 2
    assert v5.scope_drift_count == 0
    assert any("过时旧注释" in x for x in v5.issues)
    assert any("countForAllTab" in x for x in v5.issues)

    # 反引号包裹的真实越界阻断表格行仍应准确拦截
    drift_bt_md = """PASS_WITH_NOTES

## 改动范围核对
| `ExtraFile.java` | **`[越界-阻断]`** | 无关改动，请剔除 |
- **`[越界-阻断]`**：无
"""
    v6 = parse_review_verdict(drift_bt_md)
    assert v6.verdict == "NEEDS_FIX"
    assert v6.scope_drift_count == 1
    assert "ExtraFile.java" in v6.issues[0]


def test_normalize_gradle_tokens_without_exec_bit(tmp_path: Path) -> None:
    gradlew = tmp_path / "gradlew"
    gradlew.write_text("#!/usr/bin/env sh\necho ok\n", encoding="utf-8")
    gradlew.chmod(0o600)
    assert _normalize_gradle_tokens(["./gradlew", "testDebugUnitTest"], tmp_path) == [
        "sh",
        "./gradlew",
        "testDebugUnitTest",
    ]
    gradlew.chmod(0o755)
    assert _normalize_gradle_tokens(["./gradlew", "testDebugUnitTest"], tmp_path) == [
        "./gradlew",
        "testDebugUnitTest",
    ]


def test_prepare_gradle_linux_compat_zero_repo_pollution(tmp_path: Path) -> None:
    app_dir = tmp_path / "app"
    app_dir.mkdir()
    orig = (
        "android {\n"
        "  signingConfigs {\n"
        "    release {\n"
        "      storeFile file('C:\\\\Users\\\\user\\\\Desktop\\\\demo.jks')\n"
        "    }\n"
        "  }\n"
        "}\n"
    )
    bg = app_dir / "build.gradle"
    bg.write_text(orig, encoding="utf-8")

    with _prepare_gradle_linux_compat(tmp_path, ["sh", "./gradlew", "testDebugUnitTest"]) as cmds:
        assert "-I" in cmds
        init_path = Path(cmds[cmds.index("-I") + 1])
        assert init_path.is_file()
        assert ":app" in init_path.read_text(encoding="utf-8")
        # 原仓库文件纹丝不动
        assert bg.read_text(encoding="utf-8") == orig

    # 退出后临时目录自动清理
    assert not init_path.exists()


def test_parse_gradle_junit_counts(tmp_path: Path) -> None:
    res_dir = tmp_path / "app" / "build" / "test-results" / "testDebugUnitTest"
    res_dir.mkdir(parents=True)
    (res_dir / "TEST-a.xml").write_text(
        '<testsuite name="A" tests="4" failures="0" errors="0"/>', encoding="utf-8"
    )
    (res_dir / "TEST-b.xml").write_text(
        '<testsuite name="B" tests="3" failures="1" errors="0"/>', encoding="utf-8"
    )
    assert parse_gradle_junit_counts(tmp_path) == (7, 1, 0)


def test_build_gate_env_expands_tilde_and_prepends_path(tmp_path: Path) -> None:
    cfg = ProjectHarnessConfig(
        build_mode="gradle",
        build_env={
            "JAVA_HOME": "~/fake-jdk8",
            "ANDROID_HOME": "~/fake-sdk",
        },
    )
    env = _build_gate_env(cfg, tmp_path, is_gradle=True)
    expected_java = os.path.expanduser("~/fake-jdk8")
    assert env["JAVA_HOME"] == expected_java
    assert env["ANDROID_HOME"] == os.path.expanduser("~/fake-sdk")
    assert env["PATH"].startswith(str(Path(expected_java) / "bin") + os.pathsep)
