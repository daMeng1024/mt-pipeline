"""确定性程序门禁：由 Python 直接执行构建锁编译/单测、采集真实 diff、校验审查分级，不靠 AI 嘴上汇报。"""

from __future__ import annotations

import re
import shlex
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from mt_pipeline.config import AppConfig
from mt_pipeline.repo_pool import inspect_repo, list_changed_relative_paths
from mt_pipeline.trace import TraceWriter


@dataclass
class BuildTestGateResult:
    passed: bool
    skipped: bool
    command_display: str
    exit_code: int
    tests_run: int = 0
    tests_failed: int = 0
    tests_errors: int = 0
    duration_ms: int = 0
    summary: str = ""
    output_tail: str = ""
    report_markdown: str = ""


@dataclass
class ReviewVerdict:
    verdict: str  # PASS | PASS_WITH_NOTES | NEEDS_FIX
    p0_count: int = 0
    p1_count: int = 0
    p2_count: int = 0
    missing_req_count: int = 0
    scope_drift_count: int = 0
    needs_decision: bool = False
    summary: str = ""


_GENERIC_BASENAMES = {
    "pom.xml",
    "readme.md",
    "config.yaml",
    "config.yml",
    "application.yml",
    "application.yaml",
    "application.properties",
    "package.json",
    "package-lock.json",
    "index.html",
    "index.js",
    "index.ts",
    "__init__.py",
    "build.gradle",
    "settings.gradle",
}

_SOURCE_FILE_RE = re.compile(
    r"(?<![A-Za-z0-9_/-])([A-Za-z0-9_./-]+\.(?:java|xml|kt|vue|ts|tsx|js|jsx|py|yml|yaml|properties|sql|gradle|json))\b"
)


def extract_mentioned_files(markdown: str) -> List[str]:
    """从方案 plan.md 中提取提及的源码路径或文件名（去重保序，忽略纯目录/占位符）。"""
    seen: List[str] = []
    for m in _SOURCE_FILE_RE.finditer(markdown or ""):
        raw = m.group(1).strip("./")
        if not raw or raw.startswith("http"):
            continue
        if raw.endswith(".md") or raw.endswith(".json") and "mr-draft" in raw:
            continue
        if raw not in seen:
            seen.append(raw)
    return seen


def _is_test_file(rel_path: str) -> bool:
    p = rel_path.replace("\\", "/")
    name = Path(p).name
    return (
        "/src/test/" in f"/{p}"
        or name.endswith("Test.java")
        or name.endswith("Tests.java")
        or name.startswith("test_")
        or ".spec." in name
        or ".test." in name
    )


def check_scope_drift(plan_md: str, changed_files: List[str]) -> Dict[str, Any]:
    """0 AI 额度确定性范围预检：对照 plan.md 提及文件与实际改动，标出计划外非测试文件。"""
    mentioned = extract_mentioned_files(plan_md)
    mentioned_lower = [m.lower() for m in mentioned]
    mentioned_basenames = {Path(m).name.lower() for m in mentioned}

    out_of_scope: List[str] = []
    if mentioned:
        for rel in changed_files:
            norm = rel.replace("\\", "/").strip()
            if not norm or _is_test_file(norm):
                continue
            low = norm.lower()
            base = Path(norm).name.lower()
            matched = (
                base in mentioned_basenames
                or any(low.endswith(m) or m.endswith(low) for m in mentioned_lower)
            )
            if not matched:
                out_of_scope.append(norm)

    return {
        "planned_files": mentioned,
        "out_of_scope_files": out_of_scope,
        "has_plan_files": bool(mentioned),
    }


def _file_match_key(path_str: str) -> str:
    norm = path_str.replace("\\", "/").strip().strip("./")
    base = Path(norm).name.lower()
    if base in _GENERIC_BASENAMES or "/" in norm and base in _GENERIC_BASENAMES:
        return norm.lower()
    return base


def detect_cross_task_file_conflicts(
    db: Any,
    *,
    current_task_id: int,
    project: str,
    candidate_files: List[str],
) -> List[Dict[str, Any]]:
    """跨单并行“改同文件”冲突预警（0 AI 额度）：扫描同项目活跃任务，返回重叠文件清单。"""
    cleaned = [f.replace("\\", "/").strip() for f in candidate_files if f and f.strip()]
    if not cleaned:
        return []

    active_statuses = {
        "WAIT_PLAN_APPROVAL",
        "IMPLEMENTING",
        "BUILDING_TESTING",
        "SELFTESTING",
        "WAIT_MANUAL_SELFTEST",
        "REVIEWING",
        "WAIT_REVIEW_DECISION",
        "DRAFTING_MR",
        "WAIT_MR_APPROVAL",
    }
    my_keys: Dict[str, str] = {}
    for f in cleaned:
        k = _file_match_key(f)
        if k not in my_keys:
            my_keys[k] = f

    conflicts: List[Dict[str, Any]] = []
    for other in db.list_tasks(limit=200):
        if other["id"] == current_task_id:
            continue
        if other.get("project") != project:
            continue
        st = other.get("status") or ""
        # 活跃进行中，或已交付但仍锁着仓库槽位（可能还在等 MR 合并）
        if st not in active_statuses and not (st == "DELIVERED" and other.get("repo_slot")):
            continue

        ext = other.get("extra_context") or {}
        other_files = ext.get("touched_files") or ext.get("planned_files") or []
        if not other_files:
            continue

        overlap: List[str] = []
        for of in other_files:
            ok = _file_match_key(str(of))
            if ok in my_keys:
                disp = my_keys[ok]
                if disp not in overlap:
                    overlap.append(disp)
        if overlap:
            conflicts.append(
                {
                    "task_id": other["id"],
                    "zentao_id": other.get("zentao_id") or "",
                    "title": other.get("title") or "",
                    "status": st,
                    "branch_name": other.get("branch_name") or "",
                    "overlap_files": overlap[:12],
                }
            )
    return conflicts


def evaluate_proof_of_work(task: Dict[str, Any], workspace: Any) -> Dict[str, Any]:
    """交付证明（Proof of Work）确定性核验：供闸门 B 置顶展示红/黄/绿核验卡。"""
    items: List[Dict[str, str]] = []

    # 1. 编译与单测硬门禁
    build_md = workspace.read_text(workspace.build_test_report_path)
    if not build_md.strip():
        items.append(
            {
                "key": "build_test",
                "label": "编译与单测门禁",
                "status": "warn",
                "detail": "尚未生成 build-test-report.md",
            }
        )
    elif "FAILED 未通过" in build_md:
        items.append(
            {
                "key": "build_test",
                "label": "编译与单测门禁",
                "status": "fail",
                "detail": "最近一次 BUILD_TEST 未通过，请修复后重跑",
            }
        )
    elif "PASS 通过" in build_md or "已跳过" in build_md:
        items.append(
            {
                "key": "build_test",
                "label": "编译与单测门禁",
                "status": "pass",
                "detail": "已通过确定性构建/单测门禁（或按项目配置跳过）",
            }
        )
    else:
        items.append(
            {
                "key": "build_test",
                "label": "编译与单测门禁",
                "status": "warn",
                "detail": "报告缺少明确的 PASS 结论标识",
            }
        )

    # 2. 自测实证证据
    mode = (task.get("selftest_mode") or "auto_local").lower()
    selftest_md = workspace.read_text(workspace.selftest_report_path)
    ev_files = (
        [p.name for p in workspace.evidence_dir.iterdir() if p.is_file()]
        if (workspace.dir / "evidence").exists()
        else []
    )
    if mode == "unit_only":
        items.append(
            {
                "key": "selftest",
                "label": "自测实证证据",
                "status": "pass",
                "detail": "模式为 unit_only，以 BUILD_TEST 单测结果作为验证证明",
            }
        )
    elif not selftest_md.strip():
        items.append(
            {
                "key": "selftest",
                "label": "自测实证证据",
                "status": "fail",
                "detail": "缺少 selftest-report.md 自测报告",
            }
        )
    else:
        evidence_signals = (
            "traceuuid",
            "trace_id",
            "traceid",
            "http 200",
            "status=200",
            "code=200",
            "\"code\":0",
            "\"code\": 0",
            "回读",
            "核对",
            "证据",
            "evidence/",
            ".png",
            ".jpg",
            "mock-trace",
            "人工自测记录与证据",
        )
        low_st = selftest_md.lower()
        has_hard_ev = bool(ev_files) or any(sig in low_st for sig in evidence_signals)
        has_unverified_only = (
            any(w in selftest_md for w in ("未执行自测", "暂未验证", "未通过，打回修复"))
            and not ev_files
        )
        if has_unverified_only or not has_hard_ev:
            items.append(
                {
                    "key": "selftest",
                    "label": "自测实证证据",
                    "status": "warn",
                    "detail": "自测报告未检测到 traceUUID / 截图 / 回读核对等硬证据标识，建议复核",
                }
            )
        else:
            ev_desc = f"含 {len(ev_files)} 个截图/附件" if ev_files else "含文本/日志/回读证据"
            items.append(
                {
                    "key": "selftest",
                    "label": "自测实证证据",
                    "status": "pass",
                    "detail": f"自测报告已留痕（{ev_desc}）",
                }
            )

    # 3. 独立审查与需求漂移
    review_md = workspace.read_text(workspace.review_report_path)
    if not review_md.strip():
        items.append(
            {
                "key": "review",
                "label": "独立审查与范围核对",
                "status": "warn",
                "detail": "尚未生成 code-review.md",
            }
        )
    else:
        verdict = parse_review_verdict(review_md)
        if verdict.needs_decision:
            items.append(
                {
                    "key": "review",
                    "label": "独立审查与范围核对",
                    "status": "warn",
                    "detail": verdict.summary,
                }
            )
        else:
            items.append(
                {
                    "key": "review",
                    "label": "独立审查与范围核对",
                    "status": "pass",
                    "detail": verdict.summary,
                }
            )

    # 4. 禅道备注合规红线
    zt_note = workspace.read_text(workspace.zentao_note_path)
    if not zt_note.strip():
        items.append(
            {
                "key": "zentao_note",
                "label": "禅道备注红线校验",
                "status": "warn",
                "detail": "禅道备注为空（若勾选写入禅道请先补全）",
            }
        )
    else:
        problems: List[str] = []
        for req_sec in ("【需人工处理】", "【测试】", "【MR】"):
            if req_sec not in zt_note:
                problems.append(f"缺少 {req_sec} 段")
        # 禁止在【测试】段混入测试库 DML SQL（记忆规范：防漏提巡检机器人误报）
        m_test_sec = re.search(r"【测试】(.*?)(?:【|$)", zt_note, re.DOTALL)
        test_body = m_test_sec.group(1) if m_test_sec else zt_note
        if re.search(
            r"\b(?:INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM)\b",
            test_body,
            re.IGNORECASE,
        ):
            problems.append("【测试】段疑似包含测试库 DML SQL（可能触发漏提巡检误报）")
        if re.search(
            r"(?:Bearer\s+[A-Za-z0-9._-]{16,}|access_token\s*[:=]\s*['\"]?[A-Za-z0-9._-]{12,}|sk-[A-Za-z0-9]{16,})",
            zt_note,
            re.IGNORECASE,
        ):
            problems.append("检测到疑似 token/密钥明文，请脱敏")

        if problems:
            items.append(
                {
                    "key": "zentao_note",
                    "label": "禅道备注红线校验",
                    "status": "fail",
                    "detail": "；".join(problems),
                }
            )
        else:
            items.append(
                {
                    "key": "zentao_note",
                    "label": "禅道备注红线校验",
                    "status": "pass",
                    "detail": "结构完整、无测试库 DML SQL、无疑似明文密钥",
                }
            )

    fail_cnt = sum(1 for x in items if x["status"] == "fail")
    warn_cnt = sum(1 for x in items if x["status"] == "warn")
    pass_cnt = sum(1 for x in items if x["status"] == "pass")
    overall = "fail" if fail_cnt > 0 else ("warn" if warn_cnt > 0 else "pass")
    return {
        "overall": overall,
        "passed_count": pass_cnt,
        "warn_count": warn_cnt,
        "fail_count": fail_cnt,
        "total_count": len(items),
        "has_blocking_issues": fail_cnt > 0,
        "items": items,
    }


def collect_branch_changed_files(
    repo_path: Path, ignored_untracked: List[str]
) -> List[str]:
    """合并工作区未提交文件与相对 origin/master（或 master）已提交文件。"""
    seen: List[str] = []
    for item in list_changed_relative_paths(repo_path, ignored_untracked):
        p = item["path"]
        if p not in seen:
            seen.append(p)

    for base_ref in ("origin/master", "master"):
        rc = subprocess.run(
            ["git", "-C", str(repo_path), "rev-parse", "--verify", base_ref],
            capture_output=True,
        ).returncode
        if rc == 0:
            proc = subprocess.run(
                [
                    "git",
                    "-C",
                    str(repo_path),
                    "-c",
                    "core.quotepath=false",
                    "diff",
                    "--name-only",
                    f"{base_ref}...HEAD",
                ],
                capture_output=True,
                text=True,
            )
            if proc.returncode == 0:
                for ln in proc.stdout.splitlines():
                    p = ln.strip()
                    if p and p not in seen:
                        seen.append(p)
            break
    return seen


def infer_trade_cloud_mvn_plan(
    repo_path: Path, changed_files: List[str]
) -> Tuple[str, List[str], List[str]]:
    """根据改动文件推断 trade_cloud 需要编译/测试的 Maven 模块与测试类。
    返回 (kind: 'test'|'build', modules, test_classes)。
    """
    modules: List[str] = []
    test_classes: List[str] = []

    for rel in changed_files:
        # 匹配带 pom.xml 的最深模块目录
        parts = Path(rel).parts
        for idx in range(len(parts) - 1, 0, -1):
            candidate = Path(*parts[:idx])
            if (repo_path / candidate / "pom.xml").exists():
                mod_str = str(candidate)
                if mod_str not in modules:
                    modules.append(mod_str)
                break

        # 识别新增或修改的 *Test.java
        m_test = re.search(r"src/test/java/.+/([A-Za-z0-9_]+Test)\.java$", rel)
        if m_test:
            cls = m_test.group(1)
            if cls not in test_classes:
                test_classes.append(cls)

    kind = "test" if test_classes else "build"
    return kind, modules, test_classes


def parse_surefire_counts(output: str) -> Tuple[int, int, int]:
    """解析 Maven Surefire 输出中的 Tests run / Failures / Errors 汇总。"""
    # 取最后一段汇总（Results: 之后或所有匹配累加）
    matches = re.findall(
        r"Tests run:\s*(\d+),\s*Failures:\s*(\d+),\s*Errors:\s*(\d+)",
        output or "",
    )
    if not matches:
        return 0, 0, 0
    # 末行通常是整个模块的 Results 汇总；多模块时取每个 Results 块后一行
    results_blocks = re.findall(
        r"Results:\s*\n+.*?Tests run:\s*(\d+),\s*Failures:\s*(\d+),\s*Errors:\s*(\d+)",
        output or "",
        re.DOTALL,
    )
    rows = results_blocks if results_blocks else [matches[-1]]
    total_run = sum(int(r[0]) for r in rows)
    total_fail = sum(int(r[1]) for r in rows)
    total_err = sum(int(r[2]) for r in rows)
    return total_run, total_fail, total_err


def run_build_and_test_gate(
    config: AppConfig,
    *,
    task: Dict[str, Any],
    repo_path: Path,
    log_file: Path,
    trace_writer: Optional[TraceWriter] = None,
) -> BuildTestGateResult:
    """确定性执行构建锁编译与聚焦单测，返回真实退出码与 Surefire 统计。"""
    t0 = time.monotonic()
    project = task.get("project", "trade_cloud")
    custom_cmd = (task.get("test_command") or "").strip()
    changed_files = collect_branch_changed_files(
        repo_path, config.git.ignored_untracked
    )

    # 非真实 Maven/Gradle 仓库（如单测里的临时 mock 仓库）平滑跳过
    has_pom = (repo_path / "pom.xml").exists()
    has_gradle = (repo_path / "gradlew").exists() or (repo_path / "build.gradle").exists()
    has_pkg = (repo_path / "package.json").exists()

    if not custom_cmd and not (has_pom or has_gradle or has_pkg):
        report = (
            "# 编译与单测硬门禁（BUILD_TEST）\n\n"
            "- 状态：**已跳过**（当前仓库无 `pom.xml` / `build.gradle` / `package.json`，判定为演练/非构建仓库）\n"
        )
        return BuildTestGateResult(
            passed=True,
            skipped=True,
            command_display="skip(no-build-file)",
            exit_code=0,
            summary="非构建项目，自动跳过 BUILD_TEST",
            report_markdown=report,
        )

    bq_script = Path(config.paths.build_queue_script)
    proj_cfg = config.projects.get(project)
    use_bq = bool(proj_cfg.use_build_queue) if proj_cfg else (project == "trade_cloud")
    build_mode = (proj_cfg.build_mode if proj_cfg else ("maven_auto" if project == "trade_cloud" else "custom")).lower()
    default_cmd = (proj_cfg.default_test_cmd if proj_cfg else "").strip()

    def _wrap_bq(tokens: List[str], kind: str) -> List[str]:
        if use_bq and bq_script.exists():
            return [
                "bash",
                str(bq_script),
                "run",
                "--task-id",
                f"{task.get('item_type', 'task')}-{task.get('zentao_id', '0')}",
                "--kind",
                kind,
                "--workdir",
                str(repo_path),
                "--",
                *tokens,
            ]
        return tokens

    run_cmd: List[str]
    expect_tests = False

    if custom_cmd:
        tokens = shlex.split(custom_cmd)
        expect_tests = "test" in tokens or any(t.startswith("-Dtest=") for t in tokens)
        if tokens and tokens[0] == "mvn" and expect_tests and "-DskipTests=false" not in tokens:
            tokens.append("-DskipTests=false")
        kind = "test" if expect_tests else "build"
        if tokens and tokens[0] in ("mvn", "npm", "pnpm", "yarn", "./gradlew"):
            run_cmd = _wrap_bq(tokens, kind)
        else:
            run_cmd = tokens
    elif build_mode == "maven_auto" and has_pom:
        kind, modules, test_classes = infer_trade_cloud_mvn_plan(
            repo_path, changed_files
        )
        if not modules:
            report = (
                "# 编译与单测硬门禁（BUILD_TEST）\n\n"
                "- 状态：**已跳过**（当前分支未检测到 Maven 子模块改动）\n"
            )
            return BuildTestGateResult(
                passed=True,
                skipped=True,
                command_display="skip(no-mvn-module-changed)",
                exit_code=0,
                summary="未改动 Maven 子模块，跳过编译",
                report_markdown=report,
            )
        pl_arg = ",".join(modules)
        if test_classes:
            expect_tests = True
            mvn_args = [
                "mvn",
                "-pl",
                pl_arg,
                "-am",
                "test",
                "-DskipTests=false",
                f"-Dtest={','.join(test_classes)}",
                "-Dsurefire.failIfNoSpecifiedTests=false",
            ]
        else:
            mvn_args = ["mvn", "-pl", pl_arg, "-am", "test-compile"]
        run_cmd = _wrap_bq(mvn_args, kind)
    elif build_mode == "gradle" and has_gradle:
        tokens = shlex.split(default_cmd or "./gradlew testDebugUnitTest")
        expect_tests = any("test" in t.lower() for t in tokens)
        run_cmd = _wrap_bq(tokens, "test" if expect_tests else "build")
    elif default_cmd:
        tokens = shlex.split(default_cmd)
        expect_tests = any("test" in t.lower() for t in tokens)
        run_cmd = _wrap_bq(tokens, "test" if expect_tests else "build")
    else:
        report = (
            "# 编译与单测硬门禁（BUILD_TEST）\n\n"
            f"- 项目 `{project}` 未配置自定义或默认 `test_command`，已跳过自动构建（可在 config.yaml 的 `projects.{project}`、录单或闸门 A 填写）。\n"
        )
        return BuildTestGateResult(
            passed=True,
            skipped=True,
            command_display=f"skip({project})",
            exit_code=0,
            summary=f"项目 {project} 未配置自动构建命令，已跳过",
            report_markdown=report,
        )

    cmd_display = " ".join(shlex.quote(x) for x in run_cmd)
    if trace_writer:
        trace_writer.emit("system", "开始执行确定性构建/单测门禁", cmd_display)

    log_file.parent.mkdir(parents=True, exist_ok=True)
    collected_lines: List[str] = []
    with log_file.open("w", encoding="utf-8", buffering=1) as lf:
        lf.write(f"CMD: {cmd_display}\nCWD: {repo_path}\n{'-' * 60}\n")
        proc = subprocess.Popen(
            run_cmd,
            cwd=str(repo_path),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        assert proc.stdout is not None
        for raw_ln in proc.stdout:
            ln = raw_ln.rstrip("\n")
            collected_lines.append(ln)
            lf.write(ln + "\n")
            if trace_writer and any(
                kw in ln
                for kw in (
                    "[ERROR]",
                    "BUILD SUCCESS",
                    "BUILD FAILURE",
                    "Tests run:",
                    "Running ",
                    "COMPILATION ERROR",
                    "Failed to execute",
                    "LOCK",
                )
            ):
                trace_writer.emit("tool_use", ln[:240])
        proc.wait(timeout=900)
        rc = proc.returncode
        lf.write(f"\nEXIT={rc}\n")

    full_out = "\n".join(collected_lines)
    tail_out = "\n".join(collected_lines[-60:])
    dur_ms = int((time.monotonic() - t0) * 1000)
    t_run, t_fail, t_err = parse_surefire_counts(full_out)

    passed = rc == 0
    reason = ""
    if rc != 0:
        reason = f"构建/单测退出码 {rc}"
    elif expect_tests and t_run == 0:
        passed = False
        reason = "防假绿灯拦截：执行了 test 命令但 Surefire 实测运行用例数为 0"
    elif t_fail > 0 or t_err > 0:
        passed = False
        reason = f"单测存在失败（Tests run={t_run}, Failures={t_fail}, Errors={t_err}）"

    if passed:
        summary = (
            f"编译与单测通过（Tests run={t_run}, Failures=0, Errors=0, 耗时 {dur_ms // 1000}s）"
            if expect_tests
            else f"编译通过（test-compile, 耗时 {dur_ms // 1000}s）"
        )
    else:
        summary = f"构建/单测未通过：{reason}"

    if trace_writer:
        trace_writer.emit("result" if passed else "error", summary)

    report = (
        "# 编译与单测硬门禁报告（BUILD_TEST）\n\n"
        f"- 结论：**{'PASS 通过' if passed else 'FAILED 未通过'}**\n"
        f"- 摘要：{summary}\n"
        f"- 退出码：`{rc}` | 耗时：`{dur_ms / 1000:.1f}s`\n"
        f"- 执行命令：\n\n```bash\n{cmd_display}\n```\n\n"
        "## 关键输出尾段\n\n"
        f"```text\n{tail_out[-4000:]}\n```\n"
    )
    return BuildTestGateResult(
        passed=passed,
        skipped=False,
        command_display=cmd_display,
        exit_code=rc,
        tests_run=t_run,
        tests_failed=t_fail,
        tests_errors=t_err,
        duration_ms=dur_ms,
        summary=summary,
        output_tail=tail_out,
        report_markdown=report,
    )


def collect_review_diff_bundle(
    repo_path: Path, ignored_untracked: List[str], max_chars: int = 32000
) -> Tuple[str, str]:
    """由程序直接采集分支完整 diff（含已提交与未提交），避免审查引擎漏看改动。
    返回 (status_summary, diff_text)。
    """
    changed = list_changed_relative_paths(repo_path, ignored_untracked)
    status_lines = [f"{c['status']:>2s} {c['path']}" for c in changed]

    diff_parts: List[str] = []
    # 1. 相对 origin/master 的已提交差异
    for base_ref in ("origin/master", "master"):
        rc = subprocess.run(
            ["git", "-C", str(repo_path), "rev-parse", "--verify", base_ref],
            capture_output=True,
        ).returncode
        if rc == 0:
            p_committed = subprocess.run(
                [
                    "git",
                    "-C",
                    str(repo_path),
                    "-c",
                    "core.quotepath=false",
                    "diff",
                    f"{base_ref}...HEAD",
                ],
                capture_output=True,
                text=True,
            )
            if p_committed.returncode == 0 and p_committed.stdout.strip():
                diff_parts.append(
                    f"### 已提交差异 ({base_ref}...HEAD)\n```diff\n{p_committed.stdout.strip()}\n```"
                )
            break

    # 2. 工作区未提交差异（tracked）
    p_wt = subprocess.run(
        ["git", "-C", str(repo_path), "-c", "core.quotepath=false", "diff", "HEAD"],
        capture_output=True,
        text=True,
    )
    if p_wt.returncode == 0 and p_wt.stdout.strip():
        diff_parts.append(
            f"### 工作区未提交差异 (git diff HEAD)\n```diff\n{p_wt.stdout.strip()}\n```"
        )

    # 3. 新增未跟踪文件内容（最多前 8 个文件，避免超大二进制）
    untracked_blocks: List[str] = []
    for c in changed:
        if c["status"] == "??":
            fp = repo_path / c["path"]
            if fp.is_file() and fp.stat().st_size < 64_000:
                try:
                    body = fp.read_text(encoding="utf-8", errors="replace")
                    untracked_blocks.append(f"#### 新增文件 `{c['path']}`\n```\n{body[:6000]}\n```")
                except Exception:
                    pass
    if untracked_blocks:
        diff_parts.append("### 新增未跟踪文件\n" + "\n\n".join(untracked_blocks[:8]))

    combined = "\n\n".join(diff_parts)
    if len(combined) > max_chars:
        combined = combined[:max_chars] + "\n\n...(diff 过长已截断，请按需在仓库中用只读工具查看完整文件)..."

    return "\n".join(status_lines) or "（无未提交改动）", combined or "（无代码差异）"


def parse_review_verdict(markdown: str) -> ReviewVerdict:
    """结构化解析独立审查报告的结论、P0/P1/P2 计数与需求覆盖/范围漂移阻断。"""
    txt = markdown or ""
    p0 = len(re.findall(r"\[P0[^\]]*\]", txt, re.IGNORECASE))
    p1 = len(re.findall(r"\[P1[^\]]*\]", txt, re.IGNORECASE))
    p2 = len(re.findall(r"\[P2[^\]]*\]", txt, re.IGNORECASE))
    missing_req = len(re.findall(r"\[(?:缺失|偏离)\]", txt))
    scope_drift = len(re.findall(r"\[越界-阻断\]", txt))

    has_needs_fix = bool(re.search(r"\bNEEDS_FIX\b", txt))
    has_notes = bool(re.search(r"\bPASS_WITH_NOTES\b", txt))

    drift_tail = ""
    if missing_req or scope_drift:
        drift_tail = f", 需求缺失/偏离={missing_req}, 越界阻断={scope_drift}"

    if p0 > 0 or missing_req > 0 or scope_drift > 0 or has_needs_fix:
        verdict = "NEEDS_FIX"
        needs_decision = True
        summary = f"独立审查发现阻断问题（NEEDS_FIX: P0={p0}, P1={p1}, P2={p2}{drift_tail}），已暂停等待你决策"
    elif p1 > 0 or has_notes:
        verdict = "PASS_WITH_NOTES"
        needs_decision = False
        summary = f"独立审查通过但有关注项（PASS_WITH_NOTES: P1={p1}, P2={p2}）"
    else:
        verdict = "PASS"
        needs_decision = False
        summary = f"独立审查通过（PASS: P0=0, P1=0, P2={p2}）"

    return ReviewVerdict(
        verdict=verdict,
        p0_count=p0,
        p1_count=p1,
        p2_count=p2,
        missing_req_count=missing_req,
        scope_drift_count=scope_drift,
        needs_decision=needs_decision,
        summary=summary,
    )


def snapshot_dirty_fingerprint(repo_path: Path, ignored_untracked: List[str]) -> List[str]:
    """只读阶段前后比对工作区快照，防止只读引擎误改业务代码。"""
    live = inspect_repo(repo_path, ignored_untracked)
    return sorted(live.get("dirty_files") or [])
