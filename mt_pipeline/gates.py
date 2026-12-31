"""确定性程序门禁：由 Python 直接执行构建锁编译/单测、采集真实 diff、校验审查分级，不靠 AI 嘴上汇报。"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shlex
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

from mt_pipeline.config import AppConfig, ProjectHarnessConfig
from mt_pipeline.repo_pool import inspect_repo, list_changed_relative_paths
from mt_pipeline.stage_results import selftest_proof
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
    resource_blocked: bool = False
    holder_task_id: str = ""
    holder_services: str = ""


_RESOURCE_BLOCKED_LINE_RE = re.compile(
    r"task-resource:\s*blocked\b([^\n]*)",
    re.IGNORECASE,
)


def parse_build_queue_resource_block(
    output: str, exit_code: int
) -> Optional[Tuple[str, str]]:
    """识别 build-queue.sh 因全局 RUN 租约互斥返回的 EXIT=3 锁占用冲突（非代码编译失败）。"""
    txt = output or ""
    m = _RESOURCE_BLOCKED_LINE_RE.search(txt)
    if m:
        rest = m.group(1) or ""
        m_holder = re.search(r"\bholder_task=([^\s]+)", rest)
        m_svcs = re.search(r"\bservices=([^\s]+)", rest)
        return (
            (m_holder.group(1).strip() if m_holder else ""),
            (m_svcs.group(1).strip() if m_svcs else ""),
        )
    if exit_code == 3 and "task-resource:" in txt:
        return "", ""
    return None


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
    issues: List[str] = field(default_factory=list)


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

_SOURCE_EXT_GROUP = (
    r"java|xml|kt|vue|ts|tsx|js|jsx|jsp|jspx|tag|html|htm|css|scss|less|"
    r"py|sh|yml|yaml|properties|sql|gradle|json"
)
_SOURCE_FILE_RE = re.compile(
    rf"(?<![A-Za-z0-9_/-])([A-Za-z0-9_./-]+)\.({_SOURCE_EXT_GROUP})((?:/(?:{_SOURCE_EXT_GROUP}))*)\b"
)


def extract_mentioned_files(markdown: str) -> List[str]:
    """从方案 plan.md 中提取提及的源码路径或文件名（支持 foo.jsp/js 简写展开，去重保序）。"""
    seen: List[str] = []
    for m in _SOURCE_FILE_RE.finditer(markdown or ""):
        stem = m.group(1).strip("./")
        first_ext = m.group(2)
        extra_exts_raw = m.group(3) or ""
        if not stem or stem.startswith("http"):
            continue
        exts = [first_ext] + [e for e in extra_exts_raw.split("/") if e]
        for ext in exts:
            raw = f"{stem}.{ext}"
            if raw.endswith(".md") or (raw.endswith(".json") and "mr-draft" in raw):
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
    norm = path_str.replace("\\", "/").strip()
    if "::" in norm:
        norm = norm.split("::", 1)[1].strip()
    norm = norm.strip("./")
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
    target_projects: Optional[List[str]] = None,
    promoted_zentao_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """跨单并行“改同文件”冲突预警（0 AI 额度）：扫描同项目尚未合并上线的活跃/在途任务，返回重叠文件清单。"""
    from mt_pipeline.master_release import derive_task_release_status
    from mt_pipeline.multi_repo import get_task_bound_repos, get_task_target_projects

    cleaned = [f.replace("\\", "/").strip() for f in candidate_files if f and f.strip()]
    if not cleaned:
        return []

    my_projects = {
        str(p).strip()
        for p in (target_projects or ([project] if project else []))
        if str(p).strip()
    }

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
            my_keys[k] = f.split("::", 1)[1].strip() if "::" in f else f

    conflicts: List[Dict[str, Any]] = []
    for other in db.list_tasks(limit=200):
        if other["id"] == current_task_id:
            continue
        other_projects = (
            set(get_task_target_projects(other))
            | {b["project"] for b in get_task_bound_repos(other) if b.get("project")}
        )
        if not other_projects and other.get("project"):
            other_projects = {str(other["project"])}
        if my_projects and other_projects and not (my_projects & other_projects):
            continue

        st = other.get("status") or ""
        ext = other.get("extra_context") or {}
        status_label = ""
        if st in active_statuses:
            pass
        elif st == "DELIVERED":
            rel_phase, rel_label = derive_task_release_status(other, promoted_zentao_ids)
            # Master MR 已全部 merged（已上线）的任务代码已在主干中，绝不再报在途合并冲突
            if rel_phase == "merged":
                continue
            has_mr_tracking = bool(
                ((ext.get("mr_watch") or {}).get("mrs"))
                or ((ext.get("master_release") or {}).get("mrs"))
                or rel_phase in ("promoted", "blocked", "review_fixes")
            )
            if not has_mr_tracking and not other.get("repo_slot"):
                continue
            status_label = rel_label
        else:
            continue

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
                    "status_label": status_label,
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
    status, detail = selftest_proof(task, workspace)
    items.append({"key": "selftest", "label": "自测实证证据", "status": status, "detail": detail})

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

    # 5. 工作区空白与冲突标记预检（自动清理后若仍有 git diff --check 错误则在闸门 B 标红）
    draft_meta = workspace.read_mr_draft() if hasattr(workspace, "read_mr_draft") else {}
    ws_err = str((draft_meta or {}).get("whitespace_check_error") or "").strip()
    if ws_err:
        first_ws_ln = ws_err.splitlines()[0][:160]
        items.append(
            {
                "key": "whitespace_check",
                "label": "Git 空白与冲突标记预检",
                "status": "fail",
                "detail": f"git diff --check 未通过：{first_ws_ln}",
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


def parse_gradle_junit_counts(repo_path: Path) -> Tuple[int, int, int]:
    """解析 Gradle JUnit XML 报告（**/build/test-results/**/TEST-*.xml）中的测试计数。"""
    total_run = 0
    total_fail = 0
    total_err = 0
    for xml_path in sorted(repo_path.glob("**/build/test-results/**/TEST-*.xml")):
        # 跳过隐藏目录（如 .git / .gradle）
        if any(part.startswith(".") for part in xml_path.relative_to(repo_path).parts):
            continue
        try:
            root = ET.parse(xml_path).getroot()
        except Exception:
            continue
        suites = [root] if root.tag == "testsuite" else list(root.findall(".//testsuite"))
        for suite in suites:
            try:
                total_run += int(suite.attrib.get("tests", "0") or 0)
                total_fail += int(suite.attrib.get("failures", "0") or 0)
                total_err += int(suite.attrib.get("errors", "0") or 0)
            except ValueError:
                continue
    return total_run, total_fail, total_err


_WIN_STOREFILE_RE = re.compile(
    r"""(storeFile\s+file\s*\(\s*['"])([A-Za-z]:\\[^'"]+)(['"]\s*\))"""
)


def _is_gradle_command(tokens: List[str]) -> bool:
    if not tokens:
        return False
    first = Path(tokens[0]).name
    if first in ("gradlew", "gradle"):
        return True
    if first in ("sh", "bash") and len(tokens) >= 2 and Path(tokens[1]).name == "gradlew":
        return True
    return False


def _normalize_gradle_tokens(tokens: List[str], repo_path: Path) -> List[str]:
    """当 git 里的 gradlew 为 100644 无 +x 执行位时，自动改用 `sh ./gradlew` 执行，不改业务仓权限。"""
    if not tokens:
        return tokens
    if tokens[0] in ("./gradlew", "gradlew"):
        gradlew_path = repo_path / "gradlew"
        if gradlew_path.exists() and not os.access(gradlew_path, os.X_OK):
            return ["sh", "./gradlew", *tokens[1:]]
    return tokens


def _build_gate_env(
    proj_cfg: Optional[ProjectHarnessConfig],
    repo_path: Path,
    is_gradle: bool,
) -> Dict[str, str]:
    """构造构建子进程环境：注入项目级 build_env，并在 Linux 下为旧版 Gradle/Android 自动兜底。"""
    env = os.environ.copy()
    explicit_env = proj_cfg.build_env if (proj_cfg and proj_cfg.build_env) else {}
    for k, v in explicit_env.items():
        if v is not None and str(v).strip():
            env[k] = os.path.expanduser(str(v).strip())

    if is_gradle and os.name == "posix":
        # Android SDK 兜底（当仓库无 local.properties 且环境未设 ANDROID_HOME 时）
        if not env.get("ANDROID_HOME") and not env.get("ANDROID_SDK_ROOT"):
            candidate_sdk = Path.home() / ".local" / "share" / "android-sdk"
            if candidate_sdk.is_dir():
                env["ANDROID_HOME"] = str(candidate_sdk)
                env["ANDROID_SDK_ROOT"] = str(candidate_sdk)
        # Gradle 4/5/6 与 JDK 21 不兼容：若未显式指定 JAVA_HOME，自动探测本机 JDK 8
        if "JAVA_HOME" not in explicit_env:
            wrapper_props = repo_path / "gradle" / "wrapper" / "gradle-wrapper.properties"
            if wrapper_props.exists():
                try:
                    props_text = wrapper_props.read_text(encoding="utf-8", errors="ignore")
                except Exception:
                    props_text = ""
                if re.search(r"gradle-[456]\.", props_text):
                    java_root = Path.home() / ".local" / "share" / "java"
                    if java_root.is_dir():
                        jdk8_candidates = sorted(
                            p
                            for p in java_root.iterdir()
                            if p.is_dir()
                            and not p.is_symlink()
                            and (re.search(r"(^|[-_])8(\.|$)", p.name) or "jdk8" in p.name.lower())
                        )
                        if jdk8_candidates:
                            env["JAVA_HOME"] = str(jdk8_candidates[0])

    # 若设置了独立 JAVA_HOME，将其 bin 前置到 PATH，确保子进程 java 一致
    java_home = env.get("JAVA_HOME", "")
    if java_home:
        java_bin = str(Path(java_home) / "bin")
        old_path = env.get("PATH", "")
        if not old_path.startswith(java_bin + os.pathsep):
            env["PATH"] = f"{java_bin}{os.pathsep}{old_path}" if old_path else java_bin
    return env


@contextlib.contextmanager
def _prepare_gradle_linux_compat(
    repo_path: Path, tokens: List[str]
) -> Iterator[List[str]]:
    """Linux 下零污染兼容 build.gradle 中写死的 Windows 盘符 storeFile（如 C:\\...jks）。
    通过临时目录生成脱敏 build.gradle 副本与 `-I init.gradle`，绝不修改业务仓库任何文件。
    """
    if os.name != "posix" or not _is_gradle_command(tokens):
        yield tokens
        return

    patched_modules: List[Tuple[str, Path, str]] = []
    # 扫描一级子模块（如 app/build.gradle），避免遍历构建产物目录
    for sub in sorted(repo_path.iterdir()):
        if not sub.is_dir() or sub.name.startswith(".") or sub.name in ("build", "gradle"):
            continue
        bg = sub / "build.gradle"
        if not bg.is_file():
            continue
        try:
            raw = bg.read_text(encoding="utf-8", errors="ignore")
        except Exception:
            continue
        patched = _WIN_STOREFILE_RE.sub(
            r"\1/tmp/mt-gradle-placeholder.jks\3",
            raw,
        )
        if patched != raw:
            patched_modules.append((f":{sub.name}", sub, patched))

    if not patched_modules:
        yield tokens
        return

    with tempfile.TemporaryDirectory(prefix="mt-gradle-compat-") as td:
        td_path = Path(td)
        init_lines = ["gradle.settingsEvaluated { settings ->"]
        for idx, (proj_path, mod_dir, patched_text) in enumerate(patched_modules):
            tmp_build = td_path / f"mod-{idx}-build.gradle"
            tmp_build.write_text(patched_text, encoding="utf-8")
            rel_build = os.path.relpath(tmp_build, mod_dir).replace("\\", "/")
            escaped_rel = rel_build.replace("'", "\\'")
            init_lines.append(f"    def p{idx} = settings.findProject('{proj_path}')")
            init_lines.append(f"    if (p{idx} != null) {{ p{idx}.buildFileName = '{escaped_rel}' }}")
        init_lines.append("}")
        init_gradle = td_path / "init.gradle"
        init_gradle.write_text("\n".join(init_lines) + "\n", encoding="utf-8")
        yield [*tokens, "-I", str(init_gradle)]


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
    proj_cfg = config.projects.get(project)
    build_mode = (proj_cfg.build_mode if proj_cfg else ("maven_auto" if project == "trade_cloud" else "custom")).lower()

    # 非真实 Maven/Gradle 仓库（如单测里的临时 mock 仓库）平滑跳过
    has_pom = (repo_path / "pom.xml").exists()
    has_gradle = (repo_path / "gradlew").exists() or (repo_path / "build.gradle").exists()
    has_pkg = (repo_path / "package.json").exists()

    if not custom_cmd and build_mode != "maven_single" and not (has_pom or has_gradle or has_pkg):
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
    use_bq = bool(proj_cfg.use_build_queue) if proj_cfg else (project == "trade_cloud")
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
    base_tokens: List[str] = []
    expect_tests = False
    wrap_kind: Optional[str] = None

    if custom_cmd:
        tokens = _normalize_gradle_tokens(shlex.split(custom_cmd), repo_path)
        expect_tests = any("test" in t.lower() for t in tokens) or any(
            t.startswith("-Dtest=") for t in tokens
        )
        if tokens and tokens[0] == "mvn" and expect_tests and "-DskipTests=false" not in tokens:
            tokens.append("-DskipTests=false")
        kind = "test" if expect_tests else "build"
        base_tokens = tokens
        if tokens and (tokens[0] in ("mvn", "npm", "pnpm", "yarn", "./gradlew") or _is_gradle_command(tokens)):
            wrap_kind = kind
    elif build_mode == "maven_single":
        # print 的基线没有单测。按当前工作区（含新增未提交文件）判断，有测试时仍严格校验执行数。
        expect_tests = any((repo_path / "src/test/java").rglob("*.java"))
        base_tokens = ["mvn", "test", "-DskipTests=false"] if expect_tests else ["mvn", "compile"]
        wrap_kind = "test" if expect_tests else "build"
    elif build_mode == "maven_auto" and has_pom:
        changed_files = collect_branch_changed_files(repo_path, config.git.ignored_untracked)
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
        base_tokens = mvn_args
        wrap_kind = kind
    elif build_mode == "gradle" and has_gradle:
        tokens = _normalize_gradle_tokens(
            shlex.split(default_cmd or "./gradlew testDebugUnitTest"), repo_path
        )
        expect_tests = any("test" in t.lower() for t in tokens)
        base_tokens = tokens
        wrap_kind = "test" if expect_tests else "build"
    elif default_cmd:
        tokens = _normalize_gradle_tokens(shlex.split(default_cmd), repo_path)
        expect_tests = any("test" in t.lower() for t in tokens)
        base_tokens = tokens
        wrap_kind = "test" if expect_tests else "build"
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

    is_gradle = _is_gradle_command(base_tokens)
    run_env = _build_gate_env(proj_cfg, repo_path, is_gradle)

    log_file.parent.mkdir(parents=True, exist_ok=True)
    collected_lines: List[str] = []
    with _prepare_gradle_linux_compat(repo_path, base_tokens) as compat_tokens:
        run_cmd = _wrap_bq(compat_tokens, wrap_kind) if wrap_kind else compat_tokens
        cmd_display = " ".join(shlex.quote(x) for x in run_cmd)
        if trace_writer:
            trace_writer.emit("system", "开始执行确定性构建/单测门禁", cmd_display)

        with log_file.open("w", encoding="utf-8", buffering=1) as lf:
            lf.write(f"CMD: {cmd_display}\nCWD: {repo_path}\n")
            if is_gradle:
                lf.write(
                    f"ENV: JAVA_HOME={run_env.get('JAVA_HOME', '')} "
                    f"ANDROID_HOME={run_env.get('ANDROID_HOME', '')}\n"
                )
            lf.write(f"{'-' * 60}\n")
            proc = subprocess.Popen(
                run_cmd,
                cwd=str(repo_path),
                env=run_env,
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
                        "BUILD FAILED",
                        "> Task :",
                        "Tests run:",
                        "Running ",
                        "COMPILATION ERROR",
                        "Failed to execute",
                        "FAILURE:",
                        "LOCK",
                    )
                ):
                    trace_writer.emit("tool_use", ln[:240])
            proc.wait(timeout=900)
            rc = proc.returncode
            lf.write(f"\nEXIT={rc}\n")

    full_out = "\n".join(collected_lines)
    tail_slice = collected_lines[-70:]
    tail_set = set(tail_slice)
    earlier_err_lines = [
        ln
        for ln in collected_lines[:-70]
        if (
            "[ERROR]" in ln
            or "FAILURE" in ln
            or "error:" in ln
            or "Failed tests:" in ln
        )
        and ln not in tail_set
    ][:40]
    tail_out = (
        "=== 关键编译/单测错误摘录 ===\n"
        + "\n".join(earlier_err_lines)
        + "\n\n=== 构建输出尾段 ===\n"
        + "\n".join(tail_slice)
        if earlier_err_lines
        else "\n".join(tail_slice)
    )
    dur_ms = int((time.monotonic() - t0) * 1000)
    t_run, t_fail, t_err = parse_surefire_counts(full_out)
    if t_run == 0 and is_gradle:
        t_run, t_fail, t_err = parse_gradle_junit_counts(repo_path)

    block_info = parse_build_queue_resource_block(full_out, rc) if rc != 0 else None
    resource_blocked = block_info is not None
    holder_task_id = block_info[0] if block_info else ""
    holder_services = block_info[1] if block_info else ""

    passed = rc == 0
    reason = ""
    if resource_blocked:
        holder_desc = f"任务 #{holder_task_id}" if holder_task_id else "其他任务"
        svc_desc = f"（{holder_services}）" if holder_services else ""
        reason = (
            f"全局构建锁冲突：{holder_desc} 的本地服务{svc_desc}正在占用 RUN 租约（RUN 与 BUILD 互斥），"
            "本次未执行编译且不消耗自动修复轮次；请先停止占用的本地服务后再重跑构建单测"
        )
    elif rc != 0:
        reason = f"构建/单测退出码 {rc}"
    elif expect_tests and t_run == 0:
        passed = False
        reason = (
            "防假绿灯拦截：执行了 test 命令但未解析到任何已运行测试用例（Surefire / JUnit XML 计数为 0）"
        )
    elif t_fail > 0 or t_err > 0:
        passed = False
        reason = f"单测存在失败（Tests run={t_run}, Failures={t_fail}, Errors={t_err}）"

    if passed:
        summary = (
            f"编译与单测通过（Tests run={t_run}, Failures=0, Errors=0, 耗时 {dur_ms // 1000}s）"
            if expect_tests
            else f"编译通过（耗时 {dur_ms // 1000}s）"
        )
    elif resource_blocked:
        summary = reason
    else:
        summary = f"构建/单测未通过：{reason}"

    if trace_writer:
        trace_writer.emit("result" if passed else "error", summary)

    report = (
        "# 编译与单测硬门禁报告（BUILD_TEST）\n\n"
        f"- 结论：**{'PASS 通过' if passed else ('BLOCKED 资源锁占用' if resource_blocked else 'FAILED 未通过')}**\n"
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
        resource_blocked=resource_blocked,
        holder_task_id=holder_task_id,
        holder_services=holder_services,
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
    incomplete: List[str] = []
    for c in changed:
        if c["status"] == "??":
            fp = repo_path / c["path"]
            if not fp.is_file():
                continue
            if len(untracked_blocks) >= 8 or fp.stat().st_size >= 64_000:
                incomplete.append(c["path"])
            else:
                try:
                    body = fp.read_text(encoding="utf-8", errors="replace")
                    untracked_blocks.append(f"#### 新增文件 `{c['path']}`\n```\n{body[:6000]}\n```")
                    if len(body) > 6000:
                        incomplete.append(c["path"])
                except Exception:
                    incomplete.append(c["path"])
    if untracked_blocks:
        diff_parts.append("### 新增未跟踪文件\n" + "\n\n".join(untracked_blocks))

    combined = "\n\n".join(diff_parts)
    if len(combined) > max_chars:
        # 每个文件片段到下一片段开头为止，结尾落在截断点之后的都没有完整展示。
        marks = [(m.start(), m[1] or m[2]) for m in re.finditer(
            r"(?m)^(?:diff --git a/.+? b/(.+)|#### 新增文件 `(.+)`)$", combined)]
        ends = [start for start, _ in marks[1:]] + [len(combined)]
        incomplete += [path for (_, path), end in zip(marks, ends) if end > max_chars]
        combined = combined[:max_chars] + "\n\n...(diff 过长已截断)..."
    if incomplete:
        combined += "\n\n以下文件未完整展示，下结论前必须用只读工具逐个查看：\n" + "\n".join(
            f"- `{path}`" for path in dict.fromkeys(incomplete))

    return "\n".join(status_lines) or "（无未提交改动）", combined or "（无代码差异）"


_EMPTY_ISSUE_RE = re.compile(
    r"^[：:\-\s*]*[（(]?(?:无|暂无|没有|none|n/a|0\s*项|无阻断|无高风险|无问题|无建议)"
    r"(?:[）)]?\s*(?:[（(][^）)]*[）)])?)[。.;；\s]*$",
    re.IGNORECASE,
)


_REVIEW_SECTION_RE = re.compile(r"(?m)^##[ \t]+(?:需求覆盖对照|改动范围核对|代码审查问题清单)")


def _review_body(text: str) -> str:
    """去掉首个规定小节之前的总述。那里常复述上轮问题和标签，不是本轮问题清单。

    没有问题清单小节的旧报告或残缺报告仍全文解析，避免漏掉真实问题。
    """
    if not re.search(r"(?m)^##[ \t]+代码审查问题清单", text):
        return text
    return text[_REVIEW_SECTION_RE.search(text).start():]


def _clean_md_line(text: str) -> str:
    s = re.sub(r"\*\*(.+?)\*\*", r"\1", text or "")
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _review_conclusion(text: str) -> str:
    """兼容旧报告的显式结论。正文引用、格式损坏、互相矛盾的结论均不放行。"""
    declarations = set()
    for line in text.splitlines()[:15]:
        if line.strip().startswith("```"):
            break
        match = re.fullmatch(
            r"(?:(?:审查结论|结论|Verdict)\s*[:：]\s*)?(PASS_WITH_NOTES|NEEDS_FIX|PASS)(?:\s*[（(].*[）)])?",
            line.strip(" \t#*-").replace("`", "").replace("**", ""),
        )
        if match:
            declarations.add(match[1])
    if "```review-verdict" in text:
        verdict = _review_data(text).get("verdict")
        if verdict not in ("PASS", "PASS_WITH_NOTES", "NEEDS_FIX"):
            return ""
        declarations.add(verdict)
    return declarations.pop() if len(declarations) == 1 else ""


def _review_data(text: str) -> Dict[str, Any]:
    """读取报告末尾唯一的 review-verdict 代码块。缺失、重复或不是合法 JSON 对象时返回空字典。"""
    blocks = re.findall(r"(?ms)^```review-verdict[ \t]*\n(.*?)^```\s*\Z", text)
    if len(blocks) != 1 or text.count("```review-verdict") != 1:
        return {}
    try:
        value = json.loads(blocks[0])
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


REVIEW_LEVELS = ("P0", "P1", "P2", "需求缺失", "越界")
REVIEW_SOURCES = ("本次新增", "历史关联", "历史无关", "优化建议", "已确认")
_BLOCKING_LEVELS = ("P0", "需求缺失", "越界")


def _structured_verdict(declared: str, rows: Any) -> ReviewVerdict:
    """只按 issues 清单判断，不看正文。任何一项不合格式都停下，不猜测也不丢弃。"""
    counts = dict.fromkeys(REVIEW_LEVELS, 0)
    issues: List[str] = []
    related = 0
    bad = "" if declared else "首行结论与 review-verdict 不一致或无效"
    if not isinstance(rows, list):
        rows, bad = [], "issues 不是列表"
    # 按严重程度排，通知只展示前几条
    for level in REVIEW_LEVELS:
        for row in rows:
            if not isinstance(row, dict) or row.get("level") != level:
                continue
            title = _clean_md_line(str(row.get("title") or ""))
            source = row.get("source")
            if not title or source not in REVIEW_SOURCES:
                continue
            counts[level] += 1
            tag = f"[{level}] [{source}]"
            if source == "历史关联":
                related += 1
                tag = f"[{source}] [{level}]"  # 需人工决定，不能按 P2 默认不勾
            file = str(row.get("file") or "").strip()
            issues.append(f"{tag} {title[:180]}" + (f"（{file[:160]}）" if file else ""))
    if len(issues) != len(rows):
        bad = bad or f"issues 有 {len(rows) - len(issues)} 条缺少标题，或分级、来源不在约定范围"

    detail = f"P0={counts['P0']}, P1={counts['P1']}, P2={counts['P2']}"
    for label, number in (("需求缺失", counts["需求缺失"]), ("越界阻断", counts["越界"]), ("历史问题待确认", related)):
        if number:
            detail += f", {label}={number}"
    blocking = related or any(counts[level] for level in _BLOCKING_LEVELS)
    if bad:
        verdict = "NEEDS_FIX"
        summary = f"审查报告格式无效（{bad}），已暂停。请重跑审查或人工核对原报告。"
        issues.insert(0, summary)
    elif blocking or declared == "NEEDS_FIX":
        verdict = "NEEDS_FIX"
        summary = f"独立审查发现阻断问题（NEEDS_FIX: {detail}），已暂停等待你决策"
    elif issues or declared == "PASS_WITH_NOTES":
        verdict = "PASS_WITH_NOTES"
        summary = f"独立审查通过但有关注项（PASS_WITH_NOTES: {detail}）"
    else:
        verdict = "PASS"
        summary = f"独立审查通过（PASS: {detail}）"
    return ReviewVerdict(
        verdict=verdict,
        p0_count=counts["P0"],
        p1_count=counts["P1"],
        p2_count=counts["P2"],
        missing_req_count=counts["需求缺失"],
        scope_drift_count=counts["越界"],
        needs_decision=verdict == "NEEDS_FIX",
        summary=summary,
        issues=issues,
    )


def parse_review_verdict(markdown: str, *, require_issues: bool = False) -> ReviewVerdict:
    """读取审查结论。新报告只认 review-verdict 里的 issues，没有该字段的旧报告才扫描正文。

    require_issues 用于刚生成的报告，缺少清单时停下，不退回扫描正文。
    """
    txt = markdown or ""
    data = _review_data(txt)
    if "issues" in data:
        return _structured_verdict(_review_conclusion(txt), data["issues"])
    result = _scan_legacy_review(txt)
    if require_issues:
        result.verdict = "NEEDS_FIX"
        result.needs_decision = True
        result.summary = "审查报告末尾缺少可读取的问题清单，已暂停。请重跑审查或人工核对原报告。"
        result.issues.insert(0, result.summary)
    return result


def _scan_legacy_review(markdown: str) -> ReviewVerdict:
    """旧报告没有 issues 清单，只能从正文标签推断 P0/P1/P2、需求缺失和越界。

    同时兼容两种常见报告写法：
    1. 单行标签式：`- [P0 阻断] 空指针风险`
    2. 分组标题式：`**[P0 阻断]** 无。` / `**[P1 高风险]**\\n1. xxx\\n2. yyy`
    """
    txt = markdown or ""
    p0_items: List[str] = []
    p1_items: List[str] = []
    p2_items: List[str] = []
    missing_items: List[str] = []
    soft_deviation_items: List[str] = []
    hard_missing_count = 0
    drift_items: List[str] = []
    related_history: List[str] = []

    current_bucket: Optional[str] = None
    bucket_base_indent: Optional[int] = None
    in_code_block = False

    def _bucket_list(bucket: str) -> List[str]:
        if bucket == "P0":
            return p0_items
        if bucket == "P1":
            return p1_items
        return p2_items

    for raw_ln in _review_body(txt).splitlines():
        expanded_ln = raw_ln.expandtabs(2)
        indent = len(expanded_ln) - len(expanded_ln.lstrip(" "))
        s = raw_ln.strip()
        if s.startswith("```"):
            in_code_block = not in_code_block
            continue
        if in_code_block:
            continue

        # 1. 检测 [缺失] / [偏离] / [越界-阻断]（常见于表格或列表行）
        #    注：同行明确注明“已确认/可接受/不阻断/口径变更”的 [偏离] 属于受控口径调整，不计入阻断型缺失
        if "[缺失]" in s:
            cleaned = _clean_md_line(s.strip("|").replace("|", " | "))
            if cleaned:
                missing_items.append(f"[需求缺失/偏离] {cleaned[:180]}")
                hard_missing_count += 1
        elif "[偏离]" in s:
            if not re.search(
                r"可接受|已确认|产品确认|已拍板|不阻断|非阻断|无需修改|口径(?:已)?(?:变更|调整|统一)",
                s,
            ):
                cleaned = _clean_md_line(s.strip("|").replace("|", " | "))
                if cleaned:
                    soft_deviation_items.append(f"[需求缺失/偏离] {cleaned[:180]}")
        if "[越界-阻断]" in s:
            drift_pos = s.index("[越界-阻断]")
            after_drift = s[drift_pos + len("[越界-阻断]") :].lstrip("`*_：: \t-").strip()
            before_drift = s[:drift_pos]
            is_drift_negated = bool(
                re.search(
                    r"(?:无|没有|未发现|不存在|不含|非|0\s*[个项条])\s*(?:任何|明显)?[`*_「“\"'\s]*$",
                    before_drift,
                )
                or re.search(
                    r"(?:无越界(?:改动|项|文件)?|无计划外(?:改动|文件)|未发现越界)",
                    before_drift,
                )
                or (after_drift and _EMPTY_ISSUE_RE.match(after_drift))
            )
            if not is_drift_negated:
                cleaned = _clean_md_line(s.strip("|").replace("|", " | "))
                if cleaned:
                    drift_items.append(f"[越界-阻断] {cleaned[:180]}")

        if not s:
            continue

        # 只识别问题行的来源标签，避免引用历史结论或复述规则时误触发。
        related = re.match(r"^(?:[-*•]|\d+[.)、])?\s*[*`]*(?:\[P[012][^\]]*\][*` ]*)?\[历史关联\](.+)", s)
        if related:
            body = related[1].lstrip("*` ：:-")
            if body and not _EMPTY_ISSUE_RE.match(body):
                related_history.append(f"[历史关联] {_clean_md_line(body)[:180]}")

        # 2. 匹配带 [P0/P1/P2...] 标签的行
        m_tag = re.search(r"\[(P[012])[^\]]*\]", s, re.IGNORECASE)
        if m_tag:
            lvl = m_tag.group(1).upper()
            after = s[m_tag.end() :].lstrip("`*_：: \t-").strip()
            after_plain = after.strip("`").strip()
            if not after_plain:
                # 纯分组标题（如 `**[P1 高风险]**` 或 ``- **`[P2 建议]`**：``），后续列表项归入该分级
                current_bucket = lvl
                bucket_base_indent = None
            elif _EMPTY_ISSUE_RE.match(after_plain):
                # 明确写明“无”或“无（补充说明）”，计数为 0
                current_bucket = None
                bucket_base_indent = None
            else:
                # 同一行里直接写了具体问题描述（如 `- [P0 阻断] 空指针风险`）
                _bucket_list(lvl).append(f"[{lvl}] {_clean_md_line(after)[:180]}")
                current_bucket = None
                bucket_base_indent = None
            continue

        # 遇到新的 Markdown 标题、分隔线或独立粗体小节，结束当前分级分组
        if (
            s.startswith("#")
            or re.match(r"^[-*_]{3,}$", s)
            or (s.startswith("**") and ("说明" in s or "结论" in s or "总结" in s or "步骤" in s))
        ):
            current_bucket = None
            bucket_base_indent = None
            continue

        # 3. 处于分级标题分组下时，仅提取顶层编号/无序列表条目（跳过缩进二级子项如 现象/影响/建议）
        if current_bucket:
            m_item = re.match(r"^(?:\d+[.)、]|[-*•])\s+(.+)$", s)
            if m_item:
                if bucket_base_indent is None:
                    bucket_base_indent = indent
                if indent > bucket_base_indent:
                    continue
                body = m_item.group(1).strip()
                if body and not _EMPTY_ISSUE_RE.match(body):
                    _bucket_list(current_bucket).append(
                        f"[{current_bucket}] {_clean_md_line(body)[:180]}"
                    )
            elif _EMPTY_ISSUE_RE.match(s):
                current_bucket = None
                bucket_base_indent = None
            elif indent == 0 and (
                _bucket_list(current_bucket) or s.endswith(("：", ":"))
            ):
                # 顶格普通过渡段落（如「建议的后续步骤，...：」），结束当前分级，避免把后续列表吃进 P2
                current_bucket = None
                bucket_base_indent = None

    p0 = len(p0_items)
    p1 = len(p1_items)
    p2 = len(p2_items)
    scope_drift = len(drift_items)

    declared = _review_conclusion(txt)
    has_needs_fix = declared == "NEEDS_FIX"
    has_notes = declared == "PASS_WITH_NOTES"
    has_explicit_pass = declared in ("PASS", "PASS_WITH_NOTES")

    # 若报告顶部明确给出了 PASS / PASS_WITH_NOTES 且无硬性 [缺失]、P0、越界阻断，
    # 说明正文中的 [偏离] 已被审查员判定为可放行关注项，不再强行篡改为 NEEDS_FIX 死循环阻断
    if soft_deviation_items:
        if has_explicit_pass and p0 == 0 and hard_missing_count == 0 and scope_drift == 0:
            has_notes = True
        else:
            missing_items.extend(soft_deviation_items)

    missing_req = len(missing_items)
    issues = [*p0_items, *drift_items, *missing_items, *p1_items, *p2_items]
    issues.extend(item for item in related_history if not any(item in issue for issue in issues))

    drift_tail = ""
    if missing_req or scope_drift:
        drift_tail = f", 需求缺失/偏离={missing_req}, 越界阻断={scope_drift}"
    if related_history:
        drift_tail += f", 历史问题待确认={len(related_history)}"

    if p0 > 0 or missing_req > 0 or scope_drift > 0 or related_history or has_needs_fix:
        verdict = "NEEDS_FIX"
        needs_decision = True
        summary = f"独立审查发现阻断问题（NEEDS_FIX: P0={p0}, P1={p1}, P2={p2}{drift_tail}），已暂停等待你决策"
    elif not declared:
        verdict = "NEEDS_FIX"
        needs_decision = True
        summary = "审查结论缺失、冲突或格式无效，已暂停。请重跑审查或人工核对原报告。"
        issues.insert(0, summary)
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
        issues=issues,
    )


def snapshot_dirty_fingerprint(repo_path: Path, ignored_untracked: List[str]) -> List[str]:
    """只读阶段前后比对工作区快照，防止只读引擎误改业务代码。"""
    live = inspect_repo(repo_path, ignored_untracked)
    return sorted(live.get("dirty_files") or [])


def query_build_queue_status(config: AppConfig) -> Optional[Dict[str, Any]]:
    """0 额度只读查询全局 build-queue.sh status JSON；未配置或不可用时返回 None。"""
    raw_script = (config.paths.build_queue_script or "").strip()
    if not raw_script:
        return None
    script = Path(os.path.expanduser(raw_script))
    if not script.is_file():
        return None
    try:
        proc = subprocess.run(
            ["bash", str(script), "status"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if proc.returncode != 0:
            return None
        out = (proc.stdout or "").strip()
        if out == "build-queue: idle":  # 空闲时脚本输出这句文本而不是 JSON
            return {"mode": "idle"}
        data = json.loads(out or "{}")
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _extract_shell_script_path(raw_cmd: str) -> Optional[Path]:
    """从配置路径或命令串（如 'bash /path/to/trade-cloud-local.sh start'）中提取存在的 .sh 脚本路径。"""
    s = (raw_cmd or "").strip()
    if not s:
        return None
    direct = Path(os.path.expanduser(s))
    if direct.is_file():
        return direct
    for tok in shlex.split(s):
        if tok.endswith(".sh"):
            cand = Path(os.path.expanduser(tok))
            if cand.is_file():
                return cand
    return None


def _parse_env_kv_file(path: Path) -> Dict[str, str]:
    kv: Dict[str, str] = {}
    try:
        text = path.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return kv
    for ln in text.splitlines():
        s = ln.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        kv[k.strip()] = v.strip().strip("'\"")
    return kv


def _same_root(raw: str, target_root: str) -> bool:
    try:
        return bool(raw) and str(Path(raw).resolve()) == target_root
    except OSError:
        return raw.rstrip("/") == target_root.rstrip("/")


def _queue_task_ids_of_repo(status: Dict[str, Any], target_root: str) -> List[str]:
    """协调器里归属该仓库的本地服务任务号。"""
    unit_by_name = {
        str(u["unit"]): str(u["task_id"])
        for u in status.get("active_units") or []
        if isinstance(u, dict) and u.get("unit") and u.get("task_id")
    }
    ids: List[str] = []
    for res in status.get("reservations") or []:
        if not isinstance(res, dict) or not _same_root(str(res.get("workdir") or "").strip(), target_root):
            continue
        for unit_name in res.get("units") or []:
            u_str = str(unit_name)
            m_u = re.match(r"^trade-task-(.+)-(?:gateway|lms|logistics)\.service$", u_str)
            tid = unit_by_name.get(u_str, "") or (m_u.group(1) if m_u else "")
            if tid and tid not in ids:
                ids.append(tid)
    return ids


def _cps_task_ids_of_repo(status: Dict[str, Any], target_root: str) -> List[str]:
    """该仓库里仍在运行的 CPS 任务号。

    CPS 由 trade-cps-local.sh 单独启动，既不登记租约也没有状态文件，但协调器会把它算作占用 RUN。
    归属按启动命令里的 war 路径判断，读不到进程信息时不认领，避免误停别的仓库。
    """
    ids: List[str] = []
    for unit in status.get("active_units") or []:
        if not isinstance(unit, dict):
            continue
        matched = re.fullmatch(r"trade-task-(.+)-cps\.service", str(unit.get("unit") or ""))
        if not matched:
            continue
        try:
            argv = Path(f"/proc/{int(unit['pid'])}/cmdline").read_bytes().decode("utf-8", "replace").split("\0")
            owned = any(a.endswith(".war") and Path(a).resolve().is_relative_to(target_root) for a in argv)
        except (OSError, KeyError, TypeError, ValueError):
            continue
        if owned and matched[1] not in ids:
            ids.append(matched[1])
    return ids


def foreign_queue_holder(status: Dict[str, Any], repo_paths: List[Path]) -> str:
    """其他任务正占用全局 RUN 或 BUILD 锁时返回可读说明，空闲或只有本任务仓库的服务时返回空串。"""
    mode = str(status.get("mode") or "")
    if mode == "build":
        return f"{status.get('task_id') or '其他任务'} 的编译"
    if mode != "run":
        return ""
    own = {
        tid
        for root in repo_paths
        for find in (_queue_task_ids_of_repo, _cps_task_ids_of_repo)
        for tid in find(status, str(root.resolve()))
    }
    others = [str(t) for t in status.get("task_ids") or [] if str(t) not in own]
    if not others:
        return ""
    units = [
        str(u.get("unit"))
        for u in status.get("active_units") or []
        if isinstance(u, dict) and str(u.get("task_id") or "") in others
    ]
    return f"{'、'.join(others)} 的本地服务" + (f"（{'、'.join(units)}）" if units else "")


def _running_service_state_files(status: Dict[str, Any]) -> List[Path]:
    """状态文件和服务日志放在同一目录，从运行中进程的标准输出反查，日志目录换到哪里都能找到。"""
    files: List[Path] = []
    for unit in status.get("active_units") or []:
        try:
            log_file = Path(os.readlink(f"/proc/{int(unit['pid'])}/fd/1"))
        except (OSError, KeyError, TypeError, ValueError):
            continue
        state_file = log_file.parent / "wsl-runtime-state.env"
        if state_file not in files and state_file.is_file():
            files.append(state_file)
    return files


# 停止脚本按 Gateway、LMS、Logistics 顺序逐个停，三者的 TimeoutStopSec 是 45、90、90 秒，合计 225 秒。
# 等待时间必须更长，否则 LMS 停得慢时脚本被中途杀掉，后面的服务残留并继续占用 RUN 锁。
LOCAL_SERVICES_STOP_TIMEOUT_SEC = 240
# CPS 单独一个服务，TimeoutStopSec 是 90 秒。
LOCAL_CPS_STOP_TIMEOUT_SEC = 105


def stop_task_local_services(
    config: AppConfig,
    *,
    task: Dict[str, Any],
    repo_path: Path,
    runtime_log_root: Optional[Path] = None,
    failures: Optional[List[str]] = None,
) -> List[str]:
    """离开自测阶段时确定性停止【归属当前任务仓库槽位 repo_path】的受管本地服务，释放全局 RUN 租约。
    严格校验 workdir / TRADE_ROOT == repo_path.resolve()，绝不误停其他仓库槽位的服务。
    没停掉时把原因追加到 failures，由调用方提示。
    """
    if not repo_path or not repo_path.exists():
        return []
    target_root = str(repo_path.resolve())
    proj_name = str(task.get("project") or "")
    proj_cfg = config.projects.get(proj_name)

    script_path = (
        _extract_shell_script_path(proj_cfg.local_start_script if proj_cfg else "")
        or _extract_shell_script_path(config.paths.trade_cloud_local_script)
    )
    if script_path is None and proj_name == "trade_cloud":
        default_tc = Path("/mnt/d/agent/scripts/wsl2/trade-cloud/trade-cloud-local.sh")
        if default_tc.is_file():
            script_path = default_tc
    if script_path is None:
        return []

    # 来源 1：运行状态文件中的精确 TRADE_ROOT 映射。自测可能用 TRADE_LOG_ROOT 换到任意目录，
    # 停止时必须带上同一个目录，否则脚本会读到别的仓库留下的旧状态而拒绝执行。
    st = query_build_queue_status(config)
    log_root = runtime_log_root or Path(
        os.environ.get("TRADE_LOG_ROOT", "/mnt/d/agent/logs/trade-cloud")
    )
    state_files = [
        *sorted(log_root.glob("task-*/wsl-runtime-state.env")),
        *sorted(log_root.glob("*/task-*/wsl-runtime-state.env")),
        *_running_service_state_files(st or {}),
    ]
    targets: List[Tuple[str, Path]] = []
    for state_file in state_files:
        kv = _parse_env_kv_file(state_file)
        target = (kv.get("TASK_ID", ""), state_file.parent.parent)
        if target[0] and target not in targets and _same_root(kv.get("TRADE_ROOT", ""), target_root):
            targets.append(target)

    # 来源 2：build-queue.sh status 中登记、但没有找到状态文件的服务
    for tid in _queue_task_ids_of_repo(st or {}, target_root):
        if tid not in [t for t, _ in targets]:
            targets.append((tid, log_root))

    stopped: List[str] = []
    errors: List[str] = []
    for tid, root in targets:
        try:
            proc = subprocess.run(
                [
                    "bash",
                    str(script_path),
                    "stop",
                    "--trade-root",
                    target_root,
                    "--task-id",
                    tid,
                ],
                capture_output=True,
                text=True,
                timeout=LOCAL_SERVICES_STOP_TIMEOUT_SEC,
                env={**os.environ, "TRADE_LOG_ROOT": str(root)},
            )
        except (OSError, subprocess.SubprocessError) as exc:
            errors.append(f"{tid}：{str(exc)[-200:]}")
            continue
        out = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
        label = f"{script_path.name}(task={tid})"
        if proc.returncode != 0:
            errors.append(f"{tid}：{out[-200:] or f'退出码 {proc.returncode}'}")
        elif "NOT_RUNNING" not in out and label not in stopped:
            stopped.append(label)

    # 主脚本不管 CPS，要用它自己的脚本停
    cps_script = script_path.with_name("trade-cps-local.sh")
    cps_ids = _cps_task_ids_of_repo(st or {}, target_root)
    for tid in cps_ids:
        try:
            proc = subprocess.run(
                ["bash", str(cps_script), "stop", "--trade-root", target_root, "--task-id", tid],
                capture_output=True,
                text=True,
                timeout=LOCAL_CPS_STOP_TIMEOUT_SEC,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            errors.append(f"{tid} CPS：{str(exc)[-200:]}")
            continue
        if proc.returncode != 0:
            out = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
            errors.append(f"{tid} CPS：{out[-200:] or f'退出码 {proc.returncode}'}")
        else:
            stopped.append(f"{cps_script.name}(task={tid})")

    # 以协调器回读为准：锁已释放就不算失败，查不到状态时才按脚本结果判断
    if failures is not None and (targets or cps_ids):
        after = query_build_queue_status(config)
        held = list(dict.fromkeys([
            *_queue_task_ids_of_repo(after or {}, target_root),
            *_cps_task_ids_of_repo(after or {}, target_root),
        ]))
        if held:
            failures.append(f"{'、'.join(held)} 的本地服务仍占用 RUN 锁。{'；'.join(errors)}")
        elif after is None:
            failures.extend(errors)
    return stopped
