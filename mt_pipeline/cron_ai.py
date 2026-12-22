"""定时任务单条 AI 助手：分析给建议 → 人工编辑确认 → AI 执行改动并做无副作用自测 → diff + 一键回滚。

边界（用户 2026-12-16 确认）：
1. AI 只能改：crontab 工作副本（结束后由本模块校验并经 CronAdmin.apply 安装，带备份 / base_hash）
   + 用户确认的脚本文件清单（默认取命令里引用的脚本）；执行前逐个备份，可一键回滚。
2. 自测只做无副作用检查（语法检查、读代码和日志）；需要真跑的写进报告，由用户点「立即执行」。
3. 分析用只读引擎（cron_admin.ai），执行用 cron_admin.ai_exec（claude 时以工具白名单限制 Bash）。
4. 同一时间只允许一个执行任务；引擎调用可注入，测试不调真实 AI CLI。
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import threading
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from .config import DEFAULT_CRON_EXEC_TOOLS, AppConfig, StageEngineConfig
from .cron_admin import (
    PROJECT_ROOT,
    CronAdmin,
    CronAdminError,
    CronConflictError,
    CronLine,
    _strip_comment,
    change_warnings,
    comment_block_start,
    expand_home,
    extract_log_paths,
    make_diff,
    normalize_text,
    parse_crontab,
    parse_env,
    text_hash,
    validate_new_text,
)
from .codex_cli import CodexStream
from .engines import _clean_engine_env, _extract_engine_text, build_engine_command, engine_stdin, parse_stream_line

MAX_FILE_BYTES = 1024 * 1024
MAX_FILES = 10
MAX_LOG_LINES = 300
FILES_BLOCK_RE = re.compile(r"```files[ \t]*\r?\n([\s\S]*?)```", re.IGNORECASE)

AnalyzeRunner = Callable[[StageEngineConfig, str, Path, List[Path]], str]
ExecRunner = Callable[..., Tuple[int, str]]


# ---------------------------------------------------------------------------
# 文件范围
# ---------------------------------------------------------------------------


def _is_text_file(path: Path) -> bool:
    try:
        if path.stat().st_size > MAX_FILE_BYTES:
            return False
        with path.open("rb") as f:
            head = f.read(4096)
    except OSError:
        return False
    return not head.startswith(b"\x7fELF") and b"\x00" not in head


def check_target_file(raw: str, home: str, extra_roots: Tuple[str, ...] = ()) -> Tuple[Optional[Path], str]:
    """校验一个可修改文件：必须是 HOME（或配置的额外目录）下已存在的文本文件（不允许新建、不允许系统目录）。"""
    p = expand_home((raw or "").strip().strip("'\""), home)
    if not p:
        return None, ""
    if not p.startswith("/"):
        return None, f"不是绝对路径：{raw}"
    path = Path(p)
    if not path.is_file():
        return None, f"文件不存在（不允许新建）：{raw}"
    resolved = path.resolve()
    rs = str(resolved)
    roots = [str(Path(r).expanduser().resolve()) for r in (home, *extra_roots) if r]
    if not any(rs.startswith(r.rstrip("/") + "/") for r in roots):
        return None, f"不在允许的目录下（HOME 或 cron_admin.ai_allowed_roots）：{raw}"
    if not _is_text_file(resolved):
        return None, f"不是文本文件或超过 1MB：{raw}"
    return resolved, ""


def referenced_scripts(command: str, home: str, extra_roots: Tuple[str, ...] = ()) -> List[str]:
    """命令里引用的脚本文件（解析软链；跳过解释器/系统程序/日志文件）。"""
    logs = set(extract_log_paths(command, home))
    out: List[str] = []
    for tok in re.split(r"[\s;|&]+", command or ""):
        tok = tok.strip("'\"")
        if not tok or tok.startswith(("-", ">", "<")):
            continue
        p = expand_home(tok, home)
        if not p.startswith("/") or p in logs:
            continue
        resolved, err = check_target_file(p, home, extra_roots)
        if resolved and not err and str(resolved) not in out:
            out.append(str(resolved))
    return out


def _dir_listing(dirs: List[Path]) -> Dict[str, Tuple[float, int]]:
    out: Dict[str, Tuple[float, int]] = {}
    for d in dirs:
        try:
            for entry in os.scandir(d):
                if entry.is_file(follow_symlinks=False):
                    st = entry.stat(follow_symlinks=False)
                    out[entry.path] = (st.st_mtime, st.st_size)
        except OSError:
            continue
    return out


# ---------------------------------------------------------------------------
# 提示词
# ---------------------------------------------------------------------------


def _job_context(lines: List[CronLine], line: Optional[int]) -> Tuple[str, str]:
    if line is None:
        return "（新增一条任务）", ""
    ln = lines[line]
    start = comment_block_start(lines, line)
    comments = [_strip_comment(lines[k].raw) for k in range(start, line)]
    head = f"第 {line + 1} 行{'（当前已暂停）' if ln.paused else ''}：`{ln.raw}`"
    return head, "\n".join(comments)


def build_analyze_prompt(crontab: str, lines: List[CronLine], line: Optional[int], scripts: List[str], request: str) -> str:
    head, comments = _job_context(lines, line)
    script_text = "\n".join(f"- {s}" for s in scripts) or "- （无）"
    return (
        "你是 Linux crontab 定时任务助手。现在只做分析：不要修改任何文件、不要运行任何命令，只读查看文件。\n\n"
        "当前用户 crontab 全文：\n```crontab\n" + crontab + "```\n\n"
        "目标任务：" + head + "\n"
        + ("用途注释：\n" + comments + "\n" if comments else "")
        + "命令里引用的脚本（可读取查看）：\n" + script_text + "\n\n"
        "用户需求：" + request.strip() + "\n\n"
        "请输出给人看的执行计划（中文，40 行以内；用户会编辑后交给执行 AI 照做）：\n"
        "## 需求理解\n"
        "## 改动方案\n"
        "- crontab：这一行改成什么（给出完整新行），或写“不改”\n"
        "- 脚本：改哪个文件的哪里、怎么改；不需要就写“不改”\n"
        "## 自测方案\n"
        "只能列无副作用的检查（bash -n、python3 -m py_compile、shellcheck、读代码和日志）；"
        "需要真跑脚本才能验证的，写出命令留给用户手动点「立即执行」。\n"
        "## 风险与副作用\n\n"
        "最后输出一个 ```files 代码块，每行一个需要修改的已存在文件的绝对路径（不含 crontab；不需要改脚本就留空）。\n"
    )


def build_exec_prompt(
    *, request: str, plan: str, work_crontab: Path, files: List[str], lines: List[CronLine], line: Optional[int]
) -> str:
    head, _ = _job_context(lines, line)
    target = (
        "在工作副本末尾新增一条任务，上方加一行中文 # 注释说明用途"
        if line is None
        else head
    )
    file_list = "\n".join(f"{i + 2}. {f}" for i, f in enumerate(files))
    return (
        "你是 Linux crontab 定时任务执行助手。请严格按下面「已确认的执行计划」完成改动并自测。\n\n"
        "用户需求：" + request.strip() + "\n\n"
        "已确认的执行计划（用户已审阅编辑，以此为准）：\n" + plan.strip() + "\n\n"
        "可修改的文件（只能改这些）：\n"
        f"1. crontab 工作副本：{work_crontab} —— 这是当前 crontab 的副本，crontab 改动只改它；"
        "你结束后系统会校验并安装，不要运行 crontab 命令。\n"
        + (file_list + "\n" if file_list else "")
        + "目标任务：" + target + "\n\n"
        "硬性规则：\n"
        "- 不得修改上面列表以外的文件，不得新建文件。\n"
        "- 不得运行任务脚本本身，不得运行任何会发消息、弹窗、写数据库、访问外部服务的命令。\n"
        "- 自测只能做无副作用检查：bash -n / python3 -m py_compile / shellcheck、读代码和日志。\n"
        "- crontab 工作副本里除目标任务外的行（环境变量、注释、其他任务）逐字保留。\n\n"
        "结束时输出中文报告：\n"
        "## 改动内容\n"
        "## 自测结果（逐项：检查命令 → 结果）\n"
        "## 需要你手动验证（如需真跑，写出命令；没有就写“无”）\n"
    )


# ---------------------------------------------------------------------------
# 默认引擎调用
# ---------------------------------------------------------------------------


def default_analyze_runner(engine_cfg: StageEngineConfig, prompt: str, cwd: Path, add_dirs: List[Path]) -> str:
    if (engine_cfg.engine or "").strip().lower() == "mock":
        return "## 需求理解\nmock 引擎：不做改动。\n\n```files\n```\n"
    cmd_info = build_engine_command(engine_cfg, prompt=prompt, cwd=cwd, add_dirs=add_dirs)
    try:
        with engine_stdin(cmd_info.engine, prompt) as stdin:
            r = subprocess.run(
                cmd_info.cmd, cwd=str(cwd), env=_clean_engine_env(), stdin=stdin, capture_output=True, text=True,
                timeout=max(30, int(engine_cfg.timeout_sec or 240)),
            )
    except FileNotFoundError as exc:
        raise CronAdminError(f"未找到引擎可执行文件: {cmd_info.cmd[0]}") from exc
    except subprocess.TimeoutExpired as exc:
        raise CronAdminError(f"AI 分析超时（{engine_cfg.timeout_sec}s）") from exc
    text = _extract_engine_text(cmd_info.engine, r.stdout)
    if cmd_info.engine == "codex" and (r.returncode or not text):
        raise CronAdminError("Codex 分析失败或未返回完整报告")
    if r.returncode != 0 and not text.strip():
        raise CronAdminError(f"AI 引擎退出码 {r.returncode}: {(r.stderr or '').strip()[-400:]}")
    return text


def default_exec_runner(
    engine_cfg: StageEngineConfig,
    prompt: str,
    cwd: Path,
    add_dirs: List[Path],
    on_line: Callable[[str], None],
    log_path: Path,
) -> Tuple[int, str]:
    eng = (engine_cfg.engine or "").strip().lower()
    if eng == "mock":
        on_line("[mock] 不做改动")
        return 0, "## 改动内容\nmock 引擎：未改动。\n## 自测结果\n无\n## 需要你手动验证\n无\n"
    cmd_info = build_engine_command(engine_cfg, prompt=prompt, cwd=cwd, add_dirs=add_dirs)
    timeout = max(60, int(engine_cfg.timeout_sec or 900))
    max_tools = int(engine_cfg.max_tool_calls or 0)
    final_text = ""
    raw_out: List[str] = []
    codex = CodexStream() if eng == "codex" else None
    tool_calls = 0
    try:
        with engine_stdin(cmd_info.engine, prompt) as stdin:
            proc = subprocess.Popen(
                cmd_info.cmd, cwd=str(cwd), env=_clean_engine_env(), stdin=stdin, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, text=True, bufsize=1,
            )
    except FileNotFoundError as exc:
        raise CronAdminError(f"未找到引擎可执行文件: {cmd_info.cmd[0]}") from exc

    killed = {"reason": ""}

    def _kill(reason: str) -> None:
        if proc.poll() is None:
            killed["reason"] = reason
            proc.kill()

    timer = threading.Timer(timeout, lambda: _kill(f"超时（{timeout}s）已终止"))
    timer.start()
    try:
        with log_path.open("w", encoding="utf-8") as lf:
            lf.write(f"$ {cmd_info.display}\n")
            assert proc.stdout is not None
            for line in proc.stdout:
                parsed = parse_stream_line(cmd_info.engine, line, codex)
                if codex:
                    if parsed.get("log_line"):
                        lf.write(parsed["log_line"] + "\n")
                else:
                    lf.write(line)
                    raw_out.append(line)
                if parsed.get("final_text"):
                    final_text = str(parsed["final_text"])
                if parsed.get("trace_kind") == "tool_use":
                    tool_calls += 1
                    if max_tools and tool_calls > max_tools:
                        _kill(f"工具调用超过 {max_tools} 次已终止")
                msg = parsed.get("log_line")
                if msg:
                    on_line(str(msg))
        rc = proc.wait()
    finally:
        timer.cancel()
    if codex and not killed["reason"] and (rc or codex.failure(rc)):
        return rc or 1, codex.failure(rc) or "Codex 执行失败"
    if not final_text:
        final_text = _extract_engine_text(cmd_info.engine, "".join(raw_out))
    if killed["reason"]:
        on_line(f"[终止] {killed['reason']}")
        return (rc if rc else -9), final_text + f"\n\n> ⚠️ {killed['reason']}"
    return rc, final_text


# ---------------------------------------------------------------------------
# 服务
# ---------------------------------------------------------------------------


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class CronAiAssistant:
    def __init__(
        self,
        *,
        admin: CronAdmin,
        run_root: Path,
        analyze_engine: StageEngineConfig,
        exec_engine: StageEngineConfig,
        analyze_runner: Optional[AnalyzeRunner] = None,
        exec_runner: Optional[ExecRunner] = None,
        allowed_roots: Tuple[str, ...] = (),
    ) -> None:
        self.allowed_roots = tuple(allowed_roots)
        self.admin = admin
        self.run_root = Path(run_root)
        # 配置里只写了部分字段时 allowed_tools 会是空，必须回落到本场景的白名单，而不是引擎默认的全量工具
        if not (analyze_engine.allowed_tools or "").strip():
            analyze_engine = analyze_engine.model_copy(update={"allowed_tools": "Read,Grep,Glob"})
        if not (exec_engine.allowed_tools or "").strip():
            exec_engine = exec_engine.model_copy(update={"allowed_tools": DEFAULT_CRON_EXEC_TOOLS})
        self.analyze_engine = analyze_engine
        self.exec_engine = exec_engine
        self.analyze_runner = analyze_runner or default_analyze_runner
        self.exec_runner = exec_runner or default_exec_runner
        self._lock = threading.Lock()
        self._jobs: Dict[str, Dict[str, Any]] = {}
        self._threads: Dict[str, threading.Thread] = {}

    @classmethod
    def from_config(cls, cfg: AppConfig, admin: CronAdmin) -> "CronAiAssistant":
        c = cfg.cron_admin
        root = Path(os.path.expanduser(c.ai_run_dir))
        if not root.is_absolute():
            root = PROJECT_ROOT / root
        return cls(
            admin=admin, run_root=root, analyze_engine=c.ai, exec_engine=c.ai_exec,
            allowed_roots=tuple(c.ai_allowed_roots),
        )

    @staticmethod
    def _engine_label(cfg: StageEngineConfig) -> Dict[str, str]:
        return {"engine": cfg.engine, "model": cfg.model, "effort": cfg.effort}

    def info(self) -> Dict[str, Any]:
        return {"analyze": self._engine_label(self.analyze_engine), "exec": self._engine_label(self.exec_engine)}

    # ---- 公共校验 ----
    def _load(self, base_hash: str, line: Optional[int]) -> Tuple[str, List[CronLine], str]:
        current = self.admin._read_checked(base_hash)
        lines = parse_crontab(current)
        if line is not None and (not (0 <= line < len(lines)) or lines[line].kind != "job"):
            raise ValueError(f"第 {line + 1} 行不是定时任务，请刷新后重试")
        home = parse_env(lines).get("HOME") or os.path.expanduser("~")
        return current, lines, home

    # ---- 分析 ----
    def analyze(self, base_hash: str, line: Optional[int], request: str) -> Dict[str, Any]:
        request = (request or "").strip()
        if not request:
            raise ValueError("请先描述你想怎么改")
        if len(request) > 2000:
            raise ValueError("描述太长（上限 2000 字）")
        current, lines, home = self._load(base_hash, line)
        scripts = referenced_scripts(lines[line].command, home, self.allowed_roots) if line is not None else []
        add_dirs = sorted({Path(s).parent for s in scripts}, key=str)
        self.run_root.mkdir(parents=True, exist_ok=True)
        text = self.analyze_runner(
            self.analyze_engine, build_analyze_prompt(current, lines, line, scripts, request), self.run_root, add_dirs
        )
        files = list(scripts)
        warnings: List[str] = []
        m = list(FILES_BLOCK_RE.finditer(text or ""))
        if m:
            for raw in m[-1].group(1).splitlines():
                if not raw.strip():
                    continue
                resolved, err = check_target_file(raw, home, self.allowed_roots)
                if err:
                    warnings.append(f"AI 建议的文件被忽略：{err}")
                elif str(resolved) not in files:
                    files.append(str(resolved))
        plan = FILES_BLOCK_RE.sub("", text or "").strip()
        return {
            "base_hash": text_hash(current),
            "line": line,
            "plan": plan,
            "files": files,
            "referenced": scripts,
            "warnings": warnings,
            "engine": self._engine_label(self.analyze_engine),
        }

    # ---- 执行 ----
    def _save(self, job: Dict[str, Any]) -> None:
        run_dir = Path(job["run_dir"])
        run_dir.mkdir(parents=True, exist_ok=True)
        tmp = run_dir / "state.json.tmp"
        tmp.write_text(json.dumps(job, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(run_dir / "state.json")

    def _update(self, job_id: str, **fields: Any) -> None:
        with self._lock:
            job = self._jobs[job_id]
            job.update(fields)
            self._save(job)

    def _append_log(self, job_id: str, msg: str) -> None:
        with self._lock:
            job = self._jobs[job_id]
            job["log_lines"].append(f"[{_now()}] {msg[:400]}")
            if len(job["log_lines"]) > MAX_LOG_LINES:
                job["log_lines"] = job["log_lines"][-MAX_LOG_LINES:]

    def execute(
        self, base_hash: str, line: Optional[int], request: str, plan: str, files: List[str]
    ) -> Dict[str, Any]:
        plan = (plan or "").strip()
        if not plan:
            raise ValueError("执行计划不能为空")
        if len(plan) > 8000:
            raise ValueError("执行计划太长（上限 8000 字）")
        current, lines, home = self._load(base_hash, line)
        targets: List[str] = []
        for raw in files or []:
            if not str(raw).strip():
                continue
            resolved, err = check_target_file(str(raw), home, self.allowed_roots)
            if err:
                raise ValueError(err)
            if str(resolved) not in targets:
                targets.append(str(resolved))
        if len(targets) > MAX_FILES:
            raise ValueError(f"可修改文件最多 {MAX_FILES} 个")

        with self._lock:
            busy = [j for j in self._jobs.values() if j["status"] == "running"]
            if busy:
                raise CronConflictError(f"已有 AI 执行任务在跑（{busy[0]['title']}），请等它结束")
            job_id = datetime.now().strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:6]
            run_dir = self.run_root / job_id
            title = self.admin.describe_title(current, line) if line is not None else "新增任务"
            job: Dict[str, Any] = {
                "id": job_id,
                "status": "running",
                "created_at": _now(),
                "finished_at": "",
                "line": line,
                "title": title,
                "request": request,
                "plan": plan,
                "files": targets,
                "base_hash": text_hash(current),
                "run_dir": str(run_dir),
                "engine": self._engine_label(self.exec_engine),
                "log_lines": [],
                "report": "",
                "exit_code": None,
                "crontab": {"changed": False, "applied": False, "diff": "", "error": "", "warnings": []},
                "file_diffs": [],
                "extra_changes": [],
                "error": "",
                "rollback": None,
            }
            self._jobs[job_id] = job

        # 备份：crontab 原文 + 每个可修改文件
        backup_dir = run_dir / "backup"
        backup_dir.mkdir(parents=True, exist_ok=True)
        (backup_dir / "crontab.txt").write_text(current, encoding="utf-8")
        manifest = []
        for i, f in enumerate(targets):
            dst = backup_dir / f"{i:02d}-{Path(f).name}"
            shutil.copy2(f, dst)
            manifest.append({"path": f, "backup": str(dst)})
        job["backup_manifest"] = manifest
        work_crontab = run_dir / "crontab.txt"
        work_crontab.write_text(current, encoding="utf-8")
        self._save(job)

        prompt = build_exec_prompt(
            request=request, plan=plan, work_crontab=work_crontab, files=targets, lines=lines, line=line
        )
        (run_dir / "prompt.md").write_text(prompt, encoding="utf-8")
        t = threading.Thread(
            target=self._run_job, args=(job_id, prompt, current, work_crontab), daemon=True, name=f"cron-ai-{job_id}"
        )
        self._threads[job_id] = t
        t.start()
        return self.get_job(job_id)

    def _run_job(self, job_id: str, prompt: str, base_text: str, work_crontab: Path) -> None:
        job = self._jobs[job_id]
        run_dir = Path(job["run_dir"])
        watch_dirs = sorted({Path(f).parent for f in job["files"]}, key=str)
        before = _dir_listing(watch_dirs)
        self._append_log(job_id, f"开始执行（{job['engine']['engine']} / {job['engine']['model'] or 'default'}）")
        try:
            rc, report = self.exec_runner(
                self.exec_engine, prompt, run_dir, watch_dirs,
                lambda msg: self._append_log(job_id, msg), run_dir / "engine.log",
            )
        except Exception as exc:  # noqa: BLE001 - 引擎异常也要落状态，保留回滚能力
            rc, report = -1, ""
            self._update(job_id, error=f"AI 执行异常：{exc}")
        self._append_log(job_id, f"AI 结束，退出码 {rc}，开始校验改动")

        # 脚本 diff
        file_diffs = []
        for item in job.get("backup_manifest", []):
            old = Path(item["backup"]).read_text(encoding="utf-8", errors="replace")
            try:
                new = Path(item["path"]).read_text(encoding="utf-8", errors="replace")
            except OSError as exc:
                new = ""
                self._append_log(job_id, f"读取 {item['path']} 失败：{exc}")
            file_diffs.append({
                "path": item["path"],
                "changed": old != new,
                "diff": make_diff(old, new).replace("当前 crontab", "改前").replace("修改后", "改后"),
            })

        # 计划外的文件变动（同目录内）
        tracked = set(job["files"])
        after = _dir_listing(watch_dirs)
        extra = []
        for p, meta in after.items():
            if p in tracked or str(Path(p).resolve()) in tracked:
                continue
            if p not in before:
                extra.append(f"新出现的文件：{p}")
            elif before[p] != meta:
                extra.append(f"计划外被修改：{p}")

        # crontab：校验工作副本并安装
        cron_info: Dict[str, Any] = {"changed": False, "applied": False, "diff": "", "error": "", "warnings": []}
        try:
            new_text = normalize_text(work_crontab.read_text(encoding="utf-8"))
        except OSError as exc:
            new_text = base_text
            cron_info["error"] = f"读取 crontab 工作副本失败：{exc}"
        if new_text != base_text and not cron_info["error"]:
            cron_info["changed"] = True
            cron_info["diff"] = make_diff(base_text, new_text)
            cron_info["warnings"] = change_warnings(base_text, new_text)
            errors = validate_new_text(new_text, base_text)
            if errors:
                cron_info["error"] = "；".join(errors)
            elif rc != 0:
                cron_info["error"] = "AI 未正常结束，crontab 改动未安装（脚本改动可回滚）"
            else:
                try:
                    snap = self.admin.apply(text_hash(base_text), new_text)
                    cron_info["applied"] = True
                    cron_info["backup"] = snap.get("backup", "")
                    self._append_log(job_id, "crontab 已校验并安装")
                except (CronConflictError, ValueError, CronAdminError) as exc:
                    cron_info["error"] = f"crontab 未安装：{exc}"

        ok = rc == 0 and not cron_info["error"] and not job.get("error")
        self._update(
            job_id,
            status="succeeded" if ok else "failed",
            finished_at=_now(),
            exit_code=rc,
            report=report or "",
            file_diffs=file_diffs,
            extra_changes=extra,
            crontab=cron_info,
        )
        self._append_log(job_id, "完成" if ok else "结束（有问题，请看报告）")
        with self._lock:
            self._save(self._jobs[job_id])

    def join(self, job_id: str, timeout: float = 10.0) -> None:
        t = self._threads.get(job_id)
        if t:
            t.join(timeout)

    # ---- 查询 ----
    def _read_job(self, job_id: str) -> Dict[str, Any]:
        if not re.fullmatch(r"[0-9A-Za-z\-]+", job_id or ""):
            raise ValueError("非法任务 id")
        with self._lock:
            if job_id in self._jobs:
                return json.loads(json.dumps(self._jobs[job_id], ensure_ascii=False))
        state = self.run_root / job_id / "state.json"
        if not state.is_file():
            raise ValueError(f"未找到 AI 执行记录 {job_id}")
        job = json.loads(state.read_text(encoding="utf-8"))
        if job.get("status") == "running":
            job["status"] = "interrupted"  # mt 重启后线程已不在
        with self._lock:
            self._jobs[job_id] = job
        return json.loads(json.dumps(job, ensure_ascii=False))

    def get_job(self, job_id: str) -> Dict[str, Any]:
        job = self._read_job(job_id)
        job.pop("backup_manifest", None)
        return job

    def list_jobs(self, limit: int = 10) -> List[Dict[str, Any]]:
        ids = []
        if self.run_root.is_dir():
            ids = sorted((p.name for p in self.run_root.iterdir() if (p / "state.json").is_file()), reverse=True)
        with self._lock:
            ids = sorted(set(ids) | set(self._jobs.keys()), reverse=True)[:limit]
        out = []
        for jid in ids:
            try:
                j = self._read_job(jid)
            except (ValueError, OSError, json.JSONDecodeError):
                continue
            out.append({k: j.get(k) for k in ("id", "status", "title", "line", "created_at", "finished_at")})
        return out

    # ---- 回滚 ----
    def rollback(self, job_id: str) -> Dict[str, Any]:
        job = self._read_job(job_id)
        if job["status"] == "running":
            raise CronConflictError("AI 还在执行，结束后才能回滚")
        if job["status"] == "rolled_back":
            raise ValueError("这次改动已经回滚过了")
        restored = []
        for item in job.get("backup_manifest", []):
            old = Path(item["backup"]).read_bytes()
            target = Path(item["path"])
            if not target.exists() or target.read_bytes() != old:
                with target.open("wb") as f:  # 写回内容，保留文件权限
                    f.write(old)
                restored.append(item["path"])
        cron_restored = False
        if job.get("crontab", {}).get("applied"):
            backup_text = (Path(job["run_dir"]) / "backup" / "crontab.txt").read_text(encoding="utf-8")
            current = self.admin.backend.read()
            if current != backup_text:
                self.admin.apply(text_hash(current), backup_text)
                cron_restored = True
        info = {"at": _now(), "files": restored, "crontab": cron_restored}
        with self._lock:
            self._jobs[job_id]["status"] = "rolled_back"
            self._jobs[job_id]["rollback"] = info
            self._save(self._jobs[job_id])
        return self.get_job(job_id)


# ---------------------------------------------------------------------------
# HTTP 接口
# ---------------------------------------------------------------------------


class CronAiAnalyzeRequest(BaseModel):
    base_hash: str
    line: Optional[int] = None
    request: str


class CronAiExecuteRequest(BaseModel):
    base_hash: str
    line: Optional[int] = None
    request: str = ""
    plan: str
    files: List[str] = Field(default_factory=list)


def _http(fn: Callable[[], Any]) -> Any:
    try:
        return fn()
    except CronConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except CronAdminError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


def build_cron_ai_router(ai: CronAiAssistant) -> APIRouter:
    router = APIRouter(prefix="/api/cron/ai")

    @router.get("")
    def cron_ai_info() -> Dict[str, Any]:
        return {**ai.info(), "jobs": ai.list_jobs()}

    @router.post("/analyze")
    def cron_ai_analyze(req: CronAiAnalyzeRequest) -> Dict[str, Any]:
        return _http(lambda: ai.analyze(req.base_hash, req.line, req.request))

    @router.post("/execute")
    def cron_ai_execute(req: CronAiExecuteRequest) -> Dict[str, Any]:
        return _http(lambda: ai.execute(req.base_hash, req.line, req.request, req.plan, req.files))

    @router.get("/jobs/{job_id}")
    def cron_ai_job(job_id: str) -> Dict[str, Any]:
        return _http(lambda: ai.get_job(job_id))

    @router.post("/jobs/{job_id}/rollback")
    def cron_ai_rollback(job_id: str) -> Dict[str, Any]:
        return _http(lambda: ai.rollback(job_id))

    return router
