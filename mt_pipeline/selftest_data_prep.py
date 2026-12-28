"""测试数据并行准备协调器（与 IMPLEMENT + BUILD_TEST 并行运行，零改动主 9 阶段状态机）。

核心安全护栏：
1. 只能通过测试环境正常页面/接口业务流程造数，数据库保持严格只读（禁止直接写库 DML/DDL）。
2. 默认硬禁调用或间接触发任何外部三方 API，仅当用户在闸门 A 显式开启开关且填写非空白名单范围时按白名单放行。
3. 阶段 A 在闸门 A 批准进入 IMPLEMENT 切好分支后立即按 plan.md 预造；阶段 B 在编码结束后 0 AI 额度检查
   implement-report.md 的 TEST_DATA_DELTA 标记，仅在编码期调整了所需数据类型时趁 BUILD_TEST 并行增量补造。
4. 全程 Soft-fail（软降级）：造数失败或汇合超时只记告警事件，绝不阻断主流水线进入 SELFTEST。
"""

from __future__ import annotations

import hashlib
import re
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, NamedTuple, Optional

from mt_pipeline.config import AppConfig, StageEngineConfig
from mt_pipeline.db import Database
from mt_pipeline.engines import EngineResult, detect_quota_or_rate_limit_error, is_missing_session_error
from mt_pipeline.models import SelftestMode
from mt_pipeline.workspace import TaskWorkspace

STAGE_PREP_TEST_DATA = "prep_test_data"

_DELTA_LINE_RE = re.compile(
    r"^\s*(?:[-*+>]\s*)?(?:`|\*{1,2})?TEST_DATA_DELTA(?:`|\*{1,2})?\s*[:：]\s*(.+?)\s*$",
    re.IGNORECASE | re.MULTILINE,
)

_NONE_TOKENS = {
    "",
    "none",
    "n/a",
    "na",
    "null",
    "no",
    "false",
    "nil",
    "无",
    "无变化",
    "无需变更",
    "无需更新",
    "无需调整",
    "不需要",
    "未变化",
}

_NONE_PREFIXES = (
    "none ",
    "none(",
    "none（",
    "none,",
    "none，",
    "none-",
    "none—",
    "无(",
    "无（",
    "无变化(",
    "无变化（",
    "无需变更(",
    "无需变更（",
    "无需更新(",
    "无需更新（",
)


class ExternalApiPolicy(NamedTuple):
    allowed: bool
    whitelist: str


def resolve_external_api_policy(task: Optional[Dict[str, Any]]) -> ExternalApiPolicy:
    """解析闸门 A 持久化的外部三方 API 显式授权策略（开关与非空白名单必须同时满足才放行）。"""
    extra = ((task or {}).get("extra_context") or {}) if isinstance(task, dict) else {}
    raw_allow = bool(extra.get("allow_external_api", False))
    whitelist = str(extra.get("external_api_whitelist") or "").strip()
    if raw_allow and whitelist:
        return ExternalApiPolicy(allowed=True, whitelist=whitelist)
    return ExternalApiPolicy(allowed=False, whitelist="")


def extract_test_data_delta(implement_report_text: str) -> str:
    """0 AI 额度从 implement-report.md 提取编码期测试数据需求差异（无差异返回空字符串）。"""
    matches = _DELTA_LINE_RE.findall(implement_report_text or "")
    if not matches:
        return ""
    raw = matches[-1].strip().strip("`").strip("\"'").strip()
    cleaned = raw.rstrip("。.；;").strip()
    low = cleaned.lower()
    if low in _NONE_TOKENS or any(low.startswith(p) for p in _NONE_PREFIXES):
        return ""
    return cleaned


def compute_plan_fingerprint(plan_text: str) -> str:
    norm = (plan_text or "").strip().encode("utf-8")
    return hashlib.sha256(norm).hexdigest()[:16]


def should_enable_data_prep(config: AppConfig, task: Optional[Dict[str, Any]]) -> bool:
    if not config.pipeline.parallel_prep_test_data or not task:
        return False
    mode = (task.get("selftest_mode") or SelftestMode.AUTO_LOCAL.value).strip().lower()
    return mode in (SelftestMode.AUTO_LOCAL.value, SelftestMode.MANUAL_LOCAL.value)


def list_pending_sql_files(workspace: TaskWorkspace) -> List[str]:
    sql_dir = workspace.dir / "sql" / "pending"
    if not sql_dir.is_dir():
        return []
    return [
        p.name
        for p in sorted(sql_dir.iterdir())
        if p.is_file() and not p.name.startswith(".")
    ]


@dataclass
class _TaskPrepHandle:
    cancel_event: threading.Event = field(default_factory=threading.Event)
    worker_lock: threading.Lock = field(default_factory=threading.Lock)
    threads: List[threading.Thread] = field(default_factory=list)


class _PrepWorkspace(TaskWorkspace):
    """每次引擎调用独占一个候选文件，正式清单仅由协调器发布。"""

    def __init__(self, ws: TaskWorkspace) -> None:
        super().__init__(ws.root, ws.dir)
        self.candidate = self.docs_dir / f".prep-{uuid.uuid4().hex}.md"

    @property
    def selftest_data_path(self) -> Path:
        return self.candidate


class SelftestDataPrepManager:
    """管理单任务后台测试数据准备（阶段 A 预造 + 阶段 B 编码差异增量补造 + SELFTEST 前限时汇合）。"""

    def __init__(
        self,
        *,
        config: AppConfig,
        db: Database,
        load_workspace: Callable[[Dict[str, Any]], TaskWorkspace],
        resolve_stage_engine: Callable[[Dict[str, Any], str], StageEngineConfig],
        resolve_reusable_session_id: Callable[
            [int, str, str, Optional[str]], Optional[str]
        ],
        clear_stage_session: Callable[[int, str], None],
        execute_ai_step: Callable[..., tuple[int, EngineResult]],
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.config = config
        self.db = db
        self._load_workspace = load_workspace
        self._resolve_stage_engine = resolve_stage_engine
        self._resolve_reusable_session_id = resolve_reusable_session_id
        self._clear_stage_session = clear_stage_session
        self._execute_ai_step = execute_ai_step
        self._clock = clock
        self._lock = threading.Lock()
        self._handles: Dict[int, _TaskPrepHandle] = {}

    def _get_or_create_handle(self, task_id: int) -> _TaskPrepHandle:
        with self._lock:
            h = self._handles.get(task_id)
            if h is None or h.cancel_event.is_set():
                # 超时线程即使仍在收尾，也不允许复用它的取消标记或发布权限。
                h = _TaskPrepHandle()
                self._handles[task_id] = h
            return h

    def _register_thread(self, handle: _TaskPrepHandle, th: threading.Thread) -> None:
        with self._lock:
            handle.threads = [t for t in handle.threads if t.is_alive()] + [th]

    def has_active_threads(self, task_id: int) -> bool:
        with self._lock:
            h = self._handles.get(task_id)
            if not h:
                return False
            return any(t.is_alive() for t in h.threads)

    def cancel(self, task_id: int) -> None:
        """通知该任务的后台造数子进程立即终止（用于任务停止、编译彻底失败或汇合超时）。"""
        with self._lock:
            h = self._handles.get(task_id)
            if h is not None:
                h.cancel_event.set()

    def _publish_data(self, task_id: int, handle: _TaskPrepHandle, ws: TaskWorkspace, result: EngineResult,
                      draft: _PrepWorkspace, plan_fp: str, delta: str, *, incremental: bool = False) -> str:
        """只发布完整清单。取消、旧轮次和过期方案均不得替换最后一次有效结果。"""
        error = result.fuse_reason or result.error_summary or detect_quota_or_rate_limit_error(result.output_text)
        if error or result.exit_code or result.budget_exceeded:
            return error or ("预算超限" if result.budget_exceeded else f"引擎退出码 {result.exit_code}")
        path = draft.candidate
        if not path.is_file() or path.is_symlink() or path.stat().st_nlink != 1:
            return "未生成独立的测试数据清单"
        text = draft.read_text(path).strip()
        if not ws.usable_data_text(text):
            return "清单为空、包含引擎错误或缺少结构化内容"
        sections = re.split(r"(?m)^## (场景数据|只读核验|待还原数据|本地待办)\s*$", text)
        if sections[1::2] != ["场景数据", "只读核验", "待还原数据", "本地待办"] or not all(
            section.strip() for section in sections[2::2]
        ):
            return "清单缺少完整的场景数据、只读核验、待还原数据或本地待办"
        if not re.search(r"(?m)^\s*(?:[-*+] |\||\d+[.、] )", sections[2]):
            return "缺少场景数据明细"
        if incremental and "[阶段 B 按编码差异更新]" not in text:
            return "未标明本轮增量变更"
        draft.write_text(path, text, stamp_updated_at=True)
        with self._lock:
            if self._handles.get(task_id) is not handle or handle.cancel_event.is_set():
                return "本轮已取消或已失效"
            if compute_plan_fingerprint(ws.read_text(ws.plan_path)) != plan_fp:
                return "准备期间方案已更新"
            path.replace(ws.selftest_data_path)
            self.db.mutate_extra_context(task_id, lambda ctx: ctx.update(
                prep_data_plan_fp=plan_fp, prep_data_last_delta=delta))
        return ""

    def wait_idle(self, task_id: int, timeout: float = 5.0) -> None:
        with self._lock:
            h = self._handles.get(task_id)
            threads = [t for t in (h.threads if h else []) if t.is_alive()]
        deadline = self._clock() + max(0.0, float(timeout))
        for t in threads:
            rem = max(0.0, deadline - self._clock())
            t.join(timeout=rem)

    def start_on_implement(
        self, task_id: int, *, extra_instructions: str = ""
    ) -> bool:
        """阶段 A 入口：在 IMPLEMENT 切好分支后立即并行按已批准 plan.md 预造测试数据。"""
        task = self.db.get_task(task_id)
        if not should_enable_data_prep(self.config, task):
            return False
        assert task is not None
        ws = self._load_workspace(task)
        plan_text = ws.read_text(ws.plan_path)
        if not plan_text.strip():
            return False
        plan_fp = compute_plan_fingerprint(plan_text)
        extra = task.get("extra_context") or {}
        existing_data = ws.valid_selftest_data().strip()

        if existing_data and extra.get("prep_data_plan_fp") == plan_fp:
            # 同版本方案已造过基础数据（例如回炉小修），不重复全量预造，等编码结束按 TEST_DATA_DELTA 增量检查
            return False

        handle = self._get_or_create_handle(task_id)
        if any(t.is_alive() for t in handle.threads):
            return False

        th = threading.Thread(
            target=self._worker_phase_a,
            args=(task_id, handle, plan_fp, extra_instructions, False),
            name=f"mt-prep-data-a-{task_id}",
            daemon=True,
        )
        self._register_thread(handle, th)
        th.start()
        return True

    def trigger_after_implement_or_on_build(
        self, task_id: int, *, from_standalone_build: bool = False
    ) -> bool:
        """阶段 B / 单跑兜底入口：编码完成进入 BUILD_TEST 时，0 额度检查 TEST_DATA_DELTA 或补跑缺失预造。"""
        task = self.db.get_task(task_id)
        if not should_enable_data_prep(self.config, task):
            return False
        handle = self._get_or_create_handle(task_id)
        th = threading.Thread(
            target=self._worker_phase_b_or_catchup,
            args=(task_id, handle, from_standalone_build),
            name=f"mt-prep-data-b-{task_id}",
            daemon=True,
        )
        self._register_thread(handle, th)
        th.start()
        return True

    def join_before_selftest(self, task_id: int) -> None:
        """进入 SELFTEST（auto_local / manual_local）前限时汇合，超时软降级绝不阻塞主流程。"""
        with self._lock:
            h = self._handles.get(task_id)
            threads = [t for t in (h.threads if h else []) if t.is_alive()]
        if not threads:
            return

        timeout_sec = max(0, int(self.config.pipeline.prep_test_data_join_timeout_sec))
        self.db.add_event(
            task_id,
            "PREP_DATA_JOIN_WAIT",
            f"编译与单测已完成，等待后台测试数据准备收尾（最多等待 {timeout_sec}s）",
        )
        deadline = self._clock() + float(timeout_sec)
        for t in threads:
            rem = max(0.0, deadline - self._clock())
            t.join(timeout=rem)

        still_alive = any(t.is_alive() for t in threads)
        if still_alive:
            self.cancel(task_id)
            for t in threads:
                t.join(timeout=2.0)
            self.db.add_event(
                task_id,
                "PREP_DATA_TIMEOUT_FALLBACK",
                f"测试数据准备超过汇合等待上限（{timeout_sec}s），已优雅截断并软降级交由自测阶段兜底",
            )

    # ---------------- 内部后台执行逻辑（全量 Soft-fail 保护） ----------------

    def _worker_phase_a(
        self,
        task_id: int,
        handle: _TaskPrepHandle,
        plan_fp: str,
        extra_instructions: str,
        include_impl_report: bool,
    ) -> None:
        with handle.worker_lock:
            if handle.cancel_event.is_set():
                return
            self._run_phase_a_locked(
                task_id=task_id,
                handle=handle,
                plan_fp=plan_fp,
                extra_instructions=extra_instructions,
                include_impl_report=include_impl_report,
            )

    def _run_phase_a_locked(
        self,
        *,
        task_id: int,
        handle: _TaskPrepHandle,
        plan_fp: str,
        extra_instructions: str,
        include_impl_report: bool,
    ) -> bool:
        from mt_pipeline.prompts import build_prep_selftest_data_prompt

        draft = None
        run_id: Optional[int] = None
        try:
            task = self.db.get_task(task_id)
            if not task or handle.cancel_event.is_set():
                return False
            ws = self._load_workspace(task)
            repo_path = Path(task["repo_path"])
            eng_cfg = self._resolve_stage_engine(task, STAGE_PREP_TEST_DATA)
            eng_cfg.readonly = False

            draft = _PrepWorkspace(ws)
            impl_report = (
                ws.read_text(ws.implement_report_path) if include_impl_report else ""
            )
            prompt = build_prep_selftest_data_prompt(
                config=self.config,
                task=task,
                workspace=draft,
                repo_path=repo_path,
                extra_instructions=extra_instructions,
                implement_report=impl_report,
                pending_sql_files=list_pending_sql_files(ws),
            )
            self.db.add_event(
                task_id,
                "PREP_DATA_STARTED",
                "已启动后台并行测试数据准备（按正常业务流程预造测试数据，严禁写库与未授权外部 API）",
            )
            run_id, result = self._execute_ai_step(
                task_id=task_id,
                stage=STAGE_PREP_TEST_DATA,
                eng_cfg=eng_cfg,
                prompt=prompt,
                repo_path=repo_path,
                task=task,
                workspace=draft,
                resume_session_id=None,
                cwd_override=ws.dir,
                extra_dirs_override=[repo_path],
                cancel_event_override=handle.cancel_event,
            )
            if result.cancelled or handle.cancel_event.is_set():
                self.db.finish_step_run(
                    run_id,
                    status="FAILED",
                    exit_code=result.exit_code or 130,
                    summary="测试数据准备已随任务停止/截断",
                    command=result.command_display,
                    session_id=result.session_id,
                    cost_usd=result.cost_usd,
                    duration_ms=result.duration_ms,
                )
                return False

            absorbed_delta = extract_test_data_delta(impl_report) if include_impl_report else ""
            err_reason = self._publish_data(task_id, handle, ws, result, draft, plan_fp, absorbed_delta)
            if err_reason:
                self.db.finish_step_run(
                    run_id,
                    status="FAILED",
                    exit_code=result.exit_code or 1,
                    summary=f"并行准备测试数据未成功（软降级）：{err_reason[:200]}",
                    command=result.command_display,
                    session_id=result.session_id,
                    cost_usd=result.cost_usd,
                    duration_ms=result.duration_ms,
                )
                self.db.add_event(
                    task_id,
                    "PREP_DATA_WARN",
                    f"后台测试数据准备未完成（已软降级由自测阶段兜底）：{err_reason[:200]}",
                )
                return False

            self.db.finish_step_run(
                run_id,
                status="SUCCESS",
                exit_code=0,
                summary="测试数据并行准备完成（docs/selftest-data.md 已就绪）",
                command=result.command_display,
                session_id=result.session_id,
                cost_usd=result.cost_usd,
                duration_ms=result.duration_ms,
            )
            self.db.add_event(
                task_id,
                "PREP_DATA_DONE",
                "后台测试数据准备完成，清单已落盘 docs/selftest-data.md",
            )
            return True
        except Exception as exc:
            if run_id is not None:
                self.db.finish_step_run(
                    run_id,
                    status="FAILED",
                    exit_code=1,
                    summary=f"后台测试数据准备异常：{str(exc)[:200]}",
                )
            self.db.add_event(
                task_id,
                "PREP_DATA_WARN",
                f"后台测试数据准备异常（已软降级不阻断主流程）：{str(exc)[:240]}",
            )
            return False
        finally:
            if draft:
                draft.candidate.unlink(missing_ok=True)

    def _worker_phase_b_or_catchup(
        self,
        task_id: int,
        handle: _TaskPrepHandle,
        from_standalone_build: bool,
    ) -> None:
        from mt_pipeline.prompts import build_prep_selftest_data_delta_prompt

        # 若从 build_test 节点单独触发且尚未造数，先等待数秒避开 EXIT=3 全局构建锁秒退
        if from_standalone_build:
            delay = max(
                0.0, float(self.config.pipeline.prep_test_data_build_delay_sec or 0.0)
            )
            if delay > 0 and handle.cancel_event.wait(delay):
                return

        with handle.worker_lock:
            if handle.cancel_event.is_set():
                return
            run_id: Optional[int] = None
            draft = None
            try:
                task = self.db.get_task(task_id)
                if not task or not should_enable_data_prep(self.config, task):
                    return
                ws = self._load_workspace(task)
                plan_text = ws.read_text(ws.plan_path)
                plan_fp = compute_plan_fingerprint(plan_text)
                existing_data = ws.valid_selftest_data().strip()

                # 情况 1：此前尚未生成 selftest-data.md（如单跑 build_test 或阶段 A 未跑）-> 直接带编码报告跑一次完整预造
                if not existing_data:
                    if plan_text.strip():
                        self._run_phase_a_locked(
                            task_id=task_id,
                            handle=handle,
                            plan_fp=plan_fp,
                            extra_instructions="",
                            include_impl_report=True,
                        )
                    return

                # 情况 2：已有阶段 A 产物 -> 0 AI 额度检查编码报告中的 TEST_DATA_DELTA
                impl_report = ws.read_text(ws.implement_report_path)
                delta = extract_test_data_delta(impl_report)
                extra = task.get("extra_context") or {}
                last_delta = str(extra.get("prep_data_last_delta") or "").strip()

                if not delta or delta == last_delta:
                    return

                repo_path = Path(task["repo_path"])
                eng_cfg = self._resolve_stage_engine(task, STAGE_PREP_TEST_DATA)
                eng_cfg.readonly = False

                raw_prev_sid = (task.get("session_map") or {}).get(STAGE_PREP_TEST_DATA)
                prev_sid = self._resolve_reusable_session_id(
                    task_id,
                    STAGE_PREP_TEST_DATA,
                    eng_cfg.engine,
                    raw_prev_sid,
                )
                draft = _PrepWorkspace(ws)
                prompt = build_prep_selftest_data_delta_prompt(
                    config=self.config,
                    task=task,
                    workspace=draft,
                    repo_path=repo_path,
                    delta_note=delta,
                    implement_report=impl_report,
                    existing_data_md=existing_data,
                    pending_sql_files=list_pending_sql_files(ws),
                )
                self.db.add_event(
                    task_id,
                    "PREP_DATA_DELTA_STARTED",
                    f"检测到编码期测试数据需求变化，趁构建单测并行增量更新：{delta[:120]}",
                )
                run_id, result = self._execute_ai_step(
                    task_id=task_id,
                    stage=STAGE_PREP_TEST_DATA,
                    eng_cfg=eng_cfg,
                    prompt=prompt,
                    repo_path=repo_path,
                    task=task,
                    workspace=draft,
                    resume_session_id=prev_sid,
                    cwd_override=ws.dir,
                    extra_dirs_override=[repo_path],
                    cancel_event_override=handle.cancel_event,
                )
                if prev_sid and result.exit_code != 0 and is_missing_session_error(
                    f"{result.error_summary}\n{result.output_text}"
                ):
                    self.db.finish_step_run(
                        run_id,
                        status="FAILED",
                        exit_code=result.exit_code,
                        summary="原造数会话已失效，自动切换新会话补造增量测试数据",
                        command=result.command_display,
                        session_id="",
                        cost_usd=result.cost_usd,
                        duration_ms=result.duration_ms,
                    )
                    self._clear_stage_session(task_id, STAGE_PREP_TEST_DATA)
                    previous = draft.candidate
                    previous.unlink(missing_ok=True)
                    draft = _PrepWorkspace(ws)
                    prompt = prompt.replace(str(previous), str(draft.candidate))
                    run_id, result = self._execute_ai_step(
                        task_id=task_id,
                        stage=STAGE_PREP_TEST_DATA,
                        eng_cfg=eng_cfg,
                        prompt=prompt,
                        repo_path=repo_path,
                        task=task,
                        workspace=draft,
                        resume_session_id=None,
                        cwd_override=ws.dir,
                        extra_dirs_override=[repo_path],
                        cancel_event_override=handle.cancel_event,
                    )

                if result.cancelled or handle.cancel_event.is_set():
                    self.db.finish_step_run(
                        run_id,
                        status="FAILED",
                        exit_code=result.exit_code or 130,
                        summary="增量测试数据补造已随任务停止/截断",
                        command=result.command_display,
                        session_id=result.session_id,
                        cost_usd=result.cost_usd,
                        duration_ms=result.duration_ms,
                    )
                    return

                err_reason = self._publish_data(task_id, handle, ws, result, draft, plan_fp, delta, incremental=True)
                if err_reason:
                    self.db.finish_step_run(
                        run_id,
                        status="FAILED",
                        exit_code=result.exit_code or 1,
                        summary=f"增量测试数据更新未成功（保留阶段 A 清单）：{err_reason[:180]}",
                        command=result.command_display,
                        session_id=result.session_id,
                        cost_usd=result.cost_usd,
                        duration_ms=result.duration_ms,
                    )
                    self.db.add_event(
                        task_id,
                        "PREP_DATA_WARN",
                        f"增量更新测试数据未完成（保留原 selftest-data.md 交由自测兜底）：{err_reason[:200]}",
                    )
                    return

                self.db.finish_step_run(
                    run_id,
                    status="SUCCESS",
                    exit_code=0,
                    summary=f"按编码差异增量补造测试数据完成（{delta[:80]}）",
                    command=result.command_display,
                    session_id=result.session_id,
                    cost_usd=result.cost_usd,
                    duration_ms=result.duration_ms,
                )
                self.db.add_event(
                    task_id,
                    "PREP_DATA_DELTA_DONE",
                    f"已按编码方案差异增量更新 docs/selftest-data.md：{delta[:120]}",
                )
            except Exception as exc:
                if run_id is not None:
                    self.db.finish_step_run(
                        run_id,
                        status="FAILED",
                        exit_code=1,
                        summary=f"增量更新测试数据异常：{str(exc)[:180]}",
                    )
                self.db.add_event(
                    task_id,
                    "PREP_DATA_WARN",
                    f"增量更新测试数据异常（已软降级）：{str(exc)[:240]}",
                )
            finally:
                if draft:
                    draft.candidate.unlink(missing_ok=True)
