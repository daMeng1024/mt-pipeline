"""升级版 8 阶段状态机调度器：
- 会话续聊（--resume / --conversation）支持闸门 A 多轮讨论、构建失败自动修复、审查阻断回炉；
- 确定性程序门禁（BUILD_TEST、diff 审查采集、权限拒绝/空产出/只读防误改硬拦截）；
- 三档自测模式（unit_only / auto_local / manual_local）；
- 结构化 events.jsonl 轨迹 + SSE 实时广播。
"""

from __future__ import annotations

import json
import re
import subprocess
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional

from mt_pipeline.config import AppConfig, StageEngineConfig
from mt_pipeline.db import Database
from mt_pipeline.dingtalk_bot import format_next_actions_menu
from mt_pipeline.engines import (
    EngineResult,
    detect_quota_or_rate_limit_error,
    run_engine,
)
from mt_pipeline.gates import (
    check_scope_drift,
    collect_branch_changed_files,
    collect_review_diff_bundle,
    detect_cross_task_file_conflicts,
    evaluate_proof_of_work,
    extract_mentioned_files,
    parse_review_verdict,
    run_build_and_test_gate,
    snapshot_dirty_fingerprint,
)
from mt_pipeline.models import SelftestMode, TaskStatus
from mt_pipeline.mr_deliver import (
    DeliverError,
    execute_mr_deliver,
    run_mr_dry_run,
)
from mt_pipeline.mr_watch import (
    detect_gitlab_hostname,
    discover_open_mrs,
    init_mr_watch_state,
)
from mt_pipeline.notifier import ShaniuNotifier
from mt_pipeline.product_qa import (
    build_product_draft,
    extract_questions_from_plan,
    resolve_product_and_tester,
)
from mt_pipeline.prompts import (
    build_analyze_prompt,
    build_draft_mr_prompt,
    build_fix_build_failure_resume_prompt,
    build_fix_fresh_prompt,
    build_fix_review_resume_prompt,
    build_implement_prompt,
    build_mr_triage_prompt,
    build_plan_chat_resume_prompt,
    build_review_prompt,
    build_selftest_prompt,
    split_chat_reply_and_plan,
)
from mt_pipeline.repo_pool import (
    RepoPoolError,
    RepoPoolManager,
    build_branch_name,
    list_changed_relative_paths,
)
from mt_pipeline.trace import TaskEventBus, TraceWriter
from mt_pipeline.workspace import TaskWorkspace
from mt_pipeline.zentao import (
    ZentaoError,
    fetch_zentao_item,
    render_zentao_markdown,
)


def _parse_json_object(text: str) -> Optional[Dict[str, Any]]:
    raw = (text or "").strip()
    if not raw:
        return None
    m = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", raw, re.DOTALL)
    candidates = [m.group(1)] if m else []
    candidates.append(raw)
    first_brace = raw.find("{")
    last_brace = raw.rfind("}")
    if first_brace != -1 and last_brace > first_brace:
        candidates.append(raw[first_brace : last_brace + 1])

    for c in candidates:
        try:
            obj = json.loads(c)
            if isinstance(obj, dict):
                return obj
        except json.JSONDecodeError:
            continue
    return None


class PipelineRunner:
    """单机状态机引擎：同一任务串行推进，不同任务可独立并发执行，全事件通过 TaskEventBus 推 SSE。"""

    def __init__(
        self,
        config: AppConfig,
        db: Database,
        repo_pool: RepoPoolManager,
        notifier: ShaniuNotifier,
        event_bus: Optional[TaskEventBus] = None,
    ) -> None:
        self.config = config
        self.db = db
        self.repo_pool = repo_pool
        self.notifier = notifier
        self.bus = event_bus or TaskEventBus()
        self._active_lock = threading.Lock()
        self._active_tasks: Dict[int, threading.Thread] = {}
        self._cancel_events: Dict[int, threading.Event] = {}

    def is_running(self, task_id: int) -> bool:
        with self._active_lock:
            t = self._active_tasks.get(task_id)
            return bool(t and t.is_alive())

    def stop_task(self, task_id: int) -> bool:
        with self._active_lock:
            ev = self._cancel_events.get(task_id)
            if ev is not None:
                ev.set()
                return True
        return False

    def _get_cancel_event(self, task_id: int) -> Optional[threading.Event]:
        with self._active_lock:
            return self._cancel_events.get(task_id)

    def _publish_state(self, task_id: int) -> None:
        task = self.db.get_task(task_id)
        if task:
            self.bus.publish(
                task_id,
                "state",
                {
                    "task_id": task_id,
                    "status": task["status"],
                    "current_stage": task["current_stage"],
                    "error_message": task.get("error_message") or "",
                    "total_cost_usd": task.get("total_cost_usd") or 0.0,
                    "is_running": self.is_running(task_id),
                },
            )

    def _spawn(self, task_id: int, fn, *args, **kwargs) -> None:
        with self._active_lock:
            existing = self._active_tasks.get(task_id)
            if existing and existing.is_alive():
                raise RuntimeError(f"任务 #{task_id} 正在执行中，请稍候")

            cancel_ev = threading.Event()
            self._cancel_events[task_id] = cancel_ev

            def _wrapped() -> None:
                try:
                    fn(task_id, *args, **kwargs)
                finally:
                    with self._active_lock:
                        self._active_tasks.pop(task_id, None)
                        self._cancel_events.pop(task_id, None)
                    self._publish_state(task_id)

            thread = threading.Thread(
                target=_wrapped, name=f"mt-task-{task_id}", daemon=True
            )
            self._active_tasks[task_id] = thread
            thread.start()

    def wait_for_idle(self, task_id: int, timeout: float = 30.0) -> None:
        with self._active_lock:
            t = self._active_tasks.get(task_id)
        if t and t.is_alive():
            t.join(timeout=timeout)

    def resolve_stage_engine(
        self, task: Dict[str, Any], stage: str
    ) -> StageEngineConfig:
        base = self.config.engines.get(stage) or StageEngineConfig()
        overrides = (task.get("engine_overrides") or {}).get(stage)
        if not overrides or not isinstance(overrides, dict):
            return base.model_copy(deep=True)
        merged = base.model_dump()
        for k, v in overrides.items():
            if v is not None and k in merged:
                merged[k] = v
        return StageEngineConfig.model_validate(merged)

    def _task_url(self, task_id: int) -> str:
        return f"{self.config.server.base_url.rstrip('/')}/#task-{task_id}"

    def _doc_url(self, task_id: int, kind: str) -> str:
        return f"{self.config.server.base_url.rstrip('/')}/api/tasks/{task_id}/docs/{kind}"

    def _send_doc_to_control_group(self, file_path: Path, display_name: str) -> None:
        dc = self.config.dingtalk_control
        if dc.enabled and dc.group_id and dc.send_md_files:
            try:
                self.notifier.send_file_to_control_group(
                    file_path, display_name=display_name
                )
            except Exception:
                pass

    def _notify(self, task_id: int, text: str) -> None:
        ok, msg = self.notifier.send(text)
        self.db.add_event(
            task_id,
            "NOTIFY_SENT" if ok else "NOTIFY_SKIPPED",
            msg,
            {"preview": text[:200]},
        )

    def _load_workspace(self, task: Dict[str, Any]) -> TaskWorkspace:
        return TaskWorkspace.ensure(
            self.config.paths.agent_workspace_root,
            zentao_id=task["zentao_id"],
            title=task.get("title") or f"禅道 {task['zentao_id']}",
            project=task["project"],
            branch=task.get("branch_name") or "",
            existing_dir=task.get("workspace_dir"),
        )

    # ==================== 公开触发入口 ====================

    def start_to_plan_gate(self, task_id: int, *, sync: bool = False) -> None:
        if sync:
            self._run_to_plan_gate(task_id)
        else:
            self._spawn(task_id, self._run_to_plan_gate)

    def chat_plan(
        self,
        task_id: int,
        *,
        message: str,
        fresh_session: bool = False,
        sync: bool = False,
    ) -> None:
        if sync:
            self._run_plan_chat(task_id, message=message, fresh_session=fresh_session)
        else:
            self._spawn(
                task_id,
                self._run_plan_chat,
                message=message,
                fresh_session=fresh_session,
            )

    def approve_plan_and_continue(
        self,
        task_id: int,
        *,
        extra_instructions: str = "",
        sync: bool = False,
    ) -> None:
        if sync:
            self._run_after_plan_approval(task_id, extra_instructions=extra_instructions)
        else:
            self._spawn(
                task_id,
                self._run_after_plan_approval,
                extra_instructions=extra_instructions,
            )

    def confirm_manual_selftest(
        self,
        task_id: int,
        *,
        evidence_note: str,
        passed: bool,
        fresh_session: bool = True,
        sync: bool = False,
    ) -> None:
        if sync:
            self._run_after_manual_selftest(
                task_id,
                evidence_note=evidence_note,
                passed=passed,
                fresh_session=fresh_session,
            )
        else:
            self._spawn(
                task_id,
                self._run_after_manual_selftest,
                evidence_note=evidence_note,
                passed=passed,
                fresh_session=fresh_session,
            )

    def handle_review_decision(
        self,
        task_id: int,
        *,
        decision: str,
        note: str = "",
        fresh_session: bool = True,
        sync: bool = False,
    ) -> None:
        if sync:
            self._run_review_decision(
                task_id, decision=decision, note=note, fresh_session=fresh_session
            )
        else:
            self._spawn(
                task_id,
                self._run_review_decision,
                decision=decision,
                note=note,
                fresh_session=fresh_session,
            )

    def triage_mr_comments(
        self,
        task_id: int,
        *,
        comments_text: str,
        note_ids: List[int],
        extra_note: str = "",
        sync: bool = False,
    ) -> None:
        """只读核实 GitLab MR 评审意见（不改业务代码、不消耗待处理队列、不改任务状态）。"""
        if sync:
            self._run_mr_triage(
                task_id,
                comments_text=comments_text,
                note_ids=note_ids,
                extra_note=extra_note,
            )
        else:
            self._spawn(
                task_id,
                self._run_mr_triage,
                comments_text=comments_text,
                note_ids=note_ids,
                extra_note=extra_note,
            )

    def fix_mr_comments(
        self,
        task_id: int,
        *,
        comments_text: str,
        note_ids: List[int],
        extra_note: str = "",
        fresh_session: bool = True,
        sync: bool = False,
    ) -> None:
        """按 GitLab MR 评审意见启动定点修复（默认 Fresh Context，修完停在闸门 B，绝不自动 push）。"""
        if sync:
            self._run_mr_comments_fix(
                task_id,
                comments_text=comments_text,
                note_ids=note_ids,
                extra_note=extra_note,
                fresh_session=fresh_session,
            )
        else:
            self._spawn(
                task_id,
                self._run_mr_comments_fix,
                comments_text=comments_text,
                note_ids=note_ids,
                extra_note=extra_note,
                fresh_session=fresh_session,
            )

    def retry_from_stage(
        self,
        task_id: int,
        *,
        stage: Optional[str] = None,
        feedback: str = "",
        resume_session: bool = True,
        sync: bool = False,
    ) -> None:
        if sync:
            self._run_from_stage(
                task_id, stage=stage, feedback=feedback, resume_session=resume_session
            )
        else:
            self._spawn(
                task_id,
                self._run_from_stage,
                stage=stage,
                feedback=feedback,
                resume_session=resume_session,
            )

    def deliver_mr(
        self,
        task_id: int,
        *,
        files: List[str],
        write_zentao_note: bool,
        dry_run_only: bool = False,
        sync: bool = False,
    ) -> None:
        if sync:
            self._run_deliver(
                task_id,
                files=files,
                write_zentao_note=write_zentao_note,
                dry_run_only=dry_run_only,
            )
        else:
            self._spawn(
                task_id,
                self._run_deliver,
                files=files,
                write_zentao_note=write_zentao_note,
                dry_run_only=dry_run_only,
            )

    # ==================== 内部编排链路 ====================

    def _fail_task(self, task_id: int, stage: str, err: str) -> None:
        for run in self.db.list_step_runs(task_id):
            if run.get("status") == "RUNNING":
                self.db.finish_step_run(
                    run["id"],
                    status="FAILED",
                    exit_code=1,
                    summary=err[:400],
                )
        self.db.update_task(
            task_id,
            status=TaskStatus.FAILED.value,
            current_stage=stage,
            error_message=err[:1500],
        )
        self.db.add_event(task_id, "STAGE_FAILED", f"[{stage}] {err[:500]}")
        self._publish_state(task_id)
        task = self.db.get_task(task_id)
        if task:
            self._notify(
                task_id,
                f"【流水台中断阻塞】#{task['zentao_id']} {task['title']}\n"
                f"中断阶段：{stage}\n"
                f"原因：{err[:320]}\n\n"
                f"{format_next_actions_menu(TaskStatus.FAILED.value, task['zentao_id'])}\n"
                f"处理入口：{self._task_url(task_id)}",
            )

    def _run_to_plan_gate(self, task_id: int) -> None:
        try:
            self._stage_intake(task_id)
            self._stage_analyze(task_id, feedback="", resume=False)
        except Exception as exc:
            task = self.db.get_task(task_id)
            stage = task["current_stage"] if task else "intake"
            self._fail_task(task_id, stage, str(exc))

    def _run_plan_chat(
        self, task_id: int, *, message: str, fresh_session: bool = False
    ) -> None:
        try:
            self._stage_analyze(
                task_id, feedback=message, resume=not fresh_session
            )
        except Exception as exc:
            self._fail_task(task_id, "analyze", str(exc))

    def _continue_from_build_test(self, task_id: int) -> None:
        """从 BUILD_TEST 推进到 SELFTEST → REVIEW → DRAFT_MR（遇人工暂停点自动停下）。"""
        self._stage_build_test_with_autofix(task_id)
        paused_manual = self._stage_selftest(task_id)
        if paused_manual:
            return
        paused_review = self._stage_review(task_id)
        if paused_review:
            return
        self._stage_draft_mr(task_id)

    def _run_after_plan_approval(
        self, task_id: int, *, extra_instructions: str = ""
    ) -> None:
        try:
            self._stage_implement(
                task_id, extra_instructions=extra_instructions, resume_prompt=None
            )
            self._continue_from_build_test(task_id)
        except Exception as exc:
            task = self.db.get_task(task_id)
            stage = task["current_stage"] if task else "implement"
            self._fail_task(task_id, stage, str(exc))

    def _run_after_manual_selftest(
        self,
        task_id: int,
        *,
        evidence_note: str,
        passed: bool,
        fresh_session: bool = True,
    ) -> None:
        try:
            task = self.db.get_task(task_id)
            assert task is not None
            ws = self._load_workspace(task)
            ws.write_text(
                ws.selftest_report_path,
                f"# 本地人工自测报告（#{task['zentao_id']}）\n\n"
                f"- 模式：`manual_local`（人工验证）\n"
                f"- 结论：**{'通过' if passed else '未通过，打回修复'}**\n"
                f"- 人工自测记录与证据：\n\n{evidence_note.strip()}\n",
            )
            if not passed:
                mode_tag = "全新上下文" if fresh_session else "续聊原会话"
                self.db.add_event(
                    task_id,
                    "MANUAL_SELFTEST_REJECTED",
                    f"人工自测未通过，打回编码修复（{mode_tag}）：{evidence_note[:200]}",
                )
                if fresh_session:
                    repo_path = Path(task["repo_path"])
                    _, diff_bundle = collect_review_diff_bundle(
                        repo_path, self.config.git.ignored_untracked, max_chars=14000
                    )
                    fix_prompt = build_fix_fresh_prompt(
                        config=self.config,
                        task=task,
                        workspace=ws,
                        repo_path=repo_path,
                        reason_label="人工本地自测打回",
                        issue_details=evidence_note.strip(),
                        diff_bundle=diff_bundle,
                    )
                else:
                    fix_prompt = (
                        "人工在本地服务验证后反馈以下问题，请基于当前上下文进行最小修复（不提交不 push）：\n\n"
                        f"{evidence_note.strip()}\n"
                    )
                self._stage_implement(
                    task_id,
                    resume_prompt=fix_prompt,
                    fresh_session=fresh_session,
                    skip_branch_prepare=True,
                )
                self._continue_from_build_test(task_id)
                return

            self.db.add_event(
                task_id, "MANUAL_SELFTEST_PASSED", "人工确认自测通过，进入独立代码审查"
            )
            paused_review = self._stage_review(task_id)
            if paused_review:
                return
            self._stage_draft_mr(task_id)
        except Exception as exc:
            task = self.db.get_task(task_id)
            stage = task["current_stage"] if task else "selftest"
            self._fail_task(task_id, stage, str(exc))

    def _run_review_decision(
        self,
        task_id: int,
        *,
        decision: str,
        note: str = "",
        fresh_session: bool = True,
    ) -> None:
        try:
            task = self.db.get_task(task_id)
            assert task is not None
            ws = self._load_workspace(task)
            if decision == "ignore":
                self.db.add_event(
                    task_id,
                    "REVIEW_P0_IGNORED",
                    f"人工选择忽略审查阻断并继续起草 MR：{note[:200]}",
                )
                self._stage_draft_mr(task_id)
                return

            mode_tag = "全新上下文（防上下文腐化）" if fresh_session else "续聊原编码会话"
            self.db.add_event(
                task_id,
                "REVIEW_FIX_TRIGGERED",
                f"人工批准按独立审查意见回炉修复，采用{mode_tag}",
            )
            review_md = ws.read_text(ws.review_report_path)
            if fresh_session:
                repo_path = Path(task["repo_path"])
                _, diff_bundle = collect_review_diff_bundle(
                    repo_path, self.config.git.ignored_untracked, max_chars=14000
                )
                fix_prompt = build_fix_fresh_prompt(
                    config=self.config,
                    task=task,
                    workspace=ws,
                    repo_path=repo_path,
                    reason_label="独立代码审查/需求覆盖打回",
                    issue_details=review_md,
                    diff_bundle=diff_bundle,
                    user_note=note,
                )
            else:
                fix_prompt = build_fix_review_resume_prompt(
                    workspace=ws,
                    review_md=review_md,
                    user_note=note,
                )
            self._stage_implement(
                task_id,
                resume_prompt=fix_prompt,
                fresh_session=fresh_session,
                skip_branch_prepare=True,
            )
            self._continue_from_build_test(task_id)
        except Exception as exc:
            task = self.db.get_task(task_id)
            stage = task["current_stage"] if task else "review"
            self._fail_task(task_id, stage, str(exc))

    def _run_mr_triage(
        self,
        task_id: int,
        *,
        comments_text: str,
        note_ids: List[int],
        extra_note: str = "",
    ) -> None:
        try:
            task = self.db.get_task(task_id)
            assert task is not None
            if not task.get("repo_path") or not Path(task["repo_path"]).exists():
                raise RepoPoolError("仓库路径不存在或已释放，无法核实 MR 评审意见")
            ws = self._load_workspace(task)
            repo_path = Path(task["repo_path"])
            _, diff_bundle = collect_review_diff_bundle(
                repo_path, self.config.git.ignored_untracked, max_chars=12000
            )
            base_eng = self.resolve_stage_engine(task, "review")
            eng_cfg = base_eng.model_copy(update={"readonly": True})
            prompt = build_mr_triage_prompt(
                config=self.config,
                task=task,
                workspace=ws,
                repo_path=repo_path,
                comments_text=comments_text,
                diff_bundle=diff_bundle,
                user_note=extra_note,
            )
            self.db.add_event(
                task_id,
                "MR_TRIAGE_STARTED",
                f"开始只读核实 {len(note_ids)} 条 GitLab MR 评审意见（引擎：{eng_cfg.engine}，绝不改代码）",
                {"note_ids": note_ids},
            )
            before_dirty = snapshot_dirty_fingerprint(
                repo_path, self.config.git.ignored_untracked
            )
            before_mtime = (
                ws.mr_triage_path.stat().st_mtime
                if ws.mr_triage_path.exists()
                else 0.0
            )
            run_id, result = self._execute_ai_step(
                task_id=task_id,
                stage="mr_triage",
                eng_cfg=eng_cfg,
                prompt=prompt,
                repo_path=repo_path,
                task=task,
                workspace=ws,
            )
            after_mtime = (
                ws.mr_triage_path.stat().st_mtime
                if ws.mr_triage_path.exists()
                else 0.0
            )
            if after_mtime <= before_mtime and result.output_text.strip():
                ws.write_text(ws.mr_triage_path, result.output_text.strip() + "\n")

            triage_md = ws.read_text(ws.mr_triage_path).strip()
            self._assert_ai_stage_ok(
                stage="mr_triage",
                run_id=run_id,
                result=result,
                report_text=triage_md,
                require_non_empty=True,
            )
            after_dirty = snapshot_dirty_fingerprint(
                repo_path, self.config.git.ignored_untracked
            )
            if after_dirty != before_dirty:
                self.db.add_event(
                    task_id,
                    "READONLY_WARN",
                    "检测到 MR 只读核实期间工作区文件列表发生变化，请核实",
                )
            self.db.finish_step_run(
                run_id,
                status="SUCCESS",
                exit_code=0,
                summary=f"已完成 {len(note_ids)} 条 MR 评审意见只读核实",
                command=result.command_display,
                session_id=result.session_id,
                cost_usd=result.cost_usd,
                duration_ms=result.duration_ms,
            )
            self.db.add_event(
                task_id,
                "MR_TRIAGE_DONE",
                f"已完成 {len(note_ids)} 条 MR 评审意见只读核实（未修改任何代码），等待你确认改哪几条",
                {"note_ids": note_ids},
            )
            self._publish_state(task_id)

            preview = triage_md[:2200]
            if len(triage_md) > 2200:
                preview += "\n\n...(完整依据请回复「看核实」分段阅读或点下方阅读页)"
            self._notify(
                task_id,
                f"【MR 评审核实结论（只读）】#{task['zentao_id']} {task['title']}\n"
                f"已核实 {len(note_ids)} 条评审意见（未修改代码）：\n\n"
                f"{preview}\n\n"
                f"👉 直接引用本条回复要改的序号或意见（如：`只改 2、3、4、6，1 和 8 不改`），或回复 `3` 全部合并修复\n"
                f"📄 完整核实报告阅读页：{self._doc_url(task_id, 'mr_triage')}\n"
                f"控制台：{self._task_url(task_id)}",
            )
        except Exception as exc:
            err = str(exc)[:400]
            self.db.add_event(task_id, "MR_TRIAGE_FAILED", f"MR 评审意见只读核实失败：{err}")
            self._publish_state(task_id)
            task = self.db.get_task(task_id)
            if task:
                self._notify(
                    task_id,
                    f"【MR 评审核实失败】#{task['zentao_id']} {task['title']}\n"
                    f"原因：{err}\n"
                    f"（任务仍保持已交付状态，未动业务代码；可回复 `#{task['zentao_id']} 2` 重试核实）",
                )

    def _run_mr_comments_fix(
        self,
        task_id: int,
        *,
        comments_text: str,
        note_ids: List[int],
        extra_note: str = "",
        fresh_session: bool = True,
    ) -> None:
        try:
            task = self.db.get_task(task_id)
            assert task is not None
            if not task.get("repo_path") or not Path(task["repo_path"]).exists():
                raise RepoPoolError("仓库路径不存在或已释放，无法修复 MR 评审意见")
            ws = self._load_workspace(task)
            repo_path = Path(task["repo_path"])
            _, diff_bundle = collect_review_diff_bundle(
                repo_path, self.config.git.ignored_untracked, max_chars=14000
            )
            mode_tag = "全新上下文" if fresh_session else "续聊原编码会话"
            self.db.add_event(
                task_id,
                "MR_FIX_STARTED",
                f"开始按 {len(note_ids)} 条 GitLab MR 评审意见合并修复（{mode_tag}，修完将停在闸门 B）",
                {"note_ids": note_ids},
            )
            if fresh_session:
                fix_prompt = build_fix_fresh_prompt(
                    config=self.config,
                    task=task,
                    workspace=ws,
                    repo_path=repo_path,
                    reason_label="GitLab MR 审核人评审意见（changes-requested）",
                    issue_details=comments_text,
                    diff_bundle=diff_bundle,
                    user_note=extra_note,
                )
            else:
                note_part = f"\n补充说明：{extra_note.strip()}\n" if extra_note.strip() else ""
                fix_prompt = (
                    "GitLab MR 收到以下评审意见，请逐条核实并做最小定点修复（不提交、不 push）：\n\n"
                    f"{comments_text}\n{note_part}"
                )
            self._stage_implement(
                task_id,
                resume_prompt=fix_prompt,
                fresh_session=fresh_session,
                skip_branch_prepare=True,
            )
            self._continue_from_build_test(task_id)
        except Exception as exc:
            task = self.db.get_task(task_id)
            stage = task["current_stage"] if task else "implement"
            self._fail_task(task_id, stage, str(exc))

    def _run_from_stage(
        self,
        task_id: int,
        *,
        stage: Optional[str],
        feedback: str = "",
        resume_session: bool = True,
    ) -> None:
        task = self.db.get_task(task_id)
        if not task:
            return
        start_stage = (stage or task.get("current_stage") or "intake").lower()
        try:
            if start_stage == "intake":
                self._stage_intake(task_id)
                self._stage_analyze(task_id, feedback=feedback, resume=False)
            elif start_stage == "analyze":
                self._stage_analyze(
                    task_id, feedback=feedback, resume=resume_session
                )
            elif start_stage == "implement":
                resume_prompt = feedback.strip() if (resume_session and feedback.strip()) else None
                self._stage_implement(
                    task_id,
                    extra_instructions="" if resume_prompt else feedback,
                    resume_prompt=resume_prompt,
                )
                self._continue_from_build_test(task_id)
            elif start_stage == "build_test":
                self._continue_from_build_test(task_id)
            elif start_stage == "selftest":
                paused = self._stage_selftest(task_id)
                if not paused:
                    paused_rev = self._stage_review(task_id)
                    if not paused_rev:
                        self._stage_draft_mr(task_id)
            elif start_stage == "review":
                paused_rev = self._stage_review(task_id)
                if not paused_rev:
                    self._stage_draft_mr(task_id)
            elif start_stage == "draft_mr":
                self._stage_draft_mr(task_id)
            else:
                raise RuntimeError(f"不支持从阶段 '{start_stage}' 重跑")
        except Exception as exc:
            cur = self.db.get_task(task_id)
            cur_stage = cur["current_stage"] if cur else start_stage
            self._fail_task(task_id, cur_stage, str(exc))

    # ==================== AI 执行与门禁公共底座 ====================

    def _check_task_budget_fuse(self, task_id: int, stage: str) -> None:
        """单任务总预算硬熔断：超额立即拦截，避免多轮循环烧额度。"""
        task = self.db.get_task(task_id)
        if not task:
            return
        extra = task.get("extra_context") or {}
        override = extra.get("max_task_cost_usd_override")
        limit = float(
            override
            if override is not None
            else (self.config.pipeline.max_task_cost_usd or 0.0)
        )
        spent = float(task.get("total_cost_usd") or 0.0)
        if limit > 0 and spent >= limit:
            msg = (
                f"[{stage}] 触发单任务总预算硬熔断：累计已花费 ${spent:.3f} >= 上限 ${limit:.2f}。"
                "流水线已暂停，如需继续请在控制台点击「调预算」提高上限或终端接管。"
            )
            self.db.add_event(
                task_id,
                "BUDGET_FUSE_TRIPPED",
                msg,
                {"spent_usd": spent, "limit_usd": limit, "stage": stage},
            )
            raise RuntimeError(msg)

    def _get_session_cost_watermark(
        self, task_id: int, session_id: Optional[str]
    ) -> float:
        """查询同一 session_id 之前已记录的累计费用水位，供 --resume 增量计费与 CLI 预算基线使用。"""
        if not session_id:
            return 0.0
        task = self.db.get_task(task_id)
        extra = (task or {}).get("extra_context") or {}
        watermarks = extra.get("session_cost_watermarks") or {}
        if isinstance(watermarks, dict) and session_id in watermarks:
            try:
                return max(0.0, float(watermarks[session_id]))
            except (TypeError, ValueError):
                pass
        # 兼容历史存量任务：从 step_runs 中取该 session_id 的最大已记录费用作为水位
        max_seen = 0.0
        for r in self.db.list_step_runs(task_id):
            if r.get("session_id") == session_id:
                try:
                    max_seen = max(max_seen, float(r.get("cost_usd") or 0.0))
                except (TypeError, ValueError):
                    pass
        return max_seen

    def _save_session_cost_watermark(
        self, task_id: int, session_id: Optional[str], raw_session_cost: float
    ) -> None:
        if not session_id or raw_session_cost <= 0:
            return
        task = self.db.get_task(task_id)
        if not task:
            return
        extra = dict(task.get("extra_context") or {})
        watermarks = dict(extra.get("session_cost_watermarks") or {})
        prev = 0.0
        try:
            prev = float(watermarks.get(session_id) or 0.0)
        except (TypeError, ValueError):
            prev = 0.0
        watermarks[session_id] = max(prev, float(raw_session_cost))
        extra["session_cost_watermarks"] = watermarks
        self.db.update_task(task_id, extra_context=extra)

    def _record_and_check_file_conflicts(
        self, task_id: int, *, files: List[str], field_key: str, stage_label: str
    ) -> List[Dict[str, Any]]:
        task = self.db.get_task(task_id)
        if not task:
            return []
        extra = dict(task.get("extra_context") or {})
        extra[field_key] = files[:80]
        conflicts = detect_cross_task_file_conflicts(
            self.db,
            current_task_id=task_id,
            project=task["project"],
            candidate_files=files,
        )
        extra["file_conflicts"] = conflicts
        self.db.update_task(task_id, extra_context=extra)
        if conflicts:
            brief = "；".join(
                f"#{c['zentao_id']}({c['status']}): {', '.join(c['overlap_files'][:3])}"
                for c in conflicts[:3]
            )
            self.db.add_event(
                task_id,
                "FILE_CONFLICT_WARN",
                f"[{stage_label}] 跨单改同文件预警（不阻断开工，建议关注合并顺序）：{brief}",
                {"conflicts": conflicts},
            )
        return conflicts

    def _execute_ai_step(
        self,
        *,
        task_id: int,
        stage: str,
        eng_cfg: StageEngineConfig,
        prompt: str,
        repo_path: Path,
        task: Dict[str, Any],
        workspace: TaskWorkspace,
        resume_session_id: Optional[str] = None,
    ) -> tuple[int, EngineResult]:
        self._check_task_budget_fuse(task_id, stage)
        run_id = self.db.create_step_run(
            task_id=task_id,
            stage=stage,
            engine=eng_cfg.engine,
            model=eng_cfg.model,
        )
        log_dir = Path(self.config.paths.log_dir)
        log_file = log_dir / f"task-{task_id}-{stage}-{run_id}.log"
        trace_file = log_dir / f"task-{task_id}-{stage}-{run_id}.events.jsonl"
        self.db.update_step_run(
            run_id,
            log_path=str(log_file),
            trace_path=str(trace_file),
            session_id=resume_session_id or "",
            summary=f"正在启动 {eng_cfg.engine}..."
            + (" (续聊原会话)" if resume_session_id else ""),
        )
        self._publish_state(task_id)

        tw = TraceWriter(
            task_id=task_id,
            run_id=run_id,
            stage=stage,
            trace_path=trace_file,
            bus=self.bus,
        )

        def _on_progress(msg: str) -> None:
            self.db.update_step_run(run_id, summary=msg[:240])
            self.bus.publish(
                task_id, "progress", {"run_id": run_id, "stage": stage, "summary": msg[:240]}
            )

        def _on_session(sid: str) -> None:
            self.db.update_step_run(run_id, session_id=sid)
            self.db.save_stage_session(task_id, stage, sid)

        prior_session_cost = self._get_session_cost_watermark(
            task_id, resume_session_id
        )
        extra_dirs = (
            [Path(self.config.paths.agent_root_dir)]
            if self.config.paths.agent_root_dir
            else None
        )
        result = run_engine(
            eng_cfg,
            stage=stage,
            prompt=prompt,
            cwd=repo_path,
            log_file=log_file,
            task=task,
            workspace=workspace,
            extra_add_dirs=extra_dirs,
            resume_session_id=resume_session_id,
            trace_writer=tw,
            on_progress=_on_progress,
            on_session=_on_session,
            cancel_event=self._get_cancel_event(task_id),
            prior_session_cost_usd=prior_session_cost,
        )
        if result.session_id:
            self.db.save_stage_session(task_id, stage, result.session_id)
            if result.raw_session_cost_usd > 0:
                self._save_session_cost_watermark(
                    task_id, result.session_id, result.raw_session_cost_usd
                )
        if result.cost_usd > 0:
            self.db.add_task_cost(task_id, result.cost_usd)
        return run_id, result

    def _assert_ai_stage_ok(
        self,
        *,
        stage: str,
        run_id: int,
        result: EngineResult,
        report_text: str,
        require_non_empty: bool = True,
    ) -> None:
        if result.cancelled:
            self.db.finish_step_run(
                run_id,
                status="FAILED",
                exit_code=result.exit_code,
                summary="已被人工中止",
                command=result.command_display,
                session_id=result.session_id,
                cost_usd=result.cost_usd,
                duration_ms=result.duration_ms,
                denials=result.permission_denials,
            )
            raise RuntimeError(f"[{stage}] 已被人工中止，后续阶段已停止")

        if result.exit_code != 0:
            self.db.finish_step_run(
                run_id,
                status="FAILED",
                exit_code=result.exit_code,
                summary=result.error_summary,
                command=result.command_display,
                session_id=result.session_id,
                cost_usd=result.cost_usd,
                duration_ms=result.duration_ms,
                denials=result.permission_denials,
            )
            raise RuntimeError(f"[{stage}] 引擎执行失败: {result.error_summary}")

        if result.permission_denials:
            preview = "\n".join(f"- {d}" for d in result.permission_denials[:8])
            reason = (
                f"[{stage}] 检测到 {len(result.permission_denials)} 项工具权限被拦截，"
                f"流水线已自动中断（未继续后续阶段）：\n{preview}"
            )
            self.db.finish_step_run(
                run_id,
                status="FAILED",
                exit_code=2,
                summary=f"权限被拦截({len(result.permission_denials)}项)，已中断",
                command=result.command_display,
                session_id=result.session_id,
                cost_usd=result.cost_usd,
                duration_ms=result.duration_ms,
                denials=result.permission_denials,
            )
            raise RuntimeError(reason)

        if require_non_empty and not (report_text or "").strip():
            reason = f"[{stage}] 引擎未产出任何有效内容（空输出），流水线已中断"
            self.db.finish_step_run(
                run_id,
                status="FAILED",
                exit_code=3,
                summary="引擎空输出，已中断",
                command=result.command_display,
                session_id=result.session_id,
                cost_usd=result.cost_usd,
                duration_ms=result.duration_ms,
            )
            raise RuntimeError(reason)

    # ==================== 8 个阶段具体实现 ====================

    def _stage_intake(self, task_id: int) -> None:
        task = self.db.get_task(task_id)
        assert task is not None
        self.db.update_task(
            task_id,
            status=TaskStatus.INTAKE.value,
            current_stage="intake",
            error_message="",
        )
        self._publish_state(task_id)
        run_id = self.db.create_step_run(
            task_id=task_id, stage="intake", engine="script", command="intake"
        )
        try:
            extra = task.get("extra_context") or {}
            skip_fetch = bool(extra.get("skip_zentao_fetch"))
            zentao_data: Dict[str, Any] = {}

            if not skip_fetch:
                try:
                    zentao_data = fetch_zentao_item(
                        self.config,
                        item_type=task["item_type"],
                        zentao_id=task["zentao_id"],
                    )
                except ZentaoError as exc:
                    if extra.get("manual_title") or extra.get("manual_desc"):
                        self.db.add_event(
                            task_id,
                            "ZENTAO_FALLBACK",
                            f"禅道拉取失败，已改用手工录入内容继续: {exc}",
                        )
                    else:
                        raise

            title, zentao_md = render_zentao_markdown(
                item_type=task["item_type"],
                zentao_id=task["zentao_id"],
                zentao_url=task["zentao_url"],
                data=zentao_data,
                manual_title=extra.get("manual_title"),
                manual_desc=extra.get("manual_desc"),
                user_notes=task.get("user_notes") or "",
            )

            preferred_slot = task.get("repo_slot") or None
            slot = self.repo_pool.acquire_slot(
                task_id=task_id,
                project=task["project"],
                preferred_slot=preferred_slot,
                allow_dirty_preferred=True,
            )

            branch_name = task.get("branch_name") or build_branch_name(
                author=self.config.git.branch_author,
                item_type=task["item_type"],
                zentao_id=task["zentao_id"],
                title=title,
            )

            ws = TaskWorkspace.ensure(
                self.config.paths.agent_workspace_root,
                zentao_id=task["zentao_id"],
                title=title,
                project=task["project"],
                branch=branch_name,
                existing_dir=task.get("workspace_dir"),
            )
            ws.write_text(ws.zentao_md_path, zentao_md)

            self.db.update_task(
                task_id,
                title=title,
                zentao_data=zentao_data,
                repo_slot=slot["name"],
                repo_path=slot["path"],
                branch_name=branch_name,
                workspace_dir=str(ws.dir),
            )
            summary = f"已接单《{title}》并锁定仓库 {slot['name']}（计划分支：{branch_name}）"
            self.db.finish_step_run(run_id, status="SUCCESS", exit_code=0, summary=summary)
            self.db.add_event(task_id, "INTAKE_DONE", summary)
        except Exception as exc:
            self.db.finish_step_run(
                run_id, status="FAILED", exit_code=1, summary=str(exc)[:400]
            )
            raise

    def _stage_analyze(
        self, task_id: int, *, feedback: str = "", resume: bool = False
    ) -> None:
        task = self.db.get_task(task_id)
        assert task is not None
        if not task.get("repo_path"):
            raise RepoPoolError("尚未分配仓库，请先执行 INTAKE 阶段")

        self.db.update_task(
            task_id,
            status=TaskStatus.ANALYZING.value,
            current_stage="analyze",
            error_message="",
        )
        ws = self._load_workspace(task)
        repo_path = Path(task["repo_path"])
        eng_cfg = self.resolve_stage_engine(task, "analyze")
        eng_cfg.readonly = True

        prev_sid = (task.get("session_map") or {}).get("analyze") if resume else None
        history_messages = [
            m for m in self.db.list_messages(task_id) if m.get("stage") == "analyze"
        ]

        # 防失忆补偿：若上次用户刚发完回复但本轮因熔断/异常失败，用户点「重跑 analyze」且未重填指令时，自动续接最后那条未完成的用户回复
        effective_feedback = feedback.strip()
        if effective_feedback:
            self.db.add_message(
                task_id,
                stage="analyze",
                role="user",
                content=effective_feedback,
                session_id=prev_sid or "",
            )
            history_messages.append(
                {
                    "stage": "analyze",
                    "role": "user",
                    "content": effective_feedback,
                    "created_at": "",
                }
            )
        elif resume and history_messages and history_messages[-1].get("role") == "user":
            effective_feedback = str(history_messages[-1].get("content") or "").strip()

        if prev_sid and effective_feedback:
            prompt = build_plan_chat_resume_prompt(
                workspace=ws,
                user_message=effective_feedback,
                history_messages=history_messages,
            )
        else:
            prev_sid = None
            prompt = build_analyze_prompt(
                config=self.config,
                task=task,
                workspace=ws,
                repo_path=repo_path,
                feedback=effective_feedback,
                history_messages=history_messages,
            )

        before_dirty = snapshot_dirty_fingerprint(
            repo_path, self.config.git.ignored_untracked
        )
        prev_plan_backup = ws.read_text(ws.plan_path) if ws.plan_path.exists() else ""
        before_mtime = ws.plan_path.stat().st_mtime if ws.plan_path.exists() else 0.0
        run_id, result = self._execute_ai_step(
            task_id=task_id,
            stage="analyze",
            eng_cfg=eng_cfg,
            prompt=prompt,
            repo_path=repo_path,
            task=task,
            workspace=ws,
            resume_session_id=prev_sid,
        )
        chat_reply, clean_plan = split_chat_reply_and_plan(result.output_text)
        after_mtime = ws.plan_path.stat().st_mtime if ws.plan_path.exists() else 0.0

        # 强保护：若本轮执行失败或返回限额/限流错误，绝不覆盖已有 docs/plan.md（并恢复意外覆写）
        quota_in_plan = detect_quota_or_rate_limit_error(clean_plan) or detect_quota_or_rate_limit_error(
            ws.read_text(ws.plan_path) if after_mtime > before_mtime else ""
        )
        if result.exit_code != 0 or quota_in_plan:
            if after_mtime > before_mtime and prev_plan_backup.strip():
                ws.write_text(ws.plan_path, prev_plan_backup)
            if quota_in_plan and result.exit_code == 0:
                result.exit_code = 1
                result.error_summary = f"AI 引擎触发额度/限流限制（已保留原方案不被覆盖）：{quota_in_plan}"
            self._assert_ai_stage_ok(
                stage="analyze",
                run_id=run_id,
                result=result,
                report_text="",
                require_non_empty=True,
            )

        if after_mtime <= before_mtime and clean_plan.strip():
            # 额外防误覆写保护：已有完整方案时，禁止被极短无标题报错串覆盖
            if (
                len(prev_plan_backup.strip()) >= 300
                and len(clean_plan.strip()) < 100
                and "#" not in clean_plan
            ):
                result.exit_code = 1
                result.error_summary = (
                    f"AI 返回内容异常过短（{len(clean_plan.strip())}字），已保护原 docs/plan.md 不被覆盖：{clean_plan.strip()}"
                )
            else:
                ws.write_text(ws.plan_path, clean_plan.strip() + "\n")

        self._assert_ai_stage_ok(
            stage="analyze",
            run_id=run_id,
            result=result,
            report_text=ws.read_text(ws.plan_path),
            require_non_empty=True,
        )

        after_dirty = snapshot_dirty_fingerprint(
            repo_path, self.config.git.ignored_untracked
        )
        if after_dirty != before_dirty:
            self.db.add_event(
                task_id,
                "READONLY_WARN",
                "检测到只读分析阶段工作区文件列表出现变化，请核实仓库状态",
            )

        self.db.add_message(
            task_id,
            stage="analyze",
            role="assistant",
            content=(
                chat_reply
                or (
                    "已基于原会话更新方案（docs/plan.md）。"
                    if prev_sid
                    else "已完成只读分析并生成初始方案（docs/plan.md），请审阅技术/业务待确认项。"
                )
            ),
            session_id=result.session_id,
        )
        # 自动从 plan.md 拆分技术/业务待确认问题，若有业务问题则自动准备产品沟通草稿（不自动发送）
        try:
            self.prepare_product_inquiry(task_id, only_if_biz_questions=True)
        except Exception as exc:
            self.db.add_event(
                task_id,
                "PRODUCT_QA_PREPARE_WARN",
                f"自动准备产品沟通草稿跳过: {str(exc)[:200]}",
            )

        # 提取方案预计改动文件并做跨单冲突预警（0 AI 额度）
        plan_text_now = ws.read_text(ws.plan_path)
        planned_files = extract_mentioned_files(plan_text_now)
        conflicts = self._record_and_check_file_conflicts(
            task_id, files=planned_files, field_key="planned_files", stage_label="闸门A"
        )
        conflict_line = ""
        if conflicts:
            conflict_line = "\n⚠️ 跨单改同文件预警：" + "；".join(
                f"#{c['zentao_id']}({', '.join(c['overlap_files'][:2])})"
                for c in conflicts[:3]
            )

        self.db.finish_step_run(
            run_id,
            status="SUCCESS",
            exit_code=0,
            summary=f"方案已写入 {ws.plan_path}"
            + (f"（${result.cost_usd:.3f}）" if result.cost_usd > 0 else ""),
            command=result.command_display,
            session_id=result.session_id,
            cost_usd=result.cost_usd,
            duration_ms=result.duration_ms,
        )
        self.db.update_task(
            task_id,
            status=TaskStatus.WAIT_PLAN_APPROVAL.value,
            current_stage="analyze",
        )
        self.db.add_event(
            task_id,
            "WAIT_PLAN_APPROVAL",
            "方案已生成，进入闸门 A 等待审批（支持原会话多轮续聊）",
        )
        self._publish_state(task_id)
        tech_qs, biz_qs = extract_questions_from_plan(plan_text_now)
        qa_summary = (
            f"待确认：技术 {len(tech_qs)} 项 / 业务问产品 {len(biz_qs)} 项"
            if (tech_qs or biz_qs)
            else "待确认：无"
        )
        reply_clean = (chat_reply or "").strip()
        is_revision = bool(effective_feedback)

        if is_revision and reply_clean:
            # 续聊/修订轮次：直接推送 AI 本轮的增量回答与变更结论，绝不再重复贴 plan.md 开头静态摘要
            card_title = f"【方案已更新 · 闸门A】#{task['zentao_id']} {task['title']}"
            body_text = reply_clean[:1800]
            if len(reply_clean) > 1800:
                body_text += "\n...(完整方案请回复「看方案」或点下方阅读页)"
        else:
            card_title = f"【待审批方案 · 闸门A】#{task['zentao_id']} {task['title']}"
            if reply_clean:
                body_text = reply_clean[:1200]
            else:
                body_text = plan_text_now.strip()[:700]
                if len(plan_text_now.strip()) > 700:
                    body_text += "\n...(完整方案请回复「看方案」或点下方阅读页)"
            # 初版方案顺手列出具体待确认项，免得再翻文档找问题
            q_parts: List[str] = []
            if tech_qs:
                q_parts.append(
                    "🔧 **技术待你定：**\n"
                    + "\n".join(f"{i + 1}. {q.splitlines()[0][:120]}" for i, q in enumerate(tech_qs[:5]))
                )
            if biz_qs:
                q_parts.append(
                    "📋 **业务问产品：**\n"
                    + "\n".join(f"{i + 1}. {q.splitlines()[0][:120]}" for i, q in enumerate(biz_qs[:5]))
                )
            if q_parts:
                body_text = f"{body_text}\n\n" + "\n\n".join(q_parts)

        self._notify(
            task_id,
            f"{card_title}\n"
            f"仓库：{task['repo_slot']} | 引擎：{eng_cfg.engine} | {qa_summary}{conflict_line}\n\n"
            f"{body_text}\n\n"
            f"{format_next_actions_menu(TaskStatus.WAIT_PLAN_APPROVAL.value, task['zentao_id'])}\n"
            f"📄 完整方案阅读页：{self._doc_url(task_id, 'plan')}\n"
            f"控制台：{self._task_url(task_id)}",
        )
        self._send_doc_to_control_group(
            ws.plan_path, f"{task['zentao_id']}-plan.md"
        )

    def prepare_product_inquiry(
        self, task_id: int, *, only_if_biz_questions: bool = False
    ) -> Optional[Dict[str, Any]]:
        """从 plan.md 拆分技术/业务待确认项，按「钉钉项目进度表 -> 禅道创建人」解析产品与测试并生成沟通草稿。"""
        task = self.db.get_task(task_id)
        if not task or not task.get("workspace_dir"):
            return None
        ws = self._load_workspace(task)
        plan_md = ws.read_text(ws.plan_path)
        tech_qs, biz_qs = extract_questions_from_plan(plan_md)

        existing = self.db.get_latest_inquiry(task_id)
        # 若已有已发送/已回复的沟通单，仅同步刷新拆分后的问题清单（保留群 ID、状态与历史回复，不新建 DRAFT 覆盖）
        if existing and existing.get("status") in (
            "SENT_WAITING",
            "REPLIED_UPDATING",
            "REPLIED_DONE",
        ):
            patch: Dict[str, Any] = {
                "tech_questions": tech_qs,
                "biz_questions": biz_qs,
            }
            if biz_qs:
                _, new_draft_content, _ = build_product_draft(
                    zentao_id=task["zentao_id"],
                    title=task.get("title") or "",
                    zentao_url=task.get("zentao_url") or "",
                    biz_questions=biz_qs,
                    channel=existing.get("channel") or "group",
                )
                patch["draft_content"] = new_draft_content
            return self.db.update_inquiry(existing["id"], **patch)

        if only_if_biz_questions and not biz_qs and not tech_qs:
            return existing

        people = (
            resolve_product_and_tester(self.config, task=task)
            if self.config.product_qa.enabled
            else {}
        )
        # 2 条及以上业务问题默认推荐专项群，1 条或无则默认推荐私聊（用户随时可切换）
        default_channel = "group" if len(biz_qs) >= 2 else "dm"
        draft_title, draft_content, group_name = build_product_draft(
            zentao_id=task["zentao_id"],
            title=task.get("title") or "",
            zentao_url=task.get("zentao_url") or "",
            biz_questions=biz_qs,
            channel=default_channel,
        )

        if existing and existing.get("status") == "DRAFT":
            return self.db.update_inquiry(
                existing["id"],
                channel=existing.get("channel") or default_channel,
                product_source=people.get("product_source") or existing.get("product_source", ""),
                product_name=people.get("product_name") or existing.get("product_name", ""),
                product_user_id=people.get("product_user_id") or existing.get("product_user_id", ""),
                product_open_id=people.get("product_open_id") or existing.get("product_open_id", ""),
                product_title=people.get("product_title") or existing.get("product_title", ""),
                tester_name=people.get("tester_name") or existing.get("tester_name", ""),
                tester_user_id=people.get("tester_user_id") or existing.get("tester_user_id", ""),
                group_name=existing.get("group_name") or group_name,
                tech_questions=tech_qs,
                biz_questions=biz_qs,
                draft_title=draft_title,
                draft_content=draft_content,
            )

        return self.db.create_inquiry(
            task_id=task_id,
            channel=default_channel,
            product_source=people.get("product_source", ""),
            product_name=people.get("product_name", ""),
            product_user_id=people.get("product_user_id", ""),
            product_open_id=people.get("product_open_id", ""),
            product_title=people.get("product_title", ""),
            tester_name=people.get("tester_name", ""),
            tester_user_id=people.get("tester_user_id", ""),
            group_name=group_name,
            tech_questions=tech_qs,
            biz_questions=biz_qs,
            draft_title=draft_title,
            draft_content=draft_content,
            status="DRAFT",
        )

    def _stage_implement(
        self,
        task_id: int,
        *,
        extra_instructions: str = "",
        resume_prompt: Optional[str] = None,
        fresh_session: bool = False,
        skip_branch_prepare: bool = False,
    ) -> None:
        task = self.db.get_task(task_id)
        assert task is not None
        self.db.update_task(
            task_id,
            status=TaskStatus.IMPLEMENTING.value,
            current_stage="implement",
            error_message="",
        )
        ws = self._load_workspace(task)
        repo_path = Path(task["repo_path"])
        slot = self.db.get_repo_slot(task["repo_slot"])
        base_branch = slot["base_branch"] if slot else "master"
        extra = task.get("extra_context") or {}
        use_existing = bool(extra.get("existing_branch"))

        # 仅首次编码需要准备分支；修复回炉已在目标分支上
        if not resume_prompt and not skip_branch_prepare:
            branch_info = self.repo_pool.prepare_branch(
                repo_path=repo_path,
                base_branch=base_branch,
                target_branch=task["branch_name"],
                use_existing_branch=use_existing,
                fetch_remote=not bool(extra.get("skip_git_fetch")),
            )
            self.db.add_event(
                task_id,
                "BRANCH_READY",
                f"分支就绪：{branch_info['branch']} ({branch_info['action']})",
            )

        eng_cfg = self.resolve_stage_engine(task, "implement")
        eng_cfg.readonly = False

        # fresh_session=True 时强制开启全新上下文（不传 --resume）
        prev_sid = (
            None
            if fresh_session
            else ((task.get("session_map") or {}).get("implement") if resume_prompt else None)
        )
        if resume_prompt:
            prompt = resume_prompt
        else:
            prompt = build_implement_prompt(
                config=self.config,
                task=task,
                workspace=ws,
                repo_path=repo_path,
                extra_instructions=extra_instructions,
            )

        before_mtime = (
            ws.implement_report_path.stat().st_mtime
            if ws.implement_report_path.exists()
            else 0.0
        )
        run_id, result = self._execute_ai_step(
            task_id=task_id,
            stage="implement",
            eng_cfg=eng_cfg,
            prompt=prompt,
            repo_path=repo_path,
            task=task,
            workspace=ws,
            resume_session_id=prev_sid,
        )
        after_mtime = (
            ws.implement_report_path.stat().st_mtime
            if ws.implement_report_path.exists()
            else 0.0
        )
        if after_mtime <= before_mtime and result.output_text.strip():
            ws.write_text(ws.implement_report_path, result.output_text.strip() + "\n")

        self._assert_ai_stage_ok(
            stage="implement",
            run_id=run_id,
            result=result,
            report_text=ws.read_text(ws.implement_report_path),
            require_non_empty=True,
        )

        touched_files = collect_branch_changed_files(
            repo_path, self.config.git.ignored_untracked
        )
        self._record_and_check_file_conflicts(
            task_id, files=touched_files, field_key="touched_files", stage_label="编码完成"
        )

        self.db.finish_step_run(
            run_id,
            status="SUCCESS",
            exit_code=0,
            summary="编码实现完成（将进入确定性 BUILD_TEST 硬门禁）",
            command=result.command_display,
            session_id=result.session_id,
            cost_usd=result.cost_usd,
            duration_ms=result.duration_ms,
        )
        self.db.add_event(task_id, "IMPLEMENT_DONE", "编码实现完成，进入 BUILD_TEST 编译与单测门禁")

    def _stage_build_test_with_autofix(self, task_id: int) -> None:
        """确定性 BUILD_TEST 硬门禁：失败时按配置自动续聊原编码会话修复（最多 N 轮）。"""
        max_fixes = max(0, int(self.config.pipeline.build_test_auto_fix_max_rounds))

        for round_idx in range(0, max_fixes + 1):
            task = self.db.get_task(task_id)
            assert task is not None
            self.db.update_task(
                task_id,
                status=TaskStatus.BUILDING_TESTING.value,
                current_stage="build_test",
                error_message="",
            )
            self._publish_state(task_id)
            ws = self._load_workspace(task)
            repo_path = Path(task["repo_path"])

            run_id = self.db.create_step_run(
                task_id=task_id, stage="build_test", engine="build-queue.sh"
            )
            log_dir = Path(self.config.paths.log_dir)
            log_file = log_dir / f"task-{task_id}-build_test-{run_id}.log"
            trace_file = log_dir / f"task-{task_id}-build_test-{run_id}.events.jsonl"
            self.db.update_step_run(
                run_id,
                log_path=str(log_file),
                trace_path=str(trace_file),
                summary="正在通过构建锁执行编译与单测...",
            )
            tw = TraceWriter(
                task_id=task_id,
                run_id=run_id,
                stage="build_test",
                trace_path=trace_file,
                bus=self.bus,
            )

            try:
                gate_res = run_build_and_test_gate(
                    self.config,
                    task=task,
                    repo_path=repo_path,
                    log_file=log_file,
                    trace_writer=tw,
                )
            except Exception as exc:
                self.db.finish_step_run(
                    run_id,
                    status="FAILED",
                    exit_code=1,
                    summary=str(exc)[:400],
                )
                raise
            ws.write_text(ws.build_test_report_path, gate_res.report_markdown)
            self.db.finish_step_run(
                run_id,
                status="SUCCESS" if gate_res.passed else "FAILED",
                exit_code=gate_res.exit_code,
                summary=gate_res.summary,
                command=gate_res.command_display,
                duration_ms=gate_res.duration_ms,
            )

            if gate_res.passed:
                self.db.add_event(task_id, "BUILD_TEST_PASSED", gate_res.summary)
                return

            if round_idx < max_fixes:
                # 第 1 轮失败沿用原编码会话续聊省额度；第 2 轮起自动切换全新上下文跳出思维定式
                use_fresh = round_idx >= 1
                mode_tag = "全新上下文" if use_fresh else "续聊原会话"
                self.db.add_event(
                    task_id,
                    "BUILD_TEST_AUTOFIX",
                    f"构建/单测失败，自动带报错修复（第 {round_idx + 1}/{max_fixes} 轮，{mode_tag}）",
                )
                if use_fresh:
                    _, diff_bundle = collect_review_diff_bundle(
                        repo_path, self.config.git.ignored_untracked, max_chars=12000
                    )
                    issue_text = (
                        f"执行命令：\n```bash\n{gate_res.command_display}\n```\n\n"
                        f"失败输出尾段：\n```text\n{gate_res.output_tail[-3500:]}\n```"
                    )
                    fix_prompt = build_fix_fresh_prompt(
                        config=self.config,
                        task=task,
                        workspace=ws,
                        repo_path=repo_path,
                        reason_label=f"BUILD_TEST 门禁失败（第 {round_idx + 1} 轮自动切换新会话）",
                        issue_details=issue_text,
                        diff_bundle=diff_bundle,
                    )
                else:
                    fix_prompt = build_fix_build_failure_resume_prompt(
                        workspace=ws,
                        build_command=gate_res.command_display,
                        error_tail=gate_res.output_tail,
                        round_num=round_idx + 1,
                    )
                self._stage_implement(
                    task_id,
                    resume_prompt=fix_prompt,
                    fresh_session=use_fresh,
                    skip_branch_prepare=True,
                )
                continue

            raise RuntimeError(
                f"[build_test] {gate_res.summary}（已自动修复 {max_fixes} 轮仍未通过，请查看 build-test-report.md 或点击终端接管）"
            )

    def _stage_selftest(self, task_id: int) -> bool:
        """按 selftest_mode 分流。返回 True 表示任务暂停等待人工自测确认。"""
        task = self.db.get_task(task_id)
        assert task is not None
        mode = (task.get("selftest_mode") or SelftestMode.AUTO_LOCAL.value).lower()
        ws = self._load_workspace(task)

        if mode == SelftestMode.UNIT_ONLY.value:
            ws.write_text(
                ws.selftest_report_path,
                f"# 自测报告（#{task['zentao_id']}）\n\n"
                "- 自测模式：`unit_only`（仅编译与聚焦单测）\n"
                "- 结果：已由 `BUILD_TEST` 确定性硬门禁验证通过（详见 `build-test-report.md`），按配置跳过本地起服务联调。\n",
            )
            self.db.add_event(
                task_id, "SELFTEST_SKIPPED_UNIT_ONLY", "模式为 unit_only，跳过起服务，直接进入独立审查"
            )
            return False

        if mode == SelftestMode.MANUAL_LOCAL.value:
            self.db.update_task(
                task_id,
                status=TaskStatus.WAIT_MANUAL_SELFTEST.value,
                current_stage="selftest",
                error_message="",
            )
            self.db.add_event(
                task_id,
                "WAIT_MANUAL_SELFTEST",
                "模式为 manual_local：等待你在本地自测完成后在控制台确认通过或打回修复",
            )
            self._publish_state(task_id)
            self._notify(
                task_id,
                f"【待人工本地自测】#{task['zentao_id']} {task['title']}\n"
                f"编译与单测硬门禁已通过，请在本地验证后操作：\n"
                f"{format_next_actions_menu(TaskStatus.WAIT_MANUAL_SELFTEST.value, task['zentao_id'])}\n"
                f"控制台：{self._task_url(task_id)}",
            )
            return True

        # auto_local 模式
        self.db.update_task(
            task_id,
            status=TaskStatus.SELFTESTING.value,
            current_stage="selftest",
            error_message="",
        )
        repo_path = Path(task["repo_path"])
        eng_cfg = self.resolve_stage_engine(task, "selftest")
        eng_cfg.readonly = False

        prompt = build_selftest_prompt(
            config=self.config, task=task, workspace=ws, repo_path=repo_path
        )
        before_mtime = (
            ws.selftest_report_path.stat().st_mtime
            if ws.selftest_report_path.exists()
            else 0.0
        )
        run_id, result = self._execute_ai_step(
            task_id=task_id,
            stage="selftest",
            eng_cfg=eng_cfg,
            prompt=prompt,
            repo_path=repo_path,
            task=task,
            workspace=ws,
        )
        after_mtime = (
            ws.selftest_report_path.stat().st_mtime
            if ws.selftest_report_path.exists()
            else 0.0
        )
        if after_mtime <= before_mtime and result.output_text.strip():
            ws.write_text(ws.selftest_report_path, result.output_text.strip() + "\n")

        report_text = ws.read_text(ws.selftest_report_path)
        self._assert_ai_stage_ok(
            stage="selftest",
            run_id=run_id,
            result=result,
            report_text=report_text,
            require_non_empty=True,
        )

        self.db.finish_step_run(
            run_id,
            status="SUCCESS",
            exit_code=0,
            summary="本地受管自测完成，报告已落盘",
            command=result.command_display,
            session_id=result.session_id,
            cost_usd=result.cost_usd,
            duration_ms=result.duration_ms,
        )
        self.db.add_event(task_id, "SELFTEST_DONE", "本地自测完成，进入独立代码审查")
        return False

    def _stage_review(self, task_id: int) -> bool:
        """独立代码审查。返回 True 表示命中 P0 阻断暂停等待人工决策。"""
        task = self.db.get_task(task_id)
        assert task is not None
        self.db.update_task(
            task_id,
            status=TaskStatus.REVIEWING.value,
            current_stage="review",
            error_message="",
        )
        ws = self._load_workspace(task)
        repo_path = Path(task["repo_path"])
        eng_cfg = self.resolve_stage_engine(task, "review")
        eng_cfg.readonly = True

        status_summary, diff_bundle = collect_review_diff_bundle(
            repo_path, self.config.git.ignored_untracked
        )
        branch_changed = collect_branch_changed_files(
            repo_path, self.config.git.ignored_untracked
        )
        drift_info = check_scope_drift(ws.read_text(ws.plan_path), branch_changed)
        out_of_scope_files = drift_info.get("out_of_scope_files") or []
        if out_of_scope_files:
            self.db.add_event(
                task_id,
                "SCOPE_DRIFT_PRECHECK",
                f"范围预检发现 {len(out_of_scope_files)} 个方案未提及的非测试改动文件：{', '.join(out_of_scope_files[:5])}",
                {"out_of_scope_files": out_of_scope_files},
            )
        prompt = build_review_prompt(
            config=self.config,
            task=task,
            workspace=ws,
            repo_path=repo_path,
            status_summary=status_summary,
            diff_bundle=diff_bundle,
            out_of_scope_files=out_of_scope_files,
        )

        before_dirty = snapshot_dirty_fingerprint(
            repo_path, self.config.git.ignored_untracked
        )
        before_mtime = (
            ws.review_report_path.stat().st_mtime
            if ws.review_report_path.exists()
            else 0.0
        )
        run_id, result = self._execute_ai_step(
            task_id=task_id,
            stage="review",
            eng_cfg=eng_cfg,
            prompt=prompt,
            repo_path=repo_path,
            task=task,
            workspace=ws,
        )
        after_mtime = (
            ws.review_report_path.stat().st_mtime
            if ws.review_report_path.exists()
            else 0.0
        )
        if after_mtime <= before_mtime and result.output_text.strip():
            ws.write_text(ws.review_report_path, result.output_text.strip() + "\n")

        review_md = ws.read_text(ws.review_report_path)
        self._assert_ai_stage_ok(
            stage="review",
            run_id=run_id,
            result=result,
            report_text=review_md,
            require_non_empty=True,
        )

        after_dirty = snapshot_dirty_fingerprint(
            repo_path, self.config.git.ignored_untracked
        )
        if after_dirty != before_dirty:
            self.db.add_event(
                task_id,
                "READONLY_WARN",
                "检测到只读审查阶段工作区文件列表发生变化，请核实",
            )

        verdict = parse_review_verdict(review_md)
        self.db.finish_step_run(
            run_id,
            status="SUCCESS",
            exit_code=0,
            summary=verdict.summary,
            command=result.command_display,
            session_id=result.session_id,
            cost_usd=result.cost_usd,
            duration_ms=result.duration_ms,
        )
        self.db.add_event(
            task_id,
            "REVIEW_DONE",
            verdict.summary,
            {
                "verdict": verdict.verdict,
                "p0": verdict.p0_count,
                "p1": verdict.p1_count,
                "p2": verdict.p2_count,
                "missing_req": verdict.missing_req_count,
                "scope_drift": verdict.scope_drift_count,
                "out_of_scope_files": out_of_scope_files,
            },
        )

        if verdict.needs_decision:
            self.db.update_task(
                task_id,
                status=TaskStatus.WAIT_REVIEW_DECISION.value,
                current_stage="review",
            )
            self._publish_state(task_id)
            if verdict.issues:
                issues_block = "\n".join(f"- {item}" for item in verdict.issues[:10])
                if len(verdict.issues) > 10:
                    issues_block += f"\n- ... 共 {len(verdict.issues)} 项（详见完整审查报告）"
                body_preview = f"**本次分析出的具体问题清单：**\n{issues_block}"
            else:
                review_excerpt = review_md.strip()[:700]
                if len(review_md.strip()) > 700:
                    review_excerpt += "\n...(回复「看审查」由机器人分段发全文，或点下方阅读页)"
                body_preview = review_excerpt
            self._notify(
                task_id,
                f"【独立审查发现阻断问题】#{task['zentao_id']} {task['title']}\n"
                f"{verdict.summary}\n\n"
                f"{body_preview}\n\n"
                f"{format_next_actions_menu(TaskStatus.WAIT_REVIEW_DECISION.value, task['zentao_id'])}\n"
                f"📄 完整审查阅读页：{self._doc_url(task_id, 'review')}\n"
                f"控制台：{self._task_url(task_id)}",
            )
            self._send_doc_to_control_group(
                ws.review_report_path, f"{task['zentao_id']}-code-review.md"
            )
            return True
        return False

    def _stage_draft_mr(self, task_id: int) -> None:
        task = self.db.get_task(task_id)
        assert task is not None
        self.db.update_task(
            task_id,
            status=TaskStatus.DRAFTING_MR.value,
            current_stage="draft_mr",
            error_message="",
        )
        ws = self._load_workspace(task)
        repo_path = Path(task["repo_path"])
        changed_files = list_changed_relative_paths(
            repo_path, self.config.git.ignored_untracked
        )

        _, dry_run_out = run_mr_dry_run(self.config, repo_path=repo_path)

        eng_cfg = self.resolve_stage_engine(task, "draft_mr")
        eng_cfg.readonly = True
        prompt = build_draft_mr_prompt(
            config=self.config,
            task=task,
            workspace=ws,
            repo_path=repo_path,
            changed_files=changed_files,
            dry_run_output=dry_run_out,
        )
        run_id, result = self._execute_ai_step(
            task_id=task_id,
            stage="draft_mr",
            eng_cfg=eng_cfg,
            prompt=prompt,
            repo_path=repo_path,
            task=task,
            workspace=ws,
        )
        self._assert_ai_stage_ok(
            stage="draft_mr",
            run_id=run_id,
            result=result,
            report_text=result.output_text,
            require_non_empty=True,
        )

        parsed = _parse_json_object(result.output_text)
        if not parsed and result.assistant_chunks:
            # 兜底：若最终 result 仅返回短确认语（如 plan 模式尾注），倒序在前序输出块中提取完整 JSON 草稿
            for chunk in reversed(result.assistant_chunks):
                cand = _parse_json_object(chunk)
                if cand and (cand.get("mr_title") or cand.get("commit_message")):
                    parsed = cand
                    break

        update_payload: Dict[str, Any] = {
            "dry_run_output": dry_run_out,
            "suggested_files": [f["path"] for f in changed_files],
        }
        if parsed:
            for k in ("commit_message", "mr_title", "mr_description", "zentao_note"):
                if parsed.get(k):
                    update_payload[k] = str(parsed[k]).strip()

        merged_draft = ws.write_mr_draft(update_payload)
        if not (merged_draft.get("mr_title") or merged_draft.get("commit_message")):
            self.db.finish_step_run(
                run_id,
                status="FAILED",
                exit_code=1,
                summary="AI 未输出有效的 MR 草稿 JSON（mr_title 与 commit_message 均为空）",
                command=result.command_display,
                session_id=result.session_id,
                cost_usd=result.cost_usd,
                duration_ms=result.duration_ms,
            )
            raise RuntimeError(
                "MR 草稿解析失败：AI 未返回包含 commit_message / mr_title 的 JSON 草稿，已阻断进入闸门 B（请直接重跑 draft_mr 阶段）"
            )

        self.db.finish_step_run(
            run_id,
            status="SUCCESS",
            exit_code=0,
            summary="MR 描述与禅道备注草稿已就绪",
            command=result.command_display,
            session_id=result.session_id,
            cost_usd=result.cost_usd,
            duration_ms=result.duration_ms,
        )
        self.db.update_task(
            task_id,
            status=TaskStatus.WAIT_MR_APPROVAL.value,
            current_stage="draft_mr",
        )
        self.db.add_event(
            task_id,
            "WAIT_MR_APPROVAL",
            "构建单测、自测、独立审查与 MR 草稿全部就绪，进入闸门 B 等待审批交付",
        )
        touched_for_mr = collect_branch_changed_files(
            repo_path, self.config.git.ignored_untracked
        )
        conflicts_b = self._record_and_check_file_conflicts(
            task_id, files=touched_for_mr, field_key="touched_files", stage_label="闸门B"
        )
        conflict_tail = ""
        if conflicts_b:
            conflict_tail = "\n⚠️ 跨单改同文件预警：" + "；".join(
                f"#{c['zentao_id']}({', '.join(c['overlap_files'][:2])})"
                for c in conflicts_b[:3]
            )
        self._publish_state(task_id)
        pow_res = evaluate_proof_of_work(task, ws)
        pow_lines = "\n".join(
            f"- {'✅' if it['status']=='pass' else ('❌' if it['status']=='fail' else '⚠️')} {it['label']}：{it['detail']}"
            for it in (pow_res.get("items") or [])
        )
        draft_now = ws.read_mr_draft()
        sug_files = draft_now.get("suggested_files") or []
        commit_preview = (draft_now.get("commit_message") or "").strip()[:300] or "-"
        mr_desc_raw = (draft_now.get("mr_description") or "").strip()
        mr_desc_preview = (
            mr_desc_raw[:500] + ("\n...(详见草稿阅读页)" if len(mr_desc_raw) > 500 else "")
            if mr_desc_raw
            else "-"
        )
        zt_note_raw = (draft_now.get("zentao_note") or "").strip()
        zt_note_preview = (
            zt_note_raw[:450] + ("\n...(详见草稿阅读页)" if len(zt_note_raw) > 450 else "")
            if zt_note_raw
            else "（空）"
        )
        deliver_menu = format_next_actions_menu(
            TaskStatus.WAIT_MR_APPROVAL.value, task["zentao_id"]
        )
        if pow_res.get("has_blocking_issues"):
            deliver_menu += "\n（当前存在交付红灯项，确认人工复核无误请回复：`强行交付 <放行理由>`）"
        self._notify(
            task_id,
            f"【待审批交付 · 闸门B（MR 草稿预览）】#{task['zentao_id']} {task['title']}\n"
            f"仓库：{task['repo_slot']} | 分支：{task['branch_name']} | 变更文件：共 {len(sug_files)} 个{conflict_tail}\n\n"
            f"**1. Commit 信息**\n{commit_preview}\n\n"
            f"**2. MR 标题**\n{draft_now.get('mr_title') or '-'}\n\n"
            f"**3. MR 描述预览**\n{mr_desc_preview}\n\n"
            f"**4. 禅道备注预览**\n{zt_note_preview}\n\n"
            f"**交付证明（{pow_res['passed_count']}/{pow_res['total_count']} 通过）：**\n{pow_lines}\n\n"
            f"{deliver_menu}\n"
            f"📄 MR 完整草稿阅读页（含全部变更文件清单）：{self._doc_url(task_id, 'mr_draft')}\n"
            f"控制台：{self._task_url(task_id)}",
        )
        self._send_doc_to_control_group(
            ws.mr_draft_md_path, f"{task['zentao_id']}-mr-draft.md"
        )

    def _run_deliver(
        self,
        task_id: int,
        *,
        files: List[str],
        write_zentao_note: bool,
        dry_run_only: bool = False,
    ) -> None:
        task = self.db.get_task(task_id)
        if not task:
            return
        self.db.update_task(
            task_id,
            status=TaskStatus.DELIVERING.value,
            current_stage="deliver",
            error_message="",
        )
        self._publish_state(task_id)
        ws = self._load_workspace(task)
        run_id = self.db.create_step_run(
            task_id=task_id,
            stage="deliver",
            engine="mr-create.sh",
        )
        try:
            rc, cmd_display, output = execute_mr_deliver(
                self.config,
                task=task,
                workspace=ws,
                repo_path=task["repo_path"],
                selected_files=files,
                write_zentao_note=write_zentao_note,
                dry_run_only=dry_run_only,
            )
            log_file = (
                Path(self.config.paths.log_dir) / f"task-{task_id}-deliver-{run_id}.log"
            )
            log_file.parent.mkdir(parents=True, exist_ok=True)
            log_file.write_text(
                f"CMD: {cmd_display}\nEXIT: {rc}\n\n{output}\n", encoding="utf-8"
            )
            self.db.update_step_run(run_id, log_path=str(log_file))

            if rc != 0:
                self.db.finish_step_run(
                    run_id,
                    status="FAILED",
                    exit_code=rc,
                    summary=output[:400],
                    command=cmd_display,
                )
                raise DeliverError(
                    f"mr-create.sh 返回退出码 {rc}（若涉及禅道备注回读失败，请先到页面核实切勿盲目重试）:\n{output[:600]}"
                )

            self.db.finish_step_run(
                run_id,
                status="SUCCESS",
                exit_code=0,
                summary="mr-create.sh 执行成功" if not dry_run_only else "dry-run 预检成功",
                command=cmd_display,
            )

            if dry_run_only:
                ws.write_mr_draft({"dry_run_output": output})
                self.db.update_task(
                    task_id,
                    status=TaskStatus.WAIT_MR_APPROVAL.value,
                    current_stage="draft_mr",
                )
                self.db.add_event(task_id, "DELIVER_DRY_RUN", "完成一次 dry-run 预检")
                self._publish_state(task_id)
                return

            ws.write_readme(
                zentao_id=task["zentao_id"],
                project=task["project"],
                title=task["title"],
                branch=task.get("branch_name") or "",
                status="delivered",
                preserve_if_exists=True,
            )
            self.db.update_task(
                task_id,
                status=TaskStatus.DELIVERED.value,
                current_stage="deliver",
            )
            # 交付完成后自动登记 GitLab MR 评审意见 0 额度监听（失败不阻断交付状态）
            if self.config.mr_watch.enabled and task.get("repo_path") and task.get("branch_name"):
                try:
                    proj_path, open_mrs = discover_open_mrs(
                        task["repo_path"], task["branch_name"], config=self.config
                    )
                    if open_mrs:
                        refreshed = self.db.get_task(task_id) or task
                        extra_now = dict(refreshed.get("extra_context") or {})
                        extra_now["mr_watch"] = init_mr_watch_state(
                            proj_path,
                            open_mrs,
                            existing=extra_now.get("mr_watch"),
                            hostname=detect_gitlab_hostname(task["repo_path"]),
                        )
                        self.db.update_task(task_id, extra_context=extra_now)
                        mr_desc = ", ".join(
                            f"!{m['iid']}({m['target']})" for m in open_mrs
                        )
                        self.db.add_event(
                            task_id,
                            "MR_WATCH_REGISTERED",
                            f"已开启 GitLab MR 评审意见监听（{mr_desc}，每 {self.config.mr_watch.poll_interval_sec // 60} 分钟 0 额度轮询）",
                        )
                except Exception as watch_exc:
                    self.db.add_event(
                        task_id,
                        "MR_WATCH_REGISTER_WARN",
                        f"自动登记 MR 评审监听跳过（可稍后在页面点立即拉取）: {str(watch_exc)[:200]}",
                    )
            self.db.add_event(
                task_id,
                "DELIVERED",
                "已执行 mr-create.sh 完成提交/建 MR/写禅道（仓库锁默认保留，方便后续修评审意见）",
            )
            self._publish_state(task_id)
            self._notify(
                task_id,
                f"【已交付 · 待 MR 评审】#{task['zentao_id']} {task['title']}\n"
                f"mr-create.sh 已完成执行（仓库锁默认保留，后台将自动监听 MR 评审评论）。\n\n"
                f"{format_next_actions_menu(TaskStatus.DELIVERED.value, task['zentao_id'])}\n"
                f"详情：{self._task_url(task_id)}",
            )
        except Exception as exc:
            if dry_run_only:
                # dry-run 预检失败不把闸门 B 打成 FAILED，保持 WAIT_MR_APPROVAL 并提示原因
                self.db.finish_step_run(
                    run_id,
                    status="FAILED",
                    exit_code=1,
                    summary=str(exc)[:400],
                )
                self.db.update_task(
                    task_id,
                    status=TaskStatus.WAIT_MR_APPROVAL.value,
                    current_stage="draft_mr",
                )
                self.db.add_event(task_id, "DELIVER_DRY_RUN_FAIL", str(exc)[:400])
                self._publish_state(task_id)
                self._notify(
                    task_id,
                    f"【预检未通过】#{task['zentao_id']} {task['title']}\n"
                    f"原因：{str(exc)[:400]}\n"
                    f"任务仍停留在闸门 B，可回复 `重跑 draft_mr` 重新生成草稿，或前往控制台编辑：{self._task_url(task_id)}",
                )
                return
            self._fail_task(task_id, "deliver", str(exc))
